/**
 * The code pointer block for a task prompt: what the coding-agent plugins' prompt hook
 * puts beside a prompt, built by a pipeline that writes its agent's prompt itself.
 *
 *     const block = await agent.pointerBlock(issueText, { namespace: "code-myrepo" });
 *     const prompt = block ? `${block}\n\n${task}` : task;
 *
 * One `code.search` for the request inside the prompt, then a short block that names the
 * answer's places to edit (file, lines, definition), or "" when the index does not stand
 * behind its answer. The request carries no source, no annotations, no memories, no
 * reranker and no model-backed leg, so the query embedding is its one model call.
 *
 * What is sent: at most 2,000 characters of the text the index is searched with
 * (`searchQuery`), after common credential shapes in it are replaced with `[redacted]`.
 * Nothing else of the prompt leaves the process: a file or a definition the prompt names
 * is read from the whole prompt here. `searchRequest(prompt)`, exported by the package
 * as `pointerRequest`, returns the body, so a caller can read it before sending.
 *
 * The rule is the plugins' (`integrations/claude-code-plugin/lib/prompt-pack.mjs`), and
 * `integrations/claude-code-plugin/tests/fixtures/pointer-block.json` holds the plugin,
 * this module and the Python SDK to it: the same prompt and answer give the same query
 * and the same block, byte for byte. The requests are not the same field for field:
 * docs/guides/issue-code-pointers.md lists what the plugin's carries and this one does
 * not.
 */
import { LoomError } from "./errors.js";

export const POINTER_LEAD =
  "Loom index pointers for this prompt, candidates: Read a line range to check one, search if none fits:";
/** The pointers a block lists unless the caller names fewer or up to `MAX_POINTERS`. */
export const DEFAULT_POINTERS = 3;
export const MAX_POINTERS = 5;
/** The text the index is searched with is cut here, after its credentials are replaced. */
export const QUERY_MAX_CHARS = 2000;
/** A prompt, or a request inside one, shorter than this is not a request. */
const MIN_PROMPT_CHARS = 12;
/** A range of more lines than this is pointed at by its first line and its length. */
const LONG_RANGE_LINES = 200;
const SIGNATURE_MAX_CHARS = 80;

/** The fields of a `code.search` result the block reads. */
export interface PointerUnit {
  path?: string;
  start_line?: number;
  end_line?: number;
  kind?: string;
  symbol?: string;
  signature?: string;
}

/** The fields of a `code.search` answer the block reads. */
export interface PointerReply {
  abstain?: boolean;
  retrieval_risk?: string;
  results?: PointerUnit[];
}

/** The `code.search` body of a pointer block, without its org and namespace. */
export interface PointerRequest {
  query: string;
  top_k: number;
  token_budget: 600;
  bodies: "none";
  annotate: false;
  include_lessons: false;
  /** Absent with `serverDefaults`: the deployment's reranker and model-backed legs run. */
  rerank?: "none";
  llm_legs?: "none";
}

/** The first `units` characters of `text`, never half of a surrogate pair. */
function head(text: string, units: number): string {
  if (text.length <= units) return text;
  const last = text.charCodeAt(units - 1);
  return text.slice(0, last >= 0xd800 && last <= 0xdbff ? units - 1 : units);
}

// ---- the search text ---------------------------------------------------------

// The open tag of a block the request is wrapped in by a template or another tool.
const WRAPPED_OPEN_RE = /<(question|task|issue|request|query|problem)>/gi;
// A sentence that tells the agent how to work or answer, not what to look for.
const INSTRUCTION_RE =
  /\b(do not|don't|never)\s+(edit|modify|change|write|run|build)\b|\b(end|finish|format)\s+your\s+(reply|answer|response)\b|\breply\s+with\b|\bJSON\s+list\b|\bfor example\s+\[/i;
// A prompt that opens as a card of `label: value` lines, up to the value of its request
// field: an optional lead-in line that has no label and ends in a file path and a colon,
// one to twelve fields whose value is one word, a request label, and a YAML block marker
// when one follows the label.
const CARD_REQUEST_RE =
  /^(?:(?![ \t]*[A-Za-z_][\w-]*[ \t]*:[ \t])(?:[^\n]*[ \t])?(?!\/\/|[^ \t\n/]{2,}:)[^ \t\n]*\/[\w.-]*\.[A-Za-z]\w*:[ \t\r]*\n)?(?:[ \t]*[A-Za-z_][\w-]*[ \t]*:[ \t]+\S+[ \t\r]*\n){1,12}[ \t]*(?:question|task|issue|request|query|problem)(?:[ _](?:statement|description|text|body))?[ \t]*:\s*(?:[|>][-+1-9]{0,2}[ \t\r]*\n\s*)?(?=\S)/i;
// A value that is one quoted scalar: the quote that opens it closes it at the end.
const QUOTED_VALUE_RE = /^(?:"(?:[^"\\]|\\.)*"|'(?:[^']|'')*')$/s;

/** The trimmed text of the first wrapper block that has a close tag, or null. */
function wrappedBlock(prompt: string): string | null {
  const unclosed = new Set<string>();
  for (const open of prompt.matchAll(WRAPPED_OPEN_RE)) {
    const name = open[1].toLowerCase();
    if (unclosed.has(name)) continue;
    const start = open.index + open[0].length;
    const closeRe = new RegExp(`</${name}>`, "gi");
    closeRe.lastIndex = start;
    const close = closeRe.exec(prompt);
    if (close) return prompt.slice(start, close.index).trim();
    unclosed.add(name);
  }
  return null;
}

/** The trimmed value of the request field of a prompt that opens as a card of labelled
 *  lines, to the end of the prompt and without the quotes around it, or null. */
function cardRequest(prompt: string): string | null {
  const start = prompt.trimStart();
  const open = CARD_REQUEST_RE.exec(start);
  if (!open) return null;
  const value = start.slice(open[0].length).trim();
  return QUOTED_VALUE_RE.test(value) ? value.slice(1, -1).trim() : value;
}

// A Markdown heading line (`#` to `######`, then text), a form field left empty, and the
// line that opens or closes a fenced block.
const HEADING_LINE_RE = /^[ \t]{0,3}#{1,6}[ \t]+\S/;
const EMPTY_FIELD_RE = /^[ \t]*_No response_[ \t\r]*$/;
const FENCE_RE = /^[ \t]{0,3}(```|~~~)/;
// A text with this many heading lines is a filled-in form: a tracker's issue form puts
// one above every field.
const FORM_MIN_HEADINGS = 3;

/** `text` without the heading lines of a filled-in form and the fields left empty. A
 *  repository keeps the same headings in its issue template and in the code that writes
 *  a report for one, and the search ranks those first. A `#` line inside a fenced block
 *  is a comment of the code pasted there and stays, as does all of a text with fewer
 *  headings. */
function withoutFormLines(text: string): string {
  const kept: string[] = [];
  let headings = 0;
  let fence = "";
  for (const line of text.split("\n")) {
    const mark = FENCE_RE.exec(line)?.[1];
    if (mark && (!fence || mark === fence)) fence = fence ? "" : mark;
    else if (!fence && HEADING_LINE_RE.test(line)) {
      headings += 1;
      continue;
    } else if (!fence && EMPTY_FIELD_RE.test(line)) continue;
    kept.push(line);
  }
  return headings >= FORM_MIN_HEADINGS ? kept.join("\n") : text;
}

/** `body` without the sentences that only instruct the agent, as one line. */
function oneLine(body: string): string {
  const kept = body.split(/(?<=[.!?])\s+|\n{2,}/).filter((sentence) => !INSTRUCTION_RE.test(sentence));
  return kept.join(" ").replace(/\s+/g, " ").trim();
}

/**
 * The text the index is searched with: the request inside a wrapper block
 * (`<issue>…</issue>`), or the value of the request field of a card of labelled lines,
 * when there is one, without the sentences that only instruct the agent (how to work,
 * how to format the answer). Their words match CI scripts and tests, not the code the
 * request is about. The headings of a filled-in form are not searched, unless what they
 * leave is no request: under MIN_PROMPT_CHARS, or one word.
 */
export function searchQuery(prompt: string): string {
  const long = (text: string | null) => (text !== null && text.length >= MIN_PROMPT_CHARS ? text : null);
  const body = long(wrappedBlock(prompt)) ?? long(cardRequest(prompt)) ?? prompt;
  const asked = oneLine(withoutFormLines(body));
  const query = asked.length >= MIN_PROMPT_CHARS && asked.includes(" ") ? asked : oneLine(body);
  return query.length >= MIN_PROMPT_CHARS ? query : prompt.trim();
}

// ---- which prompts are searched ----------------------------------------------

const NOT_SEARCHED_RES = [
  // a task over supplied text only
  /^use only (?:the )?(?:(?:provided|supplied) )?(?:source|context|excerpt|evidence)\b|^return only this text\b/i,
  // a literal search
  /^(?:find|locate|search for|grep for) (?:the )?(?:exact|literal) (?:error )?(?:text|string)\b/i,
  // a task about uncommitted work
  /^i (?:just )?(?:created|edited) (?:an? |the )?(?:untracked|uncommitted|unindexed)\b|^(?:review|inspect|read|use) (?:my|this|the) (?:uncommitted|untracked|unindexed|working[- ]tree)\b/i,
  // thanks and greetings
  /^(?:thanks(?:,? that(?:'s| is) all)?|thank you|hello|hi|good morning)[.!\s]*$/i,
  // "which change made X …", "when did X start …": answered from history, not from code
  /\b(which|what)\s+(change|commit|pr|pull request|release|version)\b|\bwhen did\b|\bsince (which|what)\b|\b(introduced|regressed) (by|in)\b/i,
];
const UNNAMED_CHANGE_RE = /^what would (?:this change|these changes|it) (?:affect|impact)\b/i;
const NAME = "`?([A-Za-z_]\\w*(?:(?:::|\\.)[A-Za-z_]\\w*)*)`?";
const END_NAME = "(?=\\s|[?,;]|:(?!:)|\\.(?:\\s|$)|$)";
// A question about one named definition: where it is, who calls it, what a change to it
// affects. The plugins answer these with `code.symbol`, `code.callers` and `code.impact`,
// not with a pointer block.
const NAMED_LOOKUP_RES = [
  `^where is ${NAME} (?:defined|implemented)\\b`,
  `^(?:show|explain)(?: me)? (?:the )?(?:definition|implementation) of ${NAME}${END_NAME}`,
  `^(?:who|what) (?:directly )?calls ${NAME}${END_NAME}`,
  `^(?:(?:which|what) callers|(?:show|list)(?: me)? (?:the )?callers) of ${NAME}${END_NAME}`,
  `^what would changing ${NAME} affect\\b`,
  `^(?:what|which) (?:code|tests|files) (?:could|would|will|might) be affected if I change(?: how)? ${NAME}${END_NAME}`,
].map((source) => new RegExp(source, "i"));
const ARTICLE_RE = /^(?:a|an|the|this|that|these|those|it|my|our|your)$/i;
const MEMORY_RES = [
  /\b(?:did|have) (?:we|i) (?:decide|choose|say|save)\b|\bcite (?:the )?saved (?:decision|memory|preference)\b|^(?:remember|recall (?:our|my)|save (?:this|that) (?:fact|decision))\b/i,
  /^(?:recall|retrieve|find|show(?: me)?) (?:(?:the|my|our) )?(?:saved|recorded) (?:decisions?|memor(?:y|ies)|preferences?|conventions?|lessons?)\b/i,
  /^what (?:is|are) (?:my|our) (?:(?:saved|recorded) )?(?:decisions?|memor(?:y|ies)|preferences?|conventions?|lessons?)\b/i,
];

// What a host opens a turn with that it writes itself, when a command it ran in the
// background ends: nobody asked anything.
const HOST_NOTICE = "<task-notification>";

/** Whether the hook answers `prompt` with a pointer search. Not a short prompt, a slash
 *  command, a host's notice that a background task ended, thanks, a task over supplied
 *  text only, a literal search, a task about uncommitted work, a question about history
 *  or saved memory, or a question about one named definition. */
function isSearched(prompt: string): boolean {
  const trimmed = prompt.trim();
  if (trimmed.length < MIN_PROMPT_CHARS || trimmed.startsWith("/") || trimmed.startsWith(HOST_NOTICE)) return false;
  const asked = searchQuery(trimmed);
  if (NOT_SEARCHED_RES.some((pattern) => pattern.test(asked))) return false;
  const query = searchQuery(prompt).slice(0, QUERY_MAX_CHARS);
  if (UNNAMED_CHANGE_RE.test(query)) return false;
  for (const lookup of NAMED_LOOKUP_RES) {
    const found = lookup.exec(query);
    if (found && !ARTICLE_RE.test(found[1])) return false;
  }
  const again = searchQuery(query);
  return !MEMORY_RES.some((pattern) => pattern.test(again));
}

// ---- what is sent ------------------------------------------------------------

// Best effort, not a guarantee: common credential shapes only. Every open-ended run is
// bounded, so a long text is scanned in linear time.
const PRIVATE_KEY_RE = /-----BEGIN [A-Z ]{0,40}PRIVATE KEY-----[\s\S]*?(?:-----END [A-Z ]*PRIVATE KEY-----|$)/g;
const TOKEN_SHAPES_RE =
  /\b(?:(?:AKIA|ASIA)[0-9A-Z]{16}|(?:ghp|gho|ghs|ghu|ghr)_[A-Za-z0-9]{20,}|github_pat_\w{20,}|xox[abeprs]-[A-Za-z0-9-]{10,}|sk-(?:ant|proj)-[\w-]{20,}|glpat-[\w-]{20,})\b/g;
// `password=…`, `"api_key": "…"`, `AWS_SECRET_ACCESS_KEY=…`: the name stays, the value goes.
const SECRET_ASSIGNMENT_RE =
  /\b([\w.-]{0,64}?(?:password|passwd|secret|secret[_-]?key|token|api[_-]?key|access[_-]?key|private[_-]?key)\b["']?\s*[=:]\s*)("[^"]*"|'[^']*'|[^\s"'\\,;}]+)/gi;
const JWT_RE = /\beyJ[\w-]{0,512}\.[\w-]{1,8192}\.[\w-]{0,1024}/g;
const BEARER_RE = /\b(Bearer)\s+[^\s"'\\]+/gi;
const BASIC_AUTH_RE = /(\bAuthorization["']?\s*[:=]\s*["']?Basic)\s+[^\s"'\\]+/gi;
// `https://user:pass@host`: the scheme and host stay, the credentials go.
const URL_CREDENTIALS_RE = /\b([a-z][a-z0-9+.-]{0,31}:\/\/)[^\s/@"']{1,256}:[^\s/@"']{0,256}@/gi;
// Room past a cut for the longest bounded pattern, so a credential that straddles the
// cut is still matched whole.
const REDACT_MARGIN = 16 * 1024;

/** `text` with private keys, cloud, code-host and chat tokens, secret assignments,
 *  signed tokens, bearer and basic credentials and URL passwords replaced. */
export function redactSecrets(text: string): string {
  return text
    .replace(PRIVATE_KEY_RE, "[redacted private key]")
    .replace(TOKEN_SHAPES_RE, "[redacted]")
    .replace(SECRET_ASSIGNMENT_RE, (_match, name: string, value: string) => {
      const quote = value[0] === '"' || value[0] === "'" ? value[0] : "";
      return `${name}${quote}[redacted]${quote}`;
    })
    .replace(JWT_RE, "[redacted]")
    .replace(BEARER_RE, "$1 [redacted]")
    .replace(BASIC_AUTH_RE, "$1 [redacted]")
    .replace(URL_CREDENTIALS_RE, "$1[redacted]@");
}

/** `redactSecrets` over the head of `text` its caller keeps (`max` characters, plus a
 *  margin): a long text is not scanned whole only to be cut. A credential split by the
 *  cut is not matched and stays at the very end, and earlier replacements can pull it
 *  inside `max`, so the last margin of the redacted text is always dropped; when that
 *  leaves less than `max`, the scan goes further. */
function redactHead(text: string, max: number): string {
  let cut = max + REDACT_MARGIN;
  for (let tries = 0; tries < 4 && cut < text.length; tries++) {
    const out = redactSecrets(head(text, cut));
    const keep = out.length - REDACT_MARGIN;
    if (keep >= max || tries === 3) return head(out, Math.max(0, keep));
    cut += max - keep + REDACT_MARGIN;
  }
  return redactSecrets(text);
}

/**
 * The `code.search` body for `prompt`, without its org and namespace, or null for a
 * prompt the hook sends no pointer search for (`isSearched`). `query` is all of the
 * prompt that is sent: at most 2,000 characters of `searchQuery(prompt)`, with
 * credentials replaced first. The server keeps it in its search trace. Null too when
 * replacing the credentials leaves no text: the server refuses an empty query.
 *
 * The body names no reranker and no model-backed leg. With `serverDefaults` it names
 * neither field, so the search runs what the deployment configures for `code.search`:
 * its default reranker and its hypothetical-answer and concept-expansion models, a
 * model call each for every block.
 */
export function searchRequest(
  prompt: string,
  opts: { topK?: number; serverDefaults?: boolean } = {},
): PointerRequest | null {
  const topK = opts.topK ?? DEFAULT_POINTERS;
  if (!Number.isInteger(topK) || topK < 1 || topK > MAX_POINTERS)
    throw new LoomError(`topK must be 1 to ${MAX_POINTERS}`);
  if (!isSearched(prompt)) return null;
  const query = head(redactHead(searchQuery(prompt), QUERY_MAX_CHARS), QUERY_MAX_CHARS);
  if (!query) return null;
  return {
    query,
    top_k: topK,
    token_budget: 600,
    bodies: "none", // pointers, no source
    annotate: false,
    include_lessons: false,
    // No model beyond the query embedding, whatever the deployment configures:
    ...(opts.serverDefaults ? {} : { rerank: "none" as const, llm_legs: "none" as const }),
  };
}

// ---- the place test ----------------------------------------------------------

// Source held to definitions: the general-purpose languages whose functions and classes
// the index chunks one by one. There a `function`, a `class_skeleton` and the `symbol` an
// exact-name search returns name a place to edit; a file's leading comments and imports
// and its module-level code do not. A unit of any other file but the C#, PHP, Kotlin,
// Swift and Scala source below is that file's content and counts whatever its kind.
const DEFINITION_KINDS = new Set(["function", "class_skeleton", "symbol"]);
const DEFINITION_SOURCE_RE =
  /\.(?:py|pyi|pyw|c|cc|cpp|cxx|h|hpp|hxx|ipp|inl|ts|tsx|mts|cts|js|jsx|mjs|cjs|go|rs|java)$/i;
// C#, PHP, Kotlin, Swift and Scala source: the `file_header` (leading comments, imports
// and usings, a package or namespace line) is no place, and every other unit is. These
// languages' lanes write a `function` per bodied member and no `class_skeleton`, so the
// lines between members (a class's head, its fields, constants and properties) are
// `other`, as top-level code is. A file indexed as text is line windows, all `other`.
const LANE_SOURCE_RE = /\.(?:cs|php|kt|kts|swift|scala|sc)$/i;
// A test path: a test, tests, __tests__, spec, specs or test data directory, or a
// test-named file.
const TEST_PATH_RE =
  /(?:^|\/)(?:tests?|__tests__|specs?|test[-_]?data)\/|(?:^|\/)(?:g?test_[^/]+|[^/]+[_-]test|[^/]+\.(?:test|spec)|[^/]*Tests?)\.\w+$/;
// A document: the index's document suffixes, a change log, release notes or a README by
// its name, and a text file of a documentation directory that is not a build file.
const DOCUMENT_RES = [
  /\.(?:md|mdx|markdown|rst|adoc)$/i,
  /(?:^|\/)(?:CHANGES|HISTORY|NEWS)(?:\.txt)?$/,
  /(?:^|\/)(?:changelog|release[-_]?notes|readme)(?:\.txt)?$/i,
  /(?:^|\/)(?:docs?|documentation)\/(?:.*\/)?(?!(?:requirements|constraints)[^/]*$|CMakeLists\.txt$)[^/]+\.txt$/i,
];
// Other files a fix is not made in: a Python migration file named by its number, a C or
// C++ file of a library directory under an `external` directory at any depth, and at the
// top of a repository its `extern` and `release` directories, packaging scripts and
// `pyproject.toml`.
const NOT_SOURCE_RES = [
  /(?:^|\/)(?:migrations\/\d[^/]*\.py|external\/[^/]+\/.*\.(?:c|cc|cpp|cxx|h|hpp|hxx|ipp|inl))$/,
  /^(?:(?:extern|release)\/|(?:(?:setup|fabfile|noxfile)\.py|pyproject\.toml)$)/,
];
// The index ranks tests, or documents, first for a query that holds one of these words,
// so the ones it ranked are there on purpose
// (integrations/claude-code-plugin/tests/fixtures/search-intent.json).
export const TEST_WORDS: ReadonlySet<string> = new Set([
  "test",
  "tests",
  "testing",
  "pytest",
  "fixture",
  "fixtures",
  "integration",
  "stateless",
  "regression",
  "flaky",
  "harness",
  "suite",
  "ci",
  "workflow",
  "workflows",
  "praktika",
  "runner",
  "pipeline",
]);
export const DOC_WORDS: ReadonlySet<string> = new Set([
  "doc",
  "docs",
  "documentation",
  "documented",
  "readme",
  "changelog",
  "release",
  "releases",
  "guide",
  "tutorial",
  "manual",
]);
// A query of more lexemes than this is an issue body, and only its opening can ask for
// tests or documentation.
export const LONG_QUERY_LEXEMES = 48;
export const INTENT_HEAD_LEXEMES = 16;
const isUpper = (ch: string) => ch >= "A" && ch <= "Z";
const isLower = (ch: string) => ch >= "a" && ch <= "z";
const isLowerOrDigit = (ch: string) => isLower(ch) || (ch >= "0" && ch <= "9");

/** The camelCase parts of a run of ASCII letters and digits, as the hook's pattern
 *  `[A-Z]+(?![a-z])|[A-Z][a-z0-9]*|[a-z0-9]+` matches them, in one pass: an upper-case
 *  run that a lower-case letter follows gives its last letter to the word that letter
 *  starts (`HTTPServer` is `HTTP`, `Server`). */
function camelParts(piece: string): string[] {
  const parts: string[] = [];
  let start = 0;
  while (start < piece.length) {
    let end = start + 1;
    if (isUpper(piece[start])) {
      while (end < piece.length && isUpper(piece[end])) end++;
      if (end < piece.length && isLower(piece[end])) {
        if (end - start > 1) end--;
        else while (end < piece.length && isLowerOrDigit(piece[end])) end++;
      }
    } else while (end < piece.length && isLowerOrDigit(piece[end])) end++;
    parts.push(piece.slice(start, end));
    start = end;
  }
  return parts;
}

/** The index's lexemes of a query that can say what it asks for: each identifier, then
 *  its snake_case, camelCase and letter-digit parts when it has several, lowercased, two
 *  characters or more, in first-seen order; of a long query, the opening ones. */
function intentLexemes(query: string): string[] {
  const seen = new Set<string>();
  const add = (token: string) => {
    if (token.length >= 2) seen.add(token.toLowerCase());
  };
  for (const ident of query.match(/[A-Za-z0-9_]+/g) ?? []) {
    add(ident);
    const parts = ident
      .split("_")
      .flatMap(camelParts)
      .flatMap((token) => token.match(/[A-Za-z]+|[0-9]+/g) ?? []);
    if (parts.length > 1) parts.forEach(add);
  }
  const all = [...seen];
  return all.length > LONG_QUERY_LEXEMES ? all.slice(0, INTENT_HEAD_LEXEMES) : all;
}

const escapeRe = (text: string) => text.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");

/** Whether `text` names a unit's definition: the last segment of its name, four
 *  characters or more, is a whole word of the text. */
function namesDefinition(text: string, unit: PointerUnit): boolean {
  const name =
    String(unit.symbol || "")
      .split(/::|\./)
      .pop() ?? "";
  return name.length >= 4 && new RegExp(`(?<![A-Za-z0-9_])${escapeRe(name)}(?![A-Za-z0-9_])`).test(text);
}

/** Whether `text` names the file at `path`, as the path spells it: by the path or a tail
 *  of two or more of its segments, by its base name after `./`, or by a bare base name
 *  that has an extension. */
function namesFile(text: string, path: string): boolean {
  const has = (before: string, name: string) =>
    new RegExp(`(?<![${before}])${name}(?![A-Za-z0-9_/-]|\\.[A-Za-z0-9_])`).test(text);
  const segments = path.split("/");
  for (let first = 0; first < segments.length - 1; first++)
    if (has("A-Za-z0-9_.-", escapeRe(segments.slice(first).join("/")))) return true;
  const base = segments[segments.length - 1];
  return has("A-Za-z0-9_./-", `\\./${escapeRe(base)}`) || (base.includes(".") && has("A-Za-z0-9_./-", escapeRe(base)));
}

/** Whether a unit of a search answer passes the place test. A test passes when the query
 *  asks for tests, whatever it is, or when `text` names its file; a document when the
 *  query asks for documentation or `text` names it; any other file a fix is not made in
 *  only when `text` names it. In source held to definitions a place is a definition: not
 *  a file's preamble and, unless the query asks for tests, not its module-level code. In
 *  C#, PHP, Kotlin, Swift and Scala source a place is any unit but the file's preamble
 *  (`LANE_SOURCE_RE`). */
function isPlace(unit: PointerUnit, asks: { tests: boolean; docs: boolean }, text: string): boolean {
  const path = String(unit.path || "");
  if (!path) return false;
  const named = namesFile(text, path);
  const matches = (patterns: RegExp[]) => patterns.some((pattern) => pattern.test(path));
  if (TEST_PATH_RE.test(path)) {
    if (asks.tests) return true;
    if (!named) return false;
  } else if (!named && ((matches(DOCUMENT_RES) && !asks.docs) || matches(NOT_SOURCE_RES))) return false;
  if (DEFINITION_KINDS.has(unit.kind ?? "")) return true;
  if (LANE_SOURCE_RE.test(path)) return unit.kind !== "file_header";
  if (!DEFINITION_SOURCE_RE.test(path)) return true;
  return asks.tests && unit.kind === "other";
}

const firstLine = (unit: PointerUnit) => Number(unit.start_line || 0);
const lastLine = (unit: PointerUnit) => Math.max(Number(unit.end_line || 0), firstLine(unit));
const lineCount = (unit: PointerUnit) => lastLine(unit) - firstLine(unit) + 1;
/** Whether the range of `inner` lies inside the range of `outer`, in one file. */
const within = (inner: PointerUnit, outer: PointerUnit) =>
  inner.path === outer.path && firstLine(outer) <= firstLine(inner) && lastLine(inner) <= lastLine(outer);

function pointerOf(unit: PointerUnit): string {
  const start = firstLine(unit);
  const end = Number(unit.end_line || 0);
  return end > start ? `${unit.path}:${start}-${end}` : `${unit.path}:${start}`;
}

/**
 * The pointers a search answer sends: the units that pass the place test, at most `cap`,
 * and no range inside another. `query` is the text the search was asked with (it says
 * whether tests or documentation were asked for) and `text` the whole prompt (it says
 * what is named).
 *
 * The first-ranked result's file leads: the highest-ranked of the pointers in that file
 * is listed first, also when the unit sent for it ranks below another file's. The others
 * keep rank order, as all do when that file has no pointer.
 *
 * A range and the ranges inside it (a class and its own methods) send one pointer: each
 * innermost definition inside the range that `text` names; else the range when `text`
 * names it; else what ranks first of the range and the ranges inside it. What that
 * chose, when it is over `LONG_RANGE_LINES` and the answer holds a range inside it,
 * gives way to the first-ranked of those, and that one in turn.
 */
function places(results: PointerUnit[], query: string, text: string, cap: number): PointerUnit[] {
  const lexemes = intentLexemes(query);
  const asks = {
    tests: lexemes.some((word) => TEST_WORDS.has(word)),
    docs: lexemes.some((word) => DOC_WORDS.has(word)),
  };
  const seen = new Set<string>();
  const ranked = results.filter((unit) => {
    const pointer = pointerOf(unit);
    if (seen.has(pointer) || !isPlace(unit, asks, text)) return false;
    seen.add(pointer);
    return true;
  });
  const named = (unit: PointerUnit) => namesDefinition(text, unit);
  const inside = (unit: PointerUnit) => ranked.filter((other) => other !== unit && within(other, unit));
  const byName = (unit: PointerUnit): PointerUnit[] => {
    const inner = inside(unit);
    const innermost = inner.filter(
      (one) => named(one) && !inner.some((other) => other !== one && named(other) && within(other, one)),
    );
    if (innermost.length) return innermost;
    return [named(unit) ? unit : (ranked.find((other) => other === unit || inner.includes(other)) ?? unit)];
  };
  const byLength = (unit: PointerUnit): PointerUnit => {
    const inner = inside(unit);
    return inner.length && lineCount(unit) > LONG_RANGE_LINES ? byLength(inner[0]) : unit;
  };
  const outermost = ranked.filter((unit) => !ranked.some((other) => other !== unit && within(unit, other)));
  const sent = new Set(outermost.flatMap(byName).map(byLength));
  // No range inside another: two ranges that overlap without one holding the other can
  // each choose a unit inside both.
  const apart = (unit: PointerUnit) => ![...sent].some((other) => other !== unit && within(unit, other));
  const chosen = ranked.filter((unit) => sent.has(unit) && apart(unit));
  const lead = chosen.find((unit) => unit.path === results[0].path);
  return (lead ? [lead, ...chosen.filter((unit) => unit !== lead)] : chosen).slice(0, cap);
}

// ---- the block ---------------------------------------------------------------

/** `- <path>:<first line>-<last line> <name> — <signature>`; a long range as its first
 *  line and its length. */
function line(unit: PointerUnit, prefix: string): string {
  const length = lineCount(unit);
  const long = length > LONG_RANGE_LINES;
  const where = long ? `${unit.path}:${firstLine(unit)}` : pointerOf(unit);
  const name = unit.symbol ? ` ${unit.symbol}` : "";
  const size = long ? ` (${length} lines)` : "";
  const signature = unit.signature ? ` — ${head(String(unit.signature), SIGNATURE_MAX_CHARS)}` : "";
  return `- ${prefix}${where}${name}${size}${signature}`;
}

/**
 * The block to put above `prompt` for the answer `reply` to `request`
 * (`searchRequest(prompt)`), or "" to send the prompt as it is. The gate is the index's
 * verdict on its own answer, not the caller's optimism: nothing for an abstaining
 * answer, an answer it does not label low risk, or one with no place to edit. Low risk
 * says the index probably holds code about the prompt; it does not say the pointers are
 * the right ones, and the lead line calls them candidates.
 *
 * `checkoutPrefix` is written before each path: the checkout's directory under the
 * agent's working directory (`repo/`). Empty for an agent at the repository root, which
 * is what the plugins' hook writes.
 */
export function blockFor(
  prompt: string,
  request: Pick<PointerRequest, "query" | "top_k">,
  reply: PointerReply | null | undefined,
  opts: { checkoutPrefix?: string } = {},
): string {
  if (!reply || reply.abstain || reply.retrieval_risk !== "low") return "";
  if (!Array.isArray(reply.results) || !reply.results.length) return "";
  const sent = places(reply.results, request.query, prompt, request.top_k);
  if (!sent.length) return "";
  return [POINTER_LEAD, ...sent.map((unit) => line(unit, opts.checkoutPrefix ?? ""))].join("\n");
}
