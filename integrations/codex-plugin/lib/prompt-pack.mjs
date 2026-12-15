// Pure helpers for the loom-prompt-pack UserPromptSubmit hook (unit-tested).
//
// One bounded lookup per qualifying prompt: typed names use the corresponding
// code operation; concepts use search. Render pointers, respect abstention and
// confidence, hold each unit of a search answer to the place test on its own,
// send one pointer for a range and the ranges inside it, and deduplicate only
// within this response so later edits stay visible.

import { redactHead, redactSecrets } from "./loom-client.mjs";

export const MIN_PROMPT_CHARS = 12;

// The bound, in ms, of a prompt that asks the code index for no pick, where
// LOOM_PROMPT_PACK_TIMEOUT_MS names no other (hooks/loom-prompt-pack.mjs). A
// bug report's repository rows are waited for no longer than that
// (hooks/loom-prompt-rows.mjs).
export const PROMPT_TIMEOUT_MS = 2500;

// What a host opens a turn with that it writes itself, when a command it ran in the
// background ends: nobody asked anything, and its words name scripts, not the task.
const HOST_NOTICE = "<task-notification>";

/** Skip short prompts ("yes", "continue", "/compact"), slash commands and a host's own notice. */
export function shouldAsk(prompt, minChars = MIN_PROMPT_CHARS) {
  const p = String(prompt || "").trim();
  if (p.length < minChars) return false;
  if (p.startsWith("/") || p.startsWith(HOST_NOTICE)) return false;
  const query = searchQuery(p);
  if (
    SELF_CONTAINED_RE.test(query) ||
    LITERAL_QUERY_RE.test(query) ||
    LOCAL_QUERY_RE.test(query) ||
    CHAT_RE.test(query)
  )
    return false;
  // A question about a change in history is answered from git history: code pointers
  // only send the agent to read files that do not answer it.
  if (HISTORY_RE.test(searchQuery(p))) return false;
  return true;
}

const SELF_CONTAINED_RE =
  /^use only (?:the )?(?:(?:provided|supplied) )?(?:source|context|excerpt|evidence)\b|^return only this text\b/i;
const LITERAL_QUERY_RE =
  /^(?:find|locate|search for|grep for) (?:the )?(?:exact|literal) (?:error )?(?:text|string)\b/i;
const LOCAL_QUERY_RE =
  /^i (?:just )?(?:created|edited) (?:an? |the )?(?:untracked|uncommitted|unindexed)\b|^(?:review|inspect|read|use) (?:my|this|the) (?:uncommitted|untracked|unindexed|working[- ]tree)\b/i;
const CHAT_RE = /^(?:thanks(?:,? that(?:'s| is) all)?|thank you|hello|hi|good morning)[.!\s]*$/i;

/** A local code task can still need saved context; supplied-only tasks cannot. */
export function shouldRecall(prompt, asksMemory) {
  if (!asksMemory) return shouldAsk(prompt);
  const p = String(prompt || "").trim();
  const query = searchQuery(p);
  if (p.length < MIN_PROMPT_CHARS || p.startsWith("/") || p.startsWith(HOST_NOTICE)) return false;
  return !SELF_CONTAINED_RE.test(query) && !CHAT_RE.test(query);
}

// A prompt that asks about past sessions ("why did we drop Redis", "last time the deploy
// failed", "have we tried pnpm"): its recall also asks for past-session turns. "why did I"
// is no cue: "why did I get this error" asks about the present. Nor is "the last time",
// a noun ("store the last time the user logged in"). The server drops these words from a
// cue's query (HISTORY_CUE_WORDS, server/knowledge/domain/session_refs.py), and its unit
// test reads them from this pattern.
export const HISTORY_CUE_RE =
  /\bwhy did we\b|\bwhat did (?:we|i) (?:decide|agree|settle|conclude)(?: on)? about\b|(?<!\bthe )\blast time\b|\bin (?:a|an|the|our) (?:previous|earlier|past|prior|last) (?:session|conversation|chat)\b|\bhave (?:we|i) (?:ever )?(?:seen|tried|discussed)\b/i;
// The same pattern for every cue in a text, to remove them all.
const EVERY_HISTORY_CUE_RE = new RegExp(HISTORY_CUE_RE.source, "gi");

const MEMORY_QUERY_RES = [
  /\b(?:did|have) (?:we|i) (?:decide|choose|say|save)\b|\bcite (?:the )?saved (?:decision|memory|preference)\b|^(?:remember|recall (?:our|my)|save (?:this|that) (?:fact|decision))\b/i,
  /^(?:recall|retrieve|find|show(?: me)?) (?:(?:the|my|our) )?(?:saved|recorded) (?:decisions?|memor(?:y|ies)|preferences?|conventions?|lessons?)\b/i,
  /^what (?:is|are) (?:my|our) (?:(?:saved|recorded) )?(?:decisions?|memor(?:y|ies)|preferences?|conventions?|lessons?)\b/i,
];

export function memoryRequested(prompt) {
  const query = searchQuery(prompt);
  return MEMORY_QUERY_RES.some((pattern) => pattern.test(query));
}

/** Whether the prompt's request asks about past sessions (HISTORY_CUE_RE). */
export function historyCue(prompt) {
  return HISTORY_CUE_RE.test(searchQuery(prompt));
}

/** The search text of a prompt that asks about past sessions: its request without the
 *  cue phrases, which say when, not what. "" when no word is left. */
export function historyQuery(prompt) {
  const rest = searchQuery(prompt).replace(EVERY_HISTORY_CUE_RE, " ").replace(/\s+/g, " ").trim();
  return /[\p{L}\p{N}]/u.test(rest) ? rest : "";
}

const NAME = "`?([A-Za-z_]\\w*(?:(?:::|\\.)[A-Za-z_]\\w*)*)`?";
const END_NAME = "(?=\\s|[?,;]|:(?!:)|\\.(?:\\s|$)|$)";
const DEFINITION_RES = [
  new RegExp(`^where is ${NAME} (?:defined|implemented)\\b`, "i"),
  new RegExp(`^(?:show|explain)(?: me)? (?:the )?(?:definition|implementation) of ${NAME}${END_NAME}`, "i"),
];
const CALLERS_RES = [
  new RegExp(`^(?:who|what) (?:directly )?calls ${NAME}${END_NAME}`, "i"),
  new RegExp(`^(?:(?:which|what) callers|(?:show|list)(?: me)? (?:the )?callers) of ${NAME}${END_NAME}`, "i"),
];
const IMPACT_RES = [
  new RegExp(`^what would changing ${NAME} affect\\b`, "i"),
  new RegExp(
    `^(?:what|which) (?:code|tests|files) (?:could|would|will|might) be affected if I change(?: how)? ${NAME}${END_NAME}`,
    "i",
  ),
];

/** Select only explicit named lookups; unclear code questions retain semantic search. */
export function codeLookup(prompt, token) {
  if (!shouldAsk(prompt)) return null;
  const query = searchQuery(prompt).slice(0, 2000);
  if (/^what would (?:this change|these changes|it) (?:affect|impact)\b/i.test(query)) return null;
  for (const [op, patterns] of [
    ["code.symbol", DEFINITION_RES],
    ["code.callers", CALLERS_RES],
    ["code.impact", IMPACT_RES],
  ]) {
    for (const pattern of patterns) {
      const match = pattern.exec(query);
      if (!match) continue;
      const name = match[1];
      if (name.length > 256 || redactSecrets(name, token) !== name) return null;
      if (/^(?:a|an|the|this|that|these|those|it|my|our|your)$/i.test(name)) continue;
      if (op === "code.symbol") {
        const includeBody =
          pattern === DEFINITION_RES[1] || /\b(?:what does|how does|explain)\b/i.test(query.slice(match[0].length));
        return { op, name, includeBody };
      }
      return { op, name };
    }
  }
  if (memoryRequested(query)) return null;
  return { op: "code.search", prompt };
}

/** Typed requests carry only a validated identifier, identity and fixed bounds. */
export function lookupBody(repo, lookup, { topK = 3, token } = {}) {
  if (lookup.op === "code.search") return searchBody(repo, lookup.prompt, { topK, token });
  const name = String(lookup.name || "");
  if (
    !/^[A-Za-z_]\w*(?:(?:::|\.)[A-Za-z_]\w*)*$/.test(name) ||
    name.length > 256 ||
    redactSecrets(name, token) !== name
  )
    return null;
  const body = {
    org: repo.org,
    namespace: repo.namespace,
    name,
    include_lessons: false,
    consumer: "claude-code-prompt-pack",
  };
  if (lookup.op === "code.symbol")
    return {
      ...body,
      token_budget: 600,
      include_body: lookup.includeBody === true,
      include_history: false,
      include_examples: false,
      uses: false,
      uses_brief: false,
      lead: false,
    };
  if (lookup.op === "code.callers") return { ...body, depth: 1, max_nodes: topK, include_ambiguous: false };
  if (lookup.op === "code.impact") return { ...body, depth: 1, per_hop_limit: topK };
  return null;
}

// "Which change / PR made X …", "when did X start …", "since which release …".
const HISTORY_RE =
  /\b(which|what)\s+(change|commit|pr|pull request|release|version)\b|\bwhen did\b|\bsince (which|what)\b|\b(introduced|regressed) (by|in)\b/i;

// The open tag of a block the request is wrapped in by a template or another tool.
const WRAPPED_OPEN_RE = /<(question|task|issue|request|query|problem)>/gi;
// A sentence that tells the agent how to work or answer, not what to look for.
const INSTRUCTION_RE =
  /\b(do not|don't|never)\s+(edit|modify|change|write|run|build)\b|\b(end|finish|format)\s+your\s+(reply|answer|response)\b|\breply\s+with\b|\bJSON\s+list\b|\bfor example\s+\[/i;

// A prompt that opens as a card of `label: value` lines, up to the value of its request
// field: an optional lead-in line that has no label and ends in a file path and a colon,
// one to twelve fields whose value is one word, as many as can be, a request label, and
// a YAML block marker when one follows the label. The file path is the line's last word; one
// that opens with `//` or has a colon before its first slash (`https:`, `user@host:`, not `C:`) is none.
const CARD_REQUEST_RE =
  /^(?:(?![ \t]*[A-Za-z_][\w-]*[ \t]*:[ \t])(?:[^\n]*[ \t])?(?!\/\/|[^ \t\n\/]{2,}:)[^ \t\n]*\/[\w.-]*\.[A-Za-z]\w*:[ \t\r]*\n)?(?:[ \t]*[A-Za-z_][\w-]*[ \t]*:[ \t]+\S+[ \t\r]*\n){1,12}[ \t]*(?:question|task|issue|request|query|problem)(?:[ _](?:statement|description|text|body))?[ \t]*:\s*(?:[|>][-+1-9]{0,2}[ \t\r]*\n\s*)?(?=\S)/i;

/** The text to search the index with: the request inside a wrapper block, or
 *  the value of the request field of a card of labelled lines, when there is
 *  one, without the sentences that only instruct the agent (how to work, how
 *  to format the answer) — their words match CI scripts and tests, not the
 *  code the request is about. A card's lead-in and other fields are not
 *  searched either: a file name there stops the index ranking definitions
 *  ahead of a file's other chunks, a word like `manual` reads as asking for
 *  documentation, and an id or a commit hash takes a search term. The
 *  headings of a filled-in form are not searched (`withoutFormLines`), unless
 *  what they leave is no request: under MIN_PROMPT_CHARS, or one word. */
export function searchQuery(prompt) {
  const body = requestBody(prompt);
  const asked = oneLine(withoutInstructions(withoutFormLines(body)));
  const q = asked.length >= MIN_PROMPT_CHARS && asked.includes(" ") ? asked : oneLine(withoutInstructions(body));
  return q.length >= MIN_PROMPT_CHARS ? q : String(prompt || "").trim();
}

const oneLine = (text) => text.replace(/\s+/g, " ").trim();

/** The request of `searchQuery` as it is written: the same sentences, each
 *  with the whitespace that follows it, so the text keeps its lines, and a
 *  form's headings with them. */
function requestText(prompt) {
  return withoutInstructions(requestBody(prompt));
}

/** The request inside a prompt: a wrapper block's text or a card's request
 *  field, when it is long enough to be one, else the prompt. */
function requestBody(prompt) {
  const p = String(prompt || "");
  const long = (text) => (text !== null && text.length >= MIN_PROMPT_CHARS ? text : null);
  return long(wrappedBlock(p)) ?? long(cardRequest(p)) ?? p;
}

/** `body` without the sentences that only instruct the agent, trimmed. */
function withoutInstructions(body) {
  const parts = body.split(/((?<=[.!?])\s+|\n{2,})/);
  let kept = "";
  for (let at = 0; at < parts.length; at += 2)
    if (!INSTRUCTION_RE.test(parts[at])) kept += parts[at] + (parts[at + 1] ?? "");
  return kept.trim();
}

// A Markdown heading line (`#` to `######`, then text), a form field left empty, and
// the line that opens or closes a fenced block.
const HEADING_LINE_RE = /^[ \t]{0,3}#{1,6}[ \t]+\S/;
const EMPTY_FIELD_RE = /^[ \t]*_No response_[ \t\r]*$/;
const FENCE_RE = /^[ \t]{0,3}(```|~~~)/;
// A text with this many heading lines is a filled-in form: a tracker's issue form
// puts one above every field.
const FORM_MIN_HEADINGS = 3;

/** `text` without the heading lines of a filled-in form and the fields left
 *  empty. A repository keeps the same headings in its issue template and in
 *  the code that writes a report for one, and the search ranks those first.
 *  A `#` line inside a fenced block is a comment of the code pasted there
 *  and stays, as does all of a text with fewer headings. */
function withoutFormLines(text) {
  const kept = [];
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

// The most of a request sent beside the query: the server reads no more of one.
export const REPORT_MAX_CHARS = 20000;

/** The `report` field of the per-prompt code.search, or none: the request with
 *  its lines, redacted, when it has more lines or characters than the query
 *  (one line that stops at 2,000 characters). The index reads the definitions a
 *  text names from it: a pasted traceback is read by its lines and prints its
 *  innermost frame last, so the query alone gives the index no frame, or the
 *  outermost ones. The search itself reads the query. After a pick that said
 *  `high`, the call that writes the cause sentence reads it as sent, and sends
 *  up to 6,000 characters of it to the pick model. */
function requestReport(prompt, token) {
  const text = requestText(prompt);
  const query = oneLine(text);
  if (query.length < MIN_PROMPT_CHARS || (query.length <= 2000 && !text.includes("\n"))) return {};
  return { report: redactHead(text, REPORT_MAX_CHARS, token).slice(0, REPORT_MAX_CHARS) };
}

/** The trimmed text of the first wrapper block that has a close tag, or null.
 *  Each tag name's close is searched for once, so an unclosed tag costs one pass. */
function wrappedBlock(p) {
  const unclosed = new Set();
  for (const open of p.matchAll(WRAPPED_OPEN_RE)) {
    const name = open[1].toLowerCase();
    if (unclosed.has(name)) continue;
    const start = open.index + open[0].length;
    const closeRe = new RegExp(`</${name}>`, "gi");
    closeRe.lastIndex = start;
    const close = closeRe.exec(p);
    if (close) return p.slice(start, close.index).trim();
    unclosed.add(name);
  }
  return null;
}

// A value that is one quoted scalar: the quote that opens it closes it at the end, and
// inside it a double quote is escaped and a single quote is doubled.
const QUOTED_VALUE_RE = /^(?:"(?:[^"\\]|\\.)*"|'(?:[^']|'')*')$/s;

/** The trimmed value of the request field of a prompt that opens as a card of
 *  labelled lines, to the end of the prompt and without the quotes around it,
 *  or null. */
function cardRequest(p) {
  const head = p.trimStart();
  const open = CARD_REQUEST_RE.exec(head);
  if (!open) return null;
  const value = head.slice(open[0].length).trim();
  return QUOTED_VALUE_RE.test(value) ? value.slice(1, -1).trim() : value;
}

/** The query of the per-prompt code.search: the request in one line, redacted,
 *  2,000 characters at most. */
const promptQuery = (prompt, token) => redactHead(searchQuery(prompt), 2000, token).slice(0, 2000);

/** Body for the per-prompt code.search. The query is redacted: code.search
 *  keeps it in loom.code_search_trace. The request names no model-backed leg,
 *  and no reranker but the listwise pick for a query that reads as a bug
 *  report (`issueShaped`). So a prompt starts no model call but the query's
 *  embedding, that pick and, after a pick that said `high`, the pick model's
 *  second call for the cause sentence, whatever the deployment's defaults name
 *  (LOOM_CODE_SEARCH_RERANK_DEFAULT, a HyDE or concept-expansion model), and
 *  the pick and its sentence only where the deployment names a pick model
 *  (LOOM_CODE_SEARCH_PICK_MODEL): elsewhere the server ranks as for "none". */
export function searchBody(repo, prompt, { topK = 3, token } = {}) {
  const query = promptQuery(prompt, token);
  return {
    org: repo.org,
    namespace: repo.namespace,
    query,
    ...requestReport(prompt, token),
    top_k: topK,
    token_budget: 600,
    bodies: "none",
    annotate: false,
    // the pointers are all this hook renders; the pre-edit hook serves the files' memories
    include_lessons: false,
    rerank: issueShaped(query) ? PICK : "none",
    llm_legs: "none",
    consumer: "claude-code-prompt-pack",
  };
}

// The listwise pick: the server's pick model chooses the pointers among its ranked
// results and says how sure it is (`pick_confidence`). After a pick it is confident of
// it states the cause in one sentence (`pick_cause`).
export const PICK = "builtin:pick";
// The most pointers a picked answer sends, whatever `topK` asks for: the model orders its
// picks most likely first, and a session reads every pointer again on each later request.
export const PICK_CAP = 3;
// The longest cause sentence printed, in characters (code points, as the server counts
// them): the server's own cap on what it serves. A longer one is not that sentence, and
// none is cut to fit.
export const CAUSE_MAX_CHARS = 600;
// The server's reading of a bug report, the only query it runs the pick for: twelve
// words or more, or a word that starts like one of these
// (tests/fixtures/search-intent.json holds both sides to one rule).
export const ISSUE_MIN_WORDS = 12;
export const ISSUE_WORD_PREFIXES = [
  "error",
  "exception",
  "stack",
  "trace",
  "backtrace",
  "segfault",
  "sigsegv",
  "crash",
  "abort",
  "assert",
  "fail",
  "bug",
  "wrong",
  "incorrect",
  "unexpected",
  "regression",
  "hang",
  "leak",
  "timeout",
  "corrupt",
  "logical_error",
  "cannot",
  "panic",
  "broken",
];

/** Whether the server reads `query` as a bug report. */
export function issueShaped(query) {
  const q = String(query || "").trim();
  if (!q.includes(" ")) return false;
  if (q.split(/\s+/).length >= ISSUE_MIN_WORDS) return true;
  return (q.toLowerCase().match(/[a-z_]+/g) || []).some((word) =>
    ISSUE_WORD_PREFIXES.some((prefix) => word.startsWith(prefix)),
  );
}

/** Whether a prompt's lookup (`codeLookup`) asks for the listwise pick: a search
 *  whose query reads as a bug report. It reads the prompt alone, so the hook
 *  knows the prompt's bound before it looks the repository up. */
export const pickAsked = (lookup, token) =>
  lookup?.op === "code.search" && issueShaped(promptQuery(lookup.prompt, token));

// The server's bounds on `deadline_ms` (tests/fixtures/search-intent.json holds both
// sides to them). It reads 1 to 199 as the smaller, 0 as no deadline, and refuses a
// negative one and one over the larger.
export const DEADLINE_MIN_MS = 200;
export const DEADLINE_MAX_MS = 60000;
// What the deadline leaves of the prompt's bound for the page and the network.
export const DEADLINE_MARGIN_MS = 300;

/** The `deadline_ms` of a search the pick is asked for, with `left` ms of the
 *  prompt's bound left when it is sent: `left` less the margin, inside the
 *  server's bounds. The floor is what bounds a search sent with the margin or
 *  less left, where the difference is zero or negative. */
export const pickDeadline = (left) =>
  Math.min(DEADLINE_MAX_MS, Math.max(DEADLINE_MIN_MS, Math.round(left) - DEADLINE_MARGIN_MS));

/** Gate on the index's own verdict, not on the caller's optimism: the answer
 *  it labels low-risk (`retrieval_risk`, banded by the deployment's own
 *  settings), or `minConfidence` when the caller names one. Low risk says the
 *  index probably holds code about the prompt: a prompt about another
 *  repository usually reads medium or high, and about one in five still read
 *  low. It does not say the pointers are the right ones: a file to change was
 *  among the first three for about two prompts in three. A search with no
 *  semantic leg (no embedding model, a failed leg) reads medium. The model
 *  re-reads the pointers on every later request, so a medium or high risk
 *  sends none.
 *
 *  A `picked` answer (the pick model said `high` or `medium` of it) is not
 *  held to the label. The label bands the scores of the search, which ran
 *  before any model read the candidates; the pick model read them against
 *  the prompt, so its word is the later reading and the one that has seen
 *  more. An abstention and a `minConfidence` the caller names hold for a
 *  picked answer as for any other. What an answer that passes on the word
 *  alone sends is cut to what the word is about (`pointerBlock`). */
export function accept(res, minConfidence = null, picked = false) {
  if (!res || res.abstain) return false;
  if (!Array.isArray(res.results) || !res.results.length) return false;
  if (minConfidence === null) return picked || res.retrieval_risk === "low";
  return Number(res.retrieval_confidence || 0) >= minConfidence;
}

// Source the hook holds to definitions: the general-purpose languages whose
// functions and classes the index chunks one by one. There a `function`, a
// `class_skeleton` and the `symbol` an exact-name search returns name a place
// to edit; the `file_header` (leading comments and imports) and `other`
// (module-level code) do not. For a query that asks for tests `other` counts
// too: the index chunks a pytest fixture and a CI definition written as
// assignments as `other`, on paths (`conftest.py`, `ci/`) that are not test
// paths, and its ranking applies no kind prior to such a query for that
// reason. So does the `other` a picked answer puts first (`isPlace`). A unit
// of any other file but the C#, PHP, Kotlin, Swift and Scala source below is
// that file's content and counts whatever its kind: a line window of a file
// the index reads as text, a notebook's cells, a component's template, a
// schema, a shell script, configuration.
const DEFINITION_KINDS = new Set(["function", "class_skeleton", "symbol"]);
const DEFINITION_SOURCE_RE =
  /\.(?:py|pyi|pyw|c|cc|cpp|cxx|h|hpp|hxx|ipp|inl|ts|tsx|mts|cts|js|jsx|mjs|cjs|go|rs|java)$/i;
// C#, PHP, Kotlin, Swift and Scala source: the `file_header` (leading
// comments, imports and usings, a package or namespace line) is no place, and
// every other unit is. These languages' lanes write a `function` per bodied
// member and no `class_skeleton`, so the lines between members (a class's
// head, its fields, constants and properties) are `other`, as top-level code
// is. A file indexed as text (by a server without the lane, or before it and
// not re-read since) is line windows, all `other`, with no header.
const LANE_SOURCE_RE = /\.(?:cs|php|kt|kts|swift|scala|sc)$/i;
// The hook's own reading of a test path: a test, tests, __tests__, spec, specs
// or test data (`test-data`, `testdata`, `test_data`) directory, or a
// test-named file in any language. The index's ranking demotes test
// directories and C++ test files only, and examples, fuzzers and benchmarks
// with them.
const TEST_PATH_RE =
  /(?:^|\/)(?:tests?|__tests__|specs?|test[-_]?data)\/|(?:^|\/)(?:g?test_[^/]+|[^/]+[_-]test|[^/]+\.(?:test|spec)|[^/]*Tests?)\.\w+$/;
// A document: the index's document suffixes, a change log, release notes or a
// README by its name, and a text file of a documentation directory that is
// not a build file. `changelog`, `release notes` and `readme` name one in any
// letter case, as the index's ranking reads the first two. `CHANGES`,
// `HISTORY` and `NEWS` name one as written here: in lower case each is also
// the name of a script (`bin/history`), which the ranking reads as a change
// log all the same.
const DOCUMENT_RES = [
  /\.(?:md|mdx|markdown|rst|adoc)$/i,
  /(?:^|\/)(?:CHANGES|HISTORY|NEWS)(?:\.txt)?$/,
  /(?:^|\/)(?:changelog|release[-_]?notes|readme)(?:\.txt)?$/i,
  /(?:^|\/)(?:docs?|documentation)\/(?:.*\/)?(?!(?:requirements|constraints)[^/]*$|CMakeLists\.txt$)[^/]+\.txt$/i,
];
// Other files a fix is not made in: a Python migration file named by its
// number, a C or C++ file of a library directory under an `external`
// directory at any depth, and at the top of a repository its `extern` and
// `release` directories, its packaging scripts and `pyproject.toml`. A
// framework's migration code (`migrations/state.py`), a migration written by
// hand in SQL or another language and any other file under an `external`
// directory (`src/external/billing/client.py`) are source.
const NOT_SOURCE_RES = [
  /(?:^|\/)(?:migrations\/\d[^/]*\.py|external\/[^/]+\/.*\.(?:c|cc|cpp|cxx|h|hpp|hxx|ipp|inl))$/,
  /^(?:(?:extern|release)\/|(?:(?:setup|fabfile|noxfile)\.py|pyproject\.toml)$)/,
];

// The index ranks tests first for a query that holds one of these words. The
// hook reads the query the same way, so it keeps the tests the index ranked on
// purpose (tests/fixtures/search-intent.json holds both sides to one rule).
export const TEST_WORDS = new Set([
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
// The index lifts its penalty on documents for a query that holds one of
// these words, so the documents it ranks first are there on purpose and the
// hook keeps them (the same fixture holds both sides to one rule).
export const DOC_WORDS = new Set([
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
// A query of more lexemes than this is an issue body, and only its opening
// can ask for tests or documentation: the server's
// `code_search_query_max_tokens` default and its intent head.
export const LONG_QUERY_LEXEMES = 48;
export const INTENT_HEAD_LEXEMES = 16;
const CAMEL_RE = /[A-Z]+(?![a-z])|[A-Z][a-z0-9]*|[a-z0-9]+/g;

/** The index's lexemes of a query: each identifier, then its snake_case,
 *  camelCase and letter-digit parts when it has several, lowercased, two
 *  characters or more, in first-seen order. */
function lexemes(query) {
  const seen = new Set();
  const add = (token) => token.length >= 2 && seen.add(token.toLowerCase());
  for (const ident of String(query || "").match(/[A-Za-z0-9_]+/g) || []) {
    add(ident);
    const parts = ident
      .split("_")
      .flatMap((piece) => piece.match(CAMEL_RE) || [])
      .flatMap((token) => token.match(/[A-Za-z]+|[0-9]+/g) || []);
    if (parts.length > 1) parts.forEach(add);
  }
  return [...seen];
}

/** The lexemes of `query` that can say what it asks for. */
function intentLexemes(query) {
  const all = lexemes(query);
  return all.length > LONG_QUERY_LEXEMES ? all.slice(0, INTENT_HEAD_LEXEMES) : all;
}

/** Whether the index reads `query` as asking for tests. */
export function asksForTests(query) {
  return intentLexemes(query).some((word) => TEST_WORDS.has(word));
}

/** Whether the index reads `query` as asking for documentation. */
export function asksForDocs(query) {
  return intentLexemes(query).some((word) => DOC_WORDS.has(word));
}

const escapeRe = (text) => text.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");

/** Whether `text` names a unit's definition: the last segment of its name,
 *  four characters or more, is a whole word of the text. A shorter name is a
 *  word of too many prompts. */
function namesDefinition(text, unit) {
  const name = String(unit.symbol || "")
    .split(/::|\./)
    .pop();
  return name.length >= 4 && new RegExp(`(?<![A-Za-z0-9_])${escapeRe(name)}(?![A-Za-z0-9_])`).test(text);
}

/** Whether `text` names the file at `path`, as the path spells it: by the
 *  path or a tail of two or more of its segments, by its base name after
 *  `./`, or by a bare base name that has an extension. A tail names the file
 *  under any directory (`other/howto/retry.rst` names `docs/howto/retry.rst`):
 *  a checkout prefix cannot be told from another directory. Before a bare
 *  base name no directory stands: a path of another directory that ends in
 *  the same name names another file. A base name with no extension
 *  (`CHANGES`) is a word of too many prompts. */
function namesFile(text, path) {
  const has = (before, name) => new RegExp(`(?<![${before}])${name}(?![A-Za-z0-9_/-]|\\.[A-Za-z0-9_])`).test(text);
  const segments = path.split("/");
  for (let first = 0; first < segments.length - 1; first++)
    if (has("A-Za-z0-9_.-", escapeRe(segments.slice(first).join("/")))) return true;
  const base = segments.at(-1);
  return has("A-Za-z0-9_./-", `\\./${escapeRe(base)}`) || (base.includes(".") && has("A-Za-z0-9_./-", escapeRe(base)));
}

/** Whether a unit of a search answer passes the place test. A test passes
 *  when the query asks for tests (`asks.tests`), whatever it is, or when
 *  `text` names its file; a document (`DOCUMENT_RES`) when the query asks for
 *  documentation (`asks.docs`) or `text` names it; any other file a fix is
 *  not made in (`NOT_SOURCE_RES`) only when `text` names it. In source the
 *  hook holds to definitions a place is a definition, whatever names the
 *  file: not a file's preamble and, unless the query asks for tests, not its
 *  module-level code. In C#, PHP, Kotlin, Swift and Scala source a place is
 *  any unit but the file's preamble (`LANE_SOURCE_RE`).
 *
 *  `firstPick` says the unit is the first result of a picked answer. There
 *  `other` is a place as a definition is: module-level code, the lines of a
 *  class outside its methods, a window of a file the index could not parse.
 *  The rule on definitions is for an answer no model has read. The pick
 *  model's candidates hold such units, and it read the request against them
 *  before it put this one first; a fix can be made outside any definition,
 *  in a setting or a class attribute. The rules on the path hold for that
 *  unit, and a file's preamble is no place there either. */
function isPlace(unit, asks, text, firstPick) {
  const path = String(unit.path || "");
  if (!path) return false;
  const named = namesFile(text, path);
  const matches = (patterns) => patterns.some((pattern) => pattern.test(path));
  if (TEST_PATH_RE.test(path)) {
    if (asks.tests) return true;
    if (!named) return false;
  } else if (!named && ((matches(DOCUMENT_RES) && !asks.docs) || matches(NOT_SOURCE_RES))) return false;
  if (DEFINITION_KINDS.has(unit.kind)) return true;
  if (LANE_SOURCE_RE.test(path)) return unit.kind !== "file_header";
  if (!DEFINITION_SOURCE_RE.test(path)) return true;
  return (asks.tests || firstPick) && unit.kind === "other";
}

const firstLine = (unit) => Number(unit.start_line || 0);
const lastLine = (unit) => Math.max(Number(unit.end_line || 0), firstLine(unit));
const lineCount = (unit) => lastLine(unit) - firstLine(unit) + 1;
/** Whether the range of `inner` lies inside the range of `outer`, in one file. */
const within = (inner, outer) =>
  inner.path === outer.path && firstLine(outer) <= firstLine(inner) && lastLine(inner) <= lastLine(outer);

// A range of more lines than this is pointed at by its first line, the
// definition's signature, and its length: a pointed range is read whole, and
// the answer does not say which part of a long definition matched. Where the
// answer also holds a definition inside the range, that is the part.
export const LONG_RANGE_LINES = 200;

/**
 * The pointers a search answer sends: the units that pass the place test
 * (`isPlace`), at most `cap`, and no range inside another. The model re-reads
 * the pointers on every later request, so a unit that fails the test is not
 * carried by one that passes. The test reads a unit's path and kind: it does
 * not say the fix is made there, and no rule here drops an answer that holds
 * only other places.
 *
 * The first-ranked result's file leads: the highest-ranked of the pointers
 * in that file is listed first, also when the unit sent for it ranks below
 * another file's (a class sent as a method, a first result that is no place).
 * The others keep rank order, as all do when that file has no pointer.
 *
 * A range and the ranges inside it (a class and its own methods) send one
 * pointer, chosen in two steps:
 * 1. The names (`byName`): each innermost definition inside the range that
 *    `text` names; else the range when `text` names it; else what ranks
 *    first of the range and the ranges inside it.
 * 2. The length (`byLength`): what step 1 chose, when it is over
 *    `LONG_RANGE_LINES` and the answer holds a range inside it, gives way to
 *    the first-ranked of those, and that one in turn. So a long class the
 *    prompt names is sent as the method the search matched inside it, named
 *    or not.
 *
 * `query` is the text the search was asked with (it says whether tests or
 * documentation were asked for) and `text` the prompt (it says what is named:
 * a mention anywhere in it counts, also in a sentence that tells the agent
 * what not to edit and in a pasted traceback). A `picked` answer (the pick
 * model said `high` or `medium` of it) is its first `cap` results, and its
 * first result decides: when that is no place nothing is sent, and no result
 * below the first `cap` is. Those results open with the model's picks, and
 * where it picked fewer than `cap` the search's own ranking follows them:
 * the caller sets `cap` by what admits the answer. `high` is the model's
 * word about that first result. `medium` says only that one of the picks
 * probably is the place: it is held to the same rule by choice, one rule for
 * both words.
 */
export function places(res, { query, text = query, cap = 3, picked = false } = {}) {
  const asks = { tests: asksForTests(query), docs: asksForDocs(query) };
  const prompt = String(text || "");
  const results = (res?.results || []).slice(0, picked ? cap : undefined);
  // Of a picked answer the reply proves one unit a pick, the first: it marks none below it.
  const place = (unit) => isPlace(unit, asks, prompt, picked && unit === results[0]);
  if (picked && results.length && !place(results[0])) return [];
  const seen = new Set();
  const ranked = results.filter((unit) => {
    const pointer = pointerOf(unit);
    if (seen.has(pointer) || !place(unit)) return false;
    seen.add(pointer);
    return true;
  });
  const named = (unit) => namesDefinition(prompt, unit);
  const inside = (unit) => ranked.filter((other) => other !== unit && within(other, unit));
  const byName = (unit) => {
    const inner = inside(unit);
    const innermost = inner.filter(
      (one) => named(one) && !inner.some((other) => other !== one && named(other) && within(other, one)),
    );
    if (innermost.length) return innermost;
    return [named(unit) ? unit : ranked.find((other) => other === unit || inner.includes(other))];
  };
  const byLength = (unit) => {
    const inner = inside(unit);
    return inner.length && lineCount(unit) > LONG_RANGE_LINES ? byLength(inner[0]) : unit;
  };
  const outermost = ranked.filter((unit) => !ranked.some((other) => other !== unit && within(unit, other)));
  const sent = new Set(outermost.flatMap(byName).map(byLength));
  // No range inside another: two ranges that overlap without one holding the other can each choose a unit inside both.
  const apart = (unit) => ![...sent].some((other) => other !== unit && within(unit, other));
  const chosen = ranked.filter((unit) => sent.has(unit) && apart(unit));
  const lead = chosen.find((unit) => unit.path === results[0].path);
  return (lead ? [lead, ...chosen.filter((unit) => unit !== lead)] : chosen).slice(0, cap);
}

export function pointerOf(unit) {
  const s = Number(unit.start_line || 0);
  const e = Number(unit.end_line || 0);
  return e > s ? `${unit.path}:${s}-${e}` : `${unit.path}:${s}`;
}

/**
 * Render at most `cap` distinct pointers from this response.
 * Later prompts may need fresh evidence at the same indexed span.
 * The pointers are candidates: the text never tells the model to stop looking.
 * `cause`, when there is one, is printed under them as a last line. A model wrote it from
 * indexed code and the prompt, and nothing checked it: the line says so, so the session
 * reads it as a candidate, as it reads the pointers.
 */
export function renderPack(res, { cap = 3, header, cause = "" } = {}) {
  const seenSet = new Set();
  const lines = [];
  for (const u of res.results || []) {
    const ptr = pointerOf(u);
    if (!u.path || seenSet.has(ptr)) continue;
    seenSet.add(ptr);
    const length = lineCount(u);
    const long = length > LONG_RANGE_LINES;
    const sym = u.symbol ? ` ${u.symbol}` : "";
    const sig = u.signature ? ` — ${String(u.signature).slice(0, 80)}` : "";
    lines.push(`- ${long ? `${u.path}:${firstLine(u)}` : ptr}${sym}${long ? ` (${length} lines)` : ""}${sig}`);
    if (lines.length >= cap) break;
  }
  if (!lines.length) return { text: "" };
  // The default lead opens with a prefix the server knows as Loom's own words. It
  // carries no confidence: that number says the index holds an answer, not that
  // these pointers are it.
  const lead =
    header || "Loom index pointers for this prompt, candidates: Read a line range to check one, search if none fits:";
  if (cause) lines.push(`Cause (a candidate a model wrote from the indexed code, not checked): ${cause}`);
  return { text: `${lead}\n${lines.join("\n")}` };
}

/**
 * The pointer block of a search answer for the prompt: `pointers`, the units
 * sent (none unless the answer passes the gates, then its places to edit),
 * and `text`, the block that lists them, "" for none. A file or a definition
 * is named by the whole prompt, not only by the request the search was asked
 * with.
 *
 * The pick model's word (`pick_confidence`) says how the answer is read.
 * `high` (it is confident of its first pick) or `medium` (one of its picks
 * probably is the place): the model put its picks first, and the answer is
 * sent under the picked rules of `places`. Where the index's risk label, or
 * the confidence the caller names, admits the answer (`accept`), that is at
 * most its first `PICK_CAP` results. Where the label holds it back, the
 * model's word alone admits it, and it sends its first result only: the
 * server serves the picks first and the rest of its ranking after them, no
 * field of the reply names their count and no unit is marked as a pick, and
 * the first result is the one the reply proves a pick (the server clears the
 * word on a page that opens with another unit). The count in the
 * `score_explanation` text is taken before the server's per-symbol pass and
 * its `top_k` cut, so it does not say which units of the page are picks.
 * `low` (probably none of its picks is the place): none is
 * sent. No word, which is any other value: the answer as served, under the
 * plain rules. That is an answer no pick was asked for, a deployment with no
 * pick model, a call the server skipped, cut at the request's deadline or
 * lost, a call its inference gateway refused for the caller, and a page
 * whose first unit is not the pick's first.
 *
 * Beside `high` the server may answer one sentence that states the cause
 * (`pick_cause`): its pick model wrote it from the request and the code of
 * the first picks, without sight of a fix. It is the last line of the block,
 * on one line under a label that calls it an unchecked candidate (`renderPack`),
 * and only of a block built from a `high` answer: no sentence, a
 * server that sends none, one longer than `CAUSE_MAX_CHARS` and any other
 * word leave the block as it is.
 */
export function pointerBlock(body, res, prompt, { topK = 3, minConfidence = null } = {}) {
  const word = res?.pick_confidence;
  const picked = word === "high" || word === "medium";
  // the label holds the answer back: where it is sent, the model's word alone admits it
  const onWord = picked && !accept(res, minConfidence);
  const cap = picked ? Math.min(topK, onWord ? 1 : PICK_CAP) : topK;
  const pointers =
    accept(res, minConfidence, picked) && word !== "low"
      ? places(res, { query: body.query, text: prompt, cap, picked })
      : [];
  const said = word === "high" && typeof res.pick_cause === "string" ? oneLine(res.pick_cause) : "";
  const cause = [...said].length <= CAUSE_MAX_CHARS ? said : "";
  return { pointers, text: renderPack({ results: pointers }, { cap: pointers.length, cause }).text };
}

/**
 * The file a prompt's test line is about, or "": the path of the first of
 * the pointers sent (`places`) whose definition the prompt names, when that
 * path is Python source outside the tests. A pointer with no definition, or
 * one the prompt does not name, is a candidate the index ranked and says
 * nothing about which file the prompt is about; the first named one decides,
 * so a later pointer is not tried.
 */
export function checkPointer(pointers, prompt) {
  const text = String(prompt || "");
  const named = (pointers || []).find((unit) => namesDefinition(text, unit));
  const path = String(named?.path || "");
  return /\.py$/.test(path) && !TEST_PATH_RE.test(path) ? path : "";
}

export function packPayload(text) {
  return {
    hookSpecificOutput: {
      hookEventName: "UserPromptSubmit",
      additionalContext: String(text || ""),
    },
  };
}
