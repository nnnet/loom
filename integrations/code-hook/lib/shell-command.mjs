// Shell-command shapes the code shunt judges: pure parsing, no I/O.
//
// A Bash command is judged only when its shape is certain: one file read
// whole or by a line range, a pattern search over named files or a tree, or
// a GitHub issue search. Anything the parser cannot follow (pipelines into
// a read, subshells, substitutions, heredocs, unknown flags with values)
// parses as nothing and passes. A false negative costs nothing; a false
// positive blocks a legitimate command.

import { basename, isAbsolute, join } from "node:path";

const FLAGS_WITH_ARG = new Set([
  "-e",
  "-g",
  "-t",
  "-T",
  "-A",
  "-B",
  "-C",
  "-m",
  "-r",
  "--type",
  "--glob",
  "--regexp",
  "--max-count",
  "--context",
  "--after-context",
  "--before-context",
  "--include",
  "--exclude",
]);

// Claude Code names its shell tool Bash and gives a string `command`. Codex
// names it Bash, shell, exec_command or local_shell, and its input may be an
// argv array (`["bash", "-lc", "cat x"]`). These two give every hook one shape.
const SHELL_TOOLS = new Set(["shell", "exec_command", "local_shell", "container.exec", "shell_command"]);

/** A client's shell tool name folded onto "Bash"; other names pass through. */
export function normalizeToolName(name) {
  const n = String(name || "").trim();
  return SHELL_TOOLS.has(n) ? "Bash" : n;
}

/** The shell command text of a tool input: a string as is; an argv array
 *  joined, with a leading `sh -c` / `bash -lc` wrapper stripped so the
 *  heuristics see the command the agent meant. "" when there is none. */
export function commandText(toolInput) {
  const ti = toolInput && typeof toolInput === "object" ? toolInput : {};
  const c = ti.command !== undefined ? ti.command : ti.cmd;
  if (typeof c === "string") return c;
  if (!Array.isArray(c)) return "";
  const parts = c.map((x) => String(x));
  if (parts.length >= 3 && /^(ba|z|da|)sh$/.test(basename(parts[0])) && /^-l?c$/.test(parts[1])) {
    return parts.slice(2).join(" ");
  }
  return parts.join(" ");
}

function tokens(command) {
  const out = [];
  const re = /"([^"]*)"|'([^']*)'|(\S+)/g;
  let m;
  while ((m = re.exec(command)) !== null) out.push(m[1] ?? m[2] ?? m[3]);
  return out;
}

/** A whole number > 0 or null. */
function lineNo(v) {
  const n = Number(v);
  return Number.isInteger(n) && n > 0 ? n : null;
}

/** gh search flags that take a value (the next word unless `--flag=value`). */
const GH_SEARCH_FLAGS_WITH_ARG = new Set([
  "--repo",
  "-R",
  "--limit",
  "-L",
  "--state",
  "-s",
  "--label",
  "-l",
  "--author",
  "-A",
  "--assignee",
  "-a",
  "--milestone",
  "-m",
  "--json",
  "-q",
  "--jq",
  "-t",
  "--template",
  "--sort",
  "--order",
  "--match",
  "--owner",
  "--language",
  "--created",
  "--updated",
  "--closed",
  "--comments",
  "--interactions",
  "--reactions",
  "--visibility",
  "--app",
  "--mention",
  "--involves",
  "--commenter",
  "--team-mentions",
  "--project",
  "--search",
  "-S",
]);

/** Shell words with backslash escapes honoured inside double quotes — a gh
 *  search phrase is often `--search "\\"exact phrase\\" word"`; `tokens()`
 *  (the grep shapes) has no escapes to honour. As in sh, a backslash there
 *  escapes only $ ` " \\ and keeps itself before anything else ("C:\\x"). */
function shTokens(command) {
  const out = [];
  const re = /"((?:\\.|[^"\\])*)"|'([^']*)'|(\S+)/g;
  let m;
  while ((m = re.exec(command)) !== null) {
    out.push(m[1] != null ? m[1].replace(/\\([$`"\\])/g, "$1") : (m[2] ?? m[3]));
  }
  return out;
}

/** The issue-search shape of a `gh` command, or null.
 *  `gh issue list … --search|-S <q>` and `gh search issues <words…> [--repo …]`
 *  are searches of the repository's issue record; `gh issue view N`,
 *  `gh issue list` alone (a listing, not a question) and `gh pr …` are not.
 *  Returns {kind:"tracker_search", query, frames}; `frames` are the C++-qualified
 *  names the query carries (`DB::Foo::bar`), the strongest QA signal. */
export function ghIssueSearchShape(t) {
  if (!Array.isArray(t) || t[0] !== "gh") return null;
  let query = "";
  // The repository the command names (`--repo`/`-R`, or a
  // `repo:` qualifier) is the tracker it asks, not necessarily the checkout's.
  let repo = "";
  for (let i = 3; i < t.length; i++) {
    const tok = String(t[i] || "");
    if ((tok === "--repo" || tok === "-R") && t[i + 1]) repo = String(t[i + 1]);
    else if (tok.startsWith("--repo=")) repo = tok.slice("--repo=".length);
  }
  if (t[1] === "issue" && t[2] === "list") {
    for (let i = 3; i < t.length; i++) {
      const tok = t[i];
      if (tok === "--search" || tok === "-S") {
        query = String(t[i + 1] || "");
        break;
      }
      if (tok.startsWith("--search=")) {
        query = tok.slice("--search=".length);
        break;
      }
    }
  } else if (t[1] === "search" && t[2] === "issues") {
    const words = [];
    for (let i = 3; i < t.length; i++) {
      const tok = t[i];
      if (tok.startsWith("-")) {
        const base = tok.split("=")[0];
        if (GH_SEARCH_FLAGS_WITH_ARG.has(base) && !tok.includes("=")) i++;
        continue;
      }
      words.push(tok);
    }
    query = words.join(" ");
  }
  query = query.replace(/\s+/g, " ").trim();
  if (!query) return null;
  const qualified = /(?:^|\s)repo:([^\s]+)/i.exec(query);
  if (!repo && qualified) repo = qualified[1];
  // GitHub qualifiers (is:open, repo:x/y, in:title) are not defect words.
  const plain = query
    .split(" ")
    .filter((w) => !/^[a-z_-]+:[^\s]+$/i.test(w) || /::/.test(w))
    .join(" ")
    .trim();
  if (!plain) return null;
  const frames = Array.from(new Set(plain.match(/[A-Za-z_][\w]*(?:::[~A-Za-z_][\w]*)+/g) || []));
  return { kind: "tracker_search", query: plain.replace(/"/g, "").trim(), frames, repo: ghRepoSlug(repo) };
}

/** `owner/name`, lowercased, from a gh `--repo` value (`owner/name`,
 *  `github.com/owner/name`, a URL, `….git`); "" when it names none. */
export function ghRepoSlug(value) {
  const v = String(value || "")
    .trim()
    .replace(/\.git$/i, "")
    .replace(/\/+$/, "");
  const m = /(?:^|github\.com[/:])([A-Za-z0-9_.-]+)\/([A-Za-z0-9_.-]+)$/.exec(v);
  return m ? `${m[1]}/${m[2]}`.toLowerCase() : "";
}

/** The issue-search shape of a command that is one `gh` call, or null. A
 *  command of several parts is not judged (isCompoundCommand, or a `&` that
 *  starts a second command), and a redirect or an expansion disqualifies it
 *  (its output is not a question); quotes are honoured. */
export function ghIssueSearchInCommand(command) {
  const s = String(command || "").trim();
  if (!s || isCompoundCommand(s)) return null;
  const bare = s.replace(/"(?:\\.|[^"\\])*"|'[^']*'/g, "");
  if (/[&>`$]/.test(bare)) return null;
  return ghIssueSearchShape(shTokens(s.replace(/;\s*$/, "")));
}

/** `awk '/re/…' files`, `sed -n '/re/p' file`, `git grep [-n] pattern files`
 *  as the grep shape parseBashBulk returns, or null when the command is not
 *  a pattern search (an awk NR range is a ranged read, judged elsewhere). */
export function patternSearchShape(cmd, t) {
  const positional = (from) => t.slice(from).filter((x) => !x.startsWith("-") && x !== "--");
  if (cmd === "awk") {
    const prog = t.slice(1).find((x) => !x.startsWith("-"));
    const m = prog && !/\bNR\b/.test(prog) ? /^\/((?:\\.|[^\/\\])+)\//.exec(prog) : null;
    if (!m) return null;
    const files = positional(1).slice(1);
    if (!files.length) return null;
    return { kind: "grep", pattern: m[1].replace(/\\(.)/g, "$1"), dir: files[0], single: true, files };
  }
  if (cmd === "sed") {
    const prog = t.slice(1).find((x) => !x.startsWith("-"));
    const m = prog ? /^\/((?:\\.|[^\/\\])+)\/p$/.exec(prog) : null;
    if (!m) return null;
    const files = positional(1).slice(1);
    if (!files.length) return null;
    return { kind: "grep", pattern: m[1].replace(/\\(.)/g, "$1"), dir: files[0], single: true, files };
  }
  if (cmd === "git" && t[1] === "grep") {
    const pos = positional(2);
    if (pos.length < 1) return null;
    const recursive = pos.length === 1 || t.slice(2).some((x) => /^-[A-Za-z]*r/.test(x) && !x.startsWith("--"));
    if (pos.length === 1) return { kind: "grep", pattern: pos[0], dir: "." };
    const files = pos.slice(1);
    return recursive
      ? { kind: "grep", pattern: pos[0], dir: files[0] }
      : { kind: "grep", pattern: pos[0], dir: files[0], single: true, files };
  }
  return null;
}

/** The span a shell read asks for: {kind:"read", file, offset, limit} — the
 *  same shape Read(offset, limit) carries, so classifyRead judges both alike
 *  (limit null = to the end of the file; a limit with no offset = the file's
 *  last `limit` lines, `tail -n N`). null when the command is not a
 *  line-range read of one file (pattern-driven sed/awk, -c bytes, several
 *  files, unknown flags with values). */
export function parseRangedShellRead(cmd, argv) {
  const files = [];
  let offset = null;
  let limit = null;
  let program = null;
  let quiet = false;
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i];
    if (cmd === "sed") {
      if (a === "-n" || a === "--quiet" || a === "--silent") {
        quiet = true;
        continue;
      }
      if (a === "-e" || a === "--expression") {
        program = argv[++i];
        continue;
      }
      if (a.startsWith("-")) return null; // -i, -E, -s …: not a read we judge
      if (program == null) {
        program = a;
        continue;
      }
      files.push(a);
      continue;
    }
    if (cmd === "awk") {
      if (a === "-F" || a === "-v") {
        i++;
        continue;
      }
      if (a.startsWith("-")) return null;
      if (program == null) {
        program = a;
        continue;
      }
      files.push(a);
      continue;
    }
    // head / tail
    if (a === "-n" || a === "--lines") {
      program = argv[++i];
      continue;
    }
    if (a.startsWith("--lines=")) {
      program = a.slice(8);
      continue;
    }
    if (a === "-c" || a === "--bytes" || a.startsWith("--bytes=")) return null;
    if (/^-\+?\d+$/.test(a)) {
      program = a.slice(1);
      continue;
    } // head -50 / tail -+20
    if (a.startsWith("-")) continue; // -q, -v: harmless
    files.push(a);
  }
  if (files.length !== 1) return null;
  const file = files[0];
  if (cmd === "sed") {
    if (program == null) return null;
    if (!quiet) return { kind: "read", file }; // `sed 'A,Bp' f` prints the whole file (twice for the range)
    let m = /^(\d+),(\d+|\$)p$/.exec(program.trim());
    if (m) {
      offset = lineNo(m[1]);
      limit = m[2] === "$" ? null : Math.max(0, Number(m[2]) - Number(m[1]) + 1);
      return offset ? { kind: "read", file, offset, limit } : null;
    }
    m = /^(\d+)p$/.exec(program.trim());
    if (m && lineNo(m[1])) return { kind: "read", file, offset: lineNo(m[1]), limit: 1 };
    if (/^\$?p$/.test(program.trim()) || program.trim() === "p") return { kind: "read", file };
    return null; // /pattern/p, substitutions, scripts: not a range read
  }
  if (cmd === "awk") {
    if (program == null) return null;
    const pr = program.replace(/\s+/g, "");
    let m = /^NR>=(\d+)&&NR<=(\d+)$/.exec(pr) || /^NR==(\d+),NR==(\d+)$/.exec(pr);
    if (m) {
      offset = lineNo(m[1]);
      return offset ? { kind: "read", file, offset, limit: Math.max(0, Number(m[2]) - Number(m[1]) + 1) } : null;
    }
    if (/^(NR>=(\d+))$/.test(pr)) return { kind: "read", file, offset: lineNo(pr.slice(4)), limit: null };
    if (pr === "1" || pr === "{print}" || pr === "{print$0}") return { kind: "read", file };
    return null;
  }
  // head / tail
  if (cmd === "head") {
    const n = program == null ? 10 : lineNo(program);
    return n ? { kind: "read", file, offset: 1, limit: n } : null;
  }
  // tail
  if (program == null) return { kind: "read", file, offset: null, limit: 10 };
  if (program.startsWith("+")) {
    const from = lineNo(program.slice(1));
    return from ? { kind: "read", file, offset: from, limit: null } : null;
  }
  const n = lineNo(program);
  return n ? { kind: "read", file, offset: null, limit: n } : null;
}

/**
 * Parse a Bash command for the bulk-read shapes worth shunting:
 *   cat/bat/less/more <one file>            → {kind:"read", file}
 *   rg <pattern> [dir] / grep -r <pattern> [dir] → {kind:"grep", pattern, dir}
 *   sed -n 'A,Bp' <file> / head -n N <file> / tail -n +A <file> /
 *   awk 'NR>=A && NR<=B' <file> → {kind:"read", file, offset, limit}: a
 *   RANGED read, judged like Read(offset, limit): under the read-window cap
 *   when one is set, a pass otherwise. A shell slice is the same read.
 * Anything else → null (pass through): pipelines, redirects, pattern-driven
 * sed/awk, non-recursive grep, and commands with several files.
 * Deliberately conservative — a false negative costs nothing, a false
 * positive blocks a legitimate command.
 */
export function parseBashBulk(command) {
  const c = String(command || "").trim();
  if (!c) return null;
  // Shell metacharacters OUTSIDE quotes make this a pipeline, a redirect, a
  // list or an expansion — not a read we judge. Inside quotes they are the
  // program (`awk 'NR>=1 && NR<=9'`); a bare `,$p` is sed's "to the end".
  const bare = c.replace(/"[^"]*"|'[^']*'/g, "").replace(/,\$p\b/g, ",");
  if (/[|>;&`$]/.test(bare)) return null;
  const t = tokens(c);
  if (t.length < 2) return null;
  const cmd = t[0];
  const positional = [];
  let recursive = cmd === "rg";
  for (let i = 1; i < t.length; i++) {
    const tok = t[i];
    if (tok.startsWith("-")) {
      if (cmd === "grep" && /^-[A-Za-z]*[rR]/.test(tok) && !tok.startsWith("--")) recursive = true;
      if (cmd === "grep" && (tok === "--recursive" || tok === "--dereference-recursive")) recursive = true;
      const base = tok.split("=")[0];
      if (FLAGS_WITH_ARG.has(base) && !tok.includes("=") && !(cmd === "grep" && base === "-r")) i++;
      continue;
    }
    positional.push(tok);
  }
  if (["cat", "bat", "less", "more", "nl", "tac"].includes(cmd)) {
    return positional.length === 1 ? { kind: "read", file: positional[0] } : null;
  }
  // A pattern search spelled without grep is still a grep — `awk '/re/ …'
  // files`, `sed -n '/re/p' file`, `git grep pattern files` — e.g. awk to read
  // the checkout's line numbers after the grep was answered from the index.
  const asGrep = patternSearchShape(cmd, t);
  if (asGrep) return asGrep;
  if (["sed", "head", "tail", "awk"].includes(cmd)) return parseRangedShellRead(cmd, t.slice(1));
  if (cmd === "rg" || (cmd === "grep" && recursive)) {
    if (positional.length < 1 || positional.length > 2) return null;
    return { kind: "grep", pattern: positional[0], dir: positional[1] || "." };
  }
  // `grep [-n] pattern file...` (named files, not recursive)
  // is a single-file grep; classifyGrep passes it unless the pattern names a
  // symbol. Two files (the .cpp and its .h — the shape a model reaches for
  // when it wants a definition) are the same lookup:
  // `grep -n Sym MergeTreeData.cpp MergeTreeData.h` must not parse as nothing
  // and pass in silence.
  if (cmd === "grep" && positional.length >= 2) {
    return { kind: "grep", pattern: positional[0], dir: positional[1], single: true, files: positional.slice(1) };
  }
  return null;
}

/** A command's list separators: `;`, `&&`, `||` and newlines. */
export const LIST_SEPARATORS = [";", "&&", "||", "\n"];

/** True when a command has more than one part: a `;` / `&&` / `||` / newline
 *  list or a pipeline, outside quotes. The shunt never refuses one: a refusal
 *  withholds every part, and only one of them is the read it judged. */
export function isCompoundCommand(command) {
  const parts = splitOutsideQuotes(String(command || ""), [...LIST_SEPARATORS, "|"]);
  return parts.filter((part) => part.trim()).length > 1;
}

/** `text` cut at each of `separators` that sits outside quotes; quotes are
 *  kept in the pieces. Longer separators are tried first so `||` is not
 *  read as two pipes. */
export function splitOutsideQuotes(text, separators) {
  const seps = [...separators].sort((a, b) => b.length - a.length);
  const out = [];
  let cur = "",
    q = "";
  for (let i = 0; i < text.length; i++) {
    const ch = text[i];
    if (q) {
      cur += ch;
      if (ch === q) q = "";
      continue;
    }
    if (ch === '"' || ch === "'") {
      q = ch;
      cur += ch;
      continue;
    }
    const sep = seps.find((s) => text.startsWith(s, i));
    if (sep) {
      out.push(cur);
      cur = "";
      i += sep.length - 1;
      continue;
    }
    cur += ch;
  }
  out.push(cur);
  return out;
}

// Redirects that only discard or merge stderr/stdout change nothing about what
// a command reads: `grep -rn X server 2>/dev/null` is still the tree-wide grep.
const HARMLESS_REDIRECT = /(^|\s)(?:[12]?>\s*\/dev\/null|2>&1)(?=\s|$)/g;

/** On Windows, Git Bash's /c/x spelling of C:/x, which Node resolves as a
 *  path on the current drive; `p` as given elsewhere. */
export function gitBashPath(p, platform = process.platform) {
  const m = platform === "win32" ? /^\/([A-Za-z])(\/.*)?$/.exec(p) : null;
  return m ? `${m[1].toUpperCase()}:${m[2] || "/"}` : p;
}

/** The directory the words of a `cd` command part move to, as written
 *  (gitBashPath); null for no one directory or one the shell would work out
 *  (`cd`, `cd ~/x`, `cd "$DIR"`, `` cd `pwd` ``, `cd -`, an option). */
export function cdTarget(words, platform = process.platform) {
  const dir = words.length === 2 ? words[1] : "";
  // `~` expands only at the start of a word: C:/Users/RUNNER~1 is literal.
  if (!dir || /[$`]/.test(dir) || /^[~-]/.test(dir)) return null;
  return gitBashPath(dir, platform);
}

/**
 * `parseBashBulk` over each segment of a compound command — the shape agents
 * actually send: `cd /repo; wc -l a.py; cat a.py`, `sed -n '1,80p' a.py; echo
 * ---; sed -n '90,120p' b.py`, `grep -rn sym server | head`. Returns the bulk shapes in command order,
 * each with `cmd` (its program) and `cwd` (the directory a preceding
 * `cd <literal>` moved to, relative to the hook's cwd or absolute; "" for
 * none).
 *
 * Pipelines: the first stage is judged when it is a search (a tree-wide grep
 * piped to `head` still ran the search); a read piped onward is skipped — the
 * next stage may slice it, so it is not a whole-file read. Still conservative:
 * a subshell, command substitution, heredoc or brace group anywhere makes the
 * whole command unjudged ([]), and a `cd` the parser cannot follow ends the
 * scan.
 */
export function parseBashBulkSegments(command) {
  const c = String(command || "");
  if (!c.trim()) return [];
  const bare = c.replace(/"[^"]*"|'[^']*'/g, "");
  if (/[`(){}]|<</.test(bare)) return [];
  const out = [];
  let cwd = "";
  for (const seg of splitOutsideQuotes(c, LIST_SEPARATORS)) {
    const s = seg.replace(HARMLESS_REDIRECT, "$1").trim();
    if (!s) continue;
    const words = tokens(s);
    if (words[0] === "cd") {
      const dir = cdTarget(words);
      if (dir === null) break;
      cwd = /^(\/|[A-Za-z]:[\\/])/.test(dir) ? dir : cwd ? `${cwd}/${dir}` : dir;
      continue;
    }
    const stages = splitOutsideQuotes(s, ["|"]);
    const bulk = parseBashBulk(stages[0]);
    if (!bulk || (stages.length > 1 && bulk.kind !== "grep")) continue;
    // A Git Bash /c/... operand names the same file as its cd target would.
    if (bulk.file) bulk.file = gitBashPath(bulk.file);
    if (bulk.dir) bulk.dir = gitBashPath(bulk.dir);
    if (bulk.files) bulk.files = bulk.files.map((f) => gitBashPath(f));
    out.push({ ...bulk, cmd: tokens(stages[0].trim())[0], cwd });
  }
  return out;
}

// Programs that write no file. The ones with an option or an operand that
// writes one or runs a program are among them only without it (READS_WITH),
// and `git` only for the subcommands that read. `awk` is not: its script can
// redirect to a file and run a command.
export const READ_PROGRAMS = new Set([
  "basename",
  "cat",
  "cd",
  "cmp",
  "column",
  "cut",
  "diff",
  "dirname",
  "du",
  "echo",
  "egrep",
  "fgrep",
  "find",
  "git",
  "grep",
  "head",
  "ls",
  "more",
  "nl",
  "printf",
  "pwd",
  "rg",
  "sed",
  "sort",
  "stat",
  "tac",
  "tail",
  "tr",
  "tree",
  "true",
  "uniq",
  "wc",
  "which",
]);
const GIT_READS = new Set(["blame", "diff", "grep", "log", "ls-files", "rev-parse", "show", "status"]);
// A sed script, its spaces taken out, that prints, deletes or quits by line
// number or pattern and does nothing else: a `w` command or flag writes a
// file, and GNU's `e` runs a program.
const SED_READS = /^(?:(?:(?:\d+|\$|\/[^/]*\/)(?:,(?:\+?\d+|\$|\/[^/]*\/))?)?!?[pdq=](?:;|$))+$/;

/** sed that edits no file in place, reads no script from a file and runs
 *  only scripts of SED_READS: the words after `-e`, else its first operand.
 *  A script in the same word as its `-e` is not read. In place is `-i`, BSD's
 *  `-I`, and `--in-place` cut to any length: GNU takes a long option cut short
 *  (`--in`), so `--file`, `--expression=` and `--expression` are read so too. */
function sedReads(rest) {
  if (rest.some((w) => /^-[A-Za-z]*(?:[iIf]|e.)|^--(?:[if]|e[^=]*=)/s.test(w))) return false;
  const named = rest.filter((_, i) => /^-[A-Za-z]*e$|^--e[a-z]*$/.test(rest[i - 1] || ""));
  const scripts = named.length ? named : rest.filter((w) => !w.startsWith("-")).slice(0, 1);
  return scripts.length > 0 && scripts.every((script) => SED_READS.test(script.replace(/\s+/g, "")));
}

/** The arguments a program of READ_PROGRAMS writes no file and runs no
 *  program with, for the programs that have one that does. */
const READS_WITH = {
  // The subcommand past git's own options (gitArgs).
  git: (rest) => GIT_READS.has(gitArgs(rest)?.sub ?? "") && !rest.some((w) => w.startsWith("--output")),
  sed: sedReads,
  find: (rest) => !rest.some((w) => /^-(?:delete|exec|execdir|ok|okdir|fprint\w*|fls)$/.test(w)),
  rg: (rest) => !rest.some((w) => w.startsWith("--pre")),
  // `-o <file>` is where the result goes, and `--output` cut to any length.
  sort: (rest) => !rest.some((w) => /^-[A-Za-z]*o|^--o/.test(w)),
  tree: (rest) => !rest.some((w) => /^-o|^--output/.test(w)),
  // So is a second operand; a bare `-`, the standard input, is an operand.
  uniq: (rest) => rest.filter((w) => w === "-" || !w.startsWith("-")).length < 2,
};
// What a redirect that writes no file looks like: to the null device, or one
// stream into another. The digits before it are a descriptor's only where
// they start a word: `v2>/dev/null` redirects the output of a command given
// `v2`. The digits after `>&` are one only where they end the word: `>&2out`
// writes a file.
export const NO_FILE_REDIRECT = /(?:(?<![^ \t\n;&|])\d+)?(?:>>?[ \t]*\/dev\/null|>&\d+)(?=[ \t\n;&|<>)]|$)/g;

/** `command` without its quoted text, or null where it holds what the shell
 *  runs or what the quote rules here do not read: a substitution or an escape
 *  outside single quotes (an escaped quote inside double ones), a `$"` string
 *  outside quotes, and a quote left open. */
export function unquotedText(command) {
  let out = "";
  let quote = "";
  for (let i = 0; i < command.length; i++) {
    const ch = command[i];
    const next = command[i + 1];
    if (quote !== "'") {
      if (ch === "`" || (ch === "$" && (next === "(" || next === "'" || (next === '"' && !quote)))) return null;
      if (ch === "\\" && (!quote || next === '"')) return null;
    }
    if (quote) {
      if (ch === quote) quote = "";
    } else if (ch === '"' || ch === "'") quote = ch;
    else out += ch;
  }
  return quote ? null : out;
}

/** The words of `part` as written, its quotes kept. */
const rawWords = (part) => splitOutsideQuotes(part, [" ", "\t"]).filter(Boolean);

/** A word as the shell joins its quoted and bare pieces. */
const joinedWord = (word) => word.replace(/'([^']*)'|"([^"]*)"/g, "$1$2");

/** The words of `part`, one simple command or one stage of a pipeline: a word
 *  is what the shell joins of its quoted and bare pieces. */
export const shellWords = (part) => rawWords(part).map(joinedWord);

// A variable assignment before a program sets its environment (`CI=1 jest`).
const ASSIGNMENT_RE = /^[A-Za-z_][A-Za-z0-9_]*=/;
// What only starts the program named after it, by its words.
const STARTERS = new Set(["time", "npx", "bunx"]);
const LAUNCHERS = new Set(["pnpm exec", "uv run", "poetry run"]);
// A redirect's word: a descriptor (`2`) or `&` maybe, then `<` or `>`
// (`2>&1`, `>log`, `&>out`). One that is its operator alone (`>`, `2>>`,
// `&>`, `<<`) takes the next word as its file.
const REDIRECT_RE = /^(?:\d+|&)?[<>]/;
const BARE_REDIRECT_RE = /^(?:\d+|&)?(?:[<>]{1,3}|[<>]&|>\||<<-)$/;

/** The words of `part` (`shellWords`) without its redirects and their
 *  files: a quoted `">"` is an argument. */
function unredirectedWords(part) {
  const words = rawWords(part);
  const kept = [];
  for (let i = 0; i < words.length; i += 1) {
    if (!REDIRECT_RE.test(words[i])) kept.push(joinedWord(words[i]));
    else if (BARE_REDIRECT_RE.test(words[i])) i += 1;
  }
  return kept;
}

/** The words of one command part from its program on: redirects
 *  (`2>&1`, `> log`), variable assignments and what only starts the program
 *  (`time`, `npx`, `uv run`, …) left out. A starter followed by an option of
 *  its own is the program (`uv run --with rich pytest`). */
export function programWords(part) {
  let words = unredirectedWords(String(part).trim());
  for (;;) {
    if (ASSIGNMENT_RE.test(words[0] || "")) {
      words = words.slice(1);
      continue;
    }
    const n = STARTERS.has(words[0]) ? 1 : LAUNCHERS.has(`${words[0]} ${words[1]}`) ? 2 : 0;
    if (!n || !words[n] || words[n].startsWith("-")) return words;
    words = words.slice(n);
  }
}

// git's options before a subcommand that take the next word as their value.
const GIT_VALUE_OPTIONS = new Set(["-C", "-c", "--namespace", "--config-env"]);
// The options that name the repository apart from the directory a call runs in.
const GIT_ELSEWHERE = /^--(?:git-dir|work-tree)(?:=|$)/;

/** The subcommand of a git call whose words after `git` are `args`, the
 *  directory `-C` names ("" for none; each later relative one under the one
 *  before, as git reads them; gitBashPath) and the settings `-c` names, in
 *  order; null for no subcommand, or for a call that names its repository
 *  apart from a directory (`--git-dir`, `--work-tree`). */
function gitArgs(args) {
  let dir = "";
  const config = [];
  for (let i = 0; i < args.length; i += 1) {
    const word = args[i];
    if (!word.startsWith("-")) return { sub: word, dir, config };
    if (GIT_ELSEWHERE.test(word)) return null;
    if (!GIT_VALUE_OPTIONS.has(word)) continue;
    i += 1;
    const value = args[i];
    if (value === undefined) return null;
    if (word === "-c") config.push(value);
    if (word !== "-C" || !value) continue;
    const to = gitBashPath(value);
    dir = dir && !isAbsolute(to) ? join(dir, to) : to;
  }
  return null;
}

/** gitArgs of the git call the command part `part` runs (`git -C ../api -c
 *  user.name=t commit` → `{sub: "commit", dir: "../api", config:
 *  ["user.name=t"]}`); null for a part that runs no git. */
export function gitCall(part) {
  const [program = "", ...args] = programWords(part);
  return basename(program) === "git" ? gitArgs(args) : null;
}

/** `command` as the shell reads it: a backslash at a line's end joins the
 *  next line. */
export const joinedLines = (command) => command.replace(/\\\n/g, " ");

/** The list parts of `command` as the shell reads it (`joinedLines`),
 *  trimmed, each with the separator that joins it to the part before (""
 *  for the first): an empty part (`cd pkg &&` at a line's end) is dropped,
 *  its separator kept for the next one. The last part's exit status is the
 *  command's. */
export function listParts(command) {
  const text = joinedLines(String(command || ""));
  const parts = [];
  let at = 0;
  let sep = "";
  for (const piece of splitOutsideQuotes(text, LIST_SEPARATORS)) {
    at += piece.length;
    // The separator the piece was cut at; no separator starts another.
    const next = LIST_SEPARATORS.find((s) => text.startsWith(s, at)) ?? "";
    at += next.length;
    if (!piece.trim()) continue;
    parts.push({ part: piece.trim(), sep });
    sep = next;
  }
  return parts;
}

/**
 * True when `command` reads as one that wrote no file: every part of it,
 * across `;`, `&&`, `||`, `|` and newlines, starts one of READ_PROGRAMS with
 * arguments it writes nothing with, and nothing is redirected to a file. A
 * hook that acts on changed files asks git for them only after a command this
 * is false for.
 *
 * Deliberately narrow, the other way round from the shunt's parser: a false
 * positive loses a changed file's test line, a false negative costs one git
 * call. So a substitution, a subshell, a brace group, a background job, an
 * escape outside single quotes, a `$"` string, a program this list does not
 * hold (a test run, an interpreter, `awk`, `xargs`), a program named in
 * quotes and an empty command are all "may have written". Quoted text is the
 * program's own (`grep "a > b"`, `grep 'a\|b'`), except a substitution
 * inside double quotes, which the shell runs.
 */
export function readsOnly(command) {
  const c = String(command || "").replace(NO_FILE_REDIRECT, " ");
  if (!c.trim()) return false;
  const bare = unquotedText(c);
  if (bare === null || /[>(){}]|&(?!&)/.test(bare.replace(/&&/g, " "))) return false;
  return splitOutsideQuotes(c, [...LIST_SEPARATORS, "|"]).every((part) => {
    if (/^\s*["']/.test(part)) return false;
    // A leading `VAR=value` sets the environment of the program after it.
    const words = shellWords(part).filter((w, i, all) => !all.slice(0, i + 1).every((x) => /^\w+=/.test(x)));
    if (!words.length) return !part.trim();
    const [program, ...rest] = words;
    return READ_PROGRAMS.has(program) && (READS_WITH[program]?.(rest) ?? true);
  });
}
