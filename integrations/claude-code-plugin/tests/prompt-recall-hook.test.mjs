import "./temp-home.mjs";
import { test } from "node:test";
import assert from "node:assert/strict";
import { execFileSync, spawn } from "node:child_process";
import fs from "node:fs";
import http from "node:http";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { cachePathFor } from "../lib/repo-scope.mjs";
import { repoIdentity } from "../lib/loom-client.mjs";
import { MEMORY_SECTIONS, RECALL_SECTIONS } from "../lib/prompt-recall.mjs";
import { changeCommit } from "../lib/session-memory.mjs";
import { sessionStatePath } from "../lib/tmp-state.mjs";
import { hostEnv } from "./host-env.mjs";

const HOOK = fileURLToPath(new URL("../hooks/loom-prompt-recall.mjs", import.meta.url));
const PACK = {
  section_meta: { memories: { abstain: false, retrieval_confidence: 0.8 } },
  blocks: [
    { section: "memories", label: "recall.memories", rendered: "- use the unit suite", citations: ["memory:n/k"] },
  ],
};

async function fixture(t, response, mode = "first", switches = {}) {
  const tmp = fs.mkdtempSync(path.join(os.tmpdir(), "loom-recall-hook-"));
  const requests = [];
  const server = http.createServer((req, res) => {
    let body = "";
    req.on("data", (chunk) => (body += chunk));
    req.on("end", () => {
      const parsed = JSON.parse(body);
      requests.push({ url: req.url, body: parsed, headers: req.headers });
      res.setHeader("content-type", "application/json");
      res.end(JSON.stringify(typeof response === "function" ? response(req.url, parsed) : response));
    });
  });
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  t.after(async () => {
    server.closeAllConnections();
    await new Promise((resolve) => server.close(resolve));
    fs.rmSync(tmp, { recursive: true, force: true });
  });
  const env = hostEnv({
    PATH: process.env.PATH,
    HOME: tmp,
    TMPDIR: tmp,
    LOOM_BASE_URL: `http://127.0.0.1:${server.address().port}`,
    LOOM_API_KEY: "test-token",
    LOOM_ORG: "o",
    LOOM_NAMESPACE: "n",
    ...(mode ? { LOOM_PROMPT_RECALL: mode } : {}),
    LOOM_HOOK_DEBUG: "on",
    ...switches,
  });
  /** Start `hook` for `event` with `payload` as the session's next call, as `client` runs it (none: Claude Code). */
  const start = (hook, event, payload, client = "") =>
    new Promise((resolve, reject) => {
      const child = spawn(process.execPath, [hook, event, ...(client ? [client] : [])], { cwd: tmp, env });
      let out = "";
      let err = "";
      child.on("error", reject);
      child.stdout.on("data", (chunk) => (out += chunk));
      child.stderr.on("data", (chunk) => (err += chunk));
      child.on("close", (code) => resolve({ code, out, err }));
      child.stdin.end(JSON.stringify({ cwd: tmp, session_id: "session", ...payload }));
    });
  const run = (prompt) => start(HOOK, "UserPromptSubmit", { prompt });
  return { requests, run, start, tmp, url: env.LOOM_BASE_URL };
}

for (const [name, response] of [
  ["an abstaining answer", { blocks: [], section_meta: { memories: { abstain: true } } }],
  [
    "a low-confidence answer",
    { ...PACK, section_meta: { memories: { citations: ["memory:n/k"], retrieval_confidence: 0.2 } } },
  ],
]) {
  test(`first-prompt recall spends one request after ${name}`, async (t) => {
    const { requests, run } = await fixture(t, response);
    for (const prompt of ["why did this test fail?", "which test should I run?"]) {
      assert.deepEqual(await run(prompt), { code: 0, out: "", err: "" });
    }
    assert.equal(requests.length, 1);
    assert.equal(requests[0].url, "/v1/context.pack");
  });
}

test("first-prompt recall emits an accepted answer once", async (t) => {
  const { requests, run } = await fixture(t, PACK);
  const first = await run("why did this test fail?");
  assert.equal(first.code, 0);
  assert.equal(first.err, "");
  assert.match(JSON.parse(first.out).hookSpecificOutput.additionalContext, /use the unit suite/);
  assert.deepEqual(await run("which test should I run?"), { code: 0, out: "", err: "" });
  assert.equal(requests.length, 1);
});

test("a record of code before a commit in the checkout's history is not recalled", async (t) => {
  const response = {
    section_meta: { memories: { abstain: false, retrieval_confidence: 0.8, session_changes: {} } },
    blocks: [
      {
        section: "memories",
        label: "recall.memories",
        rendered: [
          "- [memory:n/cause changed_in=aaaa] `load` in src/a.py drops the last row.",
          "- [memory:n/fix changed_in=aaaa] `load` dropped a row. Fixed in `load` in src/a.py.",
          "- [memory:n/unknown changed_in=bbbb] `save` in src/b.py never flushes.",
          "- [memory:n/pair] `load` in src/a.py and `Row.parse` in src/row.py change together.",
        ].join("\n"),
        citations: ["memory:n/cause", "memory:n/fix", "memory:n/unknown", "memory:n/pair"],
      },
    ],
  };
  const { run, tmp } = await fixture(t, response);
  const git = (...args) =>
    execFileSync("git", ["-c", "user.email=t@t", "-c", "user.name=t", ...args], { cwd: tmp, encoding: "utf8" }).trim();
  git("init", "-q");
  const began = Date.now() - 60_000;
  fs.mkdirSync(path.join(tmp, "src"));
  fs.writeFileSync(path.join(tmp, "src/a.py"), "fixed\n");
  git("add", "src/a.py");
  git("commit", "-q", "-m", "the fix");
  // The commit as the SessionEnd capture of the fixing session names it.
  const fix = await changeCommit(tmp, began, [path.join(tmp, "src/a.py")]);
  assert.equal(fix, git("rev-parse", "HEAD"));
  git("commit", "-q", "--allow-empty", "-m", "later work");
  response.section_meta.memories.session_changes = {
    "memory:n/cause": { commit: fix, fixed: "" },
    "memory:n/fix": { commit: fix, fixed: "Fixed in `load` in src/a.py." },
    // A commit this clone does not have: nothing says the checkout holds it.
    "memory:n/unknown": { commit: "b".repeat(40), fixed: "" },
  };
  const { code, out, err } = await run("why does the loader drop rows?");
  assert.equal(code, 0, err);
  const text = JSON.parse(out).hookSpecificOutput.additionalContext;
  assert.doesNotMatch(text, /drops the last row|dropped a row/);
  assert.ok(
    text.includes(`- [memory:n/fix fixed_in=${fix.slice(0, 12)}, which this checkout holds] Fixed in \`load\``),
  );
  assert.match(text, /never flushes/);
  // What the same session wrote about the file that holds after its change is
  // not listed by the pack, and is delivered.
  assert.match(text, /change together/);
});

test("unqualified prompts leave the first recall available", async (t) => {
  const { requests, run } = await fixture(t, PACK);
  for (const prompt of [
    "yes",
    "/clickhouse-loom:loom-status",
    "Use only the supplied excerpt. What does it return?",
    "Review my uncommitted changes in parser.py.",
  ]) {
    assert.deepEqual(await run(prompt), { code: 0, out: "", err: "" });
  }
  assert.equal(requests.length, 0);
  const first = await run("why did this test fail?");
  assert.equal(first.code, 0);
  assert.match(first.out, /use the unit suite/);
  assert.equal(requests.length, 1);
});

for (const mode of ["first", "on"]) {
  test(`${mode} recall sends nothing for a host's notice that a background task ended`, async (t) => {
    const { requests, run } = await fixture(t, PACK, mode);
    const notice = (command) =>
      `<task-notification>\n<task-id>b7</task-id>\n<status>completed</status>\n` +
      `<summary>Background command "${command}" completed (exit code 0)</summary>\n</task-notification>`;
    // The second names a word the hook reads as a request for saved memory.
    for (const command of ["Run the parser checks", "Rebuild the lessons index"])
      assert.deepEqual(await run(notice(command)), { code: 0, out: "", err: "" });
    assert.equal(requests.length, 0);
    assert.match((await run("why did this test fail?")).out, /use the unit suite/);
    assert.equal(requests.length, 1);
  });
}

test("recall on attempts each qualifying prompt after an empty answer", async (t) => {
  const { requests, run } = await fixture(t, { blocks: [] }, "on");
  for (const prompt of ["why did this test fail?", "which test should I run?"]) {
    assert.deepEqual(await run(prompt), { code: 0, out: "", err: "" });
  }
  assert.equal(requests.length, 2);
});

for (const prompt of [
  "Where is Parser.parse_record defined, and what arguments does it take?",
  "Which callers of Parser.parse_record can you establish from this checkout?",
  "What code could be affected if I change how Parser.parse_record validates names?",
]) {
  test(`default recall skips a named code-only question: ${prompt}`, async (t) => {
    const response = { blocks: [] };
    const { requests, run } = await fixture(t, response);
    assert.deepEqual(await run(prompt), { code: 0, out: "", err: "" });
    assert.equal(requests.length, 0);
    Object.assign(response, PACK);
    assert.match((await run("What did we decide about record prefixes?")).out, /use the unit suite/);
    assert.equal(requests.length, 1, "skipping code leaves the first recall attempt available");
  });
}

for (const memory of [
  "Include our saved decision.",
  "Include our memory.",
  "Include our conventions.",
  "Include our lessons.",
  "Recall our rationale.",
  "What did we decide about record prefixes?",
]) {
  test(`default recall keeps a mixed code question with ${memory}`, async (t) => {
    const { requests, run } = await fixture(t, PACK);
    const result = await run(`Where is Parser.parse_record defined? ${memory}`);
    assert.equal(result.code, 0);
    assert.match(result.out, /use the unit suite/);
    assert.equal(requests.length, 1);
  });
}

test("explicit on still recalls for each named code question", async (t) => {
  const { requests, run } = await fixture(t, { blocks: [] }, "on");
  for (const prompt of ["Where is Parser.parse_record defined?", "Who calls Parser.parse_record?"])
    assert.deepEqual(await run(prompt), { code: 0, out: "", err: "" });
  assert.equal(requests.length, 2);
});

for (const mode of ["first", "on"]) {
  for (const prompt of [
    "Review my uncommitted changes in parser.py. Cite the saved decision about validation.",
    "Find the exact error string invalid record locally. What did we decide about that error?",
  ]) {
    test(`${mode} recall keeps an explicit memory request alongside local code: ${prompt}`, async (t) => {
      const { requests, run } = await fixture(t, PACK, mode);
      const result = await run(prompt);
      assert.match(result.out, /use the unit suite/);
      assert.equal(requests.length, 1);
    });
  }
  test(`${mode} recall respects supplied-only evidence even when it mentions decisions`, async (t) => {
    const { requests, run } = await fixture(t, PACK, mode);
    assert.deepEqual(await run("Use only the supplied excerpt. It describes our saved decision."), {
      code: 0,
      out: "",
      err: "",
    });
    assert.equal(requests.length, 0);
  });
}

const SILENT = { code: 0, out: "", err: "" };
const QUESTIONS = ["why did this test fail?", "which test should I run?"];

test("with no variable and no option the recall is the first qualifying prompt's", async (t) => {
  const { requests, run } = await fixture(t, PACK, null);
  assert.match((await run(QUESTIONS[0])).out, /use the unit suite/);
  assert.deepEqual(await run(QUESTIONS[1]), SILENT);
  assert.equal(requests.length, 1);
});

test("the prompt_recall option picks the mode, and the variable outranks it", async (t) => {
  const every = await fixture(t, { blocks: [] }, null, { CLAUDE_PLUGIN_OPTION_PROMPT_RECALL: "on" });
  for (const prompt of QUESTIONS) assert.deepEqual(await every.run(prompt), SILENT);
  assert.equal(every.requests.length, 2);
  const never = await fixture(t, PACK, null, { CLAUDE_PLUGIN_OPTION_PROMPT_RECALL: "off" });
  for (const prompt of QUESTIONS) assert.deepEqual(await never.run(prompt), SILENT);
  assert.equal(never.requests.length, 0);
  const variable = await fixture(t, PACK, "first", { CLAUDE_PLUGIN_OPTION_PROMPT_RECALL: "off" });
  assert.match((await variable.run(QUESTIONS[0])).out, /use the unit suite/);
  assert.equal(variable.requests.length, 1);
});

test("the prompt_recall option reads the on-words of the other switches as on, and any other value as off", async (t) => {
  for (const word of ["true", "yes", "1"]) {
    const every = await fixture(t, { blocks: [] }, null, { CLAUDE_PLUGIN_OPTION_PROMPT_RECALL: word });
    for (const prompt of QUESTIONS) assert.deepEqual(await every.run(prompt), SILENT);
    assert.equal(every.requests.length, 2, word);
  }
  const unknown = await fixture(t, PACK, null, { CLAUDE_PLUGIN_OPTION_PROMPT_RECALL: "always" });
  for (const prompt of QUESTIONS) assert.deepEqual(await unknown.run(prompt), SILENT);
  assert.equal(unknown.requests.length, 0);
});

for (const [name, mode, switches] of [
  ["the option, in the default mode", null, { CLAUDE_PLUGIN_OPTION_PROMPT_CONTEXT: "false" }],
  ["the variable, over recall on every prompt", "on", { LOOM_PROMPT_CONTEXT: "off" }],
  [
    "the option, over the prompt_recall option",
    null,
    { CLAUDE_PLUGIN_OPTION_PROMPT_CONTEXT: "false", CLAUDE_PLUGIN_OPTION_PROMPT_RECALL: "on" },
  ],
  [
    "the option, in a hand-wired memory install",
    "first",
    { CLAUDE_PLUGIN_OPTION_PROMPT_CONTEXT: "false", LOOM_MODE: "memory" },
  ],
]) {
  test(`prompt_context off sends no recall and adds nothing: ${name}`, async (t) => {
    const { requests, run } = await fixture(t, PACK, mode, switches);
    for (const prompt of [...QUESTIONS, "What did we decide about record prefixes?"]) {
      assert.deepEqual(await run(prompt), SILENT);
    }
    assert.equal(requests.length, 0);
  });
}

test("LOOM_PROMPT_CONTEXT on outranks the option that turned the prompt's context off", async (t) => {
  const switches = { LOOM_PROMPT_CONTEXT: "on", CLAUDE_PLUGIN_OPTION_PROMPT_CONTEXT: "false" };
  const { requests, run } = await fixture(t, PACK, null, switches);
  assert.match((await run(QUESTIONS[0])).out, /use the unit suite/);
  assert.equal(requests.length, 1);
});

for (const [name, switches, deadline] of [
  ["the default bound", {}, 3000],
  ["LOOM_HOOK_TIMEOUT_MS", { LOOM_HOOK_TIMEOUT_MS: "4200" }, 4200],
  ["a bound past the field's ceiling", { LOOM_HOOK_TIMEOUT_MS: "90000" }, 60000],
]) {
  test(`the recall sends its request bound as the pack's deadline: ${name}`, async (t) => {
    const { requests, run } = await fixture(t, PACK, "first", switches);
    assert.match((await run(QUESTIONS[0])).out, /use the unit suite/);
    assert.equal(requests[0].body.deadline_ms, deadline);
  });
}

test("a pack cut at the deadline adds the sections that finished", async (t) => {
  const cut = { ...PACK, partial: true, partial_reason: "deadline 3000 ms: procedures not finished" };
  const { run } = await fixture(t, cut);
  const first = await run(QUESTIONS[0]);
  assert.equal(first.err, "");
  assert.match(JSON.parse(first.out).hookSpecificOutput.additionalContext, /use the unit suite/);
});

const FILE_HOOK = fileURLToPath(new URL("../hooks/loom-file-context.mjs", import.meta.url));
// A record longer than the line that stands for it, as a session capture writes one
// and the pack carries it: its key, then its stored text as a JSON string.
const FIX =
  '- [memory:n/k] "`load_rows` dropped the last row of a file with no final ' +
  'newline. Fixed in src/loader.py. Tests: pytest tests/test_loader.py::test_last_row."';
const POINTER =
  "- [memory:n/k] is about src/loader.py and is not shown: read it by this key if the task touches that file.";
/** A pack whose one record is linked to load_rows in src/loader.py of the
 *  repository indexed under `codeNamespace`. */
const linkedPack = (codeNamespace = "code-app") => ({
  section_meta: {
    memories: {
      abstain: false,
      retrieval_confidence: 0.8,
      code_places: {
        "memory:n/k": [{ path: "src/loader.py", name: "pkg.loader::load_rows", code_namespace: codeNamespace }],
      },
    },
  },
  blocks: [{ section: "memories", label: "recall.memories", rendered: FIX, citations: ["memory:n/k"] }],
});
// What memory.for_file renders for the record, and the row it names as printed
// (server/memory/app/for_file.py).
const ROW = "- k: `load_rows` dropped the last row";
const FOR_FILE = {
  total: 1,
  rendered: `Loom: 1 memory anchored to src/loader.py — read before editing:\n${ROW}`,
  printed: [{ namespace: "n", memory_key: "k", line: ROW }],
};

/** A fixture whose session runs in a git checkout that holds src/loader.py:
 *  a clone of `remote` when it names one, of the repository this Loom indexes
 *  with `code-app` as its primary namespace when `indexed`. */
async function checkoutFixture(t, { switches = {}, remote = "https://git.example/acme/app.git", indexed = true } = {}) {
  const pack = linkedPack();
  const made = await fixture(t, (url) => (url === "/v1/memory.for_file" ? FOR_FILE : pack), "first", switches);
  execFileSync("git", ["init", "-q"], { cwd: made.tmp });
  if (remote) execFileSync("git", ["remote", "add", "origin", remote], { cwd: made.tmp });
  fs.mkdirSync(path.join(made.tmp, "src"));
  fs.writeFileSync(path.join(made.tmp, "src/loader.py"), "def load_rows(): ...\n");
  // The entry the session's repository lookup left for this server and token.
  const entry = { ts: Date.now(), indexed, org: "o", namespace: "code-app-1", primaryNamespace: "code-app" };
  fs.writeFileSync(
    cachePathFor(made.tmp, made.tmp, { serverUrl: made.url, token: "test-token" }),
    JSON.stringify(entry),
  );
  return made;
}

const recalled = ({ out, err }) => {
  assert.equal(err, "");
  return JSON.parse(out).hookSpecificOutput.additionalContext;
};

test("a record linked to a file of the checkout is one line at the prompt, and a read of the file adds it", async (t) => {
  const { requests, run, start, tmp } = await checkoutFixture(t);
  const context = recalled(await run(QUESTIONS[0]));
  assert.ok(context.includes(`\n${POINTER}\n</loom-recalled-data`), context);
  assert.doesNotMatch(context, /dropped the last row/);
  // The key is in the session.
  const seen = fs.readdirSync(tmp).filter((name) => /prompt-recall-(?!first)/.test(name));
  assert.deepEqual(
    seen.map((name) => JSON.parse(fs.readFileSync(path.join(tmp, name), "utf8"))),
    [["memory:n/k"]],
  );
  // The read of that file asks memory.for_file in the scope the pack listed the place for: the session's
  // namespace and the place's code namespace.
  const read = { tool_name: "Read", tool_input: { file_path: path.join(tmp, "src/loader.py") } };
  const added = await start(FILE_HOOK, "PostToolUse", { ...read, tool_response: { type: "text" } });
  assert.equal(added.err, "");
  assert.match(JSON.parse(added.out).hookSpecificOutput.additionalContext, /- k: `load_rows` dropped the last row/);
  const [pack, forFile] = requests;
  assert.equal(requests.length, 2);
  assert.equal(pack.url, "/v1/context.pack");
  assert.equal(forFile.url, "/v1/memory.for_file");
  const { namespace, path: asked, extra_namespaces: extra, tags } = forFile.body;
  assert.deepEqual(
    { namespace, asked, extra },
    { namespace: pack.body.namespace, asked: "src/loader.py", extra: ["code-app"] },
  );
  assert.match(tags[0], /^repo:[0-9a-f]{10}$/);
});

test("the prompt recall and the file lookup name the session's repository and the hook's client", async (t) => {
  const repo = `repo:${repoIdentity("https://git.example/acme/app.git").id}`;
  const named = (r) => [r.url, r.headers["x-loom-repo"], r.headers["x-loom-client"]];
  for (const client of ["claude-code", "codex"]) {
    const { requests, start, tmp } = await checkoutFixture(t);
    const asClient = client === "codex" ? "codex" : "";
    await start(HOOK, "UserPromptSubmit", { prompt: QUESTIONS[0] }, asClient);
    const read = { tool_name: "Read", tool_input: { file_path: path.join(tmp, "src/loader.py") } };
    await start(FILE_HOOK, "PostToolUse", { ...read, tool_response: { type: "text" } }, asClient);
    assert.deepEqual(requests.map(named), [
      ["/v1/context.pack", repo, client],
      ["/v1/memory.for_file", repo, client],
    ]);
  }
  // A folder outside a checkout names no repository, and still the client.
  const switches = { GIT_CEILING_DIRECTORIES: os.tmpdir() };
  const { requests, run } = await fixture(t, PACK, "first", switches);
  await run(QUESTIONS[0]);
  assert.deepEqual(requests.map(named), [["/v1/context.pack", undefined, "claude-code"]]);
});

test("a record recalled whole at the prompt is not added again at a read of its file", async (t) => {
  const { requests, run, start, tmp } = await checkoutFixture(t);
  // The prompt names the record's file, so it gets the record itself.
  assert.match(recalled(await run("why does loader.py drop a row?")), /dropped the last row of a file/);
  const read = { tool_name: "Read", tool_input: { file_path: path.join(tmp, "src/loader.py") } };
  const added = await start(FILE_HOOK, "PostToolUse", { ...read, tool_response: { type: "text" } });
  assert.deepEqual(added, { code: 0, out: "", err: "" });
  assert.deepEqual(
    requests.map((r) => r.url),
    ["/v1/context.pack", "/v1/memory.for_file"],
    "the file is asked about",
  );
  // A subagent was not given the prompt's record: its read of the file adds it.
  const sub = await start(FILE_HOOK, "PostToolUse", { ...read, agent_id: "agent-7", tool_response: { type: "text" } });
  assert.match(JSON.parse(sub.out).hookSpecificOutput.additionalContext, /- k: `load_rows` dropped the last row/);
});

for (const [name, prompt, switches] of [
  ["a prompt that names its file", "why does loader.py drop a row?", {}],
  ["a prompt that names its file in another letter case", "Loader.py drops a row", {}],
  ["a prompt that names its definition", "why does load_rows drop a row?", {}],
  ["a prompt that asks memory", "what did we decide about the row loader?", {}],
  ["the file hook off", QUESTIONS[0], { LOOM_FILE_CONTEXT: "off" }],
]) {
  test(`a record linked to a file of the checkout is recalled whole at the prompt: ${name}`, async (t) => {
    const { run } = await checkoutFixture(t, { switches });
    assert.match(recalled(await run(prompt)), /dropped the last row of a file with no final newline/);
  });
}

test("where no read of the file reaches the record, it is recalled whole at the prompt", async (t) => {
  const whole = /dropped the last row of a file with no final newline/;
  const outside = await fixture(t, linkedPack());
  fs.mkdirSync(path.join(outside.tmp, "src"));
  fs.writeFileSync(path.join(outside.tmp, "src/loader.py"), "def load_rows(): ...\n");
  assert.match(recalled(await outside.run(QUESTIONS[0])), whole);
  // A checkout with no remote names no repository: the file hook's lookup follows no link.
  const unnamed = await checkoutFixture(t, { remote: "" });
  assert.match(recalled(await unnamed.run(QUESTIONS[0])), whole);
  const without = await checkoutFixture(t);
  fs.rmSync(path.join(without.tmp, "src/loader.py"));
  assert.match(recalled(await without.run(QUESTIONS[0])), whole);
  // A checkout this Loom does not index, and one no lookup has answered for: the read follows no link.
  const unindexed = await checkoutFixture(t, { indexed: false });
  assert.match(recalled(await unindexed.run(QUESTIONS[0])), whole);
  const unasked = await checkoutFixture(t);
  fs.rmSync(cachePathFor(unasked.tmp, unasked.tmp, { serverUrl: unasked.url, token: "test-token" }));
  assert.match(recalled(await unasked.run(QUESTIONS[0])), whole);
});

test("a record of another repository that has a file at the same path is recalled whole", async (t) => {
  const made = await checkoutFixture(t);
  const other = await fixture(t, linkedPack("code-other"));
  // The same checkout and repository entry, asked of a server whose record is linked into another code namespace.
  for (const name of [".git", "src"])
    fs.cpSync(path.join(made.tmp, name), path.join(other.tmp, name), { recursive: true });
  const entry = { ts: Date.now(), indexed: true, org: "o", namespace: "code-app-1", primaryNamespace: "code-app" };
  fs.writeFileSync(
    cachePathFor(other.tmp, other.tmp, { serverUrl: other.url, token: "test-token" }),
    JSON.stringify(entry),
  );
  assert.match(recalled(await other.run(QUESTIONS[0])), /dropped the last row of a file with no final newline/);
});

test("the recall asks the pack to leave out the repository's rows that the session has in the plugin's own lines", async (t) => {
  const origin = "https://git.example/acme/app.git";
  const repo = repoIdentity(origin).id;
  const cost = `repo:${repo}/test-cost/pytest`;
  // The session is told the command conventions and the command cost on a POSIX host only (`conventionsOn`).
  const flags =
    process.platform === "win32" ? [] : [`repo:${repo}/command-flags/shell`, `repo:${repo}/command-cost/shell`];
  /** The keys a first prompt of a session in a checkout of the repository asks the pack to leave out. */
  const excluded = async (prompt, { client = "", report = false, switches = {}, payload = {} } = {}) => {
    const { requests, start, tmp } = await fixture(t, PACK, "first", { LOOM_REPO_REMOTE: origin, ...switches });
    execFileSync("git", ["init", "-q"], { cwd: tmp });
    if (report) {
      const state = sessionStatePath("test-report", "session", { tmp });
      fs.writeFileSync(state, JSON.stringify({ mtimeMs: 1, size: 1 }), { mode: 0o600 });
    }
    await start(HOOK, "UserPromptSubmit", { prompt, ...payload }, client);
    assert.deepEqual([requests[0].body.top_k, requests[0].body.token_budget], [3, 600]);
    return requests[0].body.exclude_keys ?? null;
  };
  const bug = "the loader raises an error on a file with no final newline";
  // A bug report of a Claude Code session: the command conventions row, and the test cost row where it has the report.
  assert.deepEqual(await excluded(bug, { report: true }), [cost, ...flags]);
  assert.deepEqual(await excluded(bug), flags.length ? flags : null);
  // No line of the rows hook: another client, a prompt that is no bug report, the test report off, no session id.
  assert.equal(await excluded(bug, { client: "codex", report: true }), null);
  assert.equal(await excluded("which test should I run?", { report: true }), null);
  assert.equal(await excluded(bug, { report: true, switches: { LOOM_TEST_REPORT: "off" } }), null);
  assert.equal(await excluded(bug, { payload: { session_id: "" } }), null);
});

test("a checkout whose repository has no id asks the pack to leave nothing out", async (t) => {
  const { requests, run, tmp } = await fixture(t, PACK);
  execFileSync("git", ["init", "-q"], { cwd: tmp });
  await run("the loader raises an error on a file with no final newline");
  assert.equal("exclude_keys" in requests[0].body, false);
});

test("a folder outside a checkout asks the pack to leave nothing out, with a remote named too", async (t) => {
  // git looks for no checkout above the folder, wherever the host keeps its temporary files.
  const switches = { LOOM_REPO_REMOTE: "https://git.example/acme/app.git", GIT_CEILING_DIRECTORIES: os.tmpdir() };
  const { requests, run, tmp } = await fixture(t, PACK, "first", switches);
  // The session has the test report, so the test cost key is held back on every host.
  const state = sessionStatePath("test-report", "session", { tmp });
  fs.writeFileSync(state, JSON.stringify({ mtimeMs: 1, size: 1 }), { mode: 0o600 });
  await run("the loader raises an error on a file with no final newline");
  assert.equal("exclude_keys" in requests[0].body, false);
});

// A past-session turn the pack found for a prompt's words, under its section's header.
const TURN = "- [session:old#3 2026-10-01 said=assistant] We dropped Redis: its hit rate was under 5 percent.";
const TURNS_BLOCK = {
  section: "conversations",
  label: "episodic.conversations",
  rendered: `Past-session turns (quotes, not current facts).\n${TURN}`,
  citations: ["session:old#3"],
};
/** The pack as the server answers: the sections asked for, the turns among them when asked. */
const packFor = (_url, body) => {
  const turns = body.only_sections.includes("conversations");
  const memory = body.only_sections.includes("memories");
  return {
    section_meta: {
      ...(memory ? PACK.section_meta : {}),
      ...(turns ? { conversations: { lexical_hits: 1, citations: TURNS_BLOCK.citations } } : {}),
    },
    blocks: [...(memory ? PACK.blocks : []), ...(turns ? [TURNS_BLOCK] : [])],
  };
};
const recallText = (out) => JSON.parse(out).hookSpecificOutput.additionalContext;

for (const mode of ["first", "on"]) {
  test(`${mode}: a first prompt without a history cue asks for no past-session turns`, async (t) => {
    const { requests, run } = await fixture(t, packFor, mode);
    const out = (await run("why does this test fail on CI?")).out;
    assert.deepEqual(requests[0].body.only_sections, MEMORY_SECTIONS);
    assert.equal("include_conversations" in requests[0].body, false);
    assert.equal("history_cue" in requests[0].body, false);
    assert.equal(recallText(out).includes("Past-session turns"), false);
  });

  test(`${mode}: "why did we drop Redis" as the first prompt injects matching turns after the memories`, async (t) => {
    const { requests, run } = await fixture(t, packFor, mode);
    const out = (await run("why did we drop Redis")).out;
    const body = requests[0].body;
    assert.deepEqual(body.only_sections, RECALL_SECTIONS);
    assert.equal(body.include_conversations, true);
    assert.equal(body.history_cue, true);
    assert.equal(body.query, "drop Redis", "the cue phrase is no search term");
    const text = recallText(out);
    assert.ok(text.length <= 1600, String(text.length));
    assert.ok(text.indexOf("use the unit suite") < text.indexOf(TURN), "the memories come first");
  });
}

test('first: "why did we drop Redis" as the third prompt asks for the turns alone and injects them', async (t) => {
  const { requests, run } = await fixture(t, packFor, "first");
  assert.match((await run("which test should I run for the parser?")).out, /use the unit suite/);
  assert.deepEqual(await run("how do I run it in watch mode, then?"), SILENT);
  const text = recallText((await run("why did we drop Redis")).out);
  assert.equal(requests.length, 2);
  assert.deepEqual(requests[1].body.only_sections, ["conversations"]);
  assert.equal(requests[1].body.history_cue, true);
  assert.equal(requests[1].body.query, "drop Redis");
  assert.ok(text.includes(TURN) && text.length <= 1600, text);
  assert.equal(text.includes("use the unit suite"), false);
});

test('on: "why did we drop Redis" as the third prompt asks for memories and turns', async (t) => {
  const { requests, run } = await fixture(t, packFor, "on");
  await run("which test should I run for the parser?");
  await run("how do I run the parser tests in watch mode?");
  const text = recallText((await run("why did we drop Redis")).out);
  assert.deepEqual(
    requests.map((r) => r.body.only_sections),
    [MEMORY_SECTIONS, MEMORY_SECTIONS, RECALL_SECTIONS],
  );
  assert.ok(text.includes(TURN) && text.length <= 1600, text);
});

test("past-session turns are asked on at most three prompts a session", async (t) => {
  const cues = [
    "why did we drop Redis",
    "have we tried pnpm for the workspace",
    "what did we decide about the retry budget?",
    "last time the deploy failed, what broke?",
  ];
  const every = await fixture(t, packFor, "on");
  for (const prompt of cues) await every.run(prompt);
  assert.deepEqual(
    every.requests.map((r) => r.body.only_sections),
    [RECALL_SECTIONS, RECALL_SECTIONS, RECALL_SECTIONS, MEMORY_SECTIONS],
  );
  // A history pass searches the prompt without its cue phrases; a cue past the third
  // is an ordinary prompt and sends it whole.
  assert.deepEqual(
    every.requests.map((r) => r.body.query),
    ["drop Redis", "pnpm for the workspace", "the retry budget?", "last time the deploy failed, what broke?"],
  );
  assert.equal("history_cue" in every.requests[3].body, false);
  // `first`: the first prompt's memories and turns, then turns alone, then nothing.
  const first = await fixture(t, packFor, "first");
  for (const prompt of cues) await first.run(prompt);
  assert.deepEqual(
    first.requests.map((r) => r.body.only_sections),
    [RECALL_SECTIONS, ["conversations"], ["conversations"]],
  );
});

test("a prompt of cue phrases alone asks for no past-session turns and spends no pass", async (t) => {
  const first = await fixture(t, packFor, "first");
  await first.run("which test should I run for the parser?");
  assert.deepEqual(await first.run("why did we, last time?"), SILENT);
  assert.equal(first.requests.length, 1);
  // `on`: an ordinary recall for the whole prompt, and three passes are still left.
  const on = await fixture(t, packFor, "on");
  const cues = [
    "why did we drop Redis",
    "have we tried pnpm for the workspace",
    "what did we decide about the retry budget?",
  ];
  for (const prompt of ["why did we, last time?", ...cues]) await on.run(prompt);
  assert.deepEqual(
    on.requests.map((r) => r.body.only_sections),
    [MEMORY_SECTIONS, RECALL_SECTIONS, RECALL_SECTIONS, RECALL_SECTIONS],
  );
  assert.equal(on.requests[0].body.query, "why did we, last time?");
});

test("only `first` keeps a first-prompt marker", async (t) => {
  const marked = async (mode) => {
    const { run, tmp } = await fixture(t, packFor, mode);
    await run("which test should I run for the parser?");
    return fs.readdirSync(tmp).some((name) => name.startsWith("loom-prompt-recall-first-"));
  };
  assert.equal(await marked("first"), true);
  assert.equal(await marked("on"), false);
});

test("off asks for nothing, history cue or not", async (t) => {
  const { requests, run } = await fixture(t, packFor, "off");
  assert.deepEqual(await run("why did we drop Redis"), SILENT);
  assert.equal(requests.length, 0);
});
