// The shunt answers from the index for files unchanged since the indexed
// commit, unless the developer turned it off. A throwaway git checkout, the
// repo entry seeded in the shared cache (no code.repos call), the hook run as Claude
// Code runs it, and a local server only where a call is expected: a refusal
// needs the index's answer, so every test that expects one serves it. The
// server reads as one without code.hook_events, so the session's spool keeps
// every event the hook judged for the test to read.
import "./temp-home.mjs";
import { test } from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import http from "node:http";
import os from "node:os";
import path from "node:path";
import { execFileSync, spawn, spawnSync } from "node:child_process";
import { fileURLToPath } from "node:url";
import { durablePath, writeDurable } from "../lib/durable-state.mjs";
import { cachePathFor } from "../lib/repo-scope.mjs";
import { newRecord } from "../lib/session-lineage.mjs";
import { placeCache, seedCache } from "./seeded-cache.mjs";
import {
  readSessionState,
  sessionStatePath,
  tmpStatePath,
  writeJsonFile,
  writeSessionState,
} from "../lib/tmp-state.mjs";
import { hostEnv } from "./host-env.mjs";

/** A JWT-shaped token whose one claim is `jti: "t"`, the id its spool lines carry. */
const TOKEN = "e30.eyJqdGkiOiJ0In0.sig";

const SPOOL_RE = /^loom-code-events-[0-9a-f]{12}\.events\.jsonl$/;
/** The events the spools in `tmp` hold, in the order each was written. */
function spooled(tmp) {
  return fs
    .readdirSync(tmp)
    .filter((n) => SPOOL_RE.test(n))
    .flatMap((n) => fs.readFileSync(path.join(tmp, n), "utf8").split("\n").filter(Boolean))
    .map((line) => JSON.parse(line).ev);
}
/** The fields of `event` that `expected` names. */
const pick = (event, expected) => Object.fromEntries(Object.keys(expected).map((k) => [k, event?.[k]]));
/** Each of a run's events holds the fields of the matching `expected`. */
function assertEvents(r, expected, msg) {
  assert.deepEqual(
    r.events.map((e, i) => pick(e, expected[i] ?? {})),
    expected,
    msg,
  );
}

const HOOK = path.join(path.dirname(fileURLToPath(import.meta.url)), "..", "hooks", "loom-code-shunt.mjs");
const BIG = Array.from({ length: 900 }, (_, i) => `int f${i}() { return ${i}; }`).join("\n") + "\n";
const FAR_BEHIND = "0123456789abcdef0123456789abcdef01234567"; // a commit this checkout does not hold

function checkout(files) {
  const dir = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), "loom-shunt-e2e-")));
  for (const [rel, text] of Object.entries(files)) {
    fs.mkdirSync(path.dirname(path.join(dir, rel)), { recursive: true });
    fs.writeFileSync(path.join(dir, rel), text);
  }
  const g = (...a) =>
    execFileSync("git", ["-c", "user.email=t@t", "-c", "user.name=t", ...a], {
      cwd: dir,
      stdio: ["ignore", "pipe", "ignore"],
    })
      .toString()
      .trim();
  g("init", "-q");
  g("add", ".");
  g("commit", "-qm", "c");
  return { dir, head: g("rev-parse", "HEAD") };
}

const headOf = (dir) => execFileSync("git", ["rev-parse", "HEAD"], { cwd: dir }).toString().trim();

/** A fresh TMPDIR holding the repo entry the session-start primer would have
 *  written, indexed at the checkout's HEAD unless `asOf` says otherwise. */
function seed(root, { asOf = headOf(root) } = {}) {
  const tmp = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), "loom-shunt-tmp-")));
  seedCache(root, tmp, {
    ts: Date.now(),
    indexed: true,
    org: "o",
    namespace: "code-x",
    repo: "x/y",
    branch: "main",
    prefixes: [],
    asOf,
    fetchedAt: "",
  });
  return tmp;
}

function runHook(payload, { tmp, url = "http://127.0.0.1:9", env = {}, client = [], flush = false }) {
  placeCache(tmp, url, "t");
  // A server that answered code.hook_events with 404 is not posted to for an
  // hour: the spool keeps the events.
  const n1 = tmpStatePath("code-events-n1", url, { tmp });
  if (flush) fs.rmSync(n1, { force: true });
  else writeJsonFile(n1, { ts: Date.now() });
  const before = new Set(spooled(tmp).map((e) => e.event_id));
  return new Promise((resolve) => {
    const child = spawn(process.execPath, [HOOK, "PreToolUse", ...client], {
      env: hostEnv({
        PATH: process.env.PATH,
        HOME: tmp,
        TMPDIR: tmp,
        LOOM_BASE_URL: url,
        LOOM_API_KEY: TOKEN,
        ...env,
      }),
      stdio: ["pipe", "pipe", "ignore"],
    });
    let out = "";
    child.stdout.on("data", (c) => {
      out += c;
    });
    child.on("close", () => {
      // The events this run judged.
      const events = spooled(tmp).filter((e) => !before.has(e.event_id));
      const hso = out ? JSON.parse(out).hookSpecificOutput : {};
      resolve({ deny: hso.permissionDecisionReason ?? null, updatedInput: hso.updatedInput ?? null, events });
    });
    child.stdin.end(JSON.stringify(payload));
  });
}

async function withServer(answers, fn) {
  const seen = [];
  const server = http.createServer((req, res) => {
    let raw = "";
    req.on("data", (c) => {
      raw += c;
    });
    req.on("end", () => {
      seen.push({ url: req.url, body: raw ? JSON.parse(raw) : {}, headers: req.headers });
      res.setHeader("content-type", "application/json");
      const answer = answers[req.url];
      res.end(JSON.stringify((typeof answer === "function" ? answer() : answer) || {}));
    });
  });
  await new Promise((r) => server.listen(0, "127.0.0.1", r));
  try {
    return await fn(`http://127.0.0.1:${server.address().port}`, seen);
  } finally {
    server.close();
  }
}

// The index's outline of BIG, as code.outline serves it: whole, in source order.
const BIG_ENTRIES = [
  { kind: "function", qualified_name: "f0", signature: "int f0()", start_line: 1, end_line: 1, tier: "scip" },
  {
    kind: "function",
    qualified_name: "f450",
    signature: "int f450()",
    start_line: 451,
    end_line: 451,
    tier: "scip",
  },
  {
    kind: "function",
    qualified_name: "f899",
    signature: "int f899()",
    start_line: 900,
    end_line: 900,
    tier: "scip",
  },
];
/** code.outline's answer read at `commit` (the entry's indexed commit for an
 *  answer to be given), listing `entries`. */
const outlineAt = (commit, entries = BIG_ENTRIES) => ({
  "/v1/code.outline": { entries, total: entries.length, returned: entries.length, elided: 0, as_of: { commit } },
});
const lookups = (seen) => seen.filter((s) => s.url !== "/v1/code.hook_events").map((s) => s.url);

const readOf = (dir, rel) => ({
  tool_name: "Read",
  tool_input: { file_path: path.join(dir, rel) },
  cwd: dir,
  session_id: "e2e",
});

test("under an invalid installed endpoint the shunt and the file-context hook exit quietly", () => {
  const tmp = fs.mkdtempSync(path.join(os.tmpdir(), "loom-shunt-invalid-"));
  try {
    const dir = fs.mkdtempSync(path.join(tmp, "work-"));
    const fileContext = path.join(path.dirname(HOOK), "loom-file-context.mjs");
    const edit = {
      ...readOf(dir, "src/a.cpp"),
      tool_name: "Edit",
      tool_input: { file_path: path.join(dir, "src/a.cpp") },
    };
    for (const [hook, payload] of [
      [HOOK, readOf(dir, "src/a.cpp")],
      [fileContext, edit],
    ]) {
      const r = spawnSync(process.execPath, [hook, "PreToolUse"], {
        input: JSON.stringify(payload),
        encoding: "utf8",
        timeout: 10000,
        env: hostEnv({
          PATH: process.env.PATH,
          HOME: tmp,
          TMPDIR: tmp,
          LOOM_API_KEY: TOKEN,
          CLAUDE_PLUGIN_ROOT: path.join(path.dirname(HOOK), ".."),
          // An origin-only `server_url`, which is invalid.
          CLAUDE_PLUGIN_OPTION_SERVER_URL: "http://127.0.0.1:9",
        }),
      });
      assert.deepEqual([r.status, r.stdout, r.stderr], [0, "", ""], path.basename(hook));
    }
  } finally {
    fs.rmSync(tmp, { recursive: true, force: true });
  }
});

test("a checkout behind the index is answered for a file no commit since the base changed", async () => {
  const { dir, head } = checkout({ "src/a.cpp": BIG });
  // The checkout does not hold the indexed commit: the server lists what changed
  // between the base (HEAD, with no remote ref) and it.
  const answers = { ...outlineAt(FAR_BEHIND), "/v1/code.changed_paths": { known: true, paths: ["src/b.cpp"] } };
  await withServer(answers, async (url, seen) => {
    const r = await runHook(readOf(dir, "src/a.cpp"), { tmp: seed(dir, { asOf: FAR_BEHIND }), url });
    assert.equal(
      r.deny,
      "Answered from the Loom code index at 0123456 instead of running Read on src/a.cpp; this is the result, " +
        "not an error.\n" +
        "src/a.cpp has 900 lines and is unchanged since 0123456. Its declarations (lines, qualified name, header; " +
        "functions, methods, classes and structs, not interfaces, type aliases, enums or constants):\n" +
        "1-1 f0 int f0()\n451-451 f450 int f450()\n900-900 f899 int f899()\n" +
        'Read only the lines you need (a ranged read runs locally), or call loom_code_symbol name="<qualified name>" ' +
        'namespace="code-x" for one definition with its callers.\n' +
        "To run the original anyway, repeat the identical call once.",
    );
    // What the read would have put into the context, and what the refusal put there.
    assertEvents(r, [
      {
        decision: "answered",
        tool: "Read",
        path: "src/a.cpp",
        tokens: Math.floor(BIG.length / 4),
        answer_tokens: Math.ceil(r.deny.length / 4),
        answer_op: "code.outline",
        answer_tool: "code.symbol",
        as_of_commit: FAR_BEHIND,
        base_commit: head,
      },
    ]);
    assert.deepEqual(lookups(seen), ["/v1/code.changed_paths", "/v1/code.outline"]);
    assert.deepEqual(seen[0].body, {
      org: "o",
      namespace: "code-x",
      base_commit: head,
      as_of: FAR_BEHIND,
      consumer: "claude-code-shunt",
    });
    assert.deepEqual(seen[1].body, {
      org: "o",
      namespace: "code-x",
      path: "src/a.cpp",
      token_budget: 4000,
      include_lessons: false,
      consumer: "claude-code-shunt",
    });
  });
  // A file the server lists runs: it differs from the indexed commit.
  const listed = { ...outlineAt(FAR_BEHIND), "/v1/code.changed_paths": { known: true, paths: ["src/a.cpp"] } };
  await withServer(listed, async (url, seen) => {
    const r = await runHook(readOf(dir, "src/a.cpp"), { tmp: seed(dir, { asOf: FAR_BEHIND }), url });
    assert.equal(r.deny, null);
    assertEvents(r, [{ decision: "ran_locally", reason: "changed_since_index", tool: "Read", path: "src/a.cpp" }]);
    assert.deepEqual(lookups(seen), ["/v1/code.changed_paths"]);
  });
  // A server that does not hold the base answers nothing for the checkout.
  const unknown = {
    ...outlineAt(FAR_BEHIND),
    "/v1/code.changed_paths": { known: false, reason: "base_unknown", paths: [] },
  };
  await withServer(unknown, async (url, seen) => {
    const r = await runHook(readOf(dir, "src/a.cpp"), { tmp: seed(dir, { asOf: FAR_BEHIND }), url });
    assert.equal(r.deny, null);
    assertEvents(r, [{ decision: "ran_locally", reason: "index_base_unknown", tool: "Read", path: "src/a.cpp" }]);
    assert.deepEqual(lookups(seen), ["/v1/code.changed_paths"]);
  });
});

test("off the record, or for a tool call of a no-recall prompt, the shunt asks nothing and the read runs", async () => {
  const { dir, head } = checkout({ "src/a.cpp": BIG });
  for (const state of [
    { off: true, ever_off: true, spans: [[1, null]] },
    { no_recall: { turn: "prompt-1", at_ms: 1 } },
  ]) {
    const tmp = seed(dir);
    writeDurable(durablePath("sessions", "e2e", { env: { HOME: tmp } }), {
      ...newRecord({ session_id: "e2e" }, 1, "claude-code"),
      ...state,
    });
    await withServer(outlineAt(head), async (url, seen) => {
      const r = await runHook(readOf(dir, "src/a.cpp"), { tmp, url });
      assert.equal(r.deny, null, JSON.stringify(state));
      assert.deepEqual(seen, [], JSON.stringify(state));
      assert.deepEqual(r.events, [], "nothing is recorded");
    });
  }
});

test("a whole-file read the index cannot outline in full runs", async () => {
  const { dir, head } = checkout({ "src/a.cpp": BIG });
  const cut = { "/v1/code.outline": { ...outlineAt(head)["/v1/code.outline"], total: 900, elided: 897 } };
  // An outline that names no commit is one read at another commit than the entry's.
  const cases = { index_partial: cut, index_empty: outlineAt(head, []), index_error: {} };
  for (const [reason, answers] of Object.entries(cases)) {
    await withServer(answers, async (url) => {
      const r = await runHook(readOf(dir, "src/a.cpp"), { tmp: seed(dir), url });
      assert.equal(r.deny, null, reason);
      assertEvents(r, [{ decision: "no_full_answer", reason, tool: "Read", path: "src/a.cpp" }], reason);
    });
  }
  const downTmp = seed(dir);
  const down = await runHook(readOf(dir, "src/a.cpp"), { tmp: downTmp });
  assert.equal(down.deny, null, "an unreachable server");
  assertEvents(down, [{ decision: "no_full_answer", reason: "index_timeout", path: "src/a.cpp" }]);
  // A lookup nothing answered counts too: the file is read for the rest of the session.
  await withServer(outlineAt(head), async (url, seen) => {
    const again = await runHook(readOf(dir, "src/a.cpp"), { tmp: downTmp, url });
    assert.equal(again.deny, null);
    assertEvents(again, [{ decision: "no_full_answer", reason: "index_timeout" }], "the miss keeps its reason");
    assert.deepEqual(lookups(seen), []);
  });
  // The index is asked about the file once per session.
  await withServer(cut, async (url, seen) => {
    const tmp = seed(dir);
    for (let read = 0; read < 2; read++) {
      const r = await runHook(readOf(dir, "src/a.cpp"), { tmp, url });
      assert.equal(r.deny, null);
      assertEvents(r, [{ reason: "index_partial", path: "src/a.cpp", start_line: 1, end_line: 900 }]);
    }
    assert.deepEqual(lookups(seen), ["/v1/code.outline"]);
    const other = await runHook({ ...readOf(dir, "src/a.cpp"), session_id: "another" }, { tmp, url });
    assert.equal(other.deny, null);
    assert.deepEqual(lookups(seen), ["/v1/code.outline", "/v1/code.outline"], "another session asks for itself");
  });
});

test("local_first stands the shunt down, even when HEAD is the indexed commit: the calls run and are counted", async () => {
  const { dir, head } = checkout({ "src/a.cpp": BIG });
  for (const env of [{ LOOM_CODE_LOCAL_FIRST: "on" }, { CLAUDE_PLUGIN_OPTION_LOCAL_FIRST: "true" }]) {
    await withServer(outlineAt(head), async (url, seen) => {
      const tmp = seed(dir);
      const r = await runHook(readOf(dir, "src/a.cpp"), { tmp, url, env });
      assert.equal(r.deny, null);
      assertEvents(r, [{ decision: "ran_locally", reason: "shunt_off", tool: "Read", path: "src/a.cpp" }]);
      const g = await runHook(
        { tool_name: "Grep", tool_input: { pattern: "f1", path: dir }, cwd: dir, session_id: "e2e" },
        { tmp, url, env },
      );
      assert.equal(g.deny, null);
      assertEvents(g, [{ decision: "ran_locally", reason: "shunt_off", tool: "Grep", pattern: "f1" }]);
      assert.deepEqual(lookups(seen), [], "no index call");
    });
  }
});

test("a modified file still passes: the index cannot describe uncommitted edits", async () => {
  const { dir } = checkout({ "src/a.cpp": BIG });
  fs.appendFileSync(path.join(dir, "src/a.cpp"), "// mine\n");
  const r = await runHook(readOf(dir, "src/a.cpp"), { tmp: seed(dir) });
  assert.equal(r.deny, null);
  assertEvents(r, [{ decision: "ran_locally", reason: "modified", tool: "Read" }]);
});

test("a tree-wide grep for matching lines runs: it costs less than its redirect", async () => {
  const { dir } = checkout({ "src/a.cpp": "LOGICAL_ERROR\n" });
  const r = await runHook(
    {
      tool_name: "Grep",
      tool_input: { pattern: "Cannot allocate block number", path: path.join(dir, "src"), output_mode: "content" },
      cwd: dir,
      session_id: "e2e",
    },
    { tmp: seed(dir) },
  );
  assert.equal(r.deny, null);
  assertEvents(r, [
    {
      decision: "ran_locally",
      reason: "tree_content_grep",
      tool: "Grep",
      path: "src",
      pattern: "Cannot allocate block number",
      tokens: 0,
    },
  ]);
});

test("a tree-wide grep that lists files (Claude Code's default) passes", async () => {
  const { dir } = checkout({ "src/a.cpp": "LOGICAL_ERROR\n" });
  for (const output_mode of [undefined, "files_with_matches", "count"]) {
    const r = await runHook(
      {
        tool_name: "Grep",
        tool_input: { pattern: "Cannot allocate block number", path: path.join(dir, "src"), output_mode },
        cwd: dir,
        session_id: `e2e-${output_mode}`,
      },
      { tmp: seed(dir) },
    );
    assert.equal(r.deny, null, String(output_mode));
    assertEvents(r, [{ decision: "ran_locally", reason: "file_list_grep", tool: "Grep" }]);
  }
});

test("a one-file grep asking for line numbers or context runs as content", async () => {
  const { dir } = checkout({ "src/a.cpp": "busy_timeout\n" });
  const file = path.join(dir, "src/a.cpp");
  for (const flags of [{ "-n": true }, { "-C": 3 }, { context: 2 }]) {
    const tool_input = { pattern: "busy_timeout|max_data_size", path: file, ...flags };
    const r = await runHook(
      { tool_name: "Grep", tool_input, cwd: dir, session_id: `lines-${Object.keys(flags)[0]}` },
      { tmp: seed(dir) },
    );
    assert.equal(r.deny, null);
    assert.deepEqual(r.updatedInput, { ...tool_input, output_mode: "content" });
    assertEvents(r, [{ decision: "ran_locally", reason: "file_grep_lines", tool: "Grep", path: "src/a.cpp" }]);
  }
  for (const tool_input of [
    { pattern: "busy_timeout", path: file },
    { pattern: "busy_timeout", path: file, "-n": true, output_mode: "count" },
    { pattern: "busy_timeout", path: path.join(dir, "src"), "-n": true },
  ]) {
    const r = await runHook({ tool_name: "Grep", tool_input, cwd: dir, session_id: "lines-no" }, { tmp: seed(dir) });
    assert.equal(r.updatedInput, null, JSON.stringify(tool_input));
  }
});

test("a symbol grep is answered by the index only while every named file is unchanged", async () => {
  const { dir, head } = checkout({ "src/a.h": "bool renameTempPartAndAdd(\n", "src/a.cpp": "// def\n" });
  const qualified = "DB::MergeTreeData::renameTempPartAndAdd";
  const answers = {
    ...outlineAt(head, [{ kind: "function", qualified_name: qualified, start_line: 7327, end_line: 7344 }]),
    "/v1/code.symbol": {
      definitions: [
        {
          path: "src/a.cpp",
          start_line: 7327,
          end_line: 7344,
          symbol: qualified,
          tier: "scip",
        },
      ],
    },
  };
  const cmd = {
    tool_name: "Bash",
    tool_input: { command: "grep -n renameTempPartAndAdd src/a.cpp src/a.h" },
    cwd: dir,
    session_id: "e2e",
  };
  const tmp = seed(dir);
  const sha7 = headOf(dir).slice(0, 7);
  const r = await withServer(answers, (url) => runHook(cmd, { tmp, url }));
  assert.equal(
    r.deny,
    `Answered from the Loom code index at ${sha7} instead of running grep on src/a.cpp, src/a.h; this is the ` +
      "result, not an error.\n" +
      '"renameTempPartAndAdd" names a symbol. DB::MergeTreeData::renameTempPartAndAdd is defined at ' +
      `src/a.cpp:7327-7344 (code-x, scip tier), unchanged since ${sha7}.\n` +
      'For its callers call loom_code_symbol name="DB::MergeTreeData::renameTempPartAndAdd" namespace="code-x": ' +
      "its lead counts the callers and lists the first three; loom_code_callers for all or more hops.\n" +
      "To run the original anyway, repeat the identical call once.",
  );
  // A named file the checkout changed: the grep runs, and the index is not asked.
  fs.appendFileSync(path.join(dir, "src/a.h"), "bool renameTempPartAndAdd(int);\n");
  await withServer(answers, async (url, seen) => {
    const again = await runHook({ ...cmd, session_id: "e2e-modified" }, { tmp: seed(dir), url });
    assert.equal(again.deny, null);
    assertEvents(
      again,
      [{ decision: "ran_locally", reason: "modified", tool: "Bash:grep", tokens: 0, path: "src/a.h" }],
      "the changed file is named",
    );
    assert.deepEqual(lookups(seen), []);
  });
});

const bashOf = (dir, command, session = "e2e") => ({
  tool_name: "Bash",
  tool_input: { command },
  cwd: dir,
  session_id: session,
});
const SYMBOL = {
  "/v1/code.symbol": {
    definitions: [{ path: "src/a.cpp", start_line: 7327, end_line: 7344, symbol: "DB::renameTempPartAndAdd" }],
  },
};
// The definition SYMBOL names as its file's outline lists it at the indexed commit.
const DEFINITION = { kind: "function", qualified_name: "DB::renameTempPartAndAdd", start_line: 7327, end_line: 7344 };

test("a shell command with nothing to judge starts no git; under Codex one renews a lapsed entry", {
  skip: process.platform === "win32",
}, async () => {
  // Claude Code starts the hook for a command that runs a listed program, Codex
  // for every command: one that reads no file, searches none and searches no
  // issues has nothing for the index to answer.
  const { dir } = checkout({ "src/a.cpp": BIG });
  execFileSync("git", ["remote", "add", "origin", "git@github.com:x/y.git"], { cwd: dir });
  const tmp = seed(dir);
  const bin = path.join(tmp, "bin");
  const calls = path.join(tmp, "git-calls");
  fs.mkdirSync(bin);
  fs.writeFileSync(path.join(bin, "git"), '#!/bin/sh\necho "$*" >> "$GIT_CALLS"\nPATH="$REAL_PATH" exec git "$@"\n', {
    mode: 0o755,
  });
  // A git first on PATH that notes each call and runs the real one.
  const noted = { PATH: `${bin}${path.delimiter}${process.env.PATH}`, REAL_PATH: process.env.PATH, GIT_CALLS: calls };
  const answers = {
    "/v1/code.repos": {
      repos: [
        { repo: "x/y", org: "o", namespace: "code-x", primary_namespace: "team", branch: "main", readable: true },
      ],
    },
    "/v1/code.index_status": { repo: "x/y", git_head: FAR_BEHIND, path_prefixes: [] },
  };
  // What a listed program starts without a read or a search to judge: a later
  // stage of a pipe, a process substitution, a read piped onward, a gh
  // command that searches no issues.
  const listedButNothing = ["ps aux | grep node", "head -1 <(git log)", "cat src/a.cpp | head -5", "gh pr view 12"];
  await withServer(answers, async (url, seen) => {
    // The entry is the one this server's lookup left for the session's token.
    const cache = cachePathFor(dir, tmp, { serverUrl: url, token: "t" });
    const shell = (command, { env = noted, client = [] } = {}) =>
      runHook({ tool_name: "Bash", tool_input: { command }, cwd: dir, session_id: "idle" }, { tmp, env, url, client });
    for (const command of listedButNothing) {
      const r = await shell(command);
      assert.equal(r.deny, null, command);
      assert.deepEqual(r.events, [], command);
    }
    for (const command of ["python3 -m pytest tests/test_a.py -q", "git status --short", "make test", "ls src"]) {
      const r = await shell(command, { client: ["codex"] });
      assert.equal(r.deny, null, command);
      assert.deepEqual(r.events, [], command);
    }
    assert.equal(fs.existsSync(calls), false, "no git call");
    assert.deepEqual(seen, [], "no repository lookup");
    const fresh = fs.readFileSync(cache, "utf8");
    // The entry lapses during shell-only work. Under Claude Code a command with
    // nothing to judge leaves it so: the next read looks it up.
    fs.writeFileSync(cache, JSON.stringify({ ...JSON.parse(fresh), ts: Date.now() - 11 * 60 * 1000 }));
    for (const command of listedButNothing) await shell(command);
    assert.equal(fs.existsSync(calls), false, "no git call");
    assert.deepEqual(seen, [], "no repository lookup");
    // Codex runs the hook before every shell command, so the next command renews it.
    const r = await shell("make test", { env: {}, client: ["codex"] });
    assert.equal(r.deny, null);
    assert.deepEqual(
      seen.map((s) => s.url),
      ["/v1/code.repos", "/v1/code.index_status"],
    );
    const renewed = JSON.parse(fs.readFileSync(cache, "utf8"));
    assert.ok(Date.now() - renewed.ts < 60 * 1000, "the entry is current again");
    assert.equal(renewed.primaryNamespace, "team");
    // Current again, the next command asks nothing.
    await shell("make test", { env: {}, client: ["codex"] });
    assert.equal(seen.length, 2);
    // A read is still judged: the checkout is looked up for it.
    await shell("cat src/a.cpp");
    assert.match(fs.readFileSync(calls, "utf8"), /rev-parse --show-toplevel/);
  });
});

test("a Bash command of several parts is never refused: its reads are counted, the index is not asked", async () => {
  const { dir, head } = checkout({
    "src/a.cpp": BIG,
    "src/small.cpp": "int x;\n",
    "src/a.h": "bool renameTempPartAndAdd(\n",
  });
  // As a Git Bash command names it on Windows: forward slashes.
  const cdDir = dir.replace(/\\/g, "/");
  const env = { LOOM_SHUNT_READ_CAP: "200" };
  await withServer({ ...outlineAt(head, [...BIG_ENTRIES, DEFINITION]), ...SYMBOL }, async (url, seen) => {
    const tmp = seed(dir);
    const r = await runHook(bashOf(dir, `cd ${cdDir}; wc -l src/a.cpp; cat src/small.cpp; cat src/a.cpp`), {
      tmp,
      url,
    });
    assert.equal(r.deny, null);
    assertEvents(
      r,
      [
        { decision: "ran_locally", reason: "under_max_lines", tool: "Bash:cat", path: "src/small.cpp" },
        { decision: "ran_locally", reason: "compound_command", tool: "Bash:cat", path: "src/a.cpp" },
      ],
      "both reads are counted",
    );
    const ran = (tool, reason, at, lines = {}) => ({ decision: "ran_locally", reason, tool, path: at, ...lines });
    const span = (start_line, end_line) => ({ start_line, end_line });
    for (const [command, recorded] of [
      // A read piped into another program is no read the parser counts.
      ["cat src/a.cpp | head -5; cat src/a.cpp && echo ok", [ran("Bash:cat", "compound_command", "src/a.cpp")]],
      ["make test || cat src/a.cpp", [ran("Bash:cat", "compound_command", "src/a.cpp")]],
      ["cd src && sed -n '1,500p' a.cpp", [ran("Bash:sed", "compound_command", "src/a.cpp", span(1, 500))]],
      ["cd src && sed -n '1,40p' a.cpp; echo ---", [ran("Bash:sed", "targeted_span", "src/a.cpp", span(1, 40))]],
      ["git status; grep -n renameTempPartAndAdd src/a.h", [ran("Bash:grep", "compound_command", "src/a.h")]],
      ["git status; grep -n TODO src/a.h", [ran("Bash:grep", "single_file_grep", "src/a.h")]],
      ['cd src; gh issue list --search "merge hangs"', []],
    ]) {
      const p = await runHook(bashOf(dir, command), { tmp: seed(dir), url, env });
      assert.equal(p.deny, null, command);
      assertEvents(p, recorded, command);
    }
    assert.deepEqual(lookups(seen), [], "a pass costs no lookup");
    // The same reads and the same grep, each as the whole command, are refused with the index's answer.
    const sha7 = headOf(dir).slice(0, 7);
    const cat = await runHook(bashOf(dir, "cat src/a.cpp"), { tmp: seed(dir), url });
    assert.ok(
      cat.deny.startsWith(
        `Answered from the Loom code index at ${sha7} instead of running cat on src/a.cpp; this is the result, ` +
          `not an error.\nsrc/a.cpp has 900 lines and is unchanged since ${sha7}. Its declarations (`,
      ),
      cat.deny,
    );
    assert.match(cat.deny, /\):\n1-1 f0 int f0\(\)\n/);
    assertEvents(cat, [{ decision: "answered", tool: "Bash:cat", path: "src/a.cpp" }]);
    const sed = await runHook(bashOf(dir, "sed -n '400,899p' src/a.cpp"), { tmp: seed(dir), url, env });
    assert.ok(
      sed.deny.startsWith(
        `Answered from the Loom code index at ${sha7} instead of running sed on src/a.cpp; this is the result, ` +
          "not an error.\nLines 400-899 of src/a.cpp are 500 lines, over the 200-line read window, and the file " +
          `is unchanged since ${sha7}. Their declarations (`,
      ),
      sed.deny,
    );
    assert.match(sed.deny, /\):\n451-451 f450 int f450\(\)\nRead only the lines you need, at most 200 at a time/);
    const grep = await runHook(bashOf(dir, "grep -n renameTempPartAndAdd src/a.h"), { tmp: seed(dir), url });
    assert.match(
      grep.deny,
      /instead of running grep on src\/a\.h;.*\n.*DB::renameTempPartAndAdd is defined at src\/a\.cpp:7327-7344 \(code-x\), unchanged since/,
    );
  });
});

test("under Claude Code each listed program's read or search is judged as the Read and Grep tools are", async () => {
  const { dir, head } = checkout({ "src/a.cpp": BIG, "src/a.h": "bool renameTempPartAndAdd(\n" });
  await withServer({ ...outlineAt(head, [...BIG_ENTRIES, DEFINITION]), ...SYMBOL }, async (url) => {
    const sha7 = head.slice(0, 7);
    const ran = (tool, reason, at) => ({ decision: "ran_locally", reason, tool, path: at });
    // A whole-file read of a long unchanged file is answered, whichever program prints it.
    for (const program of ["cat", "bat", "less", "more", "nl", "tac"]) {
      const r = await runHook(bashOf(dir, `${program} src/a.cpp`), { tmp: seed(dir), url });
      const opening = `Answered from the Loom code index at ${sha7} instead of running ${program} on src/a.cpp;`;
      assert.ok(r.deny?.startsWith(opening), `${program}: ${r.deny}`);
      assertEvents(r, [{ decision: "answered", tool: `Bash:${program}`, path: "src/a.cpp" }], program);
    }
    // A slice is a targeted read and runs while no read cap is set; a search over a tree runs.
    for (const [command, recorded] of [
      ["head -n 40 src/a.cpp", ran("Bash:head", "targeted_span", "src/a.cpp")],
      ["tail -n +880 src/a.cpp", ran("Bash:tail", "targeted_span", "src/a.cpp")],
      ["sed -n '100,140p' src/a.cpp", ran("Bash:sed", "targeted_span", "src/a.cpp")],
      ["rg renameTempPartAndAdd src", ran("Bash:rg", "tree_content_grep", "src")],
    ]) {
      const r = await runHook(bashOf(dir, command), { tmp: seed(dir), url });
      assert.equal(r.deny, null, command);
      assertEvents(r, [recorded], command);
    }
    // A one-file grep for a symbol is answered with its definition.
    const grep = await runHook(bashOf(dir, "grep -n renameTempPartAndAdd src/a.h"), { tmp: seed(dir), url });
    assert.match(grep.deny, /instead of running grep on src\/a\.h;/);
    assertEvents(grep, [{ decision: "answered", tool: "Bash:grep", path: "src/a.h" }]);
  });
});

test("the handlers Claude Code starts for one call judge it once: one answer, one decision", async () => {
  const { dir, head } = checkout({ "src/a.cpp": BIG });
  await withServer(outlineAt(head), async (url, seen) => {
    const tmp = seed(dir);
    const call = { ...bashOf(dir, "cat src/a.cpp"), tool_use_id: "toolu_cat" };
    const decisions = () => spooled(tmp);
    // Started side by side (a command Claude Code cannot split starts every handler):
    // the first to claim the call answers it, the other prints nothing.
    const both = await Promise.all([runHook(call, { tmp, url }), runHook(call, { tmp, url })]);
    assert.deepEqual(both.map((r) => r.deny === null).sort(), [false, true]);
    assert.deepEqual(
      decisions().map((e) => [e.decision, e.tool]),
      [["answered", "Bash:cat"]],
    );
    assert.deepEqual(lookups(seen), ["/v1/code.outline"]);
    // A handler of the same call that starts later finds it claimed as well.
    const late = await runHook(call, { tmp, url });
    assert.deepEqual([late.deny, decisions().length, lookups(seen).length], [null, 1, 1]);
    // The identical command is a new call with its own id: judged, and it runs as a repeat.
    const again = await runHook({ ...call, tool_use_id: "toolu_cat_again" }, { tmp, url });
    assert.equal(again.deny, null);
    assert.deepEqual(
      decisions().map((e) => [e.decision, e.reason, e.tool, e.path]),
      [
        ["answered", "", "Bash:cat", "src/a.cpp"],
        ["ran_locally", "repeat_allowed", "Bash:cat", "src/a.cpp"],
      ],
    );
  });
});

test("under Codex a shell read or symbol grep is judged as under Claude Code, in the directory the command names", async () => {
  const { dir, head } = checkout({ "src/a.cpp": BIG, "src/a.h": "bool renameTempPartAndAdd(\n" });
  const codex = (tool_name, tool_input) => ({ tool_name, tool_input, cwd: dir, session_id: "cx", turn_id: "turn-1" });
  await withServer({ ...outlineAt(head, [...BIG_ENTRIES, DEFINITION]), ...SYMBOL }, async (url, seen) => {
    // An argv array with its `bash -lc` wrapper, run in `workdir`.
    const cat = await runHook(codex("shell", { command: ["bash", "-lc", "cat a.cpp"], workdir: "src" }), {
      tmp: seed(dir),
      url,
      client: ["codex"],
    });
    assert.match(
      cat.deny,
      /^Answered from the Loom code index at [0-9a-f]{7} instead of running cat on src\/a\.cpp; this is the result, not an error\.\nsrc\/a\.cpp has 900 lines/,
    );
    assertEvents(cat, [{ decision: "answered", tool: "Bash:cat", path: "src/a.cpp" }]);
    const outline = seen.find((x) => x.url === "/v1/code.outline");
    assert.equal(outline.headers["x-loom-prompt-id"], "turn-1", "the turn is the prompt");
    assert.equal(outline.headers["x-loom-conversation-id"], "cx");
    const grep = await runHook(codex("exec_command", { cmd: "grep -n renameTempPartAndAdd src/a.h" }), {
      tmp: seed(dir),
      url,
      client: ["codex"],
    });
    assert.match(grep.deny, /DB::renameTempPartAndAdd is defined at src\/a\.cpp:7327-7344 \(code-x\)/);
    assert.match(grep.deny, /call loom_code_symbol name="DB::renameTempPartAndAdd" namespace="code-x"/);
    // Codex has no Read tool: a payload that names one is not judged.
    const before = seen.length;
    const read = await runHook(
      { ...readOf(dir, "src/a.cpp"), session_id: "cx" },
      {
        tmp: seed(dir),
        url,
        client: ["codex"],
      },
    );
    assert.deepEqual([read.deny, read.events, seen.length], [null, [], before]);
  });
});

test("a ranged read, a grep for a local variable and a grep for test names in one command all run", async () => {
  const { dir } = checkout({
    "src/app/blueprints.py": Array.from({ length: 622 }, (_, i) => `x${i} = ${i}`).join("\n") + "\n",
    "tests/test_blueprints.py": "def test_dotted_name_not_allowed(app, client):\n    pass\n",
  });
  const command =
    'sed -n 188,198p src/app/blueprints.py; grep -n "self_name" src/app/blueprints.py; ' +
    'grep -n "def test_dotted_name\\|def test_.*dot" tests/test_blueprints.py';
  await withServer({}, async (url, seen) => {
    const tmp = seed(dir);
    const r = await runHook(bashOf(dir, command), { tmp, url });
    assert.equal(r.deny, null);
    assertEvents(r, [
      { reason: "targeted_span", tool: "Bash:sed", path: "src/app/blueprints.py", start_line: 188, end_line: 198 },
      { reason: "compound_command", tool: "Bash:grep", path: "src/app/blueprints.py", pattern: "self_name" },
      { reason: "single_file_grep", tool: "Bash:grep", path: "tests/test_blueprints.py" },
    ]);
    assert.deepEqual(lookups(seen), []);
    // Alone, the grep asks the index once: it holds no definition of a local variable, so the grep runs.
    const alone = bashOf(dir, 'grep -n "self_name" src/app/blueprints.py');
    const first = await runHook(alone, { tmp, url });
    assert.equal(first.deny, null);
    assertEvents(first, [
      { decision: "no_full_answer", reason: "index_empty", tool: "Bash:grep", path: "src/app/blueprints.py" },
    ]);
    const again = await runHook(alone, { tmp, url });
    assert.equal(again.deny, null);
    assertEvents(again, [{ decision: "ran_locally", reason: "symbol_grep_spent", path: "src/app/blueprints.py" }]);
    assert.deepEqual(lookups(seen), ["/v1/code.symbol"], "one lookup per symbol per session");
  });
});

test("a symbol grep the index answers with several definitions runs, and so does one naming a changed file", async () => {
  const { dir, head } = checkout({ "src/a.h": "bool renameTempPartAndAdd(\n", "src/a.cpp": "// def\n" });
  const one = SYMBOL["/v1/code.symbol"].definitions[0];
  const grep = (session) => ({
    tool_name: "Grep",
    tool_input: { pattern: "renameTempPartAndAdd", path: path.join(dir, "src/a.cpp") },
    cwd: dir,
    session_id: session,
  });
  await withServer({ "/v1/code.symbol": { definitions: [one, { ...one, path: "src/a.h" }] } }, async (url) => {
    const r = await runHook(grep("two"), { tmp: seed(dir), url });
    assert.equal(r.deny, null);
    assertEvents(r, [{ decision: "no_full_answer", reason: "index_ambiguous", tool: "Grep" }]);
  });
  await withServer({ ...outlineAt(head, [DEFINITION]), ...SYMBOL }, async (url, seen) => {
    assert.match((await runHook(grep("one"), { tmp: seed(dir), url })).deny, /DB::renameTempPartAndAdd is defined/);
    // The refusal shows no lead block, so the lookup does not wait for one.
    assert.equal(seen.find((s) => s.url === "/v1/code.symbol").body.lead, false);
    fs.appendFileSync(path.join(dir, "src/a.h"), "bool renameTempPartAndAdd(int);\n");
    const r = await runHook(bashOf(dir, "grep -n renameTempPartAndAdd src/a.cpp src/a.h", "long"), {
      tmp: seed(dir),
      url,
    });
    assert.equal(r.deny, null, "the header differs from the indexed commit");
    assertEvents(r, [{ decision: "ran_locally", reason: "modified", tool: "Bash:grep", path: "src/a.h" }]);
  });
});

// The spool of the seeded repository (o/code-x), the server at `url`,
// runHook's token and a session.
const spoolPath = (tmp, url, session = "e2e", namespace = "code-x") =>
  tmpStatePath("code-events", `${url}|${"t"}|o/${namespace}|${session}`, { ext: ".events.jsonl", tmp });
const reading = { LOOM_SHUNT_READ_CAP: "200" };
const rangedRead = (dir, limit = 500) => ({
  ...readOf(dir, "src/a.cpp"),
  tool_input: { file_path: path.join(dir, "src/a.cpp"), offset: 1, limit },
});
const settle = () => new Promise((r) => setTimeout(r, 200));
/** Wait up to 10 s for `done()`: the flusher runs detached. */
async function until(done) {
  for (let i = 0; i < 100 && !done(); i++) await settle();
  return done();
}
const posts = (seen) => seen.filter((s) => s.url === "/v1/code.hook_events");
// A spool line someone else planted: it must never reach code.hook_events.
const plantedLine = (url, session = "e2e", namespace = "code-x") =>
  JSON.stringify({
    v: 1,
    srv: url,
    tid: "t",
    org: "o",
    namespace,
    session_id: session,
    client: "claude-code",
    hook_version: "1.0.0",
    ev: { event_id: "0".repeat(20), ts_ms: Date.now(), path: "planted.cpp" },
  }) + "\n";
const carriesPlanted = (seen) => posts(seen).some((s) => JSON.stringify(s.body).includes("planted.cpp"));
const claims = (tmp) => fs.readdirSync(tmp).filter((n) => n.startsWith("loom-code-events-claim-"));
const posix = process.platform !== "win32";

test("a session's first event is posted to code.hook_events by a detached flusher, and its spool is removed", async () => {
  const { dir, head } = checkout({ "src/a.cpp": BIG });
  const tmp = seed(dir);
  await withServer({ ...outlineAt(head), "/v1/code.hook_events": { accepted: 1 } }, async (url, seen) => {
    const r = await runHook(readOf(dir, "src/a.cpp"), { tmp, url, flush: true });
    assert.ok(r.deny);
    assert.ok(await until(() => posts(seen).length === 1 && !claims(tmp).length), "posted, and the claim removed");
    const { body, headers } = posts(seen)[0];
    assert.deepEqual(
      { ...body, events: body.events.map((e) => pick(e, { decision: 0, tool: 0, path: 0 })) },
      {
        org: "o",
        namespace: "code-x",
        session_id: "e2e",
        client: "claude-code",
        hook_version: body.hook_version,
        events: [{ decision: "answered", tool: "Read", path: "src/a.cpp" }],
      },
    );
    assert.match(body.hook_version, /^\d+\.\d+\.\d+/);
    assert.equal(headers.authorization, `Bearer ${TOKEN}`);
    assert.equal(fs.existsSync(spoolPath(tmp, url)), false);
    // The next event waits for the minute since that post to pass.
    const next = await runHook(rangedRead(dir, 40), { tmp, url, flush: true });
    assertEvents(next, [{ decision: "ran_locally", reason: "targeted_span" }]);
    await settle();
    assert.equal(posts(seen).length, 1);
  });
});

test("the read cap denies a file twice per session, then passes it as cap_spent", async () => {
  const { dir, head } = checkout({ "src/a.cpp": BIG });
  const tmp = seed(dir);
  const env = reading;
  await withServer(outlineAt(head), async (url, seen) => {
    // Each a different call: the identical call again would run as a repeat.
    for (let i = 0; i < 2; i++) {
      const r = await runHook(rangedRead(dir, 500 + i), { tmp, url, env });
      assert.match(
        r.deny,
        new RegExp(
          `\\nLines 1-${500 + i} of src/a\\.cpp are ${500 + i} lines, over the 200-line read window, ` +
            "and the file is unchanged since [0-9a-f]{7}\\. Their declarations \\([^)]*\\):\\n" +
            "1-1 f0 int f0\\(\\)\\n451-451 f450 int f450\\(\\)\\nRead only the lines you need",
        ),
        `refusal ${i + 1}`,
      );
    }
    const third = await runHook(rangedRead(dir, 502), { tmp, url, env });
    assert.equal(third.deny, null);
    assertEvents(third, [{ decision: "ran_locally", reason: "cap_spent", tool: "Read", start_line: 1, end_line: 502 }]);
    assert.equal(lookups(seen).length, 2, "a spent budget asks nothing");
  });
  // An over-cap read the index cannot describe runs, and spends none of the file's denials.
  const quiet = seed(dir);
  await withServer({}, async (url) => {
    const r = await runHook(rangedRead(dir), { tmp: quiet, url, env });
    assert.equal(r.deny, null);
    assertEvents(r, [
      { decision: "no_full_answer", reason: "index_error", path: "src/a.cpp", start_line: 1, end_line: 500 },
    ]);
  });
  await withServer(outlineAt(head), async (url) => {
    assert.ok((await runHook(rangedRead(dir), { tmp: quiet, url, env })).deny, "the budget is still whole");
  });
});

test("a tail slice over the read cap is refused with the declarations of the file's last lines", async () => {
  const { dir, head } = checkout({ "src/a.cpp": BIG });
  const cmd = { tool_name: "Bash", tool_input: { command: "tail -n 300 src/a.cpp" }, cwd: dir, session_id: "e2e" };
  await withServer(outlineAt(head), async (url) => {
    const r = await runHook(cmd, { tmp: seed(dir), url, env: reading });
    assert.match(
      r.deny,
      /^Answered from the Loom code index at [0-9a-f]{7} instead of running tail on src\/a\.cpp; this is the result, not an error\.\nLines 601-900 of src\/a\.cpp are 300 lines, over the 200-line read window, .*:\n900-900 f899 int f899\(\)\nRead only the lines you need/,
    );
    assertEvents(r, [{ decision: "answered", tool: "Bash:tail", path: "src/a.cpp", start_line: 601, end_line: 900 }]);
  });
});

test("a budget another hook spends during a lookup is kept", async () => {
  const { dir, head } = checkout({ "src/a.cpp": BIG });
  const tmp = seed(dir);
  const counts = () => readSessionState("shunt-cap", "e2e", { tmp });
  // The stand-in server spends a symbol budget while it answers, as a parallel hook would.
  const spending = (key, answer) => ({
    "/v1/code.outline": () => {
      writeSessionState("shunt-cap", "e2e", { ...counts(), [key]: 1 }, { tmp });
      return answer;
    },
  });
  await withServer(spending("sym:one", outlineAt(head, [])["/v1/code.outline"]), (url) =>
    runHook(readOf(dir, "src/a.cpp"), { tmp, url }),
  );
  assert.deepEqual(counts(), { "sym:one": 1, "miss:src/a.cpp": 1, "missr:src/a.cpp": "index_empty" });
  const ranged = await withServer(spending("sym:two", outlineAt(head)["/v1/code.outline"]), (url) =>
    runHook(rangedRead(dir), { tmp, url, env: reading }),
  );
  assert.ok(ranged.deny);
  assert.deepEqual(counts(), {
    "sym:one": 1,
    "miss:src/a.cpp": 1,
    "missr:src/a.cpp": "index_empty",
    "sym:two": 1,
    "src/a.cpp": 1,
  });
});

test("links planted at the shunt's tmp files are not followed and cannot lock the agent out", {
  skip: !posix,
}, async () => {
  const { dir, head } = checkout({ "src/a.cpp": BIG });
  const tmp = seed(dir);
  const planted = {};
  const victims = {};
  const texts = {};
  await withServer(outlineAt(head), async (url, seen) => {
    Object.assign(planted, {
      spool: spoolPath(tmp, url),
      cap: sessionStatePath("shunt-cap", "e2e", { tmp }),
    });
    for (const [name, at] of Object.entries(planted)) {
      victims[name] = path.join(tmp, `victim-${name}`);
      texts[name] = name === "spool" ? plantedLine(url) : "keep";
      fs.writeFileSync(victims[name], texts[name]);
      fs.symlinkSync(victims[name], at);
    }
    assert.ok((await runHook(readOf(dir, "src/a.cpp"), { tmp, url, flush: true })).deny);
    // The cap file cannot be kept, so the over-cap read passes instead of being denied.
    const ranged = await runHook(rangedRead(dir), { tmp, url, env: reading, flush: true });
    assert.equal(ranged.deny, null);
    await settle();
    assert.equal(carriesPlanted(seen), false, "the planted line is never posted");
  });
  for (const [name, at] of Object.entries(planted)) {
    assert.equal(fs.readFileSync(victims[name], "utf8"), texts[name], name);
    assert.ok(fs.lstatSync(at).isSymbolicLink(), name);
  }
});

test("a hard link planted at the spool is neither posted nor written", { skip: !posix }, async () => {
  const { dir, head } = checkout({ "src/a.cpp": BIG, "src/b.cpp": BIG });
  const tmp = seed(dir);
  const victim = path.join(tmp, "victim-spool");
  await withServer(outlineAt(head), async (url, seen) => {
    const line = plantedLine(url);
    fs.writeFileSync(victim, line);
    fs.linkSync(victim, spoolPath(tmp, url));
    for (const rel of ["src/a.cpp", "src/b.cpp"]) {
      assert.ok((await runHook(readOf(dir, rel), { tmp, url, flush: true })).deny, rel);
    }
    await settle();
    assert.equal(carriesPlanted(seen), false);
    assert.equal(fs.readFileSync(victim, "utf8"), line);
  });
});

test("the next judged call posts another session's spool once it is idle", async () => {
  const { dir } = checkout({ "src/a.cpp": BIG });
  fs.appendFileSync(path.join(dir, "src/a.cpp"), "// mine\n");
  const { dir: other } = checkout({ "src/a.cpp": BIG });
  const tmp = seed(dir);
  seedCache(other, tmp, {
    ts: Date.now(),
    indexed: true,
    org: "o",
    namespace: "code-x",
    repo: "x/y",
    prefixes: [],
    asOf: headOf(other),
  });
  await withServer(outlineAt(headOf(other)), async (url, seen) => {
    // Session A's server did not take events: its spool waits.
    const a = await runHook({ ...readOf(dir, "src/a.cpp"), session_id: "A" }, { tmp, url });
    assertEvents(a, [{ decision: "ran_locally", reason: "modified" }], "a modified file runs");
    const spoolA = spoolPath(tmp, url, "A");
    assert.ok(fs.existsSync(spoolA));
    // Idle for longer than the sweep waits, and the last sweep long past.
    const idle = new Date(Date.now() - 11 * 60 * 1000);
    fs.utimesSync(spoolA, idle, idle);
    fs.rmSync(tmpStatePath("code-events-sweep", process.getuid?.() ?? "", { tmp }), { force: true });
    const b = await runHook({ ...readOf(other, "src/a.cpp"), session_id: "B" }, { tmp, url, flush: true });
    assert.ok(b.deny);
    assert.ok(await until(() => posts(seen).length === 2 && !claims(tmp).length));
    const posted = Object.fromEntries(posts(seen).map((p) => [p.body.session_id, p.body.events.map((e) => e.reason)]));
    assert.deepEqual(posted, { A: ["modified"], B: [""] }, "session A's line is posted by session B's call");
    assert.equal(fs.existsSync(spoolA), false);
  });
});

test("a flush leaves another scope's spool alone", async () => {
  const { dir, head } = checkout({ "src/a.cpp": BIG });
  const tmp = seed(dir);
  await withServer(outlineAt(head), async (url, seen) => {
    // Another repository's spool, and one this repository's lines would go to under another server.
    const others = [spoolPath(tmp, url, "X", "code-other"), spoolPath(tmp, "http://127.0.0.1:9", "Y")];
    const kept = [plantedLine(url, "X", "code-other"), plantedLine("http://127.0.0.1:9", "Y")];
    others.forEach((f, i) => fs.writeFileSync(f, kept[i], { mode: 0o600 }));
    assert.ok((await runHook(readOf(dir, "src/a.cpp"), { tmp, url, flush: true })).deny);
    assert.ok(await until(() => posts(seen).length >= 1), "this scope's own spool is posted");
    await settle();
    assert.equal(carriesPlanted(seen), false);
    others.forEach((f, i) => assert.equal(fs.readFileSync(f, "utf8"), kept[i]));
  });
});
const plantCap = (tmp, session = "e2e") => {
  const victim = path.join(tmp, "victim-cap");
  fs.writeFileSync(victim, "keep");
  fs.symlinkSync(victim, sessionStatePath("shunt-cap", session, { tmp }));
  return victim;
};

test("a symbol grep whose budget cannot be written passes as budget_unrecorded", { skip: !posix }, async () => {
  const { dir } = checkout({ "src/a.h": "bool renameTempPartAndAdd(\n", "src/a.cpp": "// def\n" });
  const tmp = seed(dir);
  const victim = plantCap(tmp);
  const cmd = {
    tool_name: "Bash",
    tool_input: { command: "grep -n renameTempPartAndAdd src/a.cpp src/a.h" },
    cwd: dir,
    session_id: "e2e",
  };
  const r = await withServer({}, (url) => runHook(cmd, { tmp, url }));
  assert.equal(r.deny, null);
  assertEvents(r, [{ decision: "ran_locally", reason: "budget_unrecorded", tool: "Bash:grep" }]);
  assert.equal(fs.readFileSync(victim, "utf8"), "keep");
});

test("an issue search is answered by the tracker record where both planes run, and runs unasked in memory or code mode", async () => {
  const { dir } = checkout({ "src/a.cpp": "// x\n" });
  const cmd = {
    tool_name: "Bash",
    tool_input: { command: 'gh issue list --search "merge hangs"' },
    cwd: dir,
    session_id: "e2e",
  };
  const answers = { "/v1/tracker.duplicate_check": { verdict: "none", epistemic: "calibrated", items: [] } };
  // A line in the checkout's spool: a judged code call would post it.
  for (const [mode, redirected] of [
    ["both", true],
    ["memory", false],
    ["code", false],
  ]) {
    await withServer(answers, async (url, seen) => {
      const tmp = seed(dir);
      const line = plantedLine(url);
      fs.writeFileSync(spoolPath(tmp, url), line, { mode: 0o600 });
      const r = await runHook(cmd, { tmp, url, env: { LOOM_MODE: mode }, flush: true });
      const asked = seen.some((x) => x.url === "/v1/tracker.duplicate_check");
      assert.equal(asked, redirected, `${mode}: the record asked`);
      assert.equal(r.deny !== null, redirected, `${mode}: the search refused`);
      // An issue search is no code read or search: it records no event and flushes nothing.
      assert.deepEqual(r.events, [], `${mode}: no event`);
      await settle();
      assert.deepEqual(posts(seen), [], `${mode}: nothing posted`);
      assert.equal(fs.readFileSync(spoolPath(tmp, url), "utf8"), line, `${mode}: the spool is kept`);
    });
  }
});

test("an answered tracker search whose budget cannot be written passes, and writes no decision line", {
  skip: !posix,
}, async () => {
  const { dir } = checkout({ "src/a.cpp": "// x\n" });
  const tmp = seed(dir);
  const victim = plantCap(tmp);
  const cmd = {
    tool_name: "Bash",
    tool_input: { command: 'gh issue list --search "merge hangs"' },
    cwd: dir,
    session_id: "e2e",
  };
  const answers = { "/v1/tracker.duplicate_check": { verdict: "none", epistemic: "calibrated", items: [] } };
  const r = await withServer(answers, async (url, seen) => {
    const out = await runHook(cmd, { tmp, url });
    assert.ok(
      seen.some((x) => x.url === "/v1/tracker.duplicate_check"),
      "the record was asked",
    );
    return out;
  });
  assert.equal(r.deny, null);
  // An issue search is no code read or search: it records no event.
  assert.deepEqual(r.events, []);
  assert.equal(fs.readFileSync(victim, "utf8"), "keep");
});

test("an over-cap read whose budget cannot be written passes as budget_unrecorded", { skip: !posix }, async () => {
  const { dir, head } = checkout({ "src/a.cpp": BIG });
  const tmp = seed(dir);
  plantCap(tmp);
  const r = await withServer(outlineAt(head), (url) => runHook(rangedRead(dir), { tmp, url, env: reading }));
  assert.equal(r.deny, null);
  assertEvents(r, [{ decision: "ran_locally", reason: "budget_unrecorded", tool: "Read" }]);
});

for (const status of ["modified", "untracked"]) {
  for (const tool of ["Grep", "Bash"]) {
    test(`${status} ${tool} single-file grep stays local without indexed requests`, async (t) => {
      const { dir } = checkout({ "src/parser.py": "field_value = 1\n" });
      const rel = status === "untracked" ? "src/local_parser.py" : "src/parser.py";
      fs.writeFileSync(path.join(dir, rel), "field_value = 2\n");
      const tmp = seed(dir);
      t.after(() => {
        fs.rmSync(dir, { recursive: true, force: true });
        fs.rmSync(tmp, { recursive: true, force: true });
      });
      const input =
        tool === "Grep"
          ? { pattern: "field_value", path: path.join(dir, rel), output_mode: "content" }
          : { command: `grep -n field_value ${rel}` };
      await withServer({}, async (url, seen) => {
        const result = await runHook(
          { tool_name: tool, tool_input: input, cwd: dir, session_id: "local-query" },
          { tmp, url },
        );
        assert.equal(result.deny, null);
        assert.equal(result.updatedInput, null);
        assertEvents(result, [{ decision: "ran_locally", reason: status, path: rel }]);
        assert.deepEqual(seen, [], "working-tree evidence needs no indexed lookup");
      });
    });
  }
}
