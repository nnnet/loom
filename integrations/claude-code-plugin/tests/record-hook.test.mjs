// The launcher: at a prompt, after a tool call, at Stop and at SessionEnd the
// host waits for a hand-off, not for a recording request; it also waits, in
// the same process, for the scripts whose answer it reads (a prompt's two
// lookups, a bug report's test cost and command conventions lines, a tool
// call's context and test line, the gates at Stop); before a compaction it
// waits for the records. Each case runs hooks/loom-record.mjs as the host
// does against a fake Loom that keeps its answers back until the test lets
// them go, so "the hook returned" and "the record arrived" are observed
// apart.
import "./temp-home.mjs";
import { test } from "node:test";
import assert from "node:assert/strict";
import { execFileSync, spawn } from "node:child_process";
import fs from "node:fs";
import http from "node:http";
import os from "node:os";
import path from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";
import { assertMode, hostEnv, withTmpdir } from "./host-env.mjs";
import { removeSandbox } from "./hook-sandbox.mjs";
import { RECORDERS, WAITED, mergedAnswer } from "../hooks/loom-record.mjs";
import { codeStashPath } from "../lib/after-tool.mjs";
import { placeCache, seedCache } from "./seeded-cache.mjs";
import { readRunState, recalledStashPath, writeRunBegun } from "../lib/run-hook.mjs";
import { appendChecks } from "../lib/run-checks.mjs";
import { venvPython } from "../lib/test-gate.mjs";
import { sessionStatePath, writeJsonFile } from "../lib/tmp-state.mjs";
import { JOURNAL_MAX_CHARS, appendTurn, journalPath } from "../lib/turn-journal.mjs";
import { durablePath, readDurable, writeDurable } from "../lib/durable-state.mjs";
import { OFF_GOAL, offAllows } from "../lib/off-record-gate.mjs";
import { newRecord } from "../lib/session-lineage.mjs";
import { agentLine, confirmationText } from "../lib/session-switches.mjs";
import { writeRecording } from "../lib/recording.mjs";

const root = path.join(path.dirname(fileURLToPath(import.meta.url)), "..");
const HOOK = path.join(root, "hooks", "loom-record.mjs");
const HEALTH = path.join(root, "hooks", "loom-namespace-health.mjs");
const SESSION = "record-session-1";
const TOKEN = [
  Buffer.from(JSON.stringify({ alg: "none" })).toString("base64url"),
  Buffer.from(JSON.stringify({ org: "acme", namespaces: ["agent-test"], sub: "tester" })).toString("base64url"),
  "signature",
].join(".");

/** A fake Loom that records each op as it arrives and answers none of them
 *  until `release()`, except the ops in `now`; `replies` is what an op
 *  answers when it has more to say than an empty result; `refuse(op, raw)`,
 *  a refusal `{status, body}` answered at once, or null; `notes` are the
 *  working-memory notes it was sent. `close()` drops whatever is still held. */
async function heldLoom({ replies = {}, now = [], refuse = () => null } = {}) {
  const ops = [];
  const bodies = [];
  const notes = [];
  const held = [];
  const sockets = new Set();
  let open = false;
  const answer = (res, op) => {
    res.writeHead(200, { "content-type": "application/json" });
    res.end(JSON.stringify(replies[op] || { rendered: "", results: [], repos: [] }));
  };
  const server = http.createServer((req, res) => {
    let sent = "";
    req.on("data", (chunk) => (sent += chunk));
    req.on("end", () => {
      const op = String(req.url).replace("/v1/", "");
      if (op === "working_memory.set") notes.push(JSON.parse(sent).content);
      ops.push(op);
      bodies.push({ op, raw: sent });
      const refusal = refuse(op, sent);
      if (refusal) {
        // A refusal may come late (`delayMs`).
        setTimeout(() => {
          res.writeHead(refusal.status, { "content-type": "application/json" });
          res.end(JSON.stringify(refusal.body));
        }, refusal.delayMs ?? 0);
      } else if (open || now.includes(op)) answer(res, op);
      else held.push([res, op]);
    });
  });
  server.on("connection", (s) => {
    sockets.add(s);
    s.on("close", () => sockets.delete(s));
  });
  await new Promise((r) => server.listen(0, "127.0.0.1", r));
  return {
    url: `http://127.0.0.1:${server.address().port}`,
    ops,
    bodies,
    notes,
    release() {
      open = true;
      for (const [res, op] of held.splice(0)) answer(res, op);
    },
    close: () =>
      new Promise((r) => {
        for (const s of sockets) s.destroy();
        server.close(() => r());
      }),
  };
}

function sandbox() {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "loom-record-hook-"));
  const box = { dir, home: path.join(dir, "home"), tmp: path.join(dir, "tmp"), cwd: path.join(dir, "work") };
  for (const d of [box.home, box.tmp, box.cwd]) fs.mkdirSync(d);
  execFileSync("git", ["init", "-q"], { cwd: box.cwd });
  box.transcript = path.join(dir, "session.jsonl");
  const lines = [
    { type: "user", uuid: "u1", message: { role: "user", content: "fix the flaky parser test please" } },
    {
      type: "assistant",
      uuid: "a0",
      message: {
        id: "m0",
        model: "claude-test",
        role: "assistant",
        content: [{ type: "tool_use", id: "t0", name: "Edit", input: { file_path: path.join(box.cwd, "parser.py") } }],
        usage: { input_tokens: 10, output_tokens: 5 },
      },
    },
    {
      type: "assistant",
      uuid: "a1",
      message: {
        id: "m1",
        model: "claude-test",
        role: "assistant",
        content: [{ type: "text", text: "Fixed: the parser test no longer depends on wall-clock time." }],
        usage: { input_tokens: 10, output_tokens: 5 },
      },
    },
  ];
  fs.writeFileSync(box.transcript, lines.map((l) => JSON.stringify(l)).join("\n") + "\n");
  return box;
}

function env(box, url, extra = {}) {
  placeCache(box.tmp, url, extra.LOOM_API_KEY ?? TOKEN);
  return hostEnv({
    PATH: process.env.PATH,
    HOME: box.home,
    TMPDIR: box.tmp,
    LOOM_BASE_URL: url,
    LOOM_API_KEY: TOKEN,
    LOOM_AUTO_SIGNUP: "off",
    // Longer than loom-run's round trip to a local fake: the conversation
    // hook is still waiting when the run closes.
    LOOM_CONV_SETTLE_MS: "300",
    // What a script throws in the launcher then reaches stderr, which the cases check.
    LOOM_HOOK_DEBUG: "on",
    ...extra,
  });
}

function codeMode(url) {
  return { CLAUDE_PLUGIN_OPTION_SERVER_URL: `${url}/mcp?toolset=coding&schema_profile=plugin&mode=code` };
}

/** Environment in which a detached copy of the launcher ends before it runs
 *  anything, as one killed at its start: whatever was handed to it stays. */
function dyingCopy(box) {
  const preload = path.join(box.dir, "die-as-copy.cjs");
  fs.writeFileSync(preload, "if (process.argv[4] && /loom-record\\.mjs$/.test(process.argv[1])) process.exit(1);\n");
  return { NODE_OPTIONS: `--require ${preload}` };
}

/** Environment in which a detached copy of the launcher starts only once
 *  `go()` is called: a copy the session's later hooks get ahead of. */
function heldCopy(box) {
  const preload = path.join(box.dir, "hold-copy.cjs");
  const gate = path.join(box.dir, "go");
  fs.writeFileSync(
    preload,
    `if (process.argv[4] && /loom-record\\.mjs$/.test(process.argv[1])) {
       const wait = new Int32Array(new SharedArrayBuffer(4));
       while (!require("node:fs").existsSync(${JSON.stringify(gate)})) Atomics.wait(wait, 0, 0, 20);
     }\n`,
  );
  return { env: { NODE_OPTIONS: `--require ${preload}` }, go: () => fs.writeFileSync(gate, "") };
}

/** The payloads handed off and not yet recorded. */
function handedOff(box) {
  return fs.readdirSync(box.tmp).filter((name) => name.startsWith("loom-record-"));
}

function payload(event, box, extra = {}) {
  return JSON.stringify({
    hook_event_name: event,
    session_id: SESSION,
    transcript_path: box.transcript,
    cwd: box.cwd,
    tool_name: "Bash",
    tool_input: { command: "npm test" },
    tool_response: { stdout: "ok" },
    reason: "exit",
    ...extra,
  });
}

/** Run the launcher (or `script`) with `args`; resolves {code, stdout,
 *  stderr} when it exits. `leaveOpen` is a host that writes the payload and
 *  never closes the hook's stdin. */
function runLauncher(args, hookEnv, stdin = "", { leaveOpen = false, script = HOOK } = {}) {
  return new Promise((resolve) => {
    const child = spawn(process.execPath, [script, ...args], { env: hookEnv, cwd: os.tmpdir() });
    let stdout = "";
    let stderr = "";
    child.stdout.on("data", (c) => (stdout += c));
    child.stderr.on("data", (c) => (stderr += c));
    child.on("close", (code) => resolve({ code, stdout, stderr }));
    if (leaveOpen) child.stdin.write(stdin);
    else child.stdin.end(stdin);
  });
}

/** Run the launcher as the host does. */
function runHook(event, box, url, extra) {
  return runLauncher([event], env(box, url, extra), payload(event, box));
}

async function until(pred, timeoutMs = 20000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline && !pred()) await new Promise((r) => setTimeout(r, 20));
  return pred();
}

async function arrived(loom, wanted, timeoutMs = 20000) {
  await until(() => wanted.every((op) => loom.ops.includes(op)), timeoutMs);
  assert.deepEqual(
    wanted.filter((op) => !loom.ops.includes(op)),
    [],
    `ops that never arrived; seen: ${loom.ops.join(", ")}`,
  );
}

/** Every handed-off payload has been recorded and its job file removed. */
function recorded(box) {
  return until(() => handedOff(box).length === 0);
}

/** Every handed-off payload is recorded and no flusher job is left to send. */
function quiet(box) {
  return until(() => !fs.readdirSync(box.tmp).some((name) => /^loom-(record|flush)-/.test(name)));
}

test("the launcher runs scripts that exist", () => {
  const waited = Object.values(WAITED).map((rows) => rows.map((row) => row.script));
  for (const names of [...Object.values(RECORDERS), ...waited]) {
    for (const name of names) assert.ok(fs.existsSync(path.join(root, "hooks", `${name}.mjs`)), name);
  }
});

test("a tool call's hook returns while the server has answered nothing, and the observation still arrives", async () => {
  const box = sandbox();
  const loom = await heldLoom();
  try {
    const r = await runHook("PostToolUse", box, loom.url);
    assert.deepEqual(r, { code: 0, stdout: "", stderr: "" });
    await arrived(loom, ["observe.record"]);
    // The payload stays on disk only while the scripts are at work on it.
    assert.ok(await until(() => handedOff(box).length === 0), `left behind: ${handedOff(box)}`);
  } finally {
    await loom.close();
    await removeSandbox(box);
  }
});

test("with no credential the launcher hands nothing off", async () => {
  const box = sandbox();
  const loom = await heldLoom();
  try {
    // A copy, had one been started, would die here and leave its job file.
    const r = await runHook("PostToolUse", box, loom.url, { ...dyingCopy(box), LOOM_API_KEY: "" });
    assert.deepEqual(r, { code: 0, stdout: "", stderr: "" });
    assert.deepEqual(fs.readdirSync(box.tmp), []);
  } finally {
    await loom.close();
    await removeSandbox(box);
  }
});

test("an invalid installed endpoint hands nothing off and leaves no file", async () => {
  const box = sandbox();
  const loom = await heldLoom();
  try {
    // An origin-only `server_url`, which is invalid.
    const invalid = { CLAUDE_PLUGIN_ROOT: root, CLAUDE_PLUGIN_OPTION_SERVER_URL: loom.url };
    for (const event of ["UserPromptSubmit", "PostToolUse", "PostToolUseFailure", "PreCompact", "Stop", "SessionEnd"]) {
      // The user's default: no hook debug output.
      const r = await runHook(event, box, loom.url, { ...invalid, LOOM_HOOK_DEBUG: "off" });
      assert.deepEqual([r.code, r.stdout, r.stderr], [0, "", ""], event);
    }
    await new Promise((resolve) => setTimeout(resolve, 300));
    assert.deepEqual(handedOff(box), []);
    assert.deepEqual(loom.ops, []);
  } finally {
    await loom.close();
    await removeSandbox(box);
  }
});

const LOOM_TOOL = "mcp__plugin_clickhouse-loom_loom__";
/** Tool calls by what they are to the capture script and the scripts the host waits for. */
const CALLS = {
  shellRead: { tool_name: "Bash", tool_input: { command: "grep -n combine parser.py | head -5" } },
  shellSlice: { tool_name: "Bash", tool_input: { command: "sed -n 1,40p parser.py" } },
  shellRun: { tool_name: "Bash", tool_input: { command: "npm test" } },
  read: (box) => ({ tool_name: "Read", tool_input: { file_path: path.join(box.cwd, "parser.py") } }),
  glob: { tool_name: "Glob", tool_input: { pattern: "**/*.py" } },
  fetch: { tool_name: "WebFetch", tool_input: { url: "https://example.com/" } },
  edit: (box) => ({ tool_name: "Edit", tool_input: { file_path: path.join(box.cwd, "parser.py") } }),
  meta: { tool_name: "TodoWrite", tool_input: { todos: [] } },
  toolSearch: { tool_name: "ToolSearch", tool_input: { query: "select:loom_code_search" } },
  memoryRead: {
    tool_name: `${LOOM_TOOL}loom_search`,
    tool_input: { query: "parser" },
    tool_response: { structuredContent: { memory: { results: [{ memory_key: "repo/decision/parser" }] } } },
  },
  codeAnswer: {
    tool_name: `${LOOM_TOOL}loom_code_search`,
    // The repository it answered for: an answer without one reports no outcome.
    tool_input: { query: "combine", namespace: "code-x" },
    tool_response: { structuredContent: { trace_run_id: "trace-1", results: [{ path: "parser.py" }] } },
  },
};
const callOf = (name, box) => (typeof CALLS[name] === "function" ? CALLS[name](box) : CALLS[name]);

test("a tool call that leaves nothing to add or record starts no copy and sends nothing", async () => {
  const box = sandbox();
  const loom = await heldLoom();
  loom.release();
  try {
    const nothing = {
      code: ["shellRead", "shellSlice", "read", "glob", "fetch", "meta", "toolSearch", "memoryRead"],
      memory: ["meta", "toolSearch"],
      both: ["meta", "toolSearch"],
    };
    for (const event of ["PostToolUse", "PostToolUseFailure"]) {
      for (const [mode, names] of Object.entries(nothing)) {
        for (const name of names) {
          // A copy, had one been started, would die here and leave its job file.
          const hookEnv = env(box, loom.url, { ...dyingCopy(box), LOOM_MODE: mode });
          const r = await runLauncher([event], hookEnv, payload(event, box, callOf(name, box)));
          assert.deepEqual(r, { code: 0, stdout: "", stderr: "" }, `${event} ${mode} ${name}`);
          assert.deepEqual(fs.readdirSync(box.tmp), [], `${event} ${mode} ${name}`);
        }
      }
    }
    assert.deepEqual(loom.ops, []);
  } finally {
    await loom.close();
    await removeSandbox(box);
  }
});

test("an edit and a shell command that may have written are handed to a copy with the memory plane, and to none in code mode", async () => {
  const box = sandbox();
  const loom = await heldLoom();
  loom.release();
  try {
    for (const name of ["edit", "shellRun"]) {
      for (const [mode, copies] of [
        ["code", 0],
        ["both", 1],
      ]) {
        // A copy dies at its start and leaves its job file.
        const hookEnv = env(box, loom.url, { ...dyingCopy(box), LOOM_MODE: mode });
        const r = await runLauncher(["PostToolUse"], hookEnv, payload("PostToolUse", box, callOf(name, box)));
        assert.deepEqual(r, { code: 0, stdout: "", stderr: "" }, `${mode} ${name}`);
        assert.equal(handedOff(box).length, copies, `${mode} ${name}`);
        for (const job of handedOff(box)) fs.rmSync(path.join(box.tmp, job));
      }
    }
  } finally {
    await loom.close();
    await removeSandbox(box);
  }
});

test("in code mode a session that holds a code answer still reports the read and the grep after it", async () => {
  const box = sandbox();
  const loom = await heldLoom();
  loom.release();
  const fire = (name) =>
    runLauncher(
      ["PostToolUse"],
      env(box, loom.url, { LOOM_MODE: "code" }),
      payload("PostToolUse", box, callOf(name, box)),
    );
  const outcomes = () => loom.ops.filter((op) => op === "code.outcome").length;
  try {
    // Before the answer a read is no outcome, and nothing is handed off.
    await fire("read");
    assert.deepEqual(fs.readdirSync(box.tmp), []);
    // The answer's trace is kept by the copy, with no request.
    assert.deepEqual(await fire("codeAnswer"), { code: 0, stdout: "", stderr: "" });
    assert.ok(await recorded(box));
    assert.ok(fs.existsSync(codeStashPath(SESSION, box.tmp)), "the trace is kept");
    assert.equal(outcomes(), 0);
    await fire("read");
    assert.ok(await until(() => outcomes() === 1), "the read of a returned path is reported");
    await fire("shellRead");
    assert.ok(await until(() => outcomes() === 2), "the grep after the answer is reported");
    // Each to the repository the answer was for, not the token's default namespace.
    const posted = loom.bodies.filter((b) => b.op === "code.outcome").map((b) => JSON.parse(b.raw));
    assert.deepEqual(
      posted.map((b) => [b.action, b.org, b.namespace, b.trace_run_id]),
      [
        ["opened_file", "", "code-x", "trace-1"],
        ["fell_back_grep", "", "code-x", "trace-1"],
      ],
    );
    assert.ok(await recorded(box));
    // A command that neither reads a returned path nor greps says nothing about the answer.
    await fire("shellSlice");
    assert.deepEqual(handedOff(box), []);
    assert.equal(outcomes(), 2);
  } finally {
    await loom.close();
    await removeSandbox(box);
  }
});

test("in code mode a read whose hook starts before the answer's copy has kept the trace is not handed off", async () => {
  const box = sandbox();
  const loom = await heldLoom();
  loom.release();
  const held = heldCopy(box);
  const fire = (name) =>
    runLauncher(
      ["PostToolUse"],
      env(box, loom.url, { ...held.env, LOOM_MODE: "code" }),
      payload("PostToolUse", box, callOf(name, box)),
    );
  const outcomes = () => loom.ops.filter((op) => op === "code.outcome").length;
  try {
    await fire("codeAnswer");
    assert.equal(handedOff(box).length, 1);
    // The answer's copy has not run: the session holds no trace, and the read leaves nothing to record.
    await fire("read");
    assert.equal(handedOff(box).length, 1);
    assert.ok(!fs.existsSync(codeStashPath(SESSION, box.tmp)));
    held.go();
    assert.ok(await recorded(box));
    await fire("read");
    assert.ok(await until(() => outcomes() === 1), "a read after the trace is kept is reported");
    assert.ok(await recorded(box));
  } finally {
    await loom.close();
    await removeSandbox(box);
  }
});

/** Environment in which a detached copy of the launcher notes that it started. */
function notedCopy(box) {
  const preload = path.join(box.dir, "note-copy.cjs");
  const note = path.join(box.dir, "copy-started");
  fs.writeFileSync(
    preload,
    `if (process.argv[4] && /loom-record\\.mjs$/.test(process.argv[1])) require("node:fs").writeFileSync(${JSON.stringify(note)}, "");\n`,
  );
  return { env: { NODE_OPTIONS: `--require ${preload}` }, started: () => fs.existsSync(note) };
}

test("the launcher hands a tool call to a copy where the capture script, started by the host itself, records something of it, and the copy records the same", async () => {
  // What the capture script leaves behind: its two requests, and the files it keeps for the session.
  const left = (box, loom) => ({
    ops: loom.ops.filter((op) => op === "observe.record" || op === "code.outcome").sort(),
    files: fs
      .readdirSync(box.tmp)
      .filter((name) => /^loom-(code-trace|recalled|capture-seen)-/.test(name))
      .sort(),
  });
  const same = (a, b) => JSON.stringify(a) === JSON.stringify(b);
  const cases = [];
  for (const mode of ["memory", "code", "both"]) {
    for (const name of Object.keys(CALLS)) cases.push({ mode, name, traced: false });
  }
  // A session that holds a code answer: the outcome of what follows it.
  for (const name of ["read", "shellRead", "shellSlice", "glob"]) cases.push({ mode: "code", name, traced: true });
  for (const { mode, name, traced } of cases) {
    const label = `${mode} ${name}${traced ? ", a code answer held" : ""}`;
    let alone;
    for (const script of [path.join(root, "hooks", "loom-capture.mjs"), HOOK]) {
      const box = sandbox();
      const loom = await heldLoom();
      loom.release();
      const copy = notedCopy(box);
      try {
        if (traced) {
          const held = [
            {
              ts: Date.now(),
              traceId: "trace-1",
              paths: ["parser.py"],
              abstained: false,
              org: "",
              namespace: "code-x",
            },
          ];
          writeJsonFile(codeStashPath(SESSION, box.tmp), held);
        }
        // The file context, the mentor hint, the test line and the blast radius are the
        // launcher's other scripts: off, the capture script's work is all there is to see.
        const hookEnv = env(box, loom.url, {
          ...copy.env,
          LOOM_MODE: mode,
          LOOM_FILE_CONTEXT: "off",
          LOOM_MENTOR_HINTS: "off",
          LOOM_TEST_GATE: "off",
          LOOM_BLAST_RADIUS: "off",
        });
        const stdin = payload("PostToolUse", box, callOf(name, box));
        const r = await runLauncher(["PostToolUse"], hookEnv, stdin, { script });
        assert.deepEqual(r, { code: 0, stdout: "", stderr: "" }, label);
        assert.ok(await quiet(box), label);
        if (script !== HOOK) {
          alone = left(box, loom);
          continue;
        }
        const records = alone.ops.length + alone.files.length - (traced ? 1 : 0) > 0;
        assert.equal(copy.started(), records, `${label}: a copy was started`);
        // The copy's requests leave after its job file is gone.
        if (records) await until(() => same(left(box, loom), alone));
        assert.deepEqual(left(box, loom), alone, label);
      } finally {
        await loom.close();
        await removeSandbox(box);
      }
    }
  }
});

test("a copy that dies before it records leaves its job file and no cursor, and the replay delivers it", async () => {
  const box = sandbox();
  const loom = await heldLoom();
  loom.release();
  try {
    // The gates run in the hook: without the audit, which a first Stop asks, they keep no state here.
    const r = await runHook("Stop", box, loom.url, { ...dyingCopy(box), LOOM_NAMESPACE_HEALTH: "off" });
    assert.deepEqual(r, { code: 0, stdout: "", stderr: "" });
    // The job file and nothing else: no cursor was written, so the next Stop
    // starts from the same turns. The run's live-state marker is the hook's
    // own write, made before the copy starts.
    const left = fs.readdirSync(box.tmp).filter((name) => !name.startsWith("loom-run-progress-"));
    assert.equal(left.length, 1, String(left));
    assert.match(left[0], /^loom-record-Stop-\d{13}-\d+\.json$/);
    const job = path.join(box.tmp, left[0]);
    assertMode(job, 0o600);
    assert.deepEqual(loom.ops, []);
    // The replay skills/loom-status/reference.md names for such a file.
    const replay = await runLauncher(["Stop", "-", job], env(box, loom.url));
    assert.deepEqual(replay, { code: 0, stdout: "", stderr: "" });
    await arrived(loom, ["observe.crystallize", "cost.record_turns", "working_memory.set", "conversation.append"]);
    assert.equal(loom.ops.filter((op) => op === "observe.crystallize").length, 1, "the dead copy sent nothing");
    assert.equal(fs.existsSync(job), false);
  } finally {
    await loom.close();
    await removeSandbox(box);
  }
});

test("one Stop hand-off carries every recording script's write", async () => {
  const box = sandbox();
  const loom = await heldLoom();
  try {
    // The audit a first Stop asks is a gate's, and the hook would wait for it.
    const r = await runHook("Stop", box, loom.url, { LOOM_NAMESPACE_HEALTH: "off" });
    assert.deepEqual(r, { code: 0, stdout: "", stderr: "" });
    await arrived(loom, ["observe.crystallize", "cost.record_turns", "working_memory.set", "conversation.append"]);
  } finally {
    await loom.close();
    await removeSandbox(box);
  }
});

test("PostToolUse notes a store write", async () => {
  // The log the session's start began (lib/store-writes.mjs): the launcher
  // appends a Loom save to it itself, and a failed save is not counted.
  const box = sandbox();
  const loom = await heldLoom();
  loom.release();
  const log = sessionStatePath("store-writes", SESSION, { ext: ".log", tmp: box.tmp });
  fs.writeFileSync(log, "v1 \n", { mode: 0o600 });
  try {
    const save = { tool_name: `${LOOM_TOOL}loom_memory_set`, tool_input: { memory_key: "k", value: "v" } };
    for (const extra of [save, { ...save, tool_response: { is_error: true } }]) {
      const r = await runLauncher(["PostToolUse"], env(box, loom.url), payload("PostToolUse", box, extra));
      assert.deepEqual(r, { code: 0, stdout: "", stderr: "" });
    }
    assert.ok(await quiet(box));
    assert.equal(fs.readFileSync(log, "utf8"), "v1 \nl\n");
  } finally {
    await loom.close();
    await removeSandbox(box);
  }
});

test("the SessionEnd close carries the session's store-write counts", async () => {
  // loom-run reads the log at SessionEnd (lib/store-writes.mjs): one Loom
  // save, and no native folder, so the native counts are not known.
  const box = sandbox();
  writeRunBegun(SESSION, `cc-${SESSION}`, { tmp: box.tmp });
  const log = sessionStatePath("store-writes", SESSION, { ext: ".log", tmp: box.tmp });
  fs.writeFileSync(log, "v1 \nl\n", { mode: 0o600 });
  const loom = await heldLoom();
  loom.release();
  try {
    const r = await runHook("SessionEnd", box, loom.url);
    assert.equal(r.code, 0, r.stderr);
    await arrived(loom, ["run.complete"]);
    const done = JSON.parse(loom.bodies.find((b) => b.op === "run.complete").raw);
    assert.deepEqual(done.metadata.store_writes, { client: "claude-code", loom: 1, native: null, harness: null });
    await quiet(box);
  } finally {
    await loom.close();
    await removeSandbox(box);
  }
});

const SEARCH = {
  abstain: false,
  retrieval_confidence: 0.6,
  retrieval_risk: "low",
  results: [
    { path: "src/Merge/Executor.h", start_line: 10, end_line: 40, symbol: "DB::Executor", kind: "class_skeleton" },
  ],
};
const PACK = {
  section_meta: { memories: { abstain: false, retrieval_confidence: 0.8 } },
  blocks: [
    { section: "memories", label: "recall.memories", rendered: "- use the unit suite", citations: ["memory:n/k"] },
  ],
};
const AUDIT = { namespace: "agent-test", findings: [{ code: "exact_key_store", severity: "critical", count: 12 }] };
const PROMPT = { prompt: "where are merges scheduled? Include our saved decision." };

/** Mark the sandbox's checkout as an indexed repository, as SessionStart's lookup does. */
function indexed(box) {
  const top = fs.realpathSync(box.cwd);
  seedCache(top, box.tmp, {
    ts: Date.now(),
    indexed: true,
    org: "acme",
    namespace: "code-x",
    repo: "x/y",
    prefixes: [],
  });
}

test("mergedAnswer: the scripts' context as one answer, in their order; none without any", () => {
  const answer = (text) => ({ hookSpecificOutput: { hookEventName: "UserPromptSubmit", additionalContext: text } });
  assert.deepEqual(
    mergedAnswer("UserPromptSubmit", [answer("code"), undefined, answer("memory")]),
    answer("code\nmemory"),
  );
  assert.deepEqual(mergedAnswer("UserPromptSubmit", [undefined, answer("memory")]), answer("memory"));
  assert.equal(mergedAnswer("UserPromptSubmit", [undefined, null]), null);
  assert.equal(mergedAnswer("UserPromptSubmit", []), null);
});

test("mergedAnswer: the host shows the switch's systemMessage, else the first script's", () => {
  const answer = (text) => ({ hookSpecificOutput: { hookEventName: "PostToolUse", additionalContext: text } });
  const notice = { systemMessage: "Docs are off." };
  assert.deepEqual(mergedAnswer("PostToolUse", [answer("code"), notice, { systemMessage: "later" }]), {
    systemMessage: "Docs are off.",
    ...answer("code"),
  });
  assert.deepEqual(mergedAnswer("PostToolUse", [undefined, notice]), notice, "a notice with no context");
});

test("mergedAnswer: the gates that hold a stop as one block, each reason on its own line", () => {
  const block = (reason) => ({ decision: "block", reason });
  assert.deepEqual(mergedAnswer("Stop", [block("run the tests"), null, block("fix the key")]), {
    decision: "block",
    reason: "run the tests\nfix the key",
  });
  assert.deepEqual(mergedAnswer("Stop", [undefined, block("fix the key")]), block("fix the key"));
  assert.equal(mergedAnswer("Stop", [null, undefined, null]), null);
});

/** The install option that turns the prompt's code pointers on. */
const POINTERS = { CLAUDE_PLUGIN_OPTION_PROMPT_PACK: "true" };

test("a prompt's hook prints what both lookups found and waits for neither the run's open nor the audit", async () => {
  const box = sandbox();
  indexed(box);
  const loom = await heldLoom({
    replies: { "code.search": SEARCH, "context.pack": PACK },
    now: ["code.search", "context.pack"],
  });
  try {
    const r = await runLauncher(
      ["UserPromptSubmit"],
      env(box, loom.url, POINTERS),
      payload("UserPromptSubmit", box, PROMPT),
    );
    assert.equal(r.code, 0);
    assert.equal(r.stderr, "");
    const out = JSON.parse(r.stdout).hookSpecificOutput;
    assert.equal(out.hookEventName, "UserPromptSubmit");
    // One answer: the code pointers, then the recalled memory.
    assert.match(out.additionalContext, /src\/Merge\/Executor\.h:10-40 DB::Executor[\s\S]*\n[\s\S]*use the unit suite/);
    // The hook is back and the server has answered neither recording call.
    await arrived(loom, ["run.begin", "namespace.audit"]);
    // A SessionEnd or a second prompt that comes now finds the begin to ask again.
    const state = withTmpdir(box.tmp, () => readRunState(SESSION));
    assert.equal(state.attempted, true);
    assert.equal(state.body.run_id, `cc-${SESSION}`);
    loom.release();
    assert.ok(await recorded(box), `left behind: ${handedOff(box)}`);
  } finally {
    await loom.close();
    await removeSandbox(box);
  }
});

const FOR_FILE = { total: 1, rendered: "- [decision] f stays pure: the cache keys on its result" };
const TEST_GATE = {
  tests: [{ test_path: "tests/test_app.py", why: "stem_partner", run: "pytest tests/test_app.py" }],
  untested: [],
};

/** Commit a source file and its test in the sandbox's checkout, then change
 *  the source file: what a session's shell command finds after an edit. */
function changedCheckout(box) {
  const git = (...a) =>
    execFileSync("git", ["-c", "user.email=t@t", "-c", "user.name=t", ...a], { cwd: box.cwd, stdio: "ignore" });
  for (const d of ["src", "tests"]) fs.mkdirSync(path.join(box.cwd, d));
  fs.writeFileSync(path.join(box.cwd, "src", "app.py"), "def f():\n    return 0\n");
  fs.writeFileSync(path.join(box.cwd, "tests", "test_app.py"), "def test_f():\n    assert True\n");
  // The checkout runs its tests with pytest, so a test line names the command.
  fs.writeFileSync(path.join(box.cwd, "pytest.ini"), "[pytest]\n");
  git("add", "-A");
  git("commit", "-qm", "base");
  fs.writeFileSync(path.join(box.cwd, "src", "app.py"), "def f():\n    return 1\n");
  // An interpreter of the checkout's own, untracked: the line needs one whatever the host has.
  const python = venvPython(path.join(box.cwd, ".venv"));
  fs.mkdirSync(path.dirname(python), { recursive: true });
  fs.writeFileSync(python, "");
}

const context = (r) => JSON.parse(r.stdout).hookSpecificOutput.additionalContext;

test("after a shell command one hook prints the file's memory and its test line, each as the script alone prints it", async () => {
  const box = sandbox();
  changedCheckout(box);
  indexed(box);
  const loom = await heldLoom({ replies: { "memory.for_file": FOR_FILE, "code.test_gate": TEST_GATE } });
  loom.release();
  // A command that reads the file and then changes it.
  const read = (session, command = "cat src/app.py; sed -i s/0/1/ src/app.py") =>
    payload("PostToolUse", box, { session_id: session, tool_input: { command } });
  const alone = (name, session) =>
    runLauncher(["PostToolUse"], env(box, loom.url), read(session), {
      script: path.join(root, "hooks", `${name}.mjs`),
    });
  try {
    const r = await runLauncher(["PostToolUse"], env(box, loom.url), read("launcher"));
    assert.equal(r.code, 0);
    assert.equal(r.stderr, "");
    const out = JSON.parse(r.stdout);
    assert.deepEqual(Object.keys(out), ["hookSpecificOutput"]);
    assert.equal(out.hookSpecificOutput.hookEventName, "PostToolUse");
    // The scripts as hooks of their own, as another wiring starts them.
    const memory = context(await alone("loom-file-context", "alone"));
    const tests = context(await alone("loom-test-gate", "alone"));
    assert.match(memory, /f stays pure/);
    assert.match(tests, /tests\/test_app\.py/);
    assert.equal(context(r), `${memory}\n${tests}`);
    assert.ok(await recorded(box), `left behind: ${handedOff(box)}`);
    // Index only: the test line alone, and nothing asked of or sent to memory.
    const before = loom.ops.length;
    const code = await runLauncher(["PostToolUse"], env(box, loom.url, codeMode(loom.url)), read("code-mode"));
    assert.equal(code.stderr, "");
    assert.equal(context(code), tests);
    assert.ok(await recorded(box), `left behind: ${handedOff(box)}`);
    assert.deepEqual([...new Set(loom.ops.slice(before))], ["code.test_gate"]);
    // A command that only reads changed no file: its result carries the file's
    // memory alone, and in code mode the hook loads no script and asks nothing.
    const asked = loom.ops.length;
    const onlyReads = await runLauncher(["PostToolUse"], env(box, loom.url), read("only-reads", "cat src/app.py"));
    assert.equal(onlyReads.stderr, "");
    assert.equal(context(onlyReads), memory);
    assert.ok(await recorded(box), `left behind: ${handedOff(box)}`);
    assert.ok(!loom.ops.slice(asked).includes("code.test_gate"), loom.ops.slice(asked).join(", "));
    const quietFrom = loom.ops.length;
    const codeReads = await runLauncher(
      ["PostToolUse"],
      env(box, loom.url, codeMode(loom.url)),
      read("code-only-reads", "cat src/app.py"),
    );
    assert.deepEqual(codeReads, { code: 0, stdout: "", stderr: "" });
    assert.ok(await recorded(box), `left behind: ${handedOff(box)}`);
    // Code mode records no observation: one that arrives now is the read's before it,
    // which its copy sends without waiting for the answer.
    assert.deepEqual(
      loom.ops.slice(quietFrom).filter((op) => op !== "observe.record"),
      [],
    );
  } finally {
    await loom.close();
    await removeSandbox(box);
  }
});

/** Environment in which a request for one of `ops` does not end at its
 *  bound: what a script's own bounds do not cover. */
function unboundedOp(box, ...ops) {
  const preload = path.join(box.dir, "unbounded-op.cjs");
  fs.writeFileSync(
    preload,
    `const http = require("node:http");
     const real = http.request;
     const unbounded = ${JSON.stringify(ops.map((op) => `/v1/${op}`))};
     http.request = (url, ...rest) => {
       const sent = real(url, ...rest);
       // The bound ends a request by destroying it.
       if (unbounded.some((op) => String(url).endsWith(op))) sent.destroy = () => sent;
       return sent;
     };\n`,
  );
  return { NODE_OPTIONS: `--require ${preload}` };
}

test("after a shell command the hook waits two seconds for the file's memory, and prints the test line without it", async () => {
  const box = sandbox();
  changedCheckout(box);
  indexed(box);
  // The server answers the test line at once and the file's memory never.
  const loom = await heldLoom({ replies: { "code.test_gate": TEST_GATE }, now: ["code.test_gate"] });
  const read = (session) =>
    payload("PostToolUse", box, {
      session_id: session,
      tool_input: { command: "cat src/app.py; sed -i s/0/1/ src/app.py" },
    });
  try {
    const hookEnv = env(box, loom.url, unboundedOp(box, "memory.for_file"));
    const r = await runLauncher(["PostToolUse"], hookEnv, read("launcher"));
    assert.equal(r.code, 0);
    // The file context is left running and has no answer; the test gate keeps its own.
    assert.equal(r.stderr, "loom hook loom-file-context.mjs: Error: no answer within 2000 ms\n");
    const tests = await runLauncher(["PostToolUse"], env(box, loom.url), read("alone"), {
      script: path.join(root, "hooks", "loom-test-gate.mjs"),
    });
    assert.match(context(tests), /tests\/test_app\.py/);
    assert.equal(context(r), context(tests));
    loom.release();
    assert.ok(await recorded(box), `left behind: ${handedOff(box)}`);
  } finally {
    await loom.close();
    await removeSandbox(box);
  }
});

/** Add a call of `name` with `input` to the session's transcript. */
function toolCall(box, name, input) {
  const message = { id: `m-${name}`, role: "assistant", content: [{ type: "tool_use", id: `t-${name}`, name, input }] };
  fs.appendFileSync(box.transcript, JSON.stringify({ type: "assistant", uuid: `a-${name}`, message }) + "\n");
}

const VALIDATE = {
  keys_scoped: 1,
  findings: [
    {
      check: "open_conflict",
      severity: "error",
      count: 1,
      samples: [{ memory_key: "repo/decision/x" }],
      detail: "Resolve it.",
    },
  ],
};

test("a Stop's gates answer as one block, and a mode runs its own plane's gates alone", async () => {
  const box = sandbox();
  toolCall(box, "mcp__plugin_clickhouse-loom_loom__loom_memory_set", { memory_key: "repo/decision/x" });
  const loom = await heldLoom({ replies: { "namespace.validate": VALIDATE, "namespace.audit": AUDIT } });
  loom.release();
  const stop = (session, extra) =>
    runLauncher(
      ["Stop"],
      env(box, loom.url, extra),
      payload("Stop", box, { session_id: session, stop_hook_active: false }),
    );
  try {
    const r = await stop("both");
    assert.equal(r.stderr, "");
    const out = JSON.parse(r.stdout);
    assert.deepEqual(Object.keys(out).sort(), ["decision", "reason"]);
    assert.equal(out.decision, "block");
    // The validate gate's reason, then the audit's, each as its script prints it.
    const [validate, health, ...rest] = out.reason.split("\n");
    assert.deepEqual(rest, []);
    assert.match(
      validate,
      /^Loom validate gate: 1 finding\(s\) on the 1 key\(s\) this session wrote · open_conflict: repo\/decision\/x/,
    );
    assert.equal(
      health,
      "loom: namespace agent-test has 1 critical usage finding (exact_key_store) — run /loom-optimize",
    );
    assert.ok(await quiet(box), `left behind: ${fs.readdirSync(box.tmp)}`);
    // Index only: neither gate is memory's to run, so the stop passes and sends the usage counters alone.
    const before = loom.ops.length;
    const code = await stop("code-mode", codeMode(loom.url));
    assert.deepEqual(code, { code: 0, stdout: "", stderr: "" });
    assert.ok(await until(() => loom.ops.slice(before).includes("cost.record_turns")), "the usage counters arrive");
    assert.ok(await quiet(box), `left behind: ${fs.readdirSync(box.tmp)}`);
    assert.deepEqual([...new Set(loom.ops.slice(before))], ["cost.record_turns"]);
  } finally {
    await loom.close();
    await removeSandbox(box);
  }
});

test("a Stop the test gate holds, where the install asks for it, is held through the launcher: its reason alone in code mode, and before the validate gate's", async () => {
  const box = sandbox();
  // The session edited a source file of an indexed checkout and ran no test since.
  changedCheckout(box);
  indexed(box);
  toolCall(box, "Edit", { file_path: path.join(box.cwd, "src", "app.py") });
  toolCall(box, "mcp__plugin_clickhouse-loom_loom__loom_memory_set", { memory_key: "repo/decision/x" });
  // What the server answers for a change that owes a test run.
  const owed = { ...TEST_GATE, obligations: true };
  const loom = await heldLoom({ replies: { "code.test_gate": owed, "namespace.validate": VALIDATE } });
  loom.release();
  // The audit a first Stop asks is a third gate's: these cases are the other two.
  // The install turns the test gate's stop on.
  const stop = (session, extra, script) =>
    runLauncher(
      ["Stop"],
      env(box, loom.url, { LOOM_NAMESPACE_HEALTH: "off", CLAUDE_PLUGIN_OPTION_STOP_TEST_GATE: "true", ...extra }),
      payload("Stop", box, { session_id: session, stop_hook_active: false }),
      { script },
    );
  try {
    // By default the stop is not the test gate's: in code mode the hook loads no
    // script and asks the server nothing about the change.
    const off = { CLAUDE_PLUGIN_OPTION_STOP_TEST_GATE: "false", ...codeMode(loom.url) };
    assert.deepEqual(await stop("default", off), { code: 0, stdout: "", stderr: "" });
    assert.ok(await quiet(box), `left behind: ${fs.readdirSync(box.tmp)}`);
    assert.ok(!loom.ops.includes("code.test_gate"), loom.ops.join(", "));
    // The gate as a hook of its own, as another wiring starts it.
    const alone = JSON.parse((await stop("alone", {}, path.join(root, "hooks", "loom-test-gate.mjs"))).stdout);
    assert.equal(alone.decision, "block");
    assert.match(alone.reason, /pytest tests\/test_app\.py/);
    const code = await stop("code-mode", codeMode(loom.url));
    assert.equal(code.stderr, "");
    assert.deepEqual(JSON.parse(code.stdout), alone);
    // The change's one block is spent: the session's next stop passes.
    assert.deepEqual(await stop("code-mode", codeMode(loom.url)), {
      code: 0,
      stdout: "",
      stderr: "",
    });
    const both = await stop("both");
    assert.equal(both.stderr, "");
    const out = JSON.parse(both.stdout);
    assert.deepEqual(Object.keys(out).sort(), ["decision", "reason"]);
    assert.equal(out.decision, "block");
    // The test gate's reason as the script prints it, then the validate gate's on a line of its own.
    assert.ok(out.reason.startsWith(`${alone.reason}\n`), out.reason);
    assert.match(out.reason.slice(alone.reason.length + 1), /^Loom validate gate: 1 finding\(s\)[^\n]*$/);
    assert.ok(await quiet(box), `left behind: ${fs.readdirSync(box.tmp)}`);
  } finally {
    await loom.close();
    await removeSandbox(box);
  }
});

test("before a compaction the hook returns with the working-memory note written, and hands nothing off", async () => {
  const box = sandbox();
  const loom = await heldLoom();
  loom.release();
  try {
    // A hand-off, had there been one, would stay: the copy dies at its start.
    const r = await runHook("PreCompact", box, loom.url, dyingCopy(box));
    assert.deepEqual(r, { code: 0, stdout: "", stderr: "" });
    assert.deepEqual(handedOff(box), []);
    // The compaction's primer reads the note: it is sent by the time the hook returns.
    for (const op of ["working_memory.set", "observe.crystallize"])
      assert.ok(loom.ops.includes(op), `${op} not sent yet`);
    assert.ok(await quiet(box), `left behind: ${fs.readdirSync(box.tmp)}`);
    // Index only: the event has nothing to record.
    const before = loom.ops.length;
    const code = await runHook("PreCompact", box, loom.url, codeMode(loom.url));
    assert.deepEqual(code, { code: 0, stdout: "", stderr: "" });
    assert.deepEqual(loom.ops.slice(before), []);
  } finally {
    await loom.close();
    await removeSandbox(box);
  }
});

test("before a compaction the hook hands the session's turns to extraction and returns before the answer", async () => {
  const box = sandbox();
  // The note and the observation are answered; the hand-off to extraction is held.
  const loom = await heldLoom({ now: ["working_memory.set", "observe.crystallize"] });
  try {
    const r = await runHook("PreCompact", box, loom.url);
    assert.deepEqual(r, { code: 0, stdout: "", stderr: "" });
    // Two turns, under a Stop's threshold: a compaction takes them whatever their number.
    await arrived(loom, ["memory.set_from_messages"]);
    loom.release();
    assert.ok(await quiet(box), `left behind: ${fs.readdirSync(box.tmp)}`);
  } finally {
    await loom.close();
    await removeSandbox(box);
  }
});

test("a Stop hands the session's turns to extraction once enough follow the last hand-off, and none before", async () => {
  const box = sandbox();
  const loom = await heldLoom();
  loom.release();
  try {
    const quietly = { LOOM_NAMESPACE_HEALTH: "off" };
    assert.deepEqual(await runHook("Stop", box, loom.url, quietly), { code: 0, stdout: "", stderr: "" });
    // The Stop's other records have landed, and its two turns were not handed off.
    await arrived(loom, ["conversation.append", "working_memory.set"]);
    assert.ok(await quiet(box), `left behind: ${fs.readdirSync(box.tmp)}`);
    assert.ok(!loom.ops.includes("memory.set_from_messages"), loom.ops.join(", "));
    const due = { ...quietly, LOOM_SESSION_MEMORY_EVERY_TURNS: "2" };
    assert.deepEqual(await runHook("Stop", box, loom.url, due), { code: 0, stdout: "", stderr: "" });
    await arrived(loom, ["memory.set_from_messages"]);
    assert.ok(await quiet(box), `left behind: ${fs.readdirSync(box.tmp)}`);
  } finally {
    await loom.close();
    await removeSandbox(box);
  }
});

test("a script the launcher runs beside others reports what it throws under LOOM_HOOK_DEBUG", async () => {
  const box = sandbox();
  const client = pathToFileURL(path.join(root, "lib", "loom-client.mjs")).href;
  const throwing = path.join(box.dir, "loom-throws.mjs");
  const driver = path.join(box.dir, "driver.mjs");
  fs.writeFileSync(
    throwing,
    `import { runHookMain } from ${JSON.stringify(client)};
     runHookMain(async () => { throw new Error("no index for Bearer ${TOKEN}\\nnot shown"); });\n`,
  );
  const answering = path.join(box.dir, "loom-answers.mjs");
  fs.writeFileSync(
    answering,
    `import { runHookMain } from ${JSON.stringify(client)};
     runHookMain(async () => ({ decision: "block", reason: "run the tests" }));\n`,
  );
  const urls = [throwing, path.join(box.dir, "loom-missing.mjs"), answering].map((file) => pathToFileURL(file).href);
  fs.writeFileSync(
    driver,
    `import { runHooksTogether } from ${JSON.stringify(client)};
     const answers = await runHooksTogether("{}", ${JSON.stringify(urls)});
     process.stdout.write(JSON.stringify(answers));\n`,
  );
  try {
    const r = await runLauncher([], env(box, "http://127.0.0.1:9"), "", { script: driver });
    assert.equal(r.code, 0);
    // The script that throws has no answer; the one beside it keeps its own.
    assert.deepEqual(JSON.parse(r.stdout), [null, { decision: "block", reason: "run the tests" }]);
    const lines = r.stderr.trim().split("\n");
    assert.equal(lines.length, 2, r.stderr);
    // The script that does not load, then the one that throws: each by name, one redacted line.
    assert.match(lines[0], /^loom hook loom-missing\.mjs: .*Cannot find module/);
    assert.match(lines[1], /^loom hook loom-throws\.mjs: Error: no index for /);
    assert.equal(r.stderr.includes(TOKEN), false, "the token is redacted");
    const silent = await runLauncher([], env(box, "http://127.0.0.1:9", { LOOM_HOOK_DEBUG: "off" }), "", {
      script: driver,
    });
    assert.deepEqual(silent, { code: 0, stdout: r.stdout, stderr: "" });
  } finally {
    await removeSandbox(box);
  }
});

test("a script still running when its wait is over has no answer, and the one beside it keeps its own", async () => {
  const box = sandbox();
  const client = pathToFileURL(path.join(root, "lib", "loom-client.mjs")).href;
  const script = (name, body) => {
    const file = path.join(box.dir, name);
    fs.writeFileSync(
      file,
      `import { runHookMain } from ${JSON.stringify(client)};\nrunHookMain(async () => { ${body} });\n`,
    );
    return pathToFileURL(file).href;
  };
  // The first waits as on a request the server never answers, far past the launcher's own exit.
  const urls = [
    script(
      "loom-late.mjs",
      'await new Promise((r) => setTimeout(r, 600000)); return { decision: "block", reason: "late" };',
    ),
    script("loom-answers.mjs", 'return { decision: "block", reason: "run the tests" };'),
  ];
  const driver = path.join(box.dir, "driver.mjs");
  // The first script's wait is its own; the second has the launcher's. Then as the hook: print and exit.
  fs.writeFileSync(
    driver,
    `import { runHooksTogether } from ${JSON.stringify(client)};
     const answers = await runHooksTogether("{}", ${JSON.stringify(urls)}, undefined, [100]);
     process.stdout.write(JSON.stringify(answers), () => process.exit(0));\n`,
  );
  try {
    const r = await runLauncher([], env(box, "http://127.0.0.1:9"), "", { script: driver });
    assert.equal(r.code, 0);
    assert.deepEqual(JSON.parse(r.stdout || "null"), [null, { decision: "block", reason: "run the tests" }]);
    assert.equal(r.stderr, "loom hook loom-late.mjs: Error: no answer within 100 ms\n");
  } finally {
    await removeSandbox(box);
  }
});

test("scripts the launcher runs side by side read one parse of the payload, each into an object of its own", async () => {
  const box = sandbox();
  const client = pathToFileURL(path.join(root, "lib", "loom-client.mjs")).href;
  const script = (name, body) => {
    const file = path.join(box.dir, name);
    fs.writeFileSync(
      file,
      `import { readStdinJson, runHookMain } from ${JSON.stringify(client)};
       runHookMain(async () => { const p = await readStdinJson(); ${body} });\n`,
    );
    return pathToFileURL(file).href;
  };
  const urls = [
    script("loom-first.mjs", 'p.cwd = "elsewhere"; return { decision: "block", reason: p.session_id };'),
    script("loom-second.mjs", 'return { decision: "block", reason: p.cwd };'),
  ];
  const driver = path.join(box.dir, "driver.mjs");
  fs.writeFileSync(
    driver,
    `import { runHooksTogether } from ${JSON.stringify(client)};
     const parse = JSON.parse;
     let parses = 0;
     JSON.parse = (text, ...rest) => { if (String(text).includes("session_id")) parses += 1; return parse(text, ...rest); };
     const answers = await runHooksTogether(JSON.stringify({ session_id: "s1", cwd: "/work" }), ${JSON.stringify(urls)});
     process.stdout.write(JSON.stringify({ answers, parses }));\n`,
  );
  try {
    const r = await runLauncher([], env(box, "http://127.0.0.1:9"), "", { script: driver });
    assert.equal(r.stderr, "");
    // What the first script changed on its payload the second does not see.
    assert.deepEqual(JSON.parse(r.stdout), {
      answers: [
        { decision: "block", reason: "s1" },
        { decision: "block", reason: "/work" },
      ],
      parses: 1,
    });
  } finally {
    await removeSandbox(box);
  }
});

/** A fake Loom that answers each op after `delays[op]` ms (at once without one). */
async function slowLoom({ replies = {}, delays = {} } = {}) {
  const ops = [];
  // The ops whose answer went out to a client still connected to take it.
  const answered = [];
  const server = http.createServer((req, res) => {
    req.resume();
    req.on("end", () => {
      const op = String(req.url).replace("/v1/", "");
      ops.push(op);
      setTimeout(() => {
        if (res.destroyed || req.socket.destroyed) return;
        res.on("finish", () => answered.push(op));
        res.writeHead(200, { "content-type": "application/json" });
        res.end(JSON.stringify(replies[op] || { rendered: "", results: [], repos: [] }));
      }, delays[op] || 0);
    });
  });
  await new Promise((r) => server.listen(0, "127.0.0.1", r));
  return {
    url: `http://127.0.0.1:${server.address().port}`,
    ops,
    answered,
    close: () => {
      server.closeAllConnections();
      server.close();
    },
  };
}

test("a file whose memory comes after the hook stopped waiting for it is asked about again at its next read", async () => {
  const box = sandbox();
  changedCheckout(box);
  indexed(box);
  // The file's memory comes after the two seconds the hook waits for it, while
  // the test gate still holds the process for its own answer.
  const delays = { "memory.for_file": 2300, "code.test_gate": 2800 };
  const loom = await slowLoom({ replies: { "memory.for_file": FOR_FILE, "code.test_gate": TEST_GATE }, delays });
  const read = payload("PostToolUse", box, {
    session_id: "late",
    tool_input: { command: "cat src/app.py; sed -i s/0/1/ src/app.py" },
  });
  try {
    const hookEnv = env(box, loom.url, unboundedOp(box, "memory.for_file", "code.test_gate"));
    const late = await runLauncher(["PostToolUse"], hookEnv, read);
    assert.equal(late.stderr, "loom hook loom-file-context.mjs: Error: no answer within 2000 ms\n");
    assert.match(context(late), /tests\/test_app\.py/);
    assert.doesNotMatch(context(late), /f stays pure/);
    assert.ok(await recorded(box), `left behind: ${handedOff(box)}`);
    // The session was not shown the memory, so the file is not one it has seen.
    delays["memory.for_file"] = 0;
    const next = await runLauncher(["PostToolUse"], env(box, loom.url), read, {
      script: path.join(root, "hooks", "loom-file-context.mjs"),
    });
    assert.equal(next.stderr, "");
    assert.match(next.stdout, /f stays pure/);
  } finally {
    await loom.close();
    await removeSandbox(box);
  }
});

/** Environment in which git's list of the checkout's Markdown (the
 *  documents-off notice's probe) starts `ms` late. */
function slowMarkdownList(box, ms) {
  const preload = path.join(box.dir, "slow-markdown-list.cjs");
  fs.writeFileSync(
    preload,
    `const cp = require("node:child_process");
     const real = cp.execFile;
     cp.execFile = (file, args, ...rest) => {
       if (file !== "git" || !Array.isArray(args) || !args.includes("*.md")) return real(file, args, ...rest);
       setTimeout(() => real(file, args, ...rest), ${ms});
     };
     require("node:module").syncBuiltinESMExports();\n`,
  );
  return preload;
}

test("a read whose documents probe outlives the hook's two seconds marks nothing shown: the next read shows it", async () => {
  const box = sandbox();
  changedCheckout(box);
  indexed(box);
  // Markdown Claude Code does not load by itself: the notice waits for git's list of it.
  fs.writeFileSync(path.join(box.cwd, "README.md"), "# y\n");
  execFileSync("git", ["add", "README.md"], { cwd: box.cwd });
  const off = {
    repo: "x/y",
    repo_id: "0123456789",
    state: "off",
    can_enable: true,
    notice: "Docs in x/y are not marked when their code changes.",
    agent_note: "Only a person turns them on.",
  };
  // The file's answer comes at once, the list after the two seconds, and the
  // test gate's answer holds the process past both.
  const loom = await slowLoom({
    replies: { "memory.for_file": { ...FOR_FILE, repository_documents: off }, "code.test_gate": TEST_GATE },
    delays: { "code.test_gate": 2800 },
  });
  const read = payload("PostToolUse", box, {
    session_id: "late-probe",
    tool_input: { command: "cat src/app.py; sed -i s/0/1/ src/app.py" },
  });
  try {
    const slow = `${unboundedOp(box, "code.test_gate").NODE_OPTIONS} --require ${slowMarkdownList(box, 2500)}`;
    const late = await runLauncher(["PostToolUse"], env(box, loom.url, { NODE_OPTIONS: slow }), read);
    assert.equal(late.stderr, "loom hook loom-file-context.mjs: Error: no answer within 2000 ms\n");
    assert.match(context(late), /tests\/test_app\.py/);
    assert.doesNotMatch(context(late), /f stays pure/);
    assert.equal(JSON.parse(late.stdout).systemMessage, undefined);
    assert.ok(await recorded(box), `left behind: ${handedOff(box)}`);
    // The file is not one the session has seen, and the notice not one this machine has shown.
    const next = await runLauncher(["PostToolUse"], env(box, loom.url), read, {
      script: path.join(root, "hooks", "loom-file-context.mjs"),
    });
    assert.equal(next.stderr, "");
    assert.equal(JSON.parse(next.stdout).systemMessage, off.notice);
    assert.match(context(next), /f stays pure/);
  } finally {
    await loom.close();
    await removeSandbox(box);
  }
});

test("two tool calls of one turn that read the same file get its memory once", async () => {
  const box = sandbox();
  changedCheckout(box);
  indexed(box);
  // The file's memory comes after both hooks have started.
  const loom = await slowLoom({ replies: { "memory.for_file": FOR_FILE }, delays: { "memory.for_file": 500 } });
  const call = (extra) =>
    runLauncher(["PostToolUse"], env(box, loom.url), payload("PostToolUse", box, { session_id: "one-turn", ...extra }));
  try {
    const both = await Promise.all([
      call({ tool_input: { command: "cat src/app.py" } }),
      call({ tool_name: "Read", tool_input: { file_path: path.join(box.cwd, "src", "app.py") } }),
    ]);
    assert.deepEqual(
      both.map((r) => r.stderr),
      ["", ""],
    );
    const shown = both.filter((r) => r.stdout);
    assert.equal(shown.length, 1, "one hook adds the file's memory");
    assert.match(context(shown[0]), /f stays pure/);
    assert.equal(loom.ops.filter((op) => op === "memory.for_file").length, 1, "and one asks for it");
    assert.ok(await recorded(box), `left behind: ${handedOff(box)}`);
  } finally {
    await loom.close();
    await removeSandbox(box);
  }
});

test("a read whose lookup outlives its two seconds gives the lookup back: the file's edit and its next read ask", async () => {
  const box = sandbox();
  changedCheckout(box);
  indexed(box);
  // The file's memory comes after the two seconds a read waits for it, and
  // nothing else holds the process: it ends during the lookup.
  const delays = { "memory.for_file": 2600 };
  const loom = await slowLoom({ replies: { "memory.for_file": FOR_FILE }, delays });
  const file = path.join(box.cwd, "src", "app.py");
  const call = (event, session, tool) =>
    payload(event, box, { session_id: session, tool_name: tool, tool_input: { file_path: file } });
  const alone = { script: path.join(root, "hooks", "loom-file-context.mjs") };
  const claims = () => fs.readdirSync(box.tmp).filter((name) => name.includes("claim"));
  try {
    const hookEnv = env(box, loom.url, unboundedOp(box, "memory.for_file"));
    // In the launcher, which waits for this script alone after a Read.
    const late = await runLauncher(["PostToolUse"], hookEnv, call("PostToolUse", "late-launcher", "Read"));
    assert.equal(late.stderr, "loom hook loom-file-context.mjs: Error: no answer within 2000 ms\n");
    assert.equal(late.stdout, "");
    // As a hook of its own, which ends its process after as long.
    const own = await runLauncher(["PostToolUse"], hookEnv, call("PostToolUse", "late-alone", "Read"), alone);
    assert.equal(own.stdout, "");
    assert.deepEqual(claims(), [], "no lookup is left taken");
    delays["memory.for_file"] = 0;
    const edit = await runLauncher(
      ["PreToolUse"],
      env(box, loom.url),
      call("PreToolUse", "late-launcher", "Edit"),
      alone,
    );
    assert.equal(edit.stderr, "");
    assert.match(context(edit), /f stays pure/, "the edit right after gets the file's memory");
    const next = await runLauncher(
      ["PostToolUse"],
      env(box, loom.url),
      call("PostToolUse", "late-alone", "Read"),
      alone,
    );
    assert.match(context(next), /f stays pure/, "and so does the next read");
    assert.equal(loom.ops.filter((op) => op === "memory.for_file").length, 4);
  } finally {
    await loom.close();
    await removeSandbox(box);
  }
});

test("the recall has the request bound: one that answers after the pointers' bound still arrives", async () => {
  const box = sandbox();
  indexed(box);
  const loom = await slowLoom({
    replies: { "code.search": SEARCH, "context.pack": PACK },
    delays: { "context.pack": 1500 },
  });
  // The pointers' bound is long past when the recall answers; the request bound is not.
  const bounds = { ...POINTERS, LOOM_PROMPT_PACK_TIMEOUT_MS: "300", LOOM_HOOK_TIMEOUT_MS: "30000" };
  try {
    const r = await runLauncher(
      ["UserPromptSubmit"],
      env(box, loom.url, bounds),
      payload("UserPromptSubmit", box, PROMPT),
    );
    assert.equal(r.code, 0);
    assert.equal(r.stderr, "");
    assert.match(context(r), /use the unit suite/);
    assert.ok(await recorded(box), `left behind: ${handedOff(box)}`);
  } finally {
    await loom.close();
    await removeSandbox(box);
  }
});

test("the code pointers' repository lookup and their answer share one bound", async () => {
  const box = sandbox();
  execFileSync("git", ["remote", "add", "origin", "git@github.com:x/y.git"], { cwd: box.cwd });
  const replies = {
    "code.repos": { repos: [{ repo: "x/y", org: "acme", namespace: "code-x", branch: "main", readable: true }] },
    "code.index_status": { repo: "x/y", git_head: "abc", path_prefixes: [] },
    "code.search": SEARCH,
  };
  // Each answer comes inside the bound; the two together do not.
  const loom = await slowLoom({ replies, delays: { "code.repos": 300, "code.search": 1800 } });
  const prompt = (bound) =>
    runLauncher(
      ["UserPromptSubmit"],
      env(box, loom.url, {
        ...codeMode(loom.url),
        ...POINTERS,
        LOOM_PROMPT_PACK_TIMEOUT_MS: bound,
        LOOM_RUN_LEDGER: "off",
      }),
      payload("UserPromptSubmit", box, PROMPT),
    );
  try {
    const r = await prompt("2000");
    assert.deepEqual(r, { code: 0, stdout: "", stderr: "" });
    // The checkout is known by now: with room for the answer, the pointers arrive.
    assert.match(context(await prompt("20000")), /src\/Merge\/Executor\.h:10-40 DB::Executor/);
  } finally {
    await loom.close();
    await removeSandbox(box);
  }
});

test("a prompt with nothing to add prints nothing", async () => {
  const box = sandbox();
  indexed(box);
  const loom = await heldLoom();
  loom.release();
  try {
    const r = await runLauncher(["UserPromptSubmit"], env(box, loom.url), payload("UserPromptSubmit", box, PROMPT));
    assert.deepEqual(r, { code: 0, stdout: "", stderr: "" });
    await arrived(loom, ["run.begin", "namespace.audit"]);
    assert.ok(await recorded(box), `left behind: ${handedOff(box)}`);
  } finally {
    await loom.close();
    await removeSandbox(box);
  }
});

test("a session that ends before the prompt's copy has started leaves no run open", async () => {
  const box = sandbox();
  const loom = await heldLoom({ replies: { "run.begin": { run_id: `cc-${SESSION}` } } });
  loom.release();
  const runOps = () => loom.ops.filter((op) => op.startsWith("run."));
  const copy = heldCopy(box);
  try {
    const hookEnv = env(box, loom.url, copy.env);
    const r = await runLauncher(["UserPromptSubmit"], hookEnv, payload("UserPromptSubmit", box, PROMPT));
    assert.deepEqual(r, { code: 0, stdout: "", stderr: "" });
    // The hook is back and its copy has asked nothing: the begin is on disk all the same.
    assert.deepEqual(runOps(), []);
    assert.equal(withTmpdir(box.tmp, () => readRunState(SESSION)).body.goal, PROMPT.prompt);
    // The session ends first (an abort right after the prompt): its own copy opens the run and closes it.
    assert.deepEqual(await runHook("SessionEnd", box, loom.url), { code: 0, stdout: "", stderr: "" });
    assert.ok(await until(() => runOps().length >= 2), `run ops: ${runOps().join(", ")}`);
    assert.deepEqual(runOps(), ["run.begin", "run.complete"]);
    assert.ok(await until(() => handedOff(box).length === 1), `left behind: ${handedOff(box)}`);
    // The copy starts now. A begin sent after the close would open the run again, with nothing left to close it.
    copy.go();
    assert.ok(await recorded(box), `left behind: ${handedOff(box)}`);
    assert.deepEqual(runOps(), ["run.begin", "run.complete"]);
    assert.deepEqual(
      withTmpdir(box.tmp, () => readRunState(SESSION)),
      { run_id: `cc-${SESSION}` },
    );
  } finally {
    copy.go();
    await loom.close();
    await removeSandbox(box);
  }
});

test("a Stop tells the verdict the prompt's copy stored, once, and asks the server nothing", async () => {
  const box = sandbox();
  indexed(box);
  // The prompt's lookups are answered at once; its recording calls are held.
  const loom = await heldLoom({ replies: { "namespace.audit": AUDIT }, now: ["code.search", "context.pack"] });
  // As the host starts it: the launcher runs the gate in the hook.
  const stop = () => runLauncher(["Stop"], env(box, loom.url), payload("Stop", box, { stop_hook_active: false }));
  const audits = () => loom.ops.filter((op) => op === "namespace.audit").length;
  try {
    const r = await runLauncher(["UserPromptSubmit"], env(box, loom.url), payload("UserPromptSubmit", box, PROMPT));
    assert.deepEqual(r, { code: 0, stdout: "", stderr: "" });
    await arrived(loom, ["namespace.audit"]);
    // The copy is still asking: this Stop passes, and waits for no answer.
    assert.deepEqual(await stop(), { code: 0, stdout: "", stderr: "" });
    loom.release();
    assert.ok(await recorded(box), `left behind: ${handedOff(box)}`);
    const told = await stop();
    assert.equal(told.code, 0);
    assert.deepEqual(JSON.parse(told.stdout), {
      decision: "block",
      reason: "loom: namespace agent-test has 1 critical usage finding (exact_key_store) — run /loom-optimize",
    });
    assert.deepEqual(await stop(), { code: 0, stdout: "", stderr: "" });
    assert.equal(audits(), 1, "the session asks once");
  } finally {
    await loom.close();
    await removeSandbox(box);
  }
});

test("where no copy asked, the first Stop asks and later ones pass", async () => {
  const box = sandbox();
  const loom = await heldLoom({ replies: { "namespace.audit": AUDIT } });
  loom.release();
  const stop = () =>
    runLauncher(["Stop"], env(box, loom.url), payload("Stop", box, { stop_hook_active: false }), { script: HEALTH });
  try {
    assert.match(JSON.parse((await stop()).stdout).reason, /exact_key_store/);
    assert.deepEqual(await stop(), { code: 0, stdout: "", stderr: "" });
    assert.deepEqual(loom.ops, ["namespace.audit"]);
  } finally {
    await loom.close();
    await removeSandbox(box);
  }
});

test("a Stop asks in place when the prompt's copy asked long ago and left no verdict", async () => {
  const box = sandbox();
  const loom = await heldLoom({ replies: { "namespace.audit": AUDIT } });
  loom.release();
  const stop = () =>
    runLauncher(
      ["Stop"],
      env(box, loom.url, { LOOM_HOOK_TIMEOUT_MS: "8000" }),
      payload("Stop", box, { stop_hook_active: false }),
      { script: HEALTH },
    );
  const asked = (ago) => writeJsonFile(sessionStatePath("nshealth", SESSION, { tmp: box.tmp }), { asked_at: ago });
  try {
    // Past the 8 s bound, inside twice that: a copy that looked the checkout up
    // before a slow request can still be at work, and is not asked over.
    asked(Date.now() - 9000);
    assert.deepEqual(await stop(), { code: 0, stdout: "", stderr: "" });
    assert.deepEqual(loom.ops, []);
    // A copy killed between its ask and its answer leaves this behind.
    asked(Date.now() - 60000);
    assert.match(JSON.parse((await stop()).stdout).reason, /exact_key_store/);
    assert.deepEqual(await stop(), { code: 0, stdout: "", stderr: "" });
    assert.deepEqual(loom.ops, ["namespace.audit"]);
  } finally {
    await loom.close();
    await removeSandbox(box);
  }
});

test("the SessionEnd hook returns while the server has answered nothing, and the session's close still arrives", async () => {
  const box = sandbox();
  const loom = await heldLoom();
  try {
    withTmpdir(box.tmp, () => writeRunBegun(SESSION, `cc-${SESSION}`));
    const started = Date.now();
    const r = await runHook("SessionEnd", box, loom.url);
    const waited = Date.now() - started;
    assert.deepEqual(r, { code: 0, stdout: "", stderr: "" });
    // The host waited for a hand-off: one job file, and no answer from the server.
    assert.equal(handedOff(box).length, 1, `handed off: ${handedOff(box)}`);
    assert.ok(waited < 1500, `the hook returned after ${waited} ms, inside the budget a client gives the event`);
    // The copy sends the close and the crystallize to a server that holds its answers.
    await arrived(loom, ["observe.crystallize", "run.complete"]);
    loom.release();
    // The conversation hook reads the transcript only after its settle, which
    // outlasts the run's close; it, session memory and the brief go through
    // the flusher.
    await arrived(loom, ["memory.set_from_messages", "conversation.append", "session.brief_save"]);
    assert.ok(await recorded(box), `left behind: ${handedOff(box)}`);
  } finally {
    await loom.close();
    await removeSandbox(box);
  }
});

test("a session's close lands when the host is gone the moment its SessionEnd hook returns", {
  skip: process.platform === "win32",
}, async () => {
  const box = sandbox();
  // A server slower than the 1.5 s a client gives the event's hooks before it ends them.
  const loom = await slowLoom({ delays: { "run.complete": 2000, "observe.crystallize": 2000 } });
  withTmpdir(box.tmp, () => writeRunBegun(SESSION, `cc-${SESSION}`));
  // A stand-in host in its own process group: it runs the hook and says when it returned.
  const host = spawn(
    process.execPath,
    [
      "-e",
      `const { spawn } = require("node:child_process");
       const hook = spawn(process.execPath, [process.argv[1], "SessionEnd"], { stdio: ["pipe", "ignore", "ignore"] });
       hook.on("close", () => process.stdout.write("returned"));
       hook.stdin.end(process.argv[2]);
       setInterval(() => {}, 1000);`,
      HOOK,
      payload("SessionEnd", box),
    ],
    { env: env(box, loom.url), cwd: os.tmpdir(), detached: true, stdio: ["ignore", "pipe", "ignore"] },
  );
  try {
    await new Promise((resolve) => host.stdout.once("data", resolve));
    // The host and everything in its process group end at once, as a client that exits does.
    const gone = new Promise((resolve) => host.once("close", resolve));
    process.kill(-host.pid, "SIGKILL");
    await gone;
    assert.deepEqual(loom.answered, [], "nothing was answered while the host lived");
    // The close and the crystallize are answered two seconds later, to a process the host did not end.
    assert.ok(
      await until(() => ["run.complete", "observe.crystallize"].every((op) => loom.answered.includes(op))),
      `answered: ${loom.answered.join(", ")}`,
    );
    assert.ok(await recorded(box), `left behind: ${handedOff(box)}`);
  } finally {
    await loom.close();
    await removeSandbox(box);
  }
});

test("with LOOM_SESSION_END_WAIT the SessionEnd hook returns with its records sent, for a host that ends with the client", async () => {
  const box = sandbox();
  const loom = await heldLoom();
  loom.release(); // run.complete is awaited: answer at once
  try {
    withTmpdir(box.tmp, () => writeRunBegun(SESSION, `cc-${SESSION}`));
    // A hand-off, had there been one, would stay: the copy dies at its start.
    const waiting = { ...dyingCopy(box), LOOM_SESSION_END_WAIT: "true" };
    const r = await runHook("SessionEnd", box, loom.url, waiting);
    assert.deepEqual(r, { code: 0, stdout: "", stderr: "" });
    // Nothing is left to a process that a torn-down host would end first.
    assert.deepEqual(handedOff(box), []);
    for (const op of ["observe.crystallize", "run.complete"]) assert.ok(loom.ops.includes(op), `${op} not sent yet`);
    // The conversation hook reads the transcript only after its settle, which
    // outlasts the run's close; it, session memory and the brief go through
    // the flusher.
    await arrived(loom, ["memory.set_from_messages", "conversation.append", "session.brief_save"]);
  } finally {
    await loom.close();
    await removeSandbox(box);
  }
});

const said = (uuid, content, stop) => ({
  type: "assistant",
  uuid,
  message: { role: "assistant", content, stop_reason: stop },
});
const result = (uuid, id, content) => ({
  type: "user",
  uuid,
  message: { role: "user", content: [{ type: "tool_result", tool_use_id: id, content }] },
});
/** JSONL of `rows`, the prompt, tool result and reply rows written at `at`. */
const jsonl = (rows, at = new Date()) =>
  rows.map((row) => JSON.stringify(row.message ? { ...row, timestamp: at.toISOString() } : row)).join("\n") + "\n";
/** Rows the client writes after a turn's last message row. */
const BOOKKEEPING = [{ type: "last-prompt" }, { type: "cost-state" }];

/** The transcript of a session that ended inside its turn, as a turn limit
 *  or a signal leaves one: an edit, a test run of over a minute, then words,
 *  a call and its result, with no reply after it. */
function cutTranscript(box, at, after = []) {
  fs.writeFileSync(
    box.transcript,
    jsonl(
      [
        { type: "user", uuid: "u1", message: { role: "user", content: "fix add_totals, then make safe_divide raise" } },
        said(
          "a1",
          [{ type: "tool_use", id: "t1", name: "Edit", input: { file_path: path.join(box.cwd, "calc.py") } }],
          "tool_use",
        ),
        result("u2", "t1", "edited"),
        said(
          "a2",
          [{ type: "tool_use", id: "t2", name: "Bash", input: { command: "python -m pytest tests -q" } }],
          "tool_use",
        ),
        result("u3", "t2", "..\n===== 2 passed in 62.27s (0:01:02) =====\n"),
        said(
          "a3",
          [{ type: "text", text: "add_totals is fixed. Next: safe_divide must raise ValueError on a zero divisor." }],
          "tool_use",
        ),
        said("a4", [{ type: "tool_use", id: "t3", name: "Grep", input: { pattern: "safe_divide" } }], "tool_use"),
        result("u4", "t3", "calc.py:9:def safe_divide(a, b):"),
        ...after,
        ...BOOKKEEPING,
      ],
      at,
    ),
  );
}

/** A transcript whose one turn finished, at `file`: a prompt, then a reply
 *  the model ended, then the rows the client writes after a Stop. */
function finishedTranscript(file, prompt) {
  fs.writeFileSync(
    file,
    jsonl([
      { type: "user", uuid: "u1", message: { role: "user", content: prompt } },
      said("a1", [{ type: "text", text: `Done: ${prompt}.` }], "end_turn"),
      { type: "system", subtype: "stop_hook_summary" },
      ...BOOKKEEPING,
    ]),
  );
}

/** Run the launcher for `event` of the session `id`, whose transcript is `file`. */
function runFor(event, box, url, id, file, extra = {}) {
  const hookEnv = env(box, url, { LOOM_NAMESPACE_HEALTH: "off" });
  return runLauncher([event], hookEnv, payload(event, box, { session_id: id, transcript_path: file, ...extra }));
}

test("a session that ended inside a turn leaves its note at SessionEnd", async () => {
  const box = sandbox();
  cutTranscript(box);
  const loom = await heldLoom();
  loom.release();
  try {
    assert.deepEqual(await runHook("SessionEnd", box, loom.url), { code: 0, stdout: "", stderr: "" });
    await arrived(loom, ["working_memory.set"]);
    const [note] = loom.notes;
    assert.match(note, /^# Session state — written by the SessionEnd hook at /);
    assert.match(note, /\ngoal: fix add_totals, then make safe_divide raise\n/);
    assert.match(note, /\nedited this session: calc\.py$/);
    assert.match(note, /\nlast check: python -m pytest tests -q — 2 passed in 62\.27s \(0:01:02\)\n/);
    assert.match(
      note,
      /\nlast reply \(the previous turn's words, not a fact\): add_totals is fixed\. Next: safe_divide/,
    );
    assert.ok(await recorded(box), `left behind: ${handedOff(box)}`);

    // A host that ends with the client has the note sent when its hook returns.
    const waiting = { ...dyingCopy(box), LOOM_SESSION_END_WAIT: "true" };
    const cut = payload("SessionEnd", box, { session_id: "record-session-waited" });
    assert.deepEqual(await runLauncher(["SessionEnd"], env(box, loom.url, waiting), cut), {
      code: 0,
      stdout: "",
      stderr: "",
    });
    assert.equal(loom.notes.length, 2, "sent in the hook");
  } finally {
    await loom.close();
    await removeSandbox(box);
  }
});

test("a turn a failed request ended leaves the model's last words in its note, not the client's error", async () => {
  const box = sandbox();
  cutTranscript(box, undefined, [
    { ...said("a5", [{ type: "text", text: "API Error: 529 Overloaded" }], "stop_sequence"), isApiErrorMessage: true },
  ]);
  const loom = await heldLoom();
  loom.release();
  try {
    assert.deepEqual(await runHook("SessionEnd", box, loom.url), { code: 0, stdout: "", stderr: "" });
    await arrived(loom, ["working_memory.set"]);
    assert.match(loom.notes[0], /\nlast reply \(the previous turn's words, not a fact\): add_totals is fixed\./);
    assert.doesNotMatch(loom.notes[0], /API Error/);
  } finally {
    await loom.close();
    await removeSandbox(box);
  }
});

test("a check in the head of a transcript too long to read whole is not the note's last check", async () => {
  const box = sandbox();
  cutTranscript(box);
  // The run is in the first rows; more than the head and the tail together
  // follow it, so what came between the run and the session's end is unread.
  const filler = said("pad", [{ type: "text", text: "x".repeat(64 * 1024) }], "tool_use");
  const rows = fs.readFileSync(box.transcript, "utf8").trimEnd().split("\n");
  const pad = Array.from({ length: 24 }, () => JSON.stringify({ ...filler, timestamp: new Date().toISOString() }));
  fs.writeFileSync(box.transcript, [...rows.slice(0, 5), ...pad, ...rows.slice(5)].join("\n") + "\n");
  const loom = await heldLoom();
  loom.release();
  try {
    assert.deepEqual(await runHook("SessionEnd", box, loom.url), { code: 0, stdout: "", stderr: "" });
    await arrived(loom, ["working_memory.set"]);
    assert.match(loom.notes[0], /\ngoal: fix add_totals/);
    assert.doesNotMatch(loom.notes[0], /\nlast check: /);
  } finally {
    await loom.close();
    await removeSandbox(box);
  }
});

test("a session closed after another's Stop leaves that session's note", async () => {
  const box = sandbox();
  const loom = await heldLoom();
  loom.release();
  const [first, second] = [path.join(box.dir, "first.jsonl"), path.join(box.dir, "second.jsonl")];
  finishedTranscript(first, "rename the parser module");
  finishedTranscript(second, "bump the lockfile");
  try {
    await runFor("Stop", box, loom.url, "record-session-first", first);
    assert.ok(await until(() => loom.notes.length === 1));
    await runFor("Stop", box, loom.url, "record-session-second", second);
    assert.ok(await until(() => loom.notes.length === 2));
    assert.ok(await quiet(box), `left behind: ${fs.readdirSync(box.tmp)}`);
    // The tree has moved since the first session's Stop: its note would differ from the one it wrote.
    fs.writeFileSync(path.join(box.cwd, "new.py"), "");
    await runFor("SessionEnd", box, loom.url, "record-session-first", first);
    await arrived(loom, ["memory.set_from_messages"]);
    assert.ok(await quiet(box), `left behind: ${fs.readdirSync(box.tmp)}`);
    assert.equal(loom.notes.length, 2);
    assert.match(loom.notes.at(-1), /\ngoal: bump the lockfile\n/);
  } finally {
    await loom.close();
    await removeSandbox(box);
  }
});

test("a session left inside a turn and closed long after leaves a newer session's note", async () => {
  const box = sandbox();
  const loom = await heldLoom();
  loom.release();
  // Interrupted an hour ago and left open: no Stop wrote a note for it.
  cutTranscript(box, new Date(Date.now() - 3600 * 1000));
  const newer = path.join(box.dir, "newer.jsonl");
  finishedTranscript(newer, "bump the lockfile");
  try {
    await runFor("Stop", box, loom.url, "record-session-newer", newer);
    assert.ok(await until(() => loom.notes.length === 1));
    assert.ok(await quiet(box), `left behind: ${fs.readdirSync(box.tmp)}`);
    await runHook("SessionEnd", box, loom.url);
    await arrived(loom, ["memory.set_from_messages"]);
    assert.ok(await quiet(box), `left behind: ${fs.readdirSync(box.tmp)}`);
    assert.equal(loom.notes.length, 1);
    assert.match(loom.notes[0], /\ngoal: bump the lockfile\n/);
  } finally {
    await loom.close();
    await removeSandbox(box);
  }
});

test("a session whose last turn finished writes no note at SessionEnd, with no note of its own on record", async () => {
  const box = sandbox();
  const loom = await heldLoom();
  loom.release();
  finishedTranscript(box.transcript, "rename the parser module");
  try {
    // No Stop of this session ran here, as for one resumed after its state was swept.
    await runHook("SessionEnd", box, loom.url);
    await arrived(loom, ["memory.set_from_messages"]);
    assert.ok(await quiet(box), `left behind: ${fs.readdirSync(box.tmp)}`);
    assert.deepEqual(loom.notes, []);
  } finally {
    await loom.close();
    await removeSandbox(box);
  }
});

test("a client with no transcript writes its note at Stop alone, whatever its journal kept of the reply", async () => {
  const box = sandbox();
  const loom = await heldLoom();
  loom.release();
  const id = "record-session-journal";
  // Longer than the journal's copy of a reply.
  const reply = `Done. ${"detail ".repeat(JOURNAL_MAX_CHARS / 7 + 100)}Left: the lockfile.`;
  try {
    appendTurn(id, "user", "bump the lockfile", { dir: box.tmp });
    await runFor("Stop", box, loom.url, id, "", { last_assistant_message: reply });
    assert.ok(await until(() => loom.notes.length === 1));
    assert.match(loom.notes[0], /Left: the lockfile\.$/);
    assert.ok(await quiet(box), `left behind: ${fs.readdirSync(box.tmp)}`);
    await runFor("SessionEnd", box, loom.url, id, "");
    await arrived(loom, ["memory.set_from_messages"]);
    assert.ok(await quiet(box), `left behind: ${fs.readdirSync(box.tmp)}`);
    assert.equal(loom.notes.length, 1);
  } finally {
    await loom.close();
    await removeSandbox(box);
  }
});

test("the SessionEnd hook does not wait on a stdin its host leaves open", async () => {
  const box = sandbox();
  const loom = await heldLoom();
  loom.release();
  try {
    withTmpdir(box.tmp, () => writeRunBegun(SESSION, `cc-${SESSION}`));
    // An exit grace no test waits out: the hook returns when it has handed off.
    const hookEnv = env(box, loom.url, { LOOM_HOOK_EXIT_MS: "60000" });
    const started = Date.now();
    const r = await runLauncher(["SessionEnd"], hookEnv, payload("SessionEnd", box), { leaveOpen: true });
    const waited = Date.now() - started;
    assert.deepEqual(r, { code: 0, stdout: "", stderr: "" });
    // Stdin is read for a second at most, then the hook hands off and exits.
    assert.ok(waited < 10000, `the hook returned after ${waited} ms`);
    await arrived(loom, ["run.complete"]);
    assert.ok(await recorded(box), `left behind: ${handedOff(box)}`);
  } finally {
    await loom.close();
    await removeSandbox(box);
  }
});

// SessionEnd: five scripts in the copy ask for the scope, and the note's
// too where the turn was left open. A prompt: three
// scripts in the hook, two recorders in the copy. Asked once per script,
// their git calls would keep the first script's request from leaving.
for (const [event, processes] of [
  ["SessionEnd", 1],
  ["UserPromptSubmit", 2],
]) {
  test(`at ${event}, scripts that share a process look the checkout up once`, {
    skip: process.platform === "win32",
  }, async () => {
    const box = sandbox();
    indexed(box);
    const loom = await heldLoom();
    loom.release();
    // A git first on PATH that notes each call and runs the real one.
    const bin = path.join(box.dir, "bin");
    const calls = path.join(box.dir, "git-calls");
    fs.mkdirSync(bin);
    fs.writeFileSync(path.join(bin, "git"), '#!/bin/sh\necho "$*" >> "$GIT_CALLS"\nPATH="$REAL_PATH" exec git "$@"\n', {
      mode: 0o755,
    });
    const shim = { PATH: `${bin}${path.delimiter}${process.env.PATH}`, REAL_PATH: process.env.PATH, GIT_CALLS: calls };
    try {
      const r = await runLauncher([event], env(box, loom.url, shim), payload(event, box, PROMPT));
      assert.deepEqual(r, { code: 0, stdout: "", stderr: "" });
      assert.ok(await recorded(box), `left behind: ${handedOff(box)}`);
      const lookups = fs.readFileSync(calls, "utf8").split("\n");
      assert.equal(
        lookups.filter((line) => line === "rev-parse --show-toplevel").length,
        processes,
        lookups.join("; "),
      );
    } finally {
      await loom.close();
      await removeSandbox(box);
    }
  });
}

test("the hand-off outlives the process group that ran the hook", { skip: process.platform === "win32" }, async () => {
  const box = sandbox();
  const loom = await heldLoom();
  // A stand-in host in its own process group: it runs the hook, says so, and stays.
  const host = spawn(
    process.execPath,
    [
      "-e",
      `const { spawn } = require("node:child_process");
       const hook = spawn(process.execPath, [process.argv[1], "PostToolUse"], { stdio: ["pipe", "ignore", "ignore"] });
       hook.on("close", () => process.stdout.write("returned"));
       hook.stdin.end(process.argv[2]);
       setInterval(() => {}, 1000);`,
      HOOK,
      payload("PostToolUse", box),
    ],
    { env: env(box, loom.url), cwd: os.tmpdir(), detached: true, stdio: ["ignore", "pipe", "ignore"] },
  );
  try {
    await new Promise((resolve) => host.stdout.once("data", resolve));
    const gone = new Promise((resolve) => host.once("close", resolve));
    process.kill(-host.pid, "SIGKILL");
    await gone;
    await arrived(loom, ["observe.record"]);
  } finally {
    await loom.close();
    await removeSandbox(box);
  }
});

// --- off the record ---------------------------------------------------------------

/** Hold the sandbox's session off the record, as its record says. */
function offRecord(box) {
  writeDurable(durablePath("sessions", SESSION, { env: { HOME: box.home } }), {
    ...newRecord({ session_id: SESSION }, 1, "claude-code"),
    off: true,
    ever_off: true,
    spans: [[1, null]],
  });
}

/** Every request the server got is the ledger mark an off session may send. */
function onlyMarks(loom) {
  for (const { op, raw } of loom.bodies) {
    assert.ok(offAllows(op, JSON.parse(raw || "{}")), `${op} sent while off: ${raw.slice(0, 200)}`);
  }
}

const offText = confirmationText("T-OFF", { client: "claude-code" });

test("switch-only prompt is blocked with the confirmation; with no record, it writes a readable one and says the tools are held", async () => {
  const box = sandbox();
  const loom = await heldLoom();
  loom.release();
  try {
    const r = await runLauncher(
      ["UserPromptSubmit"],
      env(box, loom.url),
      payload("UserPromptSubmit", box, { prompt: "loom: off-record" }),
    );
    assert.equal(r.code, 0, r.stderr);
    assert.deepEqual(JSON.parse(r.stdout), { decision: "block", reason: offText });
    const rec = readDurable(durablePath("sessions", SESSION, { env: { HOME: box.home } }));
    assert.equal(rec.state, "ok");
    assert.equal(rec.value.client, "claude-code");
    assert.equal(rec.value.off, true);
    await quiet(box);
    assert.deepEqual(loom.ops, [], "a blocked prompt starts nothing");
  } finally {
    await loom.close();
    await removeSandbox(box);
  }
});

test("an off-record with rest tells the model it took effect, and sends only the withheld begin", async () => {
  const box = sandbox();
  const loom = await heldLoom();
  loom.release();
  try {
    const r = await runLauncher(
      ["UserPromptSubmit"],
      env(box, loom.url, POINTERS),
      payload("UserPromptSubmit", box, { prompt: "loom: off-record\nfix the bug" }),
    );
    const answer = JSON.parse(r.stdout);
    assert.equal(answer.systemMessage, offText);
    assert.ok(answer.hookSpecificOutput.additionalContext.startsWith(agentLine("T-OFF")));
    await arrived(loom, ["run.begin"]);
    await quiet(box);
    onlyMarks(loom);
    const begin = JSON.parse(loom.bodies.find((b) => b.op === "run.begin").raw);
    assert.equal(begin.goal, OFF_GOAL);
    assert.equal(begin.user_request, "");
    assert.equal(JSON.stringify(begin).includes("fix the bug"), false);
  } finally {
    await loom.close();
    await removeSandbox(box);
  }
});

test("an off-record whose switch could not be written blocks the prompt typed after it", {
  skip: process.platform === "win32" || process.getuid?.() === 0,
}, async () => {
  const box = sandbox();
  indexed(box);
  const loom = await heldLoom({ replies: { "code.search": SEARCH, "context.pack": PACK } });
  loom.release();
  const sessions = path.join(box.home, ".loom", "state", "sessions");
  try {
    const hookEnv = env(box, loom.url, POINTERS);
    fs.mkdirSync(sessions, { recursive: true });
    for (const dir of [sessions, box.tmp]) fs.chmodSync(dir, 0o500);
    const r = await runLauncher(
      ["UserPromptSubmit"],
      hookEnv,
      payload("UserPromptSubmit", box, { prompt: "loom: off-record\nOFF-SECRET is in config.py" }),
    );
    assert.equal(r.code, 0, r.stderr);
    // The session reads on at the prompt's later events, so the prompt does not run.
    assert.deepEqual(JSON.parse(r.stdout), { decision: "block", reason: confirmationText("T-DOUBLE") });
    await new Promise((done) => setTimeout(done, 500));
    assert.deepEqual(loom.ops, [], "no lookup and no run");
  } finally {
    for (const dir of [sessions, box.tmp]) fs.chmodSync(dir, 0o700);
    await loom.close();
    await removeSandbox(box);
  }
});

test("a nothing-changed switch with rest gives the model its person line", async () => {
  const box = sandbox();
  const loom = await heldLoom();
  loom.release();
  try {
    const r = await runLauncher(
      ["UserPromptSubmit"],
      env(box, loom.url),
      payload("UserPromptSubmit", box, { prompt: "loom: on-record\nfix the bug" }),
    );
    const answer = JSON.parse(r.stdout);
    const noop = confirmationText("T-ON-NOOP");
    assert.equal(answer.systemMessage, noop);
    assert.ok(answer.hookSpecificOutput.additionalContext.startsWith(noop));
    await quiet(box);
  } finally {
    await loom.close();
    await removeSandbox(box);
  }
});

test("an off prompt's copy replayed after the session is back on journals nothing of it", async () => {
  const box = sandbox();
  const loom = await heldLoom();
  loom.release();
  try {
    const off = await runLauncher(
      ["UserPromptSubmit"],
      env(box, loom.url, dyingCopy(box)),
      payload("UserPromptSubmit", box, { prompt: "loom: off-record\nOFF-PROMPT" }),
    );
    assert.equal(off.code, 0, off.stderr);
    const job = path.join(
      box.tmp,
      fs.readdirSync(box.tmp).find((n) => /^loom-record-UserPromptSubmit-/.test(n)),
    );
    const on = await runLauncher(
      ["UserPromptSubmit"],
      env(box, loom.url),
      payload("UserPromptSubmit", box, { prompt: "loom: on-record" }),
    );
    assert.equal(on.code, 0, on.stderr);
    const replay = await runLauncher(["UserPromptSubmit", "-", job], env(box, loom.url));
    assert.equal(replay.code, 0, replay.stderr);
    await arrived(loom, ["run.begin"]);
    await quiet(box);
    onlyMarks(loom);
    let journal = "";
    try {
      journal = fs.readFileSync(journalPath(SESSION, box.tmp), "utf8");
    } catch {
      /* nothing journaled */
    }
    assert.equal(journal.includes("OFF-PROMPT"), false, journal);
  } finally {
    await loom.close();
    await removeSandbox(box);
  }
});

test("an off PreCompact runs nothing", async () => {
  const box = sandbox();
  offRecord(box);
  const loom = await heldLoom();
  loom.release();
  try {
    const r = await runHook("PreCompact", box, loom.url);
    assert.deepEqual(r, { code: 0, stdout: "", stderr: "" });
    await quiet(box);
    assert.deepEqual(loom.ops, []);
    assert.equal(fs.existsSync(sessionStatePath("wm", SESSION, { tmp: box.tmp })), false);
  } finally {
    await loom.close();
    await removeSandbox(box);
  }
});

test("an off SessionEnd runs the off recorders: the complete carries the mark, and the session's state goes", async () => {
  for (const wait of ["on", "off"]) {
    const box = sandbox();
    offRecord(box);
    writeRunBegun(SESSION, `cc-${SESSION}`, { tmp: box.tmp });
    const state = [
      recalledStashPath(SESSION, box.tmp),
      sessionStatePath("memory", SESSION, { ext: ".offset", tmp: box.tmp }),
    ];
    for (const file of state) fs.writeFileSync(file, "0", { mode: 0o600 });
    const loom = await heldLoom();
    loom.release();
    try {
      const r = await runHook("SessionEnd", box, loom.url, { LOOM_SESSION_END_WAIT: wait });
      assert.equal(r.code, 0, r.stderr);
      await quiet(box);
      onlyMarks(loom);
      assert.ok(loom.ops.includes("run.complete"), `${wait}: ${loom.ops.join(",")}`);
      const done = JSON.parse(loom.bodies.find((b) => b.op === "run.complete").raw);
      assert.equal(done.final_response, "");
      assert.equal(done.metadata.off_record, true);
      assert.deepEqual(
        state.filter((file) => fs.existsSync(file)),
        [],
        `${wait}: the recalled stash and the session-memory cursor are removed`,
      );
    } finally {
      await loom.close();
      await removeSandbox(box);
    }
  }
});

test("the off copy asks only the withheld begin", async () => {
  const box = sandbox();
  const loom = await heldLoom();
  loom.release();
  try {
    const r = await runLauncher(
      ["UserPromptSubmit"],
      env(box, loom.url, dyingCopy(box)),
      payload("UserPromptSubmit", box, { prompt: "loom: off-record\nfix the bug" }),
    );
    assert.equal(r.code, 0, r.stderr);
    const left = fs.readdirSync(box.tmp).filter((n) => /^loom-record-UserPromptSubmit-/.test(n));
    assert.equal(left.length, 1, String(fs.readdirSync(box.tmp)));
    const job = path.join(box.tmp, left[0]);
    assert.equal(JSON.parse(fs.readFileSync(job, "utf8")).loom_off_record, true);
    assert.equal(JSON.parse(fs.readFileSync(job, "utf8")).prompt, "fix the bug");
    const replay = await runLauncher(["UserPromptSubmit", "-", job], env(box, loom.url));
    assert.equal(replay.code, 0, replay.stderr);
    await arrived(loom, ["run.begin"]);
    await quiet(box);
    onlyMarks(loom);
    assert.deepEqual([...new Set(loom.ops)], ["run.begin"]);
  } finally {
    await loom.close();
    await removeSandbox(box);
  }
});

// The run's live state (lib/run-progress.mjs): the launcher stamps the
// session's turn and wait in the hook and hands its copy the stamped
// snapshot, which is the only turn and wait the copy sends.

const markerFile = (box) => sessionStatePath("run-progress", SESSION, { tmp: box.tmp });
const reports = (loom) => loom.bodies.filter((b) => b.op === "run.progress").map((b) => JSON.parse(b.raw));
const jobOf = (box, event) => {
  const left = handedOff(box).filter((n) => n.startsWith(`loom-record-${event}-`));
  assert.equal(left.length, 1, `${event}: ${handedOff(box)}`);
  return path.join(box.tmp, left[0]);
};
const begin = (box) => writeRunBegun(SESSION, `cc-${SESSION}`, { tmp: box.tmp });
const seedMarker = (box, marker) => writeJsonFile(markerFile(box), marker);

test("the launcher stamps each turn and wait above the last and hands it to the copy, which sends it and leaves the marker alone", async () => {
  const box = sandbox();
  begin(box);
  const loom = await heldLoom();
  loom.release();
  try {
    const hookEnv = env(box, loom.url, dyingCopy(box));
    const prompt = await runLauncher(["UserPromptSubmit"], hookEnv, payload("UserPromptSubmit", box, PROMPT));
    assert.equal(prompt.code, 0, prompt.stderr);
    const first = JSON.parse(fs.readFileSync(jobOf(box, "UserPromptSubmit"), "utf8")).loom_run_signal;
    assert.deepEqual({ ...first, seq: 0 }, { turn_open: true, waiting: "", seq: 0 });
    // A permission prompt: the hook prints nothing, which leaves the person's choice to the person.
    const asked = await runLauncher(["PermissionRequest"], hookEnv, payload("PermissionRequest", box));
    assert.deepEqual(asked, { code: 0, stdout: "", stderr: "" });
    const job = jobOf(box, "PermissionRequest");
    const second = JSON.parse(fs.readFileSync(job, "utf8")).loom_run_signal;
    assert.equal(second.waiting, "permission");
    assert.equal(second.turn_open, true);
    assert.ok(second.seq > first.seq, `${second.seq} after ${first.seq}`);
    assert.equal(JSON.parse(fs.readFileSync(markerFile(box), "utf8")).seq, second.seq);
    const before = fs.readFileSync(markerFile(box));
    const replay = await runLauncher(["PermissionRequest", "-", job], env(box, loom.url));
    assert.equal(replay.code, 0, replay.stderr);
    await arrived(loom, ["run.progress"]);
    assert.deepEqual(reports(loom), [
      {
        org: "acme",
        namespace: "agent-test",
        session_id: SESSION,
        run_id: `cc-${SESSION}`,
        waiting: "permission",
        signal_seq: second.seq,
        turn_open: true,
      },
    ]);
    assert.deepEqual(fs.readFileSync(markerFile(box)), before);
    // A lost marker still stamps above the last stamp sent: the clock is past it.
    fs.rmSync(markerFile(box));
    await runLauncher(["Interrupt"], hookEnv, payload("Interrupt", box));
    const third = JSON.parse(fs.readFileSync(jobOf(box, "Interrupt"), "utf8")).loom_run_signal;
    assert.ok(third.seq > second.seq);
    assert.equal(third.turn_open, false);
    // The copies that died at their start leave their jobs: none is replayed here.
    for (const left of handedOff(box)) fs.rmSync(path.join(box.tmp, left));
  } finally {
    await loom.close();
    await removeSandbox(box);
  }
});

test("a copy whose job carries no stamp sends no turn or wait", async () => {
  const box = sandbox();
  begin(box);
  const loom = await heldLoom();
  loom.release();
  try {
    const job = path.join(box.tmp, "loom-record-UserPromptSubmit-0000000000000-1.json");
    writeJsonFile(job, JSON.parse(payload("UserPromptSubmit", box, PROMPT)));
    const r = await runLauncher(["UserPromptSubmit", "-", job], env(box, loom.url));
    assert.equal(r.code, 0, r.stderr);
    await arrived(loom, ["run.progress"]);
    const [body] = reports(loom);
    assert.equal(body.last_action, "prompt");
    for (const key of ["turn_open", "waiting", "signal_seq"]) assert.equal(key in body, false, key);
    assert.equal(fs.existsSync(markerFile(box)), false);
  } finally {
    await loom.close();
    await removeSandbox(box);
  }
});

test("after a tool call a report is due at once to clear a wait or reopen a closed turn, else once a minute, also in code mode", async () => {
  const box = sandbox();
  begin(box);
  const loom = await heldLoom();
  loom.release();
  try {
    const now = Date.now();
    const meta = payload("PostToolUse", box, CALLS.meta);
    const hookEnv = () => env(box, loom.url, { ...dyingCopy(box), LOOM_MODE: "code" });
    const cases = [
      ["a wait", { at: now, turn_open: true, waiting: "permission", seq: now }, 1],
      ["a closed turn", { at: now, turn_open: false, waiting: "", seq: now }, 1],
      ["ten seconds after the last report", { at: now - 10_000, turn_open: true, waiting: "", seq: now }, 0],
      ["a minute after the last report", { at: now - 61_000, turn_open: true, waiting: "", seq: now }, 1],
    ];
    for (const [label, marker, copies] of cases) {
      seedMarker(box, marker);
      const r = await runLauncher(["PostToolUse"], hookEnv(), meta);
      assert.deepEqual(r, { code: 0, stdout: "", stderr: "" }, label);
      assert.equal(handedOff(box).length, copies, label);
      if (!copies) continue;
      const job = jobOf(box, "PostToolUse");
      const signal = JSON.parse(fs.readFileSync(job, "utf8")).loom_run_signal;
      assert.deepEqual({ ...signal, seq: 0 }, { turn_open: true, waiting: "", seq: 0 }, label);
      assert.ok(signal.seq > marker.seq, label);
      const replay = await runLauncher(["PostToolUse", "-", job], env(box, loom.url, { LOOM_MODE: "code" }));
      assert.equal(replay.code, 0, replay.stderr);
      await until(() => reports(loom).length > 0);
      const [body] = reports(loom).splice(0);
      loom.bodies.length = 0;
      assert.deepEqual(
        {
          waiting: body.waiting,
          turn_open: body.turn_open,
          signal_seq: body.signal_seq,
          last_action: body.last_action,
        },
        { waiting: "", turn_open: true, signal_seq: signal.seq, last_action: "used TodoWrite" },
        label,
      );
    }
  } finally {
    await loom.close();
    await removeSandbox(box);
  }
});

const checksLog = (box) => sessionStatePath("run-checks", SESSION, { ext: ".jsonl", tmp: box.tmp });

test("a test run in code mode is reported at once with its check, and the close sends the check again under its id", async () => {
  const box = sandbox();
  begin(box);
  const loom = await heldLoom();
  loom.release();
  try {
    // A report went out ten seconds ago: only the check makes this one due.
    const now = Date.now();
    seedMarker(box, { at: now - 10_000, turn_open: true, waiting: "", seq: now - 10_000 });
    const hookEnv = env(box, loom.url, { LOOM_MODE: "code" });
    const run = payload("PostToolUse", box, {
      tool_name: "Bash",
      tool_use_id: "toolu_check1",
      tool_input: { command: "uv run pytest -q tests/test_parser.py" },
      tool_response: { stdout: "..F\n==== 1 failed, 2 passed in 0.31s ====\n", stderr: "", interrupted: false },
    });
    const r = await runLauncher(["PostToolUse"], hookEnv, run);
    assert.deepEqual(r, { code: 0, stdout: "", stderr: "" });
    await until(() => reports(loom).length > 0);
    await quiet(box);
    const [report] = reports(loom);
    const check = {
      check_id: "toolu_check1:0",
      name: "pytest",
      command: "uv run pytest -q tests/test_parser.py",
      result: "fail",
      summary: "1 failed, 2 passed in 0.31s",
      source: "hook",
    };
    assert.equal(report.last_action, "ran pytest");
    assert.equal(report.checks.length, 1);
    const { ran_at: ranAt, duration_ms: _ms, ...sent } = report.checks[0];
    assert.deepEqual(sent, check);
    assert.ok(Date.parse(ranAt) >= now, ranAt);
    // A shell call that ran no check, inside the minute, is due nothing.
    const quietCall = payload("PostToolUse", box, { tool_name: "Bash", tool_input: { command: "git status" } });
    await runLauncher(["PostToolUse"], env(box, loom.url, { ...dyingCopy(box), LOOM_MODE: "code" }), quietCall);
    assert.deepEqual(handedOff(box), []);
    // A command known by its status: Claude Code runs PostToolUse for one that ended with 0.
    const goTest = payload("PostToolUse", box, {
      tool_name: "Bash",
      tool_use_id: "toolu_check2",
      tool_input: { command: "go test ./..." },
      tool_response: { stdout: "ok  \texample.com/pkg\t0.12s\n", stderr: "", interrupted: false },
    });
    await runLauncher(["PostToolUse"], hookEnv, goTest);
    await until(() => reports(loom).length > 1);
    await quiet(box);
    const passed = reports(loom)[1].checks;
    assert.deepEqual(
      passed.map((c) => [c.check_id, c.name, c.result]),
      [["toolu_check2:0", "go test", "pass"]],
    );
    // The close sends the checks as they were sent, and the log goes with the session.
    const end = await runLauncher(["SessionEnd"], hookEnv, payload("SessionEnd", box));
    assert.equal(end.code, 0, end.stderr);
    await arrived(loom, ["run.complete"]);
    await quiet(box);
    const done = JSON.parse(loom.bodies.find((b) => b.op === "run.complete").raw);
    assert.deepEqual(done.checks, [...report.checks, ...passed]);
    assert.equal(fs.existsSync(checksLog(box)), false);
  } finally {
    await loom.close();
    await removeSandbox(box);
  }
});

test("a session that went off the record sends no commit made while it was off, after a commit or at its close", async () => {
  for (const wentOff of [false, true]) {
    const box = sandbox();
    const now = Date.now();
    const git = (args, at) =>
      execFileSync("git", args, {
        cwd: box.cwd,
        encoding: "utf8",
        env: { ...process.env, ...(at ? { GIT_AUTHOR_DATE: at, GIT_COMMITTER_DATE: at } : {}) },
      }).trim();
    git(["config", "user.name", "t"]);
    git(["config", "user.email", "t@example.com"]);
    const commit = (msg, ms) => {
      git(["commit", "-q", "--allow-empty", "-m", msg], new Date(ms).toISOString());
      return git(["rev-parse", "HEAD"]);
    };
    const start = commit("base", now - 120_000);
    writeRunBegun(SESSION, `cc-${SESSION}`, { tmp: box.tmp, now: now - 60_000, startHead: start });
    // Inside the span the session was off for, from 40 to 20 seconds ago.
    const made = commit("made while off", now - 30_000);
    if (wentOff) {
      writeDurable(durablePath("sessions", SESSION, { env: { HOME: box.home } }), {
        ...newRecord({ session_id: SESSION }, 1, "claude-code"),
        ever_off: true,
        spans: [[now - 40_000, now - 20_000]],
      });
    }
    seedMarker(box, { at: now - 10_000, turn_open: true, waiting: "", seq: now - 10_000 });
    const loom = await heldLoom();
    loom.release();
    try {
      const hookEnv = env(box, loom.url, { LOOM_NAMESPACE_HEALTH: "off" });
      // Back on the record, a `git commit` that made nothing: HEAD is still the commit made while off.
      const call = payload("PostToolUse", box, {
        tool_name: "Bash",
        tool_use_id: "toolu_commit",
        tool_input: { command: "git commit -am 'Fix the parser' || true" },
        tool_response: { stdout: "nothing to commit, working tree clean\n", stderr: "", interrupted: false },
      });
      assert.deepEqual(await runLauncher(["PostToolUse"], hookEnv, call), { code: 0, stdout: "", stderr: "" });
      await until(() => reports(loom).length > 0);
      await quiet(box);
      const end = await runLauncher(["SessionEnd"], hookEnv, payload("SessionEnd", box));
      assert.equal(end.code, 0, end.stderr);
      await arrived(loom, ["run.complete"]);
      await quiet(box);
      const [report] = reports(loom);
      const done = JSON.parse(loom.bodies.find((b) => b.op === "run.complete").raw);
      const shas = (body) => (body.commits ?? []).map((c) => c.sha);
      // A session that never went off sends the commit, and its close the range since the run's start.
      assert.deepEqual(shas(report), wentOff ? [] : [made], `report, went off: ${wentOff}`);
      assert.deepEqual(shas(done), wentOff ? [] : [made], `close, went off: ${wentOff}`);
    } finally {
      await loom.close();
      await removeSandbox(box);
    }
  }
});

test("the copy holds for a report the run's limit of checks refuses, so the report without them lands", async () => {
  const box = sandbox();
  begin(box);
  const limit = { detail: { code: "RUN_CHECKS_LIMIT", message: "past 2000", limit: 2000, held: 2000 } };
  // The refusal comes after the copy's exit grace has run from its scripts' return.
  const loom = await heldLoom({
    refuse: (op, raw) =>
      op === "run.progress" && JSON.parse(raw).checks ? { status: 409, body: limit, delayMs: 800 } : null,
  });
  loom.release();
  try {
    const now = Date.now();
    seedMarker(box, { at: now - 10_000, turn_open: true, waiting: "", seq: now - 10_000 });
    const run = payload("PostToolUse", box, {
      tool_name: "Bash",
      tool_use_id: "toolu_limit",
      tool_input: { command: "pytest -q" },
      tool_response: { stdout: "==== 2 passed in 0.31s ====\n", stderr: "", interrupted: false },
    });
    const r = await runLauncher(
      ["PostToolUse"],
      env(box, loom.url, { LOOM_MODE: "code", LOOM_HOOK_EXIT_MS: "200" }),
      run,
    );
    assert.deepEqual(r, { code: 0, stdout: "", stderr: "" });
    await until(() => reports(loom).length === 2, 5000);
    await quiet(box);
    const [refused, resent] = reports(loom);
    assert.equal(refused.checks.length, 1);
    const { checks: _refused, ...rest } = refused;
    assert.deepEqual(resent, rest);
  } finally {
    await loom.close();
    await removeSandbox(box);
  }
});

test("a close the run's limit of checks refuses goes again without them, so the run closes", async () => {
  const box = sandbox();
  begin(box);
  const limit = { detail: { code: "RUN_CHECKS_LIMIT", message: "past 2000", limit: 2000, held: 2000 } };
  const loom = await heldLoom({
    refuse: (op, raw) => (op === "run.complete" && JSON.parse(raw).checks ? { status: 409, body: limit } : null),
  });
  loom.release();
  try {
    const check = { check_id: "toolu_late:0", name: "pytest", result: "fail", ran_at: new Date().toISOString() };
    appendChecks(SESSION, [check], { tmp: box.tmp });
    const end = await runLauncher(
      ["SessionEnd"],
      env(box, loom.url, { LOOM_MODE: "code" }),
      payload("SessionEnd", box),
    );
    assert.equal(end.code, 0, end.stderr);
    await until(() => loom.ops.filter((op) => op === "run.complete").length === 2);
    await quiet(box);
    const [refused, closed] = loom.bodies.filter((b) => b.op === "run.complete").map((b) => JSON.parse(b.raw));
    assert.deepEqual(refused.checks, [check]);
    const { checks: _refused, ...rest } = refused;
    assert.deepEqual(closed, rest);
  } finally {
    await loom.close();
    await removeSandbox(box);
  }
});

test("a Stop, an interrupt and an idle prompt close the turn, and a Stop says what the run did only where recording reads on", async () => {
  const box = sandbox();
  begin(box);
  const loom = await heldLoom();
  loom.release();
  try {
    const stop = async () => {
      loom.bodies.length = 0;
      const r = await runHook("Stop", box, loom.url, { LOOM_NAMESPACE_HEALTH: "off" });
      assert.equal(r.code, 0, r.stderr);
      // The job file goes when the copy starts, before its request lands.
      await until(() => reports(loom).length > 0);
      return reports(loom);
    };
    const [unknown] = await stop();
    assert.equal(unknown.turn_open, false);
    assert.equal(unknown.waiting, "");
    assert.equal("doing" in unknown, false);
    writeRecording(loom.url, "acme", "agent-test", true, { tmp: box.tmp });
    const [on] = await stop();
    assert.equal(on.doing, "Fixed: the parser test no longer depends on wall-clock time.");
    assert.ok(on.signal_seq > unknown.signal_seq);
    for (const [event, extra] of [
      ["Interrupt", {}],
      ["Notification", { notification_type: "idle_prompt" }],
    ]) {
      seedMarker(box, { at: Date.now(), turn_open: true, waiting: "", seq: Date.now() });
      loom.bodies.length = 0;
      const r = await runLauncher([event], env(box, loom.url), payload(event, box, extra));
      assert.deepEqual(r, { code: 0, stdout: "", stderr: "" }, event);
      await until(() => reports(loom).length > 0);
      const [body] = reports(loom);
      assert.equal(body.turn_open, false, event);
    }
    // An idle prompt after the turn closed reports the end again, under a
    // newer stamp: the Stop's own report may never have landed.
    const { seq } = JSON.parse(fs.readFileSync(markerFile(box), "utf8"));
    loom.bodies.length = 0;
    const idle = await runLauncher(
      ["Notification"],
      env(box, loom.url),
      payload("Notification", box, { notification_type: "idle_prompt" }),
    );
    assert.deepEqual(idle, { code: 0, stdout: "", stderr: "" });
    await until(() => reports(loom).length > 0);
    const [again] = reports(loom);
    assert.deepEqual([again.turn_open, again.waiting], [false, ""]);
    assert.ok(again.signal_seq > seq, `${again.signal_seq} after ${seq}`);
  } finally {
    await loom.close();
    await removeSandbox(box);
  }
});

test("a question's permission prompt adds nothing to the wait its PreToolUse noted, and starts no copy", async () => {
  const box = sandbox();
  begin(box);
  const loom = await heldLoom();
  loom.release();
  try {
    const hookEnv = env(box, loom.url, dyingCopy(box));
    const question = { tool_name: "AskUserQuestion", tool_input: { questions: [{ question: "Which parser?" }] } };
    const asked = await runLauncher(["PreToolUse"], hookEnv, payload("PreToolUse", box, question));
    assert.deepEqual(asked, { code: 0, stdout: "", stderr: "" });
    const noted = JSON.parse(fs.readFileSync(jobOf(box, "PreToolUse"), "utf8")).loom_run_signal;
    assert.equal(noted.waiting, "asked_in_session");
    for (const left of handedOff(box)) fs.rmSync(path.join(box.tmp, left));
    const before = fs.readFileSync(markerFile(box));
    const prompt = await runLauncher(["PermissionRequest"], hookEnv, payload("PermissionRequest", box, question));
    assert.deepEqual(prompt, { code: 0, stdout: "", stderr: "" });
    assert.deepEqual(handedOff(box), []);
    assert.deepEqual(fs.readFileSync(markerFile(box)), before);
  } finally {
    await loom.close();
    await removeSandbox(box);
  }
});

const RUN_HOOK = path.join(root, "hooks", "loom-run.mjs");

test("a copy's wait report has the hooks' own bound: one the server answers after a second is still answered", async () => {
  const box = sandbox();
  begin(box);
  const loom = await slowLoom({ delays: { "run.progress": 1000 } });
  try {
    const hookEnv = env(box, loom.url, { LOOM_HOOK_TIMEOUT_MS: "5000" });
    const r = await runLauncher(["PermissionRequest"], hookEnv, payload("PermissionRequest", box));
    assert.deepEqual(r, { code: 0, stdout: "", stderr: "" });
    assert.ok(await until(() => loom.answered.includes("run.progress")), `dropped before its answer: ${loom.ops}`);
  } finally {
    loom.close();
    await removeSandbox(box);
  }
});

test("under Codex a wait report prints nothing and gives up within 700 ms on a server that never answers", async () => {
  const box = sandbox();
  begin(box);
  // Held: the server answers nothing.
  const loom = await heldLoom();
  try {
    // A request bound past 700 ms: the cap is the event's, not the install's.
    const hookEnv = env(box, loom.url, { LOOM_HOOK_TIMEOUT_MS: "5000" });
    for (const [event, sent] of [
      ["PermissionRequest", { waiting: "permission" }],
      ["Interrupt", { waiting: "", turn_open: false }],
    ]) {
      loom.bodies.length = 0;
      const exited = runLauncher([event, "codex"], hookEnv, payload(event, box), { script: RUN_HOOK });
      await until(() => reports(loom).length > 0);
      const arrivedAt = Date.now();
      const r = await exited;
      // From the report's arrival to the hook's exit: the hook's own wait,
      // without node's start-up.
      const spent = Date.now() - arrivedAt;
      assert.deepEqual(r, { code: 0, stdout: "", stderr: "" }, event);
      assert.ok(spent < 1200, `${event}: the hook waited ${spent} ms`);
      const [body] = reports(loom);
      assert.deepEqual({ waiting: body.waiting, turn_open: body.turn_open }, { turn_open: undefined, ...sent }, event);
    }
  } finally {
    await loom.close();
    await removeSandbox(box);
  }
});

test("with the run ledger off an off session's Stop and waits start no copy", async () => {
  const box = sandbox();
  offRecord(box);
  begin(box);
  const loom = await heldLoom();
  loom.release();
  try {
    const hookEnv = env(box, loom.url, { ...dyingCopy(box), LOOM_NAMESPACE_HEALTH: "off", LOOM_RUN_LEDGER: "off" });
    for (const [event, extra] of [
      ["PermissionRequest", {}],
      ["PostToolUse", CALLS.shellRun],
      ["Stop", {}],
    ]) {
      const r = await runLauncher([event], hookEnv, payload(event, box, extra));
      assert.deepEqual(r, { code: 0, stdout: "", stderr: "" }, event);
      assert.deepEqual(handedOff(box), [], event);
    }
  } finally {
    await loom.close();
    await removeSandbox(box);
  }
});

test("an off session reports only its turn and wait", async () => {
  const box = sandbox();
  offRecord(box);
  begin(box);
  const loom = await heldLoom();
  loom.release();
  try {
    const events = [
      ["PermissionRequest", {}],
      ["PostToolUse", CALLS.shellRun],
      ["Stop", {}],
    ];
    for (const [i, [event, extra]] of events.entries()) {
      const r = await runLauncher(
        [event],
        env(box, loom.url, { LOOM_NAMESPACE_HEALTH: "off" }),
        payload(event, box, extra),
      );
      assert.equal(r.code, 0, r.stderr);
      await until(() => reports(loom).length > i);
    }
    await quiet(box);
    onlyMarks(loom);
    // Its test run is neither sent nor kept for the close.
    assert.equal(fs.existsSync(checksLog(box)), false);
    const sent = reports(loom);
    assert.deepEqual(
      sent.map((b) => [b.waiting, b.turn_open]),
      [
        ["permission", undefined],
        ["", true],
        ["", false],
      ],
    );
  } finally {
    await loom.close();
    await removeSandbox(box);
  }
});
