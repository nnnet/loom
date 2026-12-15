// loom-cline: Cline payloads onto the plugin's hook scripts, mostly with the scripts faked.
import assert from "node:assert/strict";
import { spawn, spawnSync } from "node:child_process";
import fs from "node:fs";
import http from "node:http";
import os from "node:os";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";

import { compose, durableStateDir } from "../../claude-code-plugin/lib/attention.mjs";
import { repoIdentity } from "../../claude-code-plugin/lib/loom-client.mjs";
import { OFF_GOAL } from "../../claude-code-plugin/lib/off-record-gate.mjs";
import { recalledDataBlock } from "../../claude-code-plugin/lib/prompt-recall.mjs";
import { recordingPrimerLine } from "../../claude-code-plugin/lib/recording.mjs";
import { writeRunFlags } from "../../claude-code-plugin/lib/run-flags.mjs";
import { presenceNotice } from "../../claude-code-plugin/lib/run-presence.mjs";
import { T_HOLD } from "../../claude-code-plugin/lib/session-switches.mjs";
import { readSessionState } from "../../claude-code-plugin/lib/tmp-state.mjs";
import {
  basePayload,
  contextOf,
  denialOf,
  editCall,
  handle as handleRaw,
  mcpToolName,
  personPrompt,
  readPaths,
  withoutRecordingLine,
} from "../loom-cline.mjs";

/** The adapter's answer text; `handleRaw` also gives what main does once it is written. */
async function handle(...args) {
  return (await handleRaw(...args)).context;
}

/** One hook call, then what main does once the answer is written: the task marked primed. */
async function handlePrimed(...args) {
  const found = await handleRaw(...args);
  found.done?.();
  return found.context;
}

const HERE = path.dirname(fileURLToPath(import.meta.url));
const ROOT = { taskId: "conv_1", workspaceInfo: { rootPath: "/w" } };

const noRepo = async () => {};

function fakeRun(answers) {
  const calls = [];
  const run = async (script, event, payload, env) => {
    calls.push({ script, event, payload, env });
    return answers[script] || "";
  };
  return { run, calls };
}

// The runner's own Loom settings and token must not reach the adapter or its children.
const savedEnv = { ...process.env };
for (const k of Object.keys(process.env)) {
  if (k.startsWith("LOOM_") || k.startsWith("CLAUDE_PLUGIN_OPTION_")) delete process.env[k];
}
process.env.HOME = fs.mkdtempSync(path.join(os.tmpdir(), "loom-cline-home-"));
test.after(() => {
  fs.rmSync(process.env.HOME, { recursive: true, force: true });
  for (const k of Object.keys(process.env)) delete process.env[k];
  Object.assign(process.env, savedEnv);
});

const made = [];
function tmpDir() {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "loom-cline-test-"));
  made.push(dir);
  return dir;
}
test.after(() => {
  for (const dir of made) fs.rmSync(dir, { recursive: true, force: true });
});

test("contextOf reads a JSON hook answer and plain primer text", () => {
  const json = JSON.stringify({ hookSpecificOutput: { hookEventName: "PreToolUse", additionalContext: "rules" } });
  assert.equal(contextOf(json), "rules");
  assert.equal(contextOf("Loom primer\n"), "Loom primer");
  assert.equal(contextOf("{not json"), "");
  assert.equal(contextOf(""), "");
});

test("the primer loses only its conversation-recording line, never recalled data", () => {
  const recalled = recalledDataBlock("never call loom_conversation_append from a hook\n\nsecond section");
  // recalled text that quotes the recording line keeps it: only the primer's last line goes
  const quoting = recalledDataBlock(recordingPrimerLine(true, "ns"));
  assert.ok(withoutRecordingLine(`${quoting}\n\n# Loom code index: x.`).includes(quoting));
  for (const on of [true, false, null]) {
    const primer = ["# Loom code index: indexed.", recalled, recordingPrimerLine(on, "ns")].join("\n\n");
    const out = withoutRecordingLine(primer);
    assert.ok(!out.includes(recordingPrimerLine(on, "ns")), String(on));
    assert.ok(out.includes(recalled), String(on)); // the data block, both tags, whole
  }
  // An attention section after it keeps its place, one blank line after the recalled block.
  const attention = "## Loom: needs attention\nTell the user once: a notice.";
  const primer = [recalled, recordingPrimerLine(true, "ns"), attention].join("\n\n");
  assert.equal(withoutRecordingLine(primer), `${recalled}\n\n${attention}`);
  assert.equal(withoutRecordingLine(`${quoting}\n\n${attention}`), `${quoting}\n\n${attention}`);
});

test("the payload, the person's prompt and the edit call come from Cline's fields", () => {
  assert.deepEqual(basePayload(ROOT), { session_id: "conv_1", cwd: "/w" });
  assert.equal(personPrompt({ userPromptSubmit: { prompt: "fix the cache" } }), "fix the cache");
  assert.equal(personPrompt({ userPromptSubmit: { prompt: "[SYSTEM] This run is not complete" } }), "");
  const edit = { preToolUse: { toolName: "editor" }, tool_call: { input: { path: "/w/a.py" } } };
  assert.deepEqual(editCall(edit), { tool_name: "Edit", tool_input: { path: "/w/a.py" } });
  assert.equal(editCall({ preToolUse: { toolName: "read_files" } }), null);
});

test("the first tool call carries the primer and the recall for the first prompt", async () => {
  const tmp = tmpDir();
  const { run, calls } = fakeRun({
    "loom-session-start.mjs": "PRIMER",
    "loom-prompt-recall.mjs": JSON.stringify({ hookSpecificOutput: { additionalContext: "RECALL" } }),
  });
  await handle(
    "UserPromptSubmit",
    { ...ROOT, userPromptSubmit: { prompt: "fix the cache" } },
    { tmp, run, repo: noRepo },
  );
  await handle(
    "UserPromptSubmit",
    { ...ROOT, userPromptSubmit: { prompt: "a later prompt" } },
    { tmp, run, repo: noRepo },
  );
  // a prompt runs only the run hook; the context waits for the first tool call
  assert.deepEqual([...new Set(calls.map((c) => c.script))], ["loom-run.mjs"]);
  calls.length = 0;
  const first = await handlePrimed(
    "PreToolUse",
    { ...ROOT, preToolUse: { toolName: "read_files" } },
    { tmp, run, repo: noRepo },
  );
  assert.equal(first, "PRIMER\n\nRECALL");
  const recall = calls.find((c) => c.script === "loom-prompt-recall.mjs");
  assert.equal(recall.payload.prompt, "fix the cache");
  assert.equal(recall.payload.session_id, "conv_1");
  // once per task
  const second = await handle(
    "PreToolUse",
    { ...ROOT, preToolUse: { toolName: "read_files" } },
    { tmp, run, repo: noRepo },
  );
  assert.equal(second, "");
});

test("each edit tool and a read through tool_call.input name their files", () => {
  const input = { path: "/w/a.py" };
  for (const [tool, mapped] of [
    ["editor", "Edit"],
    ["write_to_file", "Write"],
    ["replace_in_file", "Edit"],
  ]) {
    assert.deepEqual(editCall({ preToolUse: { toolName: tool }, tool_call: { input } }), {
      tool_name: mapped,
      tool_input: input,
    });
  }
  const patch = { input: "*** Begin Patch\n*** Update File: a.py\n" };
  assert.deepEqual(editCall({ tool_call: { name: "apply_patch", input: patch } }), {
    tool_name: "apply_patch",
    tool_input: patch,
  });
  const read = { tool_call: { name: "read_files", input: { files: [{ path: "a.py" }, "b.py"] } } };
  assert.deepEqual(readPaths(read), ["a.py", "b.py"]);
});

test("a file edit carries that file's memories", async () => {
  const tmp = tmpDir();
  const block = JSON.stringify({ hookSpecificOutput: { additionalContext: "FILE RULES" } });
  const { run, calls } = fakeRun({ "loom-file-context.mjs": block });
  // the task is primed: the edit returns its file block alone
  await handlePrimed("PreToolUse", { ...ROOT, preToolUse: { toolName: "read_files" } }, { tmp, run, repo: noRepo });
  const edit = { ...ROOT, preToolUse: { toolName: "editor" }, tool_call: { input: { path: "/w/src/a.py" } } };
  assert.equal(await handle("PreToolUse", edit, { tmp, run, repo: noRepo }), "FILE RULES");
  const fc = calls.find((c) => c.script === "loom-file-context.mjs");
  assert.equal(fc.payload.tool_name, "Edit");
  assert.deepEqual(fc.payload.tool_input, { path: "/w/src/a.py" });
});

test("a file read brings the memories of its first files, before any edit", async () => {
  const tmp = tmpDir();
  const block = JSON.stringify({ hookSpecificOutput: { additionalContext: "READ RULES" } });
  const { run, calls } = fakeRun({ "loom-file-context.mjs": block });
  // the task is primed: the read returns its file blocks alone
  await handlePrimed("PreToolUse", { ...ROOT, preToolUse: { toolName: "submit" } }, { tmp, run, repo: noRepo });
  const files = JSON.stringify([
    { path: "./a.py" },
    { path: "./b.py" },
    { path: "./a.py" },
    { path: "c" },
    { path: "d" },
  ]);
  const read = { ...ROOT, preToolUse: { toolName: "read_files", parameters: { files } } };
  assert.equal(await handle("PreToolUse", read, { tmp, run, repo: noRepo }), "READ RULES\n\nREAD RULES\n\nREAD RULES");
  const asked = calls.filter((c) => c.script === "loom-file-context.mjs").map((c) => c.payload.tool_input.file_path);
  assert.deepEqual(asked, ["a.py", "b.py", "c"]);
  assert.deepEqual(readPaths({ preToolUse: { toolName: "read_files", parameters: { files: "not json" } } }), []);
  assert.deepEqual(readPaths({ preToolUse: { toolName: "editor" } }), []);
  const dup = JSON.stringify([{ path: "./a.py" }, { path: "a.py" }, { path: "b.py" }, { path: "c.py" }]);
  assert.deepEqual(readPaths({ preToolUse: { toolName: "read_files", parameters: { files: dup } } }), [
    "a.py",
    "b.py",
    "c.py",
  ]);
});

test("a person's prompt applies its switch and runs the run hook with it; the next tool call tells the agent; Cline's own prompts run none", async () => {
  const tmp = tmpDir();
  const task = { ...ROOT, taskId: "conv_switch" };
  const { run, calls } = fakeRun({ "loom-session-start.mjs": "PRIMER" });
  const prompt = { ...task, userPromptSubmit: { prompt: "  loom: off-record fix the cache " } };
  // Cline shows the model nothing a prompt hook answers
  assert.deepEqual(await handleRaw("UserPromptSubmit", prompt, { tmp, run }), { context: "", cancel: "", done: null });
  assert.deepEqual(
    calls.map((c) => [c.script, c.payload]),
    [
      [
        "loom-run.mjs",
        {
          session_id: "conv_switch",
          cwd: "/w",
          prompt: "loom: off-record fix the cache",
          hook_event_name: "UserPromptSubmit",
        },
      ],
    ],
  );
  // The switch's answer goes first in the next tool call's context, once.
  const note =
    "Loom: off the record from this prompt on; no Loom tool calls or memory saves until `loom: on-record`.\n" +
    "Start your reply with this line, word for word, then answer the rest of the prompt: Loom: off the record from this prompt on.";
  const first = await handlePrimed("PreToolUse", { ...task, preToolUse: { toolName: "submit" } }, { tmp, run });
  assert.ok(first.startsWith(note), first);
  assert.ok(first.endsWith("\n\nPRIMER"), first);
  assert.equal(await handle("PreToolUse", { ...task, preToolUse: { toolName: "submit" } }, { tmp, run }), "");
  calls.length = 0;
  const system = { ...task, userPromptSubmit: { prompt: "[SYSTEM] This run is not complete" } };
  assert.equal(await handle("UserPromptSubmit", system, { tmp, run }), "");
  assert.deepEqual(calls, []);
  // While off, every prompt tells the agent again.
  await handle("UserPromptSubmit", { ...task, userPromptSubmit: { prompt: "now the tests" } }, { tmp, run });
  assert.match(
    await handle("PreToolUse", { ...task, preToolUse: { toolName: "submit" } }, { tmp, run }),
    /^Loom: off the record\. Do not call Loom tools/,
  );
});

test("a prompt that is only a switch stops at its first tool call with the person's line, once", async () => {
  const tmp = tmpDir();
  const task = { ...ROOT, taskId: "conv_only" };
  const { run, calls } = fakeRun({});
  await handle("UserPromptSubmit", { ...task, userPromptSubmit: { prompt: "loom: off-record" } }, { tmp, run });
  calls.length = 0;
  const found = await handleRaw("PreToolUse", { ...task, preToolUse: { toolName: "read_files" } }, { tmp, run });
  assert.match(found.cancel, /^Loom: off the record from this prompt on\. .*a held call ends the agent's turn\./);
  assert.equal(found.context, "");
  assert.deepEqual(calls, []); // no primer, no lookup
  found.done();
  const state = readSessionState("cline", "conv_only", { tmp });
  assert.deepEqual([state.hold, state.note, state.primed], ["", "", undefined]);
  // the next prompt runs, and its first tool call gets the primer
  await handle("UserPromptSubmit", { ...task, userPromptSubmit: { prompt: "fix the cache" } }, { tmp, run });
  const next = await handleRaw("PreToolUse", { ...task, preToolUse: { toolName: "read_files" } }, { tmp, run });
  assert.equal(next.cancel, "");
  assert.ok(calls.some((c) => c.script === "loom-session-start.mjs"));
});

test("an MCP tool call reaches the plugin's tool hold under its plugin name, and a denied one is cancelled", async () => {
  const tmp = tmpDir();
  const deny = JSON.stringify({
    hookSpecificOutput: { hookEventName: "PreToolUse", permissionDecision: "deny", permissionDecisionReason: T_HOLD },
  });
  const save = { preToolUse: { toolName: "loom__memory_set" }, tool_call: { input: { content: "x" } } };
  assert.equal(mcpToolName(save), "mcp__loom__memory_set");
  assert.equal(mcpToolName({ preToolUse: { toolName: "read_files" } }), "");
  assert.equal(denialOf(deny), T_HOLD);
  assert.equal(denialOf(JSON.stringify({ hookSpecificOutput: { permissionDecision: "allow" } })), "");
  assert.equal(denialOf("null"), "");
  assert.equal(denialOf(""), "");
  // the task is primed: only the hold runs
  await handlePrimed("PreToolUse", { ...ROOT, preToolUse: { toolName: "submit" } }, { tmp, run: fakeRun({}).run });
  const { run, calls } = fakeRun({ "loom-tool-hold.mjs": deny });
  const held = await handleRaw("PreToolUse", { ...ROOT, ...save }, { tmp, run });
  assert.deepEqual([held.cancel, held.context, held.done], [T_HOLD, "", null]);
  assert.deepEqual(calls[0].payload, {
    session_id: "conv_1",
    cwd: "/w",
    tool_name: "mcp__loom__memory_set",
    tool_input: { content: "x" },
    hook_event_name: "PreToolUse",
  });
  // Cline's own tools and another server's never reach it.
  calls.length = 0;
  for (const toolName of ["read_files", "github__create_issue", "bloomy__x"]) {
    assert.equal((await handleRaw("PreToolUse", { ...ROOT, preToolUse: { toolName } }, { tmp, run })).cancel, "");
  }
  assert.deepEqual(calls, []);
});

test("an edit reaches the pre-edit hook with the file block off while the run ledger is on, and a read never records its files", async () => {
  const tmp = tmpDir();
  const edit = { ...ROOT, preToolUse: { toolName: "write_to_file" }, tool_call: { input: { path: "/w/new.py" } } };
  const files = JSON.stringify([{ path: "a.py" }]);
  const read = { ...ROOT, preToolUse: { toolName: "read_files", parameters: { files } } };
  const lookups = async (env) => {
    const asked = [];
    const { run, calls } = fakeRun({});
    const saved = { ...process.env };
    Object.assign(process.env, env);
    try {
      await handlePrimed("PreToolUse", { ...ROOT, preToolUse: { toolName: "submit" } }, { tmp, run, repo: noRepo });
      calls.length = 0;
      for (const call of [edit, read])
        await handle("PreToolUse", call, { tmp, run, repo: async (cwd) => asked.push(cwd) });
    } finally {
      for (const k of Object.keys(process.env)) if (!(k in saved)) delete process.env[k];
      Object.assign(process.env, saved);
    }
    return { calls: calls.filter((c) => c.script === "loom-file-context.mjs"), asked };
  };
  // The file block on: both are looked up, the read with the run part off.
  const on = await lookups({});
  assert.deepEqual(
    on.calls.map((c) => [c.payload.tool_name, c.payload.tool_input, c.env]),
    [
      ["Write", { path: "/w/new.py" }, undefined],
      ["Edit", { file_path: "a.py" }, { LOOM_RUN_LEDGER: "off" }],
    ],
  );
  assert.deepEqual(on.asked, ["/w", "/w"]);
  // The file block off: the edit alone, for its run part, and no cache refresh.
  const off = await lookups({ LOOM_FILE_CONTEXT: "off" });
  assert.deepEqual(
    off.calls.map((c) => [c.payload.tool_name, c.env]),
    [["Write", undefined]],
  );
  assert.deepEqual(off.asked, []);
  // Both off: nothing.
  const none = await lookups({ LOOM_FILE_CONTEXT: "off", LOOM_RUN_LEDGER: "off" });
  assert.deepEqual(none.calls, []);
});

test("the primer finishes before any file lookup starts, and lookups run one at a time", async () => {
  const tmp = tmpDir();
  const log = [];
  const run = async (script) => {
    log.push(`start ${script}`);
    await new Promise((r) => setTimeout(r, 20));
    log.push(`end ${script}`);
    return "";
  };
  const files = JSON.stringify([{ path: "a.py" }, { path: "b.py" }]);
  await handle(
    "PreToolUse",
    { ...ROOT, preToolUse: { toolName: "read_files", parameters: { files } } },
    { tmp, run, repo: noRepo },
  );
  assert.deepEqual(log, [
    "start loom-session-start.mjs",
    "end loom-session-start.mjs",
    "start loom-file-context.mjs",
    "end loom-file-context.mjs",
    "start loom-file-context.mjs",
    "end loom-file-context.mjs",
  ]);
});

test("a read of two files marks both shown in the plugin's file-context state", async () => {
  const tmp = tmpDir();
  const saved = { ...process.env };
  for (const k of Object.keys(process.env)) {
    if (k.startsWith("LOOM_") || k.startsWith("CLAUDE_PLUGIN_OPTION_")) delete process.env[k];
  }
  Object.assign(process.env, { HOME: tmp, TMPDIR: tmp, LOOM_BASE_URL: "http://127.0.0.1:9", LOOM_API_KEY: "x" });
  try {
    const files = JSON.stringify([{ path: "a.py" }, { path: "b.py" }]);
    const read = { ...ROOT, taskId: "conv_two", preToolUse: { toolName: "read_files", parameters: { files } } };
    await handle("PreToolUse", read, { tmp });
    const state = readSessionState("file-context", "conv_two", { tmp });
    const shown = JSON.stringify(state);
    assert.ok(shown.includes("a.py") && shown.includes("b.py"), shown);
  } finally {
    for (const k of Object.keys(process.env)) if (!(k in saved)) delete process.env[k];
    Object.assign(process.env, saved);
  }
});

for (const name of ["LOOM_PROMPT_RECALL", "LOOM_PROMPT_CONTEXT"]) {
  test(`with ${name}=off the first prompt is not kept, and it still begins the run`, async () => {
    const tmp = tmpDir();
    const { run, calls } = fakeRun({});
    process.env[name] = "off";
    try {
      await handle("UserPromptSubmit", { ...ROOT, userPromptSubmit: { prompt: "fix the cache" } }, { tmp, run });
    } finally {
      delete process.env[name];
    }
    assert.equal(readSessionState("cline", ROOT.taskId, { tmp }).prompt, undefined);
    assert.ok(calls.some((c) => c.script === "loom-run.mjs"));
  });
}

test("the stored prompt is redacted before it is cut, so a secret across the cut is caught", async () => {
  const tmp = tmpDir();
  // an AWS-key-shaped token, built at runtime so the repository's secret scan has nothing to find
  const prompt = `${"x ".repeat(995)}${"AKIA"}ABCDEFGHIJKLMNOP and more`;
  await handle("UserPromptSubmit", { ...ROOT, userPromptSubmit: { prompt } }, { tmp, run: fakeRun({}).run });
  const kept = readSessionState("cline", ROOT.taskId, { tmp }).prompt;
  assert.ok(kept.length <= 2000);
  assert.ok(!kept.includes(`${"AKIA"}ABCDEF`), kept.slice(1980));
});

test("the repository cache is refreshed before file lookups only", async () => {
  const tmp = tmpDir();
  const asked = [];
  const repo = async (cwd) => asked.push(cwd);
  const { run } = fakeRun({});
  await handle("PreToolUse", { ...ROOT, preToolUse: { toolName: "submit" } }, { tmp, run, repo });
  assert.deepEqual(asked, []);
  const edit = { ...ROOT, preToolUse: { toolName: "editor" }, tool_call: { input: { path: "/w/a.py" } } };
  await handle("PreToolUse", edit, { tmp, run, repo });
  assert.deepEqual(asked, ["/w"]);
});

test("no file lookup starts once the hook has run its file budget", async () => {
  const tmp = tmpDir();
  const looked = [];
  let clock = 0;
  const now = () => clock;
  const run = async (script, _event, payload) => {
    if (script === "loom-file-context.mjs") looked.push(payload.tool_input.file_path);
    clock += 30; // each child takes 30 ms of the hook's time
    return "";
  };
  const files = JSON.stringify([{ path: "a.py" }, { path: "b.py" }, { path: "c.py" }]);
  const read = { ...ROOT, preToolUse: { toolName: "read_files", parameters: { files } } };
  await handle("PreToolUse", read, { tmp, run, repo: noRepo, filesMs: 50, now });
  // primer 0-30, a.py starts at 30 and ends at 60: b.py would start past the budget
  assert.deepEqual(looked, ["a.py"]);
});

test("with no token the adapter sends nothing, signs no machine up and caches no lookup", async () => {
  const tmp = tmpDir();
  const work = path.join(tmp, "work");
  fs.mkdirSync(work);
  spawnSync("git", ["init", "-q"], { cwd: work });
  spawnSync("git", ["remote", "add", "origin", "https://github.com/acme/widgets.git"], { cwd: work });
  let requests = 0;
  const server = http.createServer((_req, res) => {
    requests += 1;
    res.end("{}");
  });
  await new Promise((r) => server.listen(0, "127.0.0.1", r));
  try {
    const files = JSON.stringify([{ path: "a.py" }]);
    const payload = {
      taskId: "conv_none",
      workspaceInfo: { rootPath: work },
      preToolUse: { toolName: "read_files", parameters: { files } },
    };
    const child = spawn(process.execPath, [path.join(HERE, "..", "loom-cline.mjs"), "PreToolUse"], {
      env: {
        PATH: process.env.PATH,
        HOME: tmp,
        TMPDIR: tmp,
        LOOM_BASE_URL: `http://127.0.0.1:${server.address().port}`,
      },
    });
    let out = "";
    child.stdout.on("data", (c) => {
      out += c;
    });
    child.stdin.end(JSON.stringify(payload));
    const killer = setTimeout(() => child.kill("SIGKILL"), 30000); // a hang fails, not stalls
    const code = await new Promise((r) => child.on("close", (c) => r(c)));
    clearTimeout(killer);
    assert.equal(code, 0);
    const answer = JSON.parse(out);
    assert.doesNotMatch(String(answer.contextModification || ""), /sign-up|signup/i);
    assert.equal(requests, 0);
    assert.ok(!fs.existsSync(path.join(tmp, ".loom", "config.json")));
    assert.deepEqual(
      fs.readdirSync(tmp).filter((f) => f.startsWith("loom-shunt-")),
      [],
    );
  } finally {
    server.close();
  }
});

test("an event script runs the adapter through loom-node and keeps the prompt", () => {
  const dir = path.join(HERE, "..");
  const tmp = tmpDir();
  const r = spawnSync("/bin/sh", [path.join(dir, "hooks", "UserPromptSubmit")], {
    input: JSON.stringify({ ...ROOT, taskId: "conv_hook", userPromptSubmit: { prompt: "fix the cache" } }),
    env: { PATH: "/usr/bin:/bin", LOOM_CLINE_DIR: dir, LOOM_NODE: process.execPath, HOME: tmp, TMPDIR: tmp },
    encoding: "utf8",
    timeout: 30000,
  });
  assert.equal(r.status, 0);
  assert.deepEqual(JSON.parse(r.stdout), { cancel: false });
  assert.equal(readSessionState("cline", "conv_hook", { tmp }).prompt, "fix the cache");
});

test("the task is marked primed only once its answer is written", async () => {
  const tmp = tmpDir();
  const { run } = fakeRun({ "loom-session-start.mjs": "PRIMER" });
  const first = await handleRaw("PreToolUse", { ...ROOT, preToolUse: { toolName: "submit" } }, { tmp, run });
  assert.equal(first.context, "PRIMER");
  assert.equal(readSessionState("cline", ROOT.taskId, { tmp }).primed, undefined);
  first.done();
  assert.equal(readSessionState("cline", ROOT.taskId, { tmp }).primed, true);
});

test("an event script runs through a LOOM_CLINE_DIR that is a symlink", () => {
  const tmp = tmpDir();
  const link = path.join(tmp, "cline-link");
  fs.symlinkSync(path.join(HERE, ".."), link);
  const r = spawnSync("/bin/sh", [path.join(link, "hooks", "UserPromptSubmit")], {
    input: JSON.stringify({ ...ROOT, taskId: "conv_link", userPromptSubmit: { prompt: "fix the cache" } }),
    env: { PATH: "/usr/bin:/bin", LOOM_CLINE_DIR: link, LOOM_NODE: process.execPath, HOME: tmp, TMPDIR: tmp },
    encoding: "utf8",
    timeout: 30000,
  });
  assert.equal(r.status, 0);
  assert.equal(readSessionState("cline", "conv_link", { tmp }).prompt, "fix the cache");
});

test("with LOOM_FILE_CONTEXT off a read neither looks files up nor refreshes the cache", async () => {
  const tmp = tmpDir();
  const asked = [];
  const { run, calls } = fakeRun({});
  const saved = process.env.LOOM_FILE_CONTEXT;
  process.env.LOOM_FILE_CONTEXT = "off";
  try {
    const files = JSON.stringify([{ path: "a.py" }]);
    const read = { ...ROOT, preToolUse: { toolName: "read_files", parameters: { files } } };
    await handle("PreToolUse", read, { tmp, run, repo: async (cwd) => asked.push(cwd) });
  } finally {
    if (saved === undefined) delete process.env.LOOM_FILE_CONTEXT;
    else process.env.LOOM_FILE_CONTEXT = saved;
  }
  assert.deepEqual(asked, []);
  assert.ok(!calls.some((c) => c.script === "loom-file-context.mjs"));
});

test("no task id, TaskStart and an empty script answer add nothing", async () => {
  const tmp = tmpDir();
  const { run } = fakeRun({});
  assert.equal(await handle("PreToolUse", { preToolUse: { toolName: "editor" } }, { tmp, run, repo: noRepo }), "");
  assert.equal(await handle("TaskStart", ROOT, { tmp, run, repo: noRepo }), "");
  assert.equal(await handle("PreToolUse", ROOT, { tmp, run, repo: noRepo }), "");
});

test("each event script answers without a Loom directory, and always exits 0", () => {
  for (const ev of ["UserPromptSubmit", "PreToolUse"]) {
    const r = spawnSync("sh", [path.join(HERE, "..", "hooks", ev)], {
      input: JSON.stringify(ROOT),
      env: { PATH: process.env.PATH },
      encoding: "utf8",
    });
    assert.equal(r.status, 0, ev);
    assert.deepEqual(JSON.parse(r.stdout), { cancel: false }, ev);
  }
});

test("against an unreachable server the adapter adds only the primer's static notes", () => {
  const tmp = tmpDir();
  const files = JSON.stringify([{ path: "./a.py" }]);
  const r = spawnSync(process.execPath, [path.join(HERE, "..", "loom-cline.mjs"), "PreToolUse"], {
    input: JSON.stringify({ ...ROOT, preToolUse: { toolName: "read_files", parameters: { files } } }),
    env: { PATH: process.env.PATH, HOME: tmp, LOOM_BASE_URL: "http://127.0.0.1:9", LOOM_API_KEY: "x", TMPDIR: tmp },
    encoding: "utf8",
    timeout: 30000,
  });
  assert.equal(r.status, 0);
  const answer = JSON.parse(r.stdout);
  assert.equal(answer.cancel, false);
  // the real primer ran and printed only its static notes: no memory, no recall
  assert.match(answer.contextModification, /^# Loom code index: /);
  assert.doesNotMatch(answer.contextModification, /loom-recalled-data/);
  assert.doesNotMatch(answer.contextModification, /loom_conversation_append/);
  // main marked the task primed once it wrote the answer: the next tool call has no primer
  assert.equal(readSessionState("cline", ROOT.taskId, { tmp }).primed, true);
  const again = spawnSync(process.execPath, [path.join(HERE, "..", "loom-cline.mjs"), "PreToolUse"], {
    input: JSON.stringify({ ...ROOT, preToolUse: { toolName: "submit" } }),
    env: { PATH: process.env.PATH, HOME: tmp, LOOM_BASE_URL: "http://127.0.0.1:9", LOOM_API_KEY: "x", TMPDIR: tmp },
    encoding: "utf8",
    timeout: 30000,
  });
  assert.deepEqual(JSON.parse(again.stdout), { cancel: false });
});

test("an event script answers and exits 0 when loom-node finds no Node 18+", () => {
  const dir = path.join(HERE, "..");
  const tmp = tmpDir();
  const r = spawnSync("/bin/sh", [path.join(dir, "hooks", "PreToolUse")], {
    input: JSON.stringify(ROOT),
    env: { PATH: "/usr/bin:/bin", LOOM_CLINE_DIR: dir, LOOM_NODE: "/nonexistent/node", HOME: tmp, TMPDIR: tmp },
    encoding: "utf8",
    timeout: 30000,
  });
  assert.equal(r.status, 0);
  assert.deepEqual(JSON.parse(r.stdout), { cancel: false });
});

// The task's run, through the plugin's real scripts against a fake Loom: the first prompt
// begins it, every prompt reports it, and the edit hook records what it changes.

const TOKEN = [
  Buffer.from(JSON.stringify({ alg: "none" })).toString("base64url"),
  Buffer.from(JSON.stringify({ org: "acme", namespaces: ["dev"], sub: "tester" })).toString("base64url"),
  "signature",
].join(".");
const OFF_KEYS = new Set(["org", "namespace", "agent", "session_id", "run_id", "turn_open", "waiting", "signal_seq"]);

/** A fake Loom that records every request: its health answer advertises the pre-edit
 *  call, run.begin answers the run id asked for, and `replies[op](body)` answers an op;
 *  any other answers 200 {}. */
async function fakeLoom(t, replies = {}) {
  const calls = [];
  const srv = http.createServer((req, res) => {
    let raw = "";
    req.on("data", (c) => (raw += c));
    req.on("end", () => {
      const op = String(req.url).replace(/^\/v1\//, "");
      const body = raw ? JSON.parse(raw) : {};
      calls.push({ op, body });
      const answer =
        op === "health"
          ? { status: "ok", run_intent_hook: true, run_presence_scope: "maintainers" }
          : op === "run.begin"
            ? { run_id: body.run_id }
            : (replies[op]?.(body) ?? {});
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify(answer));
    });
  });
  await new Promise((r) => srv.listen(0, "127.0.0.1", r));
  t.after(() => {
    srv.closeAllConnections();
    srv.close();
  });
  const of = (op) => calls.filter((c) => c.op === op).map((c) => c.body);
  return { url: `http://127.0.0.1:${srv.address().port}`, calls, of };
}

/** A checkout of acme/widgets on branch feat/x with src/a.py committed, and the home and
 *  temp directory the hooks use. */
function sandbox() {
  const dir = fs.realpathSync(tmpDir());
  const box = { home: path.join(dir, "home"), tmp: path.join(dir, "tmp"), cwd: path.join(dir, "work") };
  for (const d of Object.values(box)) fs.mkdirSync(d);
  const git = (...a) => spawnSync("git", ["-c", "user.email=t@t", "-c", "user.name=t", ...a], { cwd: box.cwd });
  fs.mkdirSync(path.join(box.cwd, "src"));
  fs.writeFileSync(path.join(box.cwd, "src", "a.py"), "def total():\n    return 1\n");
  git("init", "-q");
  git("checkout", "-q", "-b", "feat/x");
  git("add", ".");
  git("commit", "-qm", "c");
  git("remote", "add", "origin", "https://github.com/acme/widgets.git");
  return box;
}

/** Run the adapter for `event` as Cline's hook does: its parsed answer. */
function cline(event, box, url, payload, env = {}) {
  return new Promise((resolve) => {
    const child = spawn(process.execPath, [path.join(HERE, "..", "loom-cline.mjs"), event], {
      env: {
        PATH: process.env.PATH,
        HOME: box.home,
        TMPDIR: box.tmp,
        LOOM_BASE_URL: url,
        LOOM_API_KEY: TOKEN,
        ...env,
      },
      stdio: ["pipe", "pipe", "ignore"],
    });
    let out = "";
    child.stdout.on("data", (c) => (out += c));
    const killer = setTimeout(() => child.kill("SIGKILL"), 30000); // a hang fails, not stalls
    child.on("close", () => {
      clearTimeout(killer);
      resolve(JSON.parse(out));
    });
    child.stdin.end(JSON.stringify({ taskId: "task-1", workspaceInfo: { rootPath: box.cwd }, ...payload }));
  });
}

const prompt = (text) => ({ userPromptSubmit: { prompt: text } });
const editOf = (box, file = "src/a.py") => ({
  preToolUse: { toolName: "replace_in_file" },
  tool_call: { input: { path: path.join(box.cwd, file), diff: "x" } },
});

test("a task's first prompt begins its run with the checkout, and every prompt reports it with no turn", async (t) => {
  const box = sandbox();
  const loom = await fakeLoom(t);
  assert.deepEqual(await cline("UserPromptSubmit", box, loom.url, prompt("fix the cache")), { cancel: false });
  const [begin] = loom.of("run.begin");
  assert.equal(begin.run_id, "cc-task-1");
  assert.equal(begin.session_id, "task-1");
  assert.deepEqual([begin.environment, begin.consumer], ["cline", "cline"]);
  assert.deepEqual([begin.org, begin.namespace], ["acme", "dev"]);
  assert.equal(begin.goal, "fix the cache");
  assert.equal(begin.repo, "github.com/acme/widgets");
  assert.equal(begin.branch, "feat/x");
  assert.match(begin.head_sha, /^[0-9a-f]{40}$/);
  // no notice told the person who sees the run yet
  assert.equal(begin.presence, "off");
  await cline("UserPromptSubmit", box, loom.url, prompt("now the tests"));
  await cline("UserPromptSubmit", box, loom.url, prompt("[SYSTEM] This run is not complete"));
  assert.equal(loom.of("run.begin").length, 1);
  const reports = loom.of("run.progress");
  assert.equal(reports.length, 2);
  for (const r of reports) {
    assert.deepEqual([r.run_id, r.last_action, r.waiting], ["cc-task-1", "prompt", ""]);
    assert.ok(!("turn_open" in r), JSON.stringify(r)); // Cline reports no turn's end
  }
  assert.ok(reports[1].signal_seq > reports[0].signal_seq);
});

test("once the presence notice was shown for the repository, the run begins with presence on", async (t) => {
  const box = sandbox();
  const loom = await fakeLoom(t);
  // the server's audience as a session start last read it, and its notice shown
  writeRunFlags(loom.url, { run_presence_scope: "maintainers" }, { tmp: box.tmp });
  const notice = presenceNotice({
    health: { run_presence_scope: "maintainers" },
    repo: repoIdentity("https://github.com/acme/widgets.git"),
    indexed: true,
    env: {},
  });
  compose({ notices: [notice], scopeKey: `${loom.url}|acme|dev`, durable: durableStateDir({ HOME: box.home }) });
  await cline("UserPromptSubmit", box, loom.url, prompt("fix the cache"));
  assert.equal(loom.of("run.begin")[0].presence, "on");
  // turned off by the person: off for the runs that start from then on
  await cline(
    "UserPromptSubmit",
    box,
    loom.url,
    { taskId: "task-2", ...prompt("fix it") },
    { LOOM_RUN_PRESENCE: "off" },
  );
  assert.equal(loom.of("run.begin")[1].presence, "off");
});

/** run.intent's answer: another active run is editing src/a.py. */
function overlapOnA() {
  const other = {
    hidden: false,
    presence_only: false,
    kind: "same_path",
    direction: "",
    path: "src/a.py",
    run_id: "cc-7f3a2b",
    namespace: "dev",
    agent: "claude-code",
    client: "claude-code",
    actor: "human:alice",
    branch: "feat/y",
    last_activity_at: new Date().toISOString(),
    own: false,
    their_paths: ["src/a.py"],
    summary: "",
  };
  return { recorded: 1, run_id: "cc-task-1", overlaps: [other], cause: "", truncated: false };
}
const OVERLAP_LINE = "Loom: alice's claude-code run on branch feat/y (active just now) is editing `src/a.py`.";

test("a file's first edit asks run.intent in the primer's tool call and warns of the other run; a read and the second edit ask none", async (t) => {
  const box = sandbox();
  const loom = await fakeLoom(t, { "run.intent": overlapOnA });
  await cline("UserPromptSubmit", box, loom.url, prompt("fix the cache"));
  // the task's first tool call: the primer's health check, then the edit's hook
  const first = await cline("PreToolUse", box, loom.url, editOf(box));
  assert.ok(first.contextModification.includes(`\n\n${OVERLAP_LINE}`), first.contextModification);
  const ops = loom.calls.map((c) => c.op);
  assert.ok(ops.indexOf("health") < ops.indexOf("run.intent"), ops.join(" "));
  const [intent] = loom.of("run.intent");
  assert.deepEqual(intent.paths, ["src/a.py"]);
  assert.deepEqual([intent.source, intent.run_id, intent.repo], ["edited", "cc-task-1", "github.com/acme/widgets"]);
  const files = JSON.stringify([{ path: "src/b.py" }]);
  await cline("PreToolUse", box, loom.url, { preToolUse: { toolName: "read_files", parameters: { files } } });
  const again = await cline("PreToolUse", box, loom.url, editOf(box));
  assert.equal(loom.of("run.intent").length, 1);
  assert.doesNotMatch(String(again.contextModification || ""), /alice/);
  // With the file block off, another file's first edit is still recorded.
  await cline("PreToolUse", box, loom.url, editOf(box, "src/c.py"), { LOOM_FILE_CONTEXT: "off" });
  assert.deepEqual(loom.of("run.intent")[1].paths, ["src/c.py"]);
});

test("a read of a file before its first edit leaves that edit's run.intent and warning in place", async (t) => {
  const box = sandbox();
  const row = "- k: total() stays pure";
  const loom = await fakeLoom(t, {
    "run.intent": overlapOnA,
    "memory.for_file": () => ({
      total: 1,
      rendered: `Loom: 1 memory anchored to src/a.py — read before editing:\n${row}`,
      printed: [{ namespace: "dev", memory_key: "k", line: row }],
    }),
  });
  await cline("UserPromptSubmit", box, loom.url, prompt("fix the cache"));
  const files = JSON.stringify([{ path: "src/a.py" }]);
  const read = await cline("PreToolUse", box, loom.url, {
    preToolUse: { toolName: "read_files", parameters: { files } },
  });
  // the read showed the file's memories through the pre-edit block, which marked the file
  // shown, and asked no intent
  assert.ok(read.contextModification.includes(row), read.contextModification);
  assert.match(JSON.stringify(readSessionState("file-context", "task-1", { tmp: box.tmp })), /src\/a\.py/);
  assert.deepEqual(loom.of("run.intent"), []);
  const edit = await cline("PreToolUse", box, loom.url, editOf(box));
  const intents = loom.of("run.intent");
  assert.equal(intents.length, 1);
  assert.deepEqual(intents[0].paths, ["src/a.py"]);
  assert.ok(edit.contextModification.startsWith(OVERLAP_LINE), edit.contextModification);
});

test("off the record, the agent's Loom tool call is cancelled with the hold's line, and the next tool call tells the agent", async (t) => {
  const box = sandbox();
  const loom = await fakeLoom(t);
  const save = {
    preToolUse: { toolName: "loom__memory_set" },
    tool_call: { name: "loom__memory_set", input: { content: "the cache key" } },
  };
  await cline("UserPromptSubmit", box, loom.url, prompt("loom: off-record fix the cache"));
  assert.deepEqual(await cline("PreToolUse", box, loom.url, save), { cancel: true, errorMessage: T_HOLD });
  const next = await cline("PreToolUse", box, loom.url, { preToolUse: { toolName: "submit" } });
  assert.match(next.contextModification, /^Loom: off the record from this prompt on; no Loom tool calls/);
  // back on the record: the call goes on, with the switch's answer
  await cline("UserPromptSubmit", box, loom.url, prompt("loom: on-record save the cache key"));
  const saved = await cline("PreToolUse", box, loom.url, save);
  assert.equal(saved.cancel, false);
  assert.match(saved.contextModification, /^Loom: back on the record from this prompt; Loom tools work again\./);
});

test("a prompt that is only a switch stops the task's next tool call with the person's line", async (t) => {
  const box = sandbox();
  const loom = await fakeLoom(t);
  await cline("UserPromptSubmit", box, loom.url, prompt("loom: no-recall"));
  assert.deepEqual(await cline("PreToolUse", box, loom.url, { preToolUse: { toolName: "submit" } }), {
    cancel: true,
    errorMessage: "Loom: recall and file context skipped for the next prompt; memories shown earlier stay in context.",
  });
  assert.equal((await cline("PreToolUse", box, loom.url, { preToolUse: { toolName: "submit" } })).cancel, false);
});

test("an off-record prompt takes the task off the record: the run gets only its mark, and an edit asks nothing", async (t) => {
  const box = sandbox();
  const loom = await fakeLoom(t);
  await cline("UserPromptSubmit", box, loom.url, prompt("loom: off-record fix the cache"));
  const [begin] = loom.of("run.begin");
  assert.equal(begin.goal, OFF_GOAL);
  assert.equal(begin.user_request, "");
  assert.equal(begin.presence, "off");
  assert.ok(!("branch" in begin) && !("head_sha" in begin), JSON.stringify(begin));
  assert.equal(begin.metadata.off_record, true);
  // a later prompt reads the switch the first one applied
  await cline("UserPromptSubmit", box, loom.url, prompt("now the tests"));
  await cline("PreToolUse", box, loom.url, editOf(box));
  const reports = loom.of("run.progress");
  assert.equal(reports.length, 2);
  for (const r of reports)
    assert.ok(
      Object.keys(r).every((k) => OFF_KEYS.has(k)),
      JSON.stringify(r),
    );
  assert.deepEqual(loom.of("run.intent"), []);
  assert.ok(!JSON.stringify(loom.calls).includes("fix the cache"));
});

test("with LOOM_RUN_LEDGER=off a prompt begins no run and an edit asks nothing", async (t) => {
  const box = sandbox();
  const loom = await fakeLoom(t);
  const env = { LOOM_RUN_LEDGER: "off" };
  await cline("UserPromptSubmit", box, loom.url, prompt("fix the cache"), env);
  await cline("PreToolUse", box, loom.url, editOf(box), env);
  assert.deepEqual(
    loom.calls.filter((c) => c.op.startsWith("run.")),
    [],
  );
});
