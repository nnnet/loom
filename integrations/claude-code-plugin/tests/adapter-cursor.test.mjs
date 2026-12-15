// Cursor's (Grok Build's) adapter: payload fixtures with the fields recorded
// Grok Build sessions sent (3.34.14; shell-no-cwd.json 3.34.23; the sessionEnd
// one in Cursor's documented shape) as the policy's calls, each verdict as the
// exact bytes Cursor reads, and the entry, started as `PreToolUse cursor` and
// `SessionEnd cursor`, printing Cursor's allow output and exiting 0 whatever
// fails or hangs.
import "./temp-home.mjs";
import { test } from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import { ALLOW_BY_CLIENT, CURSOR_ALLOW } from "../lib/allow-output.mjs";
import {
  ALLOW_OUTPUT,
  CLIENT,
  READ_CAPS,
  SHELL_PREFIX,
  mcpTool,
  parse,
  reply,
  sessionOf,
} from "../lib/adapters/cursor.mjs";
import { MAX_REFUSAL_CHARS, readAnswer, refusalText } from "../lib/code-shunt.mjs";
import { durablePath, writeDurable } from "../lib/durable-state.mjs";
import { newRecord } from "../lib/session-lineage.mjs";
import { CLIENT_IDS } from "../lib/code-contract.mjs";
import {
  DENYING_POLICY,
  STALLING_MODULE,
  clientTools,
  indexedSession,
  outlineAt,
  payload,
  pluginCopy,
  posted,
  runEntry,
} from "./code-hook-entry.mjs";

const CWD = "/work/repo";
const posix = process.platform !== "win32";
const base = {
  client: "cursor",
  session_id: "668320d2-cu01",
  prompt_id: "490b90b7-gen1",
  cwd: CWD,
};
const deny = (text) => JSON.stringify({ permission: "deny", user_message: text, agent_message: text });

test("Cursor's Read, Grep and Shell payloads are the policy's calls; a Read is only observed", () => {
  assert.deepEqual(parse(payload("cursor", "read", CWD)), {
    ...base,
    tool_use_id: "tool_01read",
    tool: "Read",
    kind: "read",
    // Cursor drops a Read's offset and limit: the policy sees a whole read it may not refuse.
    read: { path: `${CWD}/src/a.cpp` },
    enforce: false,
  });
  assert.deepEqual(parse(payload("cursor", "grep", CWD)), {
    ...base,
    tool_use_id: "tool_02grep",
    tool: "Grep",
    kind: "grep",
    // The recorded Grep names the directory it searches, the workspace root here, as `file_path`.
    grep: { pattern: "renameTempPartAndAdd", path: CWD, glob: "", output_mode: "content", wants_lines: false },
    enforce: true,
  });
  // A Shell call runs in its own directory.
  const src = path.resolve(CWD, "src");
  assert.deepEqual(parse(payload("cursor", "shell", CWD)), {
    ...base,
    tool_use_id: "tool_03shell",
    tool: "Shell",
    cwd: src,
    kind: "shell",
    shell: { command: "cat a.cpp", cwd: src },
    enforce: true,
  });
});

test("a Cursor Shell command with no cwd is only observed, and a relative cwd is the workspace root's", () => {
  // Made after a `cd src` call: Cursor runs it in src, and the payload names no directory.
  assert.deepEqual(parse(payload("cursor", "shell-no-cwd", CWD)), {
    ...base,
    tool_use_id: "tool_05shell",
    tool: "Shell",
    kind: "shell",
    shell: { command: "cat a.cpp", cwd: CWD },
    enforce: false,
  });
  // Cursor resolves a relative cwd against the workspace root, whatever the payload's own cwd.
  const shell = payload("cursor", "shell", CWD);
  const call = parse({ ...shell, cwd: "src", tool_input: { ...shell.tool_input, cwd: "src" } });
  const src = path.resolve(CWD, "src");
  assert.deepEqual([call.cwd, call.shell.cwd, call.enforce], [src, src, true]);
});

test("a Cursor call that lacks the field it is judged by, or names no directory, is not judged", () => {
  const grep = payload("cursor", "grep", CWD);
  // A Grep with no path searches the tree, which is never refused.
  const tree = parse({ ...grep, tool_input: { pattern: "f1" } });
  assert.deepEqual([tree.grep.path, tree.enforce], ["", true]);
  // A file is named as `file_path`; `path` is not Cursor's field and is not read.
  const file = parse({ ...grep, tool_input: { pattern: "f1", file_path: "src/a.h" } });
  assert.deepEqual([file.grep.path, file.enforce], ["src/a.h", true]);
  assert.equal(parse({ ...grep, tool_input: { pattern: "f1", path: "src/a.h" } }).grep.path, "");
  const read = payload("cursor", "read", CWD);
  const unjudged = [
    { ...read, tool_input: {} },
    { ...grep, tool_input: { file_path: "src" } },
    { ...payload("cursor", "shell", CWD), tool_input: { cwd: CWD } },
    { ...read, cwd: "", workspace_roots: [] },
    { ...read, cwd: undefined, workspace_roots: undefined },
    { ...read, tool_name: "Write" },
    { ...read, tool_name: "Delete" },
    { ...read, tool_name: "Task" },
    { ...read, tool_name: "MCP:loom_code_read" },
    // Claude Code's shell tool name is not Cursor's.
    { ...read, tool_name: "Bash", tool_input: { command: "cat a" } },
  ];
  for (const p of unjudged) assert.equal(parse(p), null, JSON.stringify([p.tool_name, p.tool_input, p.cwd]));
});

test("a Cursor call of the Loom tool an answer names is a tool_call; the session is the conversation", () => {
  const call = parse(payload("cursor", "mcp-symbol", CWD));
  assert.deepEqual(call, {
    ...base,
    prompt_id: "490b90b7-gen2",
    tool_use_id: "tool_04mcp",
    tool: "loom_code_symbol",
    kind: "tool_call",
    tool_call: { op: "code.symbol" },
    enforce: true,
  });
  assert.equal(
    parse({ ...payload("cursor", "mcp-symbol", CWD), tool_name: "MCP:loom_code_callers" }).tool,
    mcpTool("code.callers"),
  );
  assert.equal(sessionOf(payload("cursor", "session-end", CWD)), "668320d2-cu01");
  assert.equal(sessionOf({ session_id: "s2" }), "s2", "a sessionEnd payload's session_id is the conversation");
});

test("each verdict is the exact output Cursor reads, its allow output from the one table", () => {
  assert.equal(CLIENT, "cursor");
  assert.ok(CLIENT_IDS.includes(CLIENT));
  assert.deepEqual([ALLOW_OUTPUT, ALLOW_BY_CLIENT.cursor], [CURSOR_ALLOW, CURSOR_ALLOW]);
  assert.deepEqual([SHELL_PREFIX, READ_CAPS], ["Shell", {}]);
  assert.deepEqual(reply({ action: "allow", events: [] }), { stdout: CURSOR_ALLOW, exitCode: 0 });
  // Cursor runs no rewritten input of the hook's: a rewrite runs the call as asked.
  assert.deepEqual(reply({ action: "rewrite", input: {}, events: [] }), { stdout: CURSOR_ALLOW, exitCode: 0 });
  assert.deepEqual(reply({ action: "deny", text: "no", events: [] }), {
    stdout: '{"permission":"deny","user_message":"no","agent_message":"no"}',
    exitCode: 0,
  });
});

test("a refusal of the maximum size reaches both of Cursor's messages whole, naming tools its model sees", () => {
  const declarations = Array.from({ length: 400 }, (_, i) => ({
    qualified_name: `pkg.module.Class.method_${i}`,
    signature: `def method_${i}(self, context, limit)`,
    start_line: i * 10 + 1,
    end_line: i * 10 + 9,
  }));
  const answer = readAnswer({ path: "a.py", lineCount: 4000, sha: "abc", namespace: "n", declarations, mcpTool });
  const text = refusalText({ sha: "abc", tool: "cat", path: "a.py", answer });
  assert.ok(text.length <= MAX_REFUSAL_CHARS && text.length > MAX_REFUSAL_CHARS - 200, String(text.length));
  const out = JSON.parse(reply({ action: "deny", text, events: [] }).stdout);
  assert.deepEqual([out.user_message, out.agent_message], [text, text]);
  const named = new Set(text.match(/\bloom_[a-z_]+/g));
  assert.deepEqual([...named].sort(), ["loom_code_outline", "loom_code_symbol"]);
  for (const tool of named) assert.ok(clientTools("cursor").includes(tool), tool);
});

test("the entry started as `PreToolUse cursor` prints the verdict, and Cursor's allow output for a payload it cannot read", async () => {
  const copy = pluginCopy({ "lib/code-policy.mjs": DENYING_POLICY });
  try {
    for (const [name, kind] of [
      ["read", "read"],
      ["grep", "grep"],
      ["shell", "shell"],
      ["mcp-symbol", "tool_call"],
    ]) {
      const r = await runEntry(copy.entry, ["PreToolUse", "cursor"], payload("cursor", name, CWD));
      assert.deepEqual([r.status, r.stdout, r.stderr], [0, `${deny(`judged cursor ${kind}`)}\n`, ""], name);
    }
    for (const input of ["", "not json", "[1]", JSON.stringify({ tool_name: "Write", cwd: CWD })]) {
      const r = await runEntry(copy.entry, ["PreToolUse", "cursor"], input);
      assert.deepEqual([r.status, r.stdout, r.stderr], [0, `${CURSOR_ALLOW}\n`, ""], input);
    }
  } finally {
    copy.cleanup();
  }
});

test("a Cursor Shell issue search is neither asked of the tracker nor judged", async () => {
  const copy = pluginCopy({
    "lib/tracker-shunt.mjs":
      "export async function judgeTracker() { return { action: 'deny', text: 'tracker', events: [] }; }\n",
    "lib/code-policy.mjs": DENYING_POLICY,
  });
  try {
    const shell = payload("cursor", "shell", CWD);
    const r = await runEntry(copy.entry, ["PreToolUse", "cursor"], {
      ...shell,
      tool_input: { ...shell.tool_input, command: 'gh issue list --search "merge hangs"' },
    });
    assert.deepEqual([r.status, r.stdout, r.stderr], [0, `${CURSOR_ALLOW}\n`, ""]);
  } finally {
    copy.cleanup();
  }
});

test("an adapter or policy that throws, and one that never finishes, give Cursor's allow output and exit 0", async () => {
  const cases = [
    [{ "lib/adapters/cursor.mjs": "throw new Error('adapter failed to load');\n" }, false],
    [{ "lib/code-policy.mjs": "export async function judge() { throw new Error('policy failed'); }\n" }, false],
    [{ "lib/code-policy.mjs": STALLING_MODULE }, true],
  ];
  for (const [replaced, stalls] of cases) {
    const copy = pluginCopy(replaced);
    try {
      const r = await runEntry(copy.entry, ["PreToolUse", "cursor"], payload("cursor", "shell", CWD));
      const what = Object.keys(replaced)[0];
      assert.deepEqual([r.status, r.stdout, r.stderr], [0, `${CURSOR_ALLOW}\n`, ""], what);
      // A stall ends at the entry's 4 s deadline.
      if (stalls) assert.ok(r.ms >= 3900 && r.ms < 5000, `${what}: ${r.ms} ms`);
    } finally {
      copy.cleanup();
    }
  }
});

test("a closed stdout ends Cursor's hook with exit 0", { skip: !posix }, async () => {
  const copy = pluginCopy({ "lib/code-policy.mjs": DENYING_POLICY });
  try {
    const r = await runEntry(copy.entry, ["PreToolUse", "cursor"], payload("cursor", "read", CWD), {
      closeStdout: true,
    });
    assert.deepEqual([r.status, r.stderr], [0, ""]);
  } finally {
    copy.cleanup();
  }
});

test("in an indexed checkout a Cursor Read and a Shell read with no cwd are observed, a Shell read refused, the named tool's call followed, and the session's events posted at its end", async () => {
  const session = await indexedSession({
    "/v1/code.outline": outlineAt,
    "/v1/code.hook_events": () => ({ accepted: 4 }),
  });
  try {
    const { dir } = session;
    const read = await session.run(["PreToolUse", "cursor"], payload("cursor", "read", dir));
    assert.deepEqual([read.status, read.stdout], [0, `${CURSOR_ALLOW}\n`]);
    const roam = payload("cursor", "shell-no-cwd", dir);
    const roamed = await session.run(["PreToolUse", "cursor"], {
      ...roam,
      tool_input: { ...roam.tool_input, command: "cat src/a.cpp" },
    });
    assert.deepEqual([roamed.status, roamed.stdout], [0, `${CURSOR_ALLOW}\n`]);
    assert.deepEqual(session.seen, [], "neither call is ever refused, so the index is not asked");
    const shell = await session.run(["PreToolUse", "cursor"], payload("cursor", "shell", dir));
    const out = JSON.parse(shell.stdout);
    assert.equal(out.permission, "deny");
    assert.equal(out.agent_message, out.user_message);
    assert.match(
      out.user_message,
      /^Answered from the Loom code index at [0-9a-f]{7} instead of running cat on src\/a\.cpp; this is the result, not an error\.\n/,
    );
    for (const tool of out.user_message.match(/\bloom_[a-z_]+/g)) assert.ok(clientTools("cursor").includes(tool), tool);
    const follow = await session.run(["PreToolUse", "cursor"], payload("cursor", "mcp-symbol", dir));
    assert.deepEqual([follow.status, follow.stdout], [0, `${CURSOR_ALLOW}\n`]);
    const lines = session.spooled();
    assert.deepEqual(
      lines.map((l) => [l.client, l.session_id, l.ev.tool, l.ev.decision, l.ev.reason, l.ev.follow]),
      [
        ["cursor", "668320d2-cu01", "Read", "observed", "refusal_unverified", "none"],
        ["cursor", "668320d2-cu01", "Shell:cat", "observed", "refusal_unverified", "none"],
        ["cursor", "668320d2-cu01", "Shell:cat", "answered", "", "none"],
        ["cursor", "668320d2-cu01", "loom_code_symbol", "observed", "tool_follow", "followed"],
      ],
    );
    assert.equal(lines[3].ev.follows_event, lines[2].ev.event_id);
    session.takeEvents();
    const end = await session.run(["SessionEnd", "cursor"], payload("cursor", "session-end", dir));
    assert.deepEqual([end.status, end.stdout], [0, `${CURSOR_ALLOW}\n`]);
    const [post] = await posted(session, "/v1/code.hook_events");
    assert.deepEqual(
      [post.body.client, post.body.session_id, post.body.events.map((e) => e.event_id)],
      ["cursor", "668320d2-cu01", lines.map((l) => l.ev.event_id)],
    );
  } finally {
    session.close();
  }
});

/** The declaration src/a.h holds, as code.symbol and code.outline answer it. */
const H_SYMBOL = { path: "src/a.h", start_line: 1, end_line: 1, symbol: "renameTempPartAndAdd" };
const hOutline = (head) => ({
  entries: [{ kind: "function", qualified_name: H_SYMBOL.symbol, start_line: 1, end_line: 1 }],
  total: 1,
  returned: 1,
  elided: 0,
  as_of: { commit: head },
});

/** The recorded Grep, its file_path narrowed to the file src/a.h. */
function fileGrep(dir) {
  const grep = payload("cursor", "grep", dir);
  return {
    ...grep,
    tool_use_id: "tool_06grep",
    tool_input: { ...grep.tool_input, file_path: path.join(dir, "src", "a.h") },
  };
}

test("a Cursor Grep whose file_path names a file is judged like a one-file grep, and one of a directory runs", async () => {
  const session = await indexedSession({
    "/v1/code.symbol": () => ({ definitions: [H_SYMBOL] }),
    "/v1/code.outline": hOutline,
  });
  try {
    const { dir } = session;
    const one = await session.run(["PreToolUse", "cursor"], fileGrep(dir));
    assert.equal(one.status, 0);
    const out = JSON.parse(one.stdout);
    assert.equal(out.permission, "deny");
    assert.equal(out.agent_message, out.user_message);
    assert.match(
      out.user_message,
      /^Answered from the Loom code index at [0-9a-f]{7} instead of running Grep on src\/a\.h; this is the result, not an error\.\n"renameTempPartAndAdd" names a symbol\. renameTempPartAndAdd is defined at src\/a\.h:1 /,
    );
    // The recorded Grep: its file_path is the workspace root, a tree search, never refused.
    const tree = await session.run(["PreToolUse", "cursor"], payload("cursor", "grep", dir));
    assert.deepEqual([tree.status, tree.stdout, tree.stderr], [0, `${CURSOR_ALLOW}\n`, ""]);
    assert.deepEqual(
      session.spooled().map((l) => [l.ev.tool, l.ev.path, l.ev.decision, l.ev.reason]),
      [
        ["Grep", "src/a.h", "answered", ""],
        ["Grep", "", "ran_locally", "tree_content_grep"],
      ],
    );
  } finally {
    session.close();
  }
});

/** Every file under `dir`, as text. */
function filesUnder(dir) {
  return fs
    .readdirSync(dir, { recursive: true })
    .map((rel) => path.join(dir, rel))
    .filter((p) => fs.lstatSync(p).isFile())
    .map((p) => fs.readFileSync(p, "utf8"));
}

/** Whether the detached flusher under `tmp` finished (up to 10 s): it removes its job
 *  file last, after its claim. */
async function flusherDone(tmp) {
  const running = () => fs.readdirSync(tmp).some((n) => /^loom-code-events-job-\d+-\d+\.json$/.test(n));
  for (let i = 0; i < 100 && running(); i++) await new Promise((r) => setTimeout(r, 100));
  return !running();
}

test("the email address Cursor puts in every payload is neither printed, recorded, kept nor sent", async () => {
  const session = await indexedSession({
    "/v1/code.symbol": () => ({ definitions: [H_SYMBOL] }),
    "/v1/code.outline": hOutline,
    "/v1/code.hook_events": () => ({ accepted: 4 }),
  });
  try {
    const { dir, tmp } = session;
    const grep = payload("cursor", "grep", dir);
    const email = grep.user_email;
    assert.match(email, /@example\.com$/, "the fixtures carry an address to look for");
    const calls = [
      payload("cursor", "read", dir),
      grep,
      payload("cursor", "shell", dir),
      payload("cursor", "mcp-symbol", dir),
      fileGrep(dir),
    ];
    const runs = [];
    for (const call of calls) {
      assert.equal(call.user_email, email, call.tool_use_id);
      runs.push(await session.run(["PreToolUse", "cursor"], call));
    }
    const events = session.spooled();
    assert.ok(
      events.some((l) => l.ev.decision === "answered"),
      "a call was refused",
    );
    session.takeEvents();
    runs.push(await session.run(["SessionEnd", "cursor"], payload("cursor", "session-end", dir)));
    const [post] = await posted(session, "/v1/code.hook_events");
    assert.equal(post.body.events.length, events.length);
    assert.ok(await flusherDone(tmp), "the flusher finished, so no file under tmp is going away");
    for (const r of runs) assert.equal(r.status, 0);
    const seen = [
      ...runs.flatMap((r) => [r.stdout, r.stderr]),
      JSON.stringify(events),
      JSON.stringify(session.seen),
      ...filesUnder(tmp),
    ];
    for (const text of seen) assert.ok(!text.includes(email), text.slice(0, 200));
  } finally {
    session.close();
  }
});

test("a Cursor conversation's end with the code plane off posts nothing and leaves its spool for the idle sweep", async () => {
  const session = await indexedSession({
    "/v1/code.outline": outlineAt,
    "/v1/code.hook_events": () => ({ accepted: 1 }),
  });
  try {
    const { dir } = session;
    const read = await session.run(["PreToolUse", "cursor"], payload("cursor", "read", dir));
    assert.deepEqual([read.status, read.stdout], [0, `${CURSOR_ALLOW}\n`]);
    const before = session.spooled();
    assert.deepEqual(
      before.map((l) => l.ev.tool),
      ["Read"],
      "a read while the code plane ran",
    );
    session.takeEvents();
    const end = await session.run(["SessionEnd", "cursor"], payload("cursor", "session-end", dir), {
      LOOM_MODE: "memory",
    });
    assert.deepEqual([end.status, end.stdout, end.stderr], [0, `${CURSOR_ALLOW}\n`, ""]);
    // A flush takes the spool before its flusher starts: the line still there was not taken.
    assert.deepEqual([session.seen, session.spooled()], [[], before], "the spool waits for the idle sweep");
  } finally {
    session.close();
  }
});

test("a Cursor conversation off the record is neither judged nor recorded, and its end posts no event", async () => {
  const session = await indexedSession({
    "/v1/code.outline": outlineAt,
    "/v1/code.hook_events": () => ({ accepted: 1 }),
  });
  try {
    const { dir, tmp } = session;
    const read = await session.run(["PreToolUse", "cursor"], payload("cursor", "read", dir));
    assert.deepEqual([read.status, read.stdout], [0, `${CURSOR_ALLOW}\n`]);
    const before = session.spooled();
    assert.deepEqual(
      before.map((l) => l.ev.tool),
      ["Read"],
      "a read before the session went off",
    );
    const shell = payload("cursor", "shell", dir);
    // The record is keyed by the conversation, which the payload names as conversation_id.
    assert.equal(sessionOf(shell), shell.conversation_id);
    writeDurable(durablePath("sessions", shell.conversation_id, { env: { HOME: tmp } }), {
      ...newRecord({ session_id: shell.conversation_id }, 1, "cursor"),
      off: true,
      ever_off: true,
      spans: [[1, null]],
    });
    const r = await session.run(["PreToolUse", "cursor"], shell);
    assert.deepEqual([r.status, r.stdout, r.stderr], [0, `${CURSOR_ALLOW}\n`, ""]);
    assert.deepEqual([session.seen, session.spooled()], [[], before], "the index is not asked and nothing is recorded");
    session.takeEvents();
    const end = await session.run(["SessionEnd", "cursor"], payload("cursor", "session-end", dir));
    assert.deepEqual([end.status, end.stdout, end.stderr], [0, `${CURSOR_ALLOW}\n`, ""]);
    // A flush takes the spool before its flusher starts: the line still there was not posted.
    assert.deepEqual([session.seen, session.spooled()], [[], before], "the spool waits for the idle sweep");
  } finally {
    session.close();
  }
});
