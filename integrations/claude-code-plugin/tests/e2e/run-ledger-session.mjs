#!/usr/bin/env node
// One coding session of a plugin, played the way its host starts the hooks
// (the plugin's hooks/hooks.json: every hook an event takes, all at once, the
// same stdin to each), in a checkout whose origin is a GitHub remote, against
// a recorder that logs every request and forwards it to a real Loom server.
// tests/integration/test_plugin_run_ledger.py runs it and reads what the run
// recorded.
//
//   node run-ledger-session.mjs --plugin claude-code|codex --server <url>
//     --org <org> --namespace <ns> --scenario ledger --report <file>
//
// LOOM_API_KEY holds the token. Scenario `ledger`: a prompt, a permission
// prompt, a test run that fails after it, the same run failing again and then
// passing, a `git commit`, a `gh pr create` that prints a pull request of the
// checkout's origin, a reply that ends the turn, the session's end. After each
// step the session drains and the run is read with run.get (straight from the
// server, so the read is not one of the session's requests). The report is
// {session_id, run_id, nonce, requests: [{at_ms, path, body}], outputs:
// {<event>: stdout}, states: {<step>: run.get's state}, checks: {<step>:
// run.get's checks and check_runs}, codes: {<step>: run.get's code}, active:
// run.active's answer for the pull request after the end}, the steps being
// prompt, permission, tool, checks, commit, pr, stop and end; `nonce` is in
// the reply's first sentence.
import { execFileSync } from "node:child_process";
import { randomUUID } from "node:crypto";
import fs from "node:fs";
import http from "node:http";
import os from "node:os";
import path from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { fileURLToPath } from "node:url";

import { hostEnv } from "../host-env.mjs";
import { codexManifest, runHook, wired } from "../mode-session.mjs";
import { readRunState } from "../../lib/run-hook.mjs";

const CC = fileURLToPath(new URL("../..", import.meta.url));
const CX = path.join(CC, "..", "codex-plugin");
export const ORIGIN = "https://github.com/loom-e2e/app.git";
// A flusher job, or a payload handed to the recording launcher.
const JOB_RE = /^loom-(?:record-\w+|flush)-\d+-\d+\.json$/;
const USAGE =
  "usage: run-ledger-session.mjs --plugin claude-code|codex --server <url> --org <org> --namespace <ns> --scenario ledger --report <file>";

function parseArgs(argv) {
  const out = {};
  for (let i = 0; i < argv.length; i += 2) {
    const key = /^--([a-z]+)$/.exec(argv[i])?.[1];
    if (!key || argv[i + 1] === undefined) throw new Error(`bad argument ${argv[i]}`);
    out[key] = argv[i + 1];
  }
  const known = ["claude-code", "codex"].includes(out.plugin) && out.scenario === "ledger";
  if (!known || !out.server || !out.org || !out.namespace || !out.report) throw new Error(USAGE);
  return out;
}

/** Logs each request as it arrives and forwards it to `target` unchanged. */
async function recorder(target) {
  const requests = [];
  let inFlight = 0;
  const server = http.createServer((req, res) => {
    inFlight += 1;
    const entry = { at_ms: Date.now(), path: req.url, body: "" };
    requests.push(entry);
    const chunks = [];
    req.on("data", (c) => chunks.push(c));
    req.on("end", async () => {
      const body = Buffer.concat(chunks);
      entry.body = body.toString("utf8");
      const headers = { ...req.headers };
      for (const h of ["host", "connection", "content-length", "transfer-encoding", "keep-alive"]) delete headers[h];
      try {
        const r = await fetch(new URL(req.url, target), {
          method: req.method,
          headers,
          body: ["GET", "HEAD"].includes(req.method) ? undefined : body,
        });
        res.writeHead(r.status, { "content-type": r.headers.get("content-type") || "application/json" });
        res.end(Buffer.from(await r.arrayBuffer()));
      } catch {
        res.writeHead(502);
        res.end();
      } finally {
        inFlight -= 1;
      }
    });
  });
  await new Promise((r) => server.listen(0, "127.0.0.1", r));
  return {
    url: `http://127.0.0.1:${server.address().port}`,
    requests,
    busy: () => inFlight > 0,
    close: () => {
      server.closeAllConnections();
      server.close();
    },
  };
}

/** A home, a temp directory and a checkout on a branch, its origin `ORIGIN`
 *  with a default branch, so the hooks find a repository, HEAD and merge base. */
function sandbox() {
  const dir = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), "loom-run-ledger-")));
  const box = { dir, home: path.join(dir, "home"), tmp: path.join(dir, "tmp"), cwd: path.join(dir, "work") };
  for (const d of [path.join(box.home, ".loom"), box.tmp, path.join(box.cwd, "src")])
    fs.mkdirSync(d, { recursive: true });
  fs.writeFileSync(path.join(box.cwd, "src", "app.py"), "def f1():\n    return 1\n");
  const git = (...a) => execFileSync("git", a, { cwd: box.cwd, stdio: "ignore" });
  git("init", "-q", "-b", "main");
  // The checkout's own committer: the hooks report only the commits it made.
  git("config", "user.name", "e2e");
  git("config", "user.email", "e2e@example.com");
  git("remote", "add", "origin", ORIGIN);
  git("add", "-A");
  git("commit", "-q", "-m", "base");
  git("update-ref", "refs/remotes/origin/main", "HEAD");
  git("symbolic-ref", "refs/remotes/origin/HEAD", "refs/remotes/origin/main");
  git("checkout", "-q", "-b", "fix/f1");
  git("commit", "-q", "--allow-empty", "-m", "work");
  return { ...box, git, transcript: path.join(dir, "session.jsonl") };
}

/** No job file in two looks a second apart and nothing in flight, then six seconds more. */
async function drained(box, rec, timeoutMs = 60000) {
  const deadline = Date.now() + timeoutMs;
  const idle = () => !rec.busy() && !fs.readdirSync(box.tmp).some((n) => JOB_RE.test(n));
  for (;;) {
    if (idle()) {
      await delay(1000);
      if (idle()) break;
    }
    if (Date.now() > deadline) throw new Error(`the session did not drain: ${fs.readdirSync(box.tmp)}`);
    await delay(200);
  }
  await delay(6000);
}

async function main() {
  const opts = parseArgs(process.argv.slice(2));
  const cx = opts.plugin === "codex";
  const plugin = cx ? CX : CC;
  const read = JSON.parse(fs.readFileSync(path.join(plugin, "hooks", "hooks.json"), "utf8"));
  const manifest = cx ? codexManifest(read) : read;
  const token = process.env.LOOM_API_KEY || "";
  const rec = await recorder(opts.server);
  const box = sandbox();
  const sid = `ledger-${opts.plugin}-${randomUUID()}`;
  const nonce = `loom-ledger-${randomUUID().replaceAll("-", "")}`;
  const env = hostEnv({
    PATH: process.env.PATH,
    HOME: box.home,
    TMPDIR: box.tmp,
    LOOM_BASE_URL: rec.url,
    LOOM_API_KEY: token,
    LOOM_ORG: opts.org,
    LOOM_NAMESPACE: opts.namespace,
    LOOM_AUTO_SIGNUP: "off",
    LOOM_HOOK_TIMEOUT_MS: "5000",
    LOOM_CONV_SETTLE_MS: "0",
    ...(cx
      ? {}
      : {
          CLAUDE_PLUGIN_ROOT: plugin,
          CLAUDE_PLUGIN_OPTION_SERVER_URL: `${rec.url}/mcp?toolset=coding&schema_profile=plugin`,
        }),
  });
  const outputs = {};
  // Claude Code's transcript rows; Codex hands the hooks none, and they read the turn journal.
  const row = (type, message) => {
    const at = new Date().toISOString();
    fs.appendFileSync(
      box.transcript,
      `${JSON.stringify({ uuid: randomUUID(), timestamp: at, sessionId: sid, type, message })}\n`,
    );
  };
  const fire = async (event, payload = {}, tool = "") => {
    const stdin = JSON.stringify({
      hook_event_name: event,
      session_id: sid,
      transcript_path: cx ? null : box.transcript,
      cwd: box.cwd,
      ...payload,
    });
    const hooks = wired(manifest, event, event === "SessionStart" ? payload.source : tool, payload.tool_input);
    const done = await Promise.all(hooks.map((h) => runHook(h, plugin, env, box.cwd, stdin)));
    for (const d of done) {
      if (d.code !== 0 || d.stderr.trim()) throw new Error(`${d.script} ${event}: exit ${d.code} ${d.stderr}`);
    }
    outputs[event] = (outputs[event] || "") + done.map((d) => d.stdout).join("");
  };
  const states = {};
  const checks = {};
  const codes = {};
  let active = null;
  let runId = "";
  // An op asked of the server straight, not through the session's recorder.
  const ask = async (op, body) => {
    const r = await fetch(new URL(`/v1/${op}`, opts.server), {
      method: "POST",
      headers: { "content-type": "application/json", authorization: `Bearer ${token}` },
      body: JSON.stringify({ org: opts.org, namespace: opts.namespace, ...body }),
    });
    return r.ok ? await r.json() : {};
  };
  const snapshot = async (step) => {
    await drained(box, rec);
    runId ||= readRunState(sid, box.tmp).run_id || "";
    const got = await ask("run.get", { run_id: runId });
    states[step] = got.state ?? null;
    checks[step] = { checks: got.checks ?? [], check_runs: got.check_runs ?? [] };
    codes[step] = got.code ?? null;
  };
  const shellOf = (command) =>
    cx
      ? { tool: "shell", input: { command: ["bash", "-lc", command] } }
      : { tool: "Bash", input: { command, description: "run the command" } };
  const tests = "python3 -m pytest -q";
  const shell = shellOf(tests);
  // One shell call: Claude Code runs PostToolUseFailure for a command that
  // failed, with its output in `error`; Codex runs PostToolUse with the output
  // text alone, whatever the status.
  let calls = 0;
  const shellRun = async (command, output, failed = false) => {
    const { tool, input } = shellOf(command);
    calls += 1;
    const call = { tool_name: tool, tool_input: input, tool_use_id: `${cx ? "call" : "toolu"}_e2e_${calls}` };
    const [event, result] = cx
      ? ["PostToolUse", { tool_response: output }]
      : failed
        ? ["PostToolUseFailure", { error: `Exit code 1\n${output}` }]
        : ["PostToolUse", { tool_response: { stdout: output, stderr: "", interrupted: false } }];
    await fire("PreToolUse", call, tool);
    await fire(event, { ...call, ...result }, tool);
  };
  const testRun = (output, failed) => shellRun(tests, output, failed);
  const failing = "..F\n==== 1 failed, 2 passed in 0.03s ====\n";
  const reply = `Fixed f1 for ${nonce}. The tests pass.`;

  try {
    await fire("SessionStart", { source: "startup" });
    const prompt = "fix f1 so it returns two";
    await fire("UserPromptSubmit", { prompt });
    if (!cx) row("user", { role: "user", content: prompt });
    await snapshot("prompt");
    await fire("PermissionRequest", { tool_name: shell.tool, tool_input: shell.input }, shell.tool);
    await snapshot("permission");
    await testRun(failing, true);
    await snapshot("tool");
    await testRun(failing, true);
    await testRun("...\n==== 3 passed in 0.02s ====\n", false);
    await snapshot("checks");
    // The commit is made in the checkout before its PostToolUse, as the
    // shell call made it: the hooks only watch the call.
    fs.writeFileSync(path.join(box.cwd, "src", "app.py"), "def f1():\n    return 2\n");
    box.git("commit", "-q", "-am", "Return two from f1");
    await shellRun('git commit -am "Return two from f1"', "[fix/f1 5d1e2f3] Return two from f1\n 1 file changed\n");
    await snapshot("commit");
    await shellRun("gh pr create --fill", "Creating pull request for fix/f1\nhttps://github.com/loom-e2e/app/pull/7\n");
    await snapshot("pr");
    if (!cx) {
      const usage = { input_tokens: 10, output_tokens: 5 };
      row("assistant", {
        id: "msg_1",
        model: "claude-e2e",
        role: "assistant",
        content: [{ type: "text", text: reply }],
        usage,
      });
    }
    await fire("Stop", { stop_hook_active: false, last_assistant_message: reply });
    await snapshot("stop");
    await fire("SessionEnd", { reason: "exit" });
    await snapshot("end");
    active = await ask("run.active", {
      repos: ["github.com/loom-e2e/app"],
      pr_number: 7,
      closed_within_seconds: 86400,
    });
  } finally {
    rec.close();
    fs.writeFileSync(
      opts.report,
      JSON.stringify({
        session_id: sid,
        run_id: runId,
        nonce,
        requests: rec.requests,
        outputs,
        states,
        checks,
        codes,
        active,
      }),
    );
    fs.rmSync(box.dir, { recursive: true, force: true, maxRetries: 5, retryDelay: 200 });
  }
}

main().catch((e) => {
  console.error(e);
  process.exitCode = 1;
});
