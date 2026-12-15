// The run's live state: what the hooks report of a session's run through
// run.progress, and the session state that orders those reports.
//
// A run's turn (open from the person's prompt to the agent's Stop) and its
// wait (a permission prompt, a question asked in the session) live in the
// session's marker, `run-progress`. Only a process the host started writes
// it: the Claude Code launcher before it hands the event to its detached
// copy, and loom-run or loom-capture themselves where no launcher runs
// (Codex, the generic wiring). Every write stamps a `seq` above the last one,
// the copy sends the stamped snapshot its launcher put in the job
// (`loom_run_signal`), and the server applies a turn or wait value only when
// its `signal_seq` is newer than the stored one: a copy that posts late
// cannot reopen a turn a later Stop closed.
//
// After a tool call the launcher (or the Codex hook) decides once whether a
// report is due (`progressDue`): at once when it clears a wait, follows a
// Stop, ran a check (lib/run-checks.mjs) or made a commit, a push or a pull
// request (lib/run-code.mjs), else at most once a minute. That decision is on
// every tool call's host path, so it reads one file and nothing else.

import os from "node:os";
import path from "node:path";

import { hookClient } from "./hook-client.mjs";
import {
  extractFiles,
  git,
  gitToplevel,
  pathUnder,
  planeEnabled,
  postBoundedResult,
  postFireAndForget,
  redactHead,
  resolveScope,
  resolveServerUrl,
  resolveToken,
} from "./loom-client.mjs";
import { isLoomTool } from "./mentor-hint.mjs";
import { appendChecks, checksOf, ranCheck, withoutRefusedChecks } from "./run-checks.mjs";
import { BRANCH_MAX, GIT_MS, codeFields, codeSignalOf, onRecordSince } from "./run-code.mjs";
import { COMMIT_ID, readRunState, runLedgerEnabled, sessionRunId } from "./run-hook.mjs";
import { offView } from "./session-switches.mjs";
import { commandText, listParts, normalizeToolName, programWords } from "./shell-command.mjs";
import { readJsonFile, removeFile, sessionStatePath, writeJsonFile } from "./tmp-state.mjs";

export const THROTTLE_MS = 60_000;
export const DOING_MAX = 300;
export const LAST_ACTION_MAX = 200;

/** The host events that change the session's turn or wait (`signalPatch`). */
export const SIGNAL_EVENTS = new Set([
  "UserPromptSubmit",
  "Stop",
  "Interrupt",
  "PermissionRequest",
  "Notification",
  "PreToolUse",
]);

const WAITS = new Set(["", "permission", "asked_in_session"]);
const EDIT_TOOLS = new Set(["Edit", "Write", "MultiEdit", "NotebookEdit", "apply_patch"]);
// Programs whose second word names what they do (`git commit`, `npm test`):
// any other program's words after its name are arguments, which are never sent.
const SUBCOMMAND_PROGRAMS = new Set([
  "bun",
  "cargo",
  "docker",
  "gh",
  "git",
  "go",
  "kubectl",
  "make",
  "npm",
  "pnpm",
  "poetry",
  "uv",
  "yarn",
]);
const WORD_RE = /^[a-z][a-z0-9:-]*$/;
const PYTHON_RE = /^python[0-9.]*$/;

/** Whether this process reports turns: Claude Code's launcher (also its
 *  detached copy, which runs as loom-record.mjs) and Codex, the hosts whose
 *  wiring reports a turn's end. The generic wiring and Cline report none, so
 *  their bodies never carry `turn_open`. */
export function reportsTurns(argv = process.argv, env = process.env) {
  return path.basename(String(argv[1] || "")) === "loom-record.mjs" || hookClient(argv, env) === "codex";
}

const markerPath = (sessionId, tmp) => sessionStatePath("run-progress", sessionId, { tmp });

/** The session's marker: when it last reported (`at`, 0 for never), its turn
 *  (null where unknown), its wait and its last stamp. */
export function readProgressMarker(sessionId, { tmp = os.tmpdir() } = {}) {
  const m = readJsonFile(markerPath(sessionId, tmp), {});
  return {
    at: Number.isSafeInteger(m.at) && m.at > 0 ? m.at : 0,
    turn_open: typeof m.turn_open === "boolean" ? m.turn_open : null,
    waiting: WAITS.has(m.waiting) ? m.waiting : "",
    seq: Number.isSafeInteger(m.seq) && m.seq > 0 ? m.seq : 0,
  };
}

/** How `event` changes the marker `marker` (the stored one), or null when it
 *  does not. `turns`: the host reports turns; elsewhere `turn_open` is never
 *  written. Claude Code asks an AskUserQuestion through its permission prompt:
 *  the question's PreToolUse notes the wait, a PermissionRequest of the same
 *  tool follows, which adds nothing to it, and then a `permission_prompt`
 *  notification. That notification names no tool, so it adds nothing to a
 *  wait already noted; it stands in for a prompt no PermissionRequest
 *  announced (the sandbox's network prompt). In auto mode a choice the mode
 *  leaves to the person comes as an `agent_needs_input` notification alone,
 *  which waits like a permission prompt inside an open turn. An idle prompt
 *  ends the turn on a host that reports turns, also one the marker reads
 *  ended: the Stop's report may never have landed (its copy ran before the
 *  begin was answered, or its post was lost), and this newer stamp settles
 *  it, at one copy per idle period. */
export function signalPatch(event, payload, { turns, marker = {} }) {
  const turn = (open) => (turns ? { turn_open: open } : {});
  const asked = () => ({ waiting: "asked_in_session", ...turn(true) });
  if (event === "UserPromptSubmit") return { ...turn(true), waiting: "" };
  if (event === "Stop" || event === "Interrupt") return { ...turn(false), waiting: "" };
  if (event === "PermissionRequest") {
    if (payload.tool_name !== "AskUserQuestion") return { waiting: "permission" };
    return marker.waiting === "asked_in_session" ? null : asked();
  }
  if (event === "Notification") {
    if (payload.notification_type === "permission_prompt") return marker.waiting ? null : { waiting: "permission" };
    if (payload.notification_type === "agent_needs_input") {
      return marker.waiting || marker.turn_open === false ? null : { waiting: "permission" };
    }
    if (payload.notification_type === "idle_prompt") {
      return turns || marker.waiting ? { ...turn(false), waiting: "" } : null;
    }
    return null;
  }
  if (event === "PreToolUse" && payload.tool_name === "AskUserQuestion") return asked();
  return null;
}

/** Write `patch` over the marker `m` read before, stamped above every earlier
 *  stamp, also when the clock is behind the stored one; the marker as written. */
function stamp(sessionId, m, patch, { tmp, now }) {
  const next = { ...m, ...patch, at: now, seq: Math.max(now, m.seq + 1) };
  writeJsonFile(markerPath(sessionId, tmp), next);
  return next;
}

/** The marker after `event`, written; null when the event changes nothing.
 *  Only in a process the host started. */
export function noteSignal(event, payload, { turns = reportsTurns(), tmp = os.tmpdir(), now = Date.now() } = {}) {
  const sid = payload.session_id;
  if (!sid || !SIGNAL_EVENTS.has(event)) return null;
  const m = readProgressMarker(sid, { tmp });
  const patch = signalPatch(event, payload, { turns, marker: m });
  return patch ? stamp(sid, m, patch, { tmp, now }) : null;
}

/** The marker of an after-tool report that is being sent: a tool call ran,
 *  so no prompt waits on the person and, on a host that reports turns, the
 *  turn is open (a Stop that a gate held did not end it). Only in a process
 *  the host started. */
export function claimSend(sessionId, { turns = reportsTurns(), tmp = os.tmpdir(), now = Date.now() } = {}) {
  const m = readProgressMarker(sessionId, { tmp });
  return stamp(sessionId, m, { waiting: "", ...(turns ? { turn_open: true } : {}) }, { tmp, now });
}

/** The snapshot a job carries as `loom_run_signal`. */
export function snapshotOf(marker) {
  return { turn_open: marker.turn_open ?? null, waiting: marker.waiting || "", seq: marker.seq };
}

/** The stamped snapshot a job carries, or null when it carries none or a
 *  malformed one: a copy then sends no turn or wait. */
export function jobSignal(payload) {
  const s = payload?.loom_run_signal;
  if (!s || typeof s !== "object") return null;
  if (!Number.isSafeInteger(s.seq) || s.seq <= 0 || !WAITS.has(s.waiting)) return null;
  if (s.turn_open !== null && typeof s.turn_open !== "boolean") return null;
  return { turn_open: s.turn_open, waiting: s.waiting, seq: s.seq };
}

/** What of a tool call is due a report at once, outside the throttle, or
 *  null for nothing: a check it ran, as its report will carry it
 *  (`ranCheck`; `statusByEvent` as there), and a commit, push or pull request
 *  it made (`codeSignalOf`). Read on every tool call's host path, from the
 *  payload alone. */
export function signalOf(event, payload, { env = process.env, statusByEvent = false } = {}) {
  const check = ranCheck(event, payload, { env, statusByEvent });
  const code = codeSignalOf(event, payload);
  return check || code ? { check, code } : null;
}

/** Whether a tool call is due a run.progress: one file read, no git and no
 *  request, since it runs on every tool call's host path. Never before a
 *  prompt reported; at once to clear a wait (also off the record) or, on a
 *  host that reports turns, after a Stop or interrupt ended the turn; else
 *  at most once a minute or at once for a check it ran (`signalOf`), and
 *  never off the record. `statusByEvent`: the host runs PostToolUseFailure
 *  for every command that failed (Claude Code's launcher). */
export function progressDue(
  event,
  payload,
  {
    env = process.env,
    now = Date.now(),
    off = false,
    turns = reportsTurns(),
    statusByEvent = false,
    tmp = os.tmpdir(),
  } = {},
) {
  if (!planeEnabled("ledger", env) || !runLedgerEnabled(env) || !payload.session_id) return false;
  const m = readProgressMarker(payload.session_id, { tmp });
  if (!m.at) return false;
  if (m.waiting) return true;
  if (turns && m.turn_open === false) return true;
  if (off) return false;
  if (now - m.at >= THROTTLE_MS) return true;
  return Boolean(signalOf(event, payload, { env, statusByEvent }));
}

/** The tool's name past a client's MCP prefix (`mcp__loom__loom_search` →
 *  `loom_search`). */
const bareTool = (name) => name.replace(/^mcp__.*__/, "");

/** The path of `file` under the checkout `root`, else its base name: a path
 *  outside the checkout is not sent whole. */
const relPath = (root, file) => (root && pathUnder(root, file)) || path.basename(file);

/** What the agent did last, in a few words that name a program, a tool or a
 *  path and never an argument: `edited app/models.py +2`, `ran git commit`,
 *  `ran pytest`, `read app/models.py`, `searched`, `called loom_search`,
 *  `used WebFetch`. Redacted, then cut. */
export function lastActionOf(payload, { root = "" } = {}) {
  const tool = normalizeToolName(payload.tool_name || "");
  let action;
  if (EDIT_TOOLS.has(tool)) {
    const files = extractFiles(payload.tool_input);
    action = files.length
      ? `edited ${relPath(root, files[0])}${files.length > 1 ? ` +${files.length - 1}` : ""}`
      : "edited a file";
  } else if (tool === "Bash") {
    // The last part of a list is what the call was for (`cd app && pytest`),
    // from its program on (`programWords`): `CI=1 npx jest` ran jest.
    const words = programWords(listParts(commandText(payload.tool_input)).at(-1)?.part ?? "");
    const name = (i) => path.basename(words[i] || "");
    // `python -m pytest` runs pytest.
    const at = PYTHON_RE.test(name(0)) && words[1] === "-m" && WORD_RE.test(words[2] || "") ? 2 : 0;
    const program = name(at);
    const sub = SUBCOMMAND_PROGRAMS.has(program) && WORD_RE.test(words[at + 1] || "") ? ` ${words[at + 1]}` : "";
    action = program ? `ran ${program}${sub}` : "ran a command";
  } else if (tool === "Read") {
    const file = extractFiles(payload.tool_input)[0];
    action = file ? `read ${relPath(root, file)}` : "read a file";
  } else if (tool === "Grep" || tool === "Glob") {
    action = "searched";
  } else if (isLoomTool(tool)) {
    action = `called ${bareTool(tool)}`;
  } else {
    action = `used ${tool || "a tool"}`;
  }
  return redactHead(action, LAST_ACTION_MAX).slice(0, LAST_ACTION_MAX);
}

/** The first sentence of a reply, for `doing`: code blocks dropped,
 *  whitespace collapsed, redacted before it is cut. */
export function firstSentence(text, max = DOING_MAX) {
  const prose = String(text ?? "")
    .replace(/```[\s\S]*?(?:```|$)/g, " ")
    .replace(/\s+/g, " ")
    .trim();
  const clean = redactHead(prose, 2000);
  const end = /[.!?](?=\s|$)/.exec(clean);
  return (end ? clean.slice(0, end.index + 1) : clean).slice(0, max);
}

/** The checkout's branch (as git names it, "" on a detached HEAD), HEAD and
 *  its merge base with the remote's default branch: two git calls, each
 *  bounded. A value git cannot give is left out, since a report's "" clears
 *  the stored one. */
export function checkoutFacts(cwd, { timeoutMs = GIT_MS } = {}) {
  const [sha = "", ref = ""] = git(["rev-parse", "HEAD", "--abbrev-ref", "HEAD"], cwd, { timeoutMs }).split("\n");
  if (!COMMIT_ID.test(sha) || !ref) return {};
  const facts = { branch: ref === "HEAD" ? "" : ref.slice(0, BRANCH_MAX), head_sha: sha };
  const base = git(["merge-base", "HEAD", "refs/remotes/origin/HEAD"], cwd, { timeoutMs });
  return COMMIT_ID.test(base) ? { ...facts, base_commit: base } : facts;
}

/** A run.progress body: the session's run, the turn and wait of the stamped
 *  `marker` (none without one; `turn_open` only on a host that reports
 *  turns), then `fields`, which an off session never sends. */
export function progressBody(scope, sessionId, fields, { marker = null, turns = false, off = false } = {}) {
  const base = {
    org: scope.org,
    namespace: scope.namespace,
    session_id: String(sessionId),
    run_id: sessionRunId(sessionId),
    ...(marker ? { waiting: marker.waiting || "", signal_seq: marker.seq } : {}),
    ...(marker && turns && typeof marker.turn_open === "boolean" ? { turn_open: marker.turn_open } : {}),
  };
  return off ? base : { ...base, ...fields };
}

/** A report with checks, its answer read: refused for the run's limit of
 *  check ids, it goes again without them (`withoutRefusedChecks`). */
async function sendChecks(body, opts) {
  const again = withoutRefusedChecks(body, await postBoundedResult("run.progress", body, opts));
  if (again) await postBoundedResult("run.progress", again, opts);
}

/** Send a run.progress. `wait` holds the process for the answer, within
 *  `timeoutMs`, where it would otherwise exit before the request is written
 *  (a Codex hook with a one-second budget) or before a refused report goes
 *  again (Claude Code's copy); else fire and forget. A lost report is healed
 *  by the next one; only a report with checks has its answer read
 *  (`sendChecks`). */
export async function sendProgress(body, { token, serverUrl, wait = false, timeoutMs } = {}) {
  const opts = { token, serverUrl, timeoutMs };
  if (body.checks) {
    const sent = sendChecks(body, opts);
    if (wait) await sent;
  } else if (wait) await postBoundedResult("run.progress", body, opts);
  else postFireAndForget("run.progress", body, opts);
}

/** The checkout at `cwd`: its root and the scope resolved from it, with one
 *  lookup of the toplevel. */
export function lookupCheckout(cwd) {
  const root = gitToplevel(cwd);
  return { root, scope: resolveScope(cwd, { top: root }) };
}

/** After a tool call: the run's report, when one is due. A Claude Code copy
 *  sends the snapshot its launcher stamped (none: the launcher decided no
 *  report was due); a Codex hook decides and stamps here, reading the run's
 *  state only for a report that is due. Nothing before the run's begin
 *  answered. The checks the call ran go with the report and into the
 *  session's log, which the close sends again, and so do the commits and the
 *  pull request it made (lib/run-code.mjs). `view`: the session's offView, as
 *  the caller read it: while the session is off it sends no check, commit or
 *  pull request and logs none, and once it went off it sends no range of
 *  commits, which could hold one made while it was off, and reads back only a
 *  commit made after it was last back on (onRecordSince). `checkout`: the
 *  checkout's lookupCheckout, asked only for a report that is sent, which the
 *  caller reuses. */
export async function afterToolProgress(
  event,
  payload,
  {
    env = process.env,
    now = Date.now(),
    view = offView(payload, { env }),
    checkout = () => lookupCheckout(payload.cwd),
  } = {},
) {
  const sid = payload.session_id;
  if (!sid) return;
  const turns = reportsTurns(process.argv, env);
  // In the hook: Codex or the generic wiring, whose PostToolUse may follow a
  // failed command. Claude Code's copy: its host runs PostToolUseFailure for one.
  const inHook = !process.argv[4];
  const { off } = view;
  if (inHook && !progressDue(event, payload, { env, now, off, turns })) return;
  const run = readRunState(sid);
  if (!run.begun) return;
  const marker = inHook ? claimSend(sid, { turns, now }) : jobSignal(payload);
  if (!marker) return;
  const token = resolveToken();
  if (!token) return;
  const { root, scope } = checkout();
  const fields = {};
  if (!off) {
    fields.last_action = lastActionOf(payload, { root });
    const checks = checksOf(event, payload, { env, now, sessionId: sid, statusByEvent: !inHook });
    if (checks.length) {
      appendChecks(sid, checks);
      fields.checks = checks;
    }
    const since = onRecordSince(view, run.at);
    const code = { root, scope, startHead: run.start_head, since, ranges: !view.everOff };
    Object.assign(fields, codeFields(event, payload, code));
  }
  // Claude Code's copy, which nothing waits on, holds for the answer: its
  // process exits a grace after its scripts return (runHooksTogether), which
  // would cut short the resend of a report the run's limit of checks refused.
  await sendProgress(progressBody(scope, sid, fields, { marker, turns, off }), {
    token,
    serverUrl: resolveServerUrl(),
    wait: !inHook,
  });
}

/** The context line that gives a Codex agent its session's run id: Codex's
 *  MCP connection names no session, so the agent passes the id itself to the
 *  run's own ops. Another op reads a `run_id` as a filter or a scope, not as
 *  the session's run, so the line names only these. */
export function codexRunLine(runId) {
  return `# Loom: this session's run id is ${runId}; pass it as run_id to run.complete and run.progress.`;
}

/** Remove the session's live-state files at its end. */
export function endRunState(sessionId, { tmp = os.tmpdir() } = {}) {
  removeFile(markerPath(sessionId, tmp));
}
