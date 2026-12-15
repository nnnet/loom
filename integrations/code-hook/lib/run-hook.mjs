// Pure helpers for the loom-run hooks, plus the per-session stash of
// recalled keys.
//
// One session is one Loom run. The first prompt opens it (goal = that
// prompt) and SessionEnd closes it. The hooks can say what the run set out
// to do, when it ended and what the agent said last; they never say which
// memories the agent relied on (memories_used stays the agent's own report
// through run.complete): a guess there would poison the signal the ledger
// exists to clean.

import os from "node:os";
import path from "node:path";

import { hookClient } from "./hook-client.mjs";
import {
  contentText,
  envSwitch,
  redactHead,
  redactSecrets,
  resolveScope,
  resolveServerUrl,
  runPrefixFor,
} from "./loom-client.mjs";
import { OFF_GOAL } from "./off-record-gate.mjs";
import { readNamespaceState, readRecording } from "./recording.mjs";
import { presenceFor } from "./run-presence.mjs";
import { applyPromptSwitch, stripSwitch } from "./session-switches.mjs";
import { readPrivateFile, readSessionState, sessionStatePath, touchPrivateFile, writeJsonFile } from "./tmp-state.mjs";

const GOAL_MAX = 2000;
const REQUEST_MAX = 8000;
const FINAL_MAX = 4000;
const SUBAGENT_MAX = 128;

/** Stable run id for a session: the ledger key every other hook (capture's
 *  observe.record, the primer) derives without state. */
export function runIdFor(sessionId, client = hookClient()) {
  const s = String(sessionId || "").trim();
  return s ? `${runPrefixFor(client)}-${s}` : "";
}

// run.begin can answer another id than the one asked for (the server makes a
// fresh one when the derived id is not ours to open). The run hook keeps the
// answer in the session's `run` state file, next to `begun`, and every hook
// reads it before deriving.
export const RUN_ID_RE = /^[\w.:-]{1,128}$/;

/** A full commit id (SHA-1 or SHA-256), the one form of a server-sent commit
 *  passed to git: any other text could read as an option. */
export const COMMIT_ID = /^[0-9a-f]{40}(?:[0-9a-f]{24})?$/;

/** The session's run state ({begun, at, run_id, start_head}, or a kept begin). A read refreshes the file's
 *  mtime, so a session still running is never swept as stale. */
export function readRunState(sessionId, tmp = os.tmpdir()) {
  const state = readSessionState("run", sessionId, { tmp });
  if (Object.keys(state).length) touchPrivateFile(sessionStatePath("run", sessionId, { tmp }));
  return state;
}

/** Mark the session's run begun, with the id run.begin answered when it is
 *  well formed and the commit the checkout was at when it began
 *  (`startHead`) when it is a full commit id; false when nothing was written. */
export function writeRunBegun(sessionId, runId, { tmp = os.tmpdir(), now = Date.now(), startHead = "" } = {}) {
  if (!String(sessionId || "").trim()) return false;
  const state = { begun: true, at: now };
  if (typeof runId === "string" && RUN_ID_RE.test(runId)) state.run_id = runId;
  if (typeof startHead === "string" && COMMIT_ID.test(startHead)) state.start_head = startHead;
  return writeJsonFile(sessionStatePath("run", sessionId, { tmp }), state);
}

/** The session's run id: the one run.begin answered, else runIdFor's. */
export function sessionRunId(sessionId, { tmp = os.tmpdir(), client = hookClient() } = {}) {
  if (!String(sessionId || "").trim()) return "";
  const stored = readRunState(sessionId, tmp).run_id;
  return typeof stored === "string" && RUN_ID_RE.test(stored) ? stored : runIdFor(sessionId, client);
}

/** The subagent that made a call, as a run's report names it: its id whole,
 *  or "" when redaction would change it or it is too long to send whole. */
export function subagentOf(id) {
  return typeof id === "string" && id.length <= SUBAGENT_MAX && redactSecrets(id) === id ? id : "";
}

/** Body for run.begin from the first UserPromptSubmit of a session, the
 *  switch line left out and marked for `view` (`markedBegin`). */
export function beginBody(scope, payload, prompt, view = null) {
  const text = redactHead(stripSwitch(prompt || ""), Math.max(GOAL_MAX, REQUEST_MAX)).trim();
  return markedBegin(beginBodyFor(scope, payload, text, view), view);
}

// The repository is the checkout's remote as `host/owner/name`. Presence is
// named on every begin, since a begin that names none keeps the stored
// choice: `on` only once the person was told who sees it (presenceFor).
function beginBodyFor(scope, payload, text, view) {
  return {
    org: scope.org,
    namespace: scope.namespace,
    agent: scope.agent,
    session_id: String(payload.session_id || "-"),
    run_id: runIdFor(payload.session_id),
    goal: text.slice(0, GOAL_MAX) || "(empty prompt)",
    user_request: text.slice(0, REQUEST_MAX),
    environment: hookClient(),
    consumer: hookClient(),
    repo: scope.repo?.canonical ?? "",
    presence: presenceFor({ scope, serverUrl: resolveServerUrl(), view }),
    metadata: {
      project: scope.project,
      ...(scope.repo ? { repo_id: scope.repo.id, repo_slug: scope.repo.slug } : {}),
      cwd: String(payload.cwd || ""),
      tags: scope.tags || [],
    },
  };
}

// What loom-run adds to a begin from the checkout when it sends it.
const CHECKOUT_KEYS = ["branch", "head_sha", "base_commit"];

/** `body` for a session that went off the record (`view`, a session view):
 *  marked with the number of its off spans, and while it is off its goal,
 *  request and checkout withheld and its presence off. Any other session's
 *  body as it is. */
export function markedBegin(body, view) {
  if (!view?.off && !view?.everOff) return body;
  const marked = { ...body, metadata: { ...body.metadata, off_record: true, off_record_spans: view.spans.length } };
  if (!view.off) return marked;
  const off = { ...marked, goal: OFF_GOAL, user_request: "", presence: "off" };
  for (const key of CHECKOUT_KEYS) delete off[key];
  return off;
}

/** What an off switch's confirmation names, read without a request: the
 *  session's run and conversation, the namespace's Record conversations
 *  switch and whether the token owns the namespace, as last cached. */
export function switchContext(payload, client = hookClient()) {
  const scope = resolveScope(payload.cwd || process.cwd());
  const serverUrl = resolveServerUrl();
  const state = readNamespaceState(serverUrl, scope.org, scope.namespace, { ttlMs: Infinity });
  const run = readRunState(payload.session_id);
  return {
    serverUrl,
    namespace: scope.namespace,
    sessionId: String(payload.session_id || ""),
    runId: sessionRunId(payload.session_id, { client }),
    priorPrompt: Boolean(run.begun || run.attempted),
    recording: state?.on ?? readRecording(serverUrl, scope.org, scope.namespace, { ttlMs: Infinity }),
    shared: state?.own === false,
  };
}

// What the agent is told to do with the person's line (promptSwitchAnswer).
const LEAD_ONLY = "The user's prompt is only a Loom switch. Reply with this line, word for word, and nothing else: ";
const LEAD_HELD = "Do not carry out the user's prompt. Reply with this line, word for word, and nothing else: ";
const LEAD_FIRST = "Start your reply with this line, word for word, then answer the rest of the prompt: ";

/** Apply a prompt's `loom:` switch (applyPromptSwitch) where the client's
 *  prompt hook cannot block the prompt, so the answer goes to the agent.
 *  `context`: the agent's line, then the person's line with an instruction to
 *  reply with it word for word, and nothing else when the prompt was only the
 *  switch or must not run; "" for nothing. `block` and `person`, as
 *  applyPromptSwitch gives them, for a client that can stop the prompt later. */
export function promptSwitchAnswer(payload, client = hookClient()) {
  const { sw, person, agent, block } = applyPromptSwitch(payload, {
    client,
    context: () => switchContext(payload, client),
  });
  const lead = !sw.rest ? LEAD_ONLY : block ? LEAD_HELD : LEAD_FIRST;
  const lines = person ? [agent, lead + person] : [agent];
  return { context: lines.filter(Boolean).join("\n"), block, person };
}

/** LOOM_RUN_LEDGER=off: no run is opened, kept, reported on or closed. */
export function runLedgerEnabled(env = process.env) {
  return envSwitch("LOOM_RUN_LEDGER", true, env);
}

/** Whether the wiring of `client` runs the prompt hooks, which begin the
 *  session's run (loom-run) and apply a `loom:` switch: Claude Code's
 *  launcher, and the Codex, generic and Cline prompt hooks. */
export function promptHookWired(client) {
  return ["claude-code", "codex", "generic", "cline"].includes(client);
}

/**
 * Keep the begin a prompt is about to ask in the session's run state, before
 * anything asks it: {attempted, body, at}, plus `retry` when an earlier ask
 * of it got no final answer. A begin may commit before its answer arrives,
 * so `body` is the first one kept, which every retry re-sends, marked for
 * `view` (`markedBegin`). Null when the session's run is begun or refused.
 * `scopeOf` is called only for a first body.
 */
export function keepRunBegin(payload, scopeOf, { tmp = os.tmpdir(), now = Date.now(), view = null } = {}) {
  const prior = readRunState(payload.session_id, tmp);
  if (prior.begun || prior.refused) return null;
  const body =
    prior.attempted && prior.body
      ? markedBegin(prior.body, view)
      : beginBody(scopeOf(), payload, String(payload.prompt || ""), view);
  const state = { ...prior, attempted: true, body, at: now, ...(prior.attempted ? { retry: true } : {}) };
  writeJsonFile(sessionStatePath("run", payload.session_id, { tmp }), state);
  return state;
}

/** Claude Code SessionEnd `reason` → run status. A cleared or exited session
 *  finished as far as the ledger can tell; nothing here knows whether the
 *  task succeeded, so `outcome: "none"` keeps the hook from crediting the
 *  memories the agent may have named through the MCP tool. */
export function statusFor(reason) {
  const r = String(reason || "").toLowerCase();
  if (r === "error" || r === "crash") return "failed";
  return "completed";
}

const RETAIN_MODES = new Set(["keep", "demote", "expire"]);

/** What run.complete does to the rows the session wrote.
 *  Unset = the server default (`keep`); anything else is passed through. */
export function retainFor(env = process.env) {
  const v = String(env.LOOM_PLUGIN_RUN_RETAIN || "")
    .trim()
    .toLowerCase();
  return RETAIN_MODES.has(v) ? v : "";
}

/** Body for run.complete at SessionEnd. A session that went off the record
 *  (`view`) carries the mark, and while it is off no final text, no recalled
 *  keys and no `extras`; any other carries which store it saved to,
 *  `storeWrites` (lib/store-writes.mjs's storeWritesAtEnd, which the caller
 *  loads so that this module's other importers do not), and the fields of
 *  `extras` (the session's checks and commits). */
export function completeBody(
  scope,
  payload,
  finalText,
  env = process.env,
  recalledKeys = [],
  view = null,
  storeWrites = null,
  extras = {},
) {
  const body = {
    org: scope.org,
    namespace: scope.namespace,
    // The run's conversation, as begin sent it: a session-scoped token completes its own run.
    session_id: String(payload.session_id || "-"),
    run_id: sessionRunId(payload.session_id),
    status: statusFor(payload.reason),
    final_response: redactHead(finalText, FINAL_MAX).slice(0, FINAL_MAX),
    outcome: "none",
    metadata: { session_end_reason: String(payload.reason || "") },
  };
  const retain = retainFor(env);
  if (retain) body.retain = retain;
  if (view?.off || view?.everOff) {
    body.metadata.off_record = true;
    body.metadata.off_record_spans = view.spans.length;
  } else if (storeWrites) {
    body.metadata.store_writes = storeWrites;
  }
  if (view?.off) {
    body.final_response = "";
    return body;
  }
  // What the session's Loom tools SERVED — never
  // memories_used, which is the agent's own reliance label.
  const recalled = [...new Set((recalledKeys || []).map((k) => String(k || "").trim()).filter(Boolean))];
  if (recalled.length) body.recalled_keys = recalled.slice(0, 500);
  return { ...body, ...extras };
}

// --- recalled-key stash ---------------------------------
// The PostToolUse capture hook records the memory keys a loom_search /
// loom_memory_get result served; the SessionEnd run hook hands them to
// run.complete(recalled_keys). One file per session in $TMPDIR, best-effort.
const RECALLED_MAX = 200;

export function recalledStashPath(sessionId, tmp = os.tmpdir()) {
  const safe = String(sessionId || "nosession").replace(/[^\w-]/g, "_");
  return path.join(tmp, `loom-recalled-${safe}.json`);
}

export function readRecalledStash(sessionId, tmp = os.tmpdir()) {
  try {
    const rows = JSON.parse(readPrivateFile(recalledStashPath(sessionId, tmp)));
    return Array.isArray(rows) ? rows.map(String).filter(Boolean) : [];
  } catch {
    return [];
  }
}

export function appendRecalledStash(sessionId, keys, tmp = os.tmpdir()) {
  const merged = [...new Set([...readRecalledStash(sessionId, tmp), ...(keys || []).map(String).filter(Boolean)])];
  writeJsonFile(recalledStashPath(sessionId, tmp), merged.slice(-RECALLED_MAX)); // best-effort
  return merged.length;
}

/** The memory keys a Loom tool result served, whatever the envelope: a
 *  loom_search structured payload (`memory.results[].memory_key`), a
 *  memory.get result (`memory_key` when found), or a bare results list. */
export function servedMemoryKeys(body) {
  const out = [];
  const take = (rows) => {
    if (!Array.isArray(rows)) return;
    for (const r of rows) {
      const k = r && typeof r === "object" ? r.memory_key : null;
      if (typeof k === "string" && k && !k.startsWith("chunk:")) out.push(k);
    }
  };
  if (!body || typeof body !== "object") return out;
  const b = body.structuredContent && typeof body.structuredContent === "object" ? body.structuredContent : body;
  take(b.memory && b.memory.results);
  take(b.results);
  if (b.found && typeof b.memory_key === "string" && b.memory_key) out.push(b.memory_key);
  return [...new Set(out)];
}

/** The last assistant text block in transcript JSONL objects; "" when none.
 *  Sidechain rows are skipped, and so is the client's report of a failed
 *  request (`isApiErrorMessage`): its text is an error, not a reply. */
export function lastAssistantText(objs) {
  let last = "";
  for (const o of objs || []) {
    if (!o || o.type !== "assistant" || o.isSidechain || o.isApiErrorMessage) continue;
    const content = o.message && o.message.content;
    if (typeof content === "string") {
      if (content.trim()) last = content.trim();
      continue;
    }
    if (!Array.isArray(content)) continue;
    const text = contentText(content).trim();
    if (text) last = text;
  }
  return last;
}
