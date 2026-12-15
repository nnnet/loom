#!/usr/bin/env node
// Loom ambient-capture hook — the WRITE side.
//
// One script, several lifecycle events: argv[2] names the event (hooks.json
// sets it), else the payload's `hook_event_name`. Every post is
// fire-and-forget (postFireAndForget) under the unref'd exit timer
// (scheduleExit); when in doubt the hook does nothing and exits 0.
//
// Events handled:
//   PostToolUse        → episodic observation of a successful tool action
//   PostToolUseFailure → episodic observation typed `error` (bug-triage gold)
//   PreCompact         → crystallize the session before context is dropped
//   Stop / SessionEnd  → crystallize the finished session
//
// After a tool call it also reports the run's live state when a report is
// due (run.progress: the last action, a wait cleared, the turn reopened, the
// checks, commits and pull request the call made).
//
// Captures land via Loom's `observe.record` wire op (episodic plane,
// zero-token heuristic typing). Crystallization triggers `observe.crystallize`,
// which runs Loom's deferred extraction/embedding/conflict path server-side.
//
// Two planes: the observations, the crystallize and the recalled-key stash
// are memory; the outcome of a code lookup (`code.outcome`: the file the
// agent opened next, a grep it fell back to) is code. Each runs where the
// install's mode has its plane. Which tool calls leave something to record
// is lib/after-tool.mjs's to say: the launcher asks it before it hands a call
// to this script.

import fs from "node:fs";
import path from "node:path";

import {
  CODE_TRACED_TOOL_RE,
  MEMORY_SERVED_TOOL_RE,
  codeStashPath,
  followsCodeAnswer,
  isErrorEvent,
  readCodeStash,
  shouldObserve,
  writeCodeStash,
} from "../lib/after-tool.mjs";
import { hookClient } from "../lib/hook-client.mjs";
import {
  envNumber,
  extractFiles,
  gitToplevel,
  inferActionType,
  planeEnabled,
  postFireAndForget,
  readStdinJson,
  redactHead,
  redactTail,
  resolveServerUrl,
  resolveToken,
  runHookMain,
  scheduleExit,
  truncate,
} from "../lib/loom-client.mjs";
import { readCache } from "../lib/repo-due.mjs";
import { commandText, normalizeToolName } from "../lib/shell-command.mjs";
import { appendRecalledStash, runLedgerEnabled, sessionRunId, servedMemoryKeys } from "../lib/run-hook.mjs";
import { afterToolProgress, lookupCheckout } from "../lib/run-progress.mjs";
import { offView } from "../lib/session-switches.mjs";
import { readJsonFile, removeFile, sessionStatePath, writeJsonFile } from "../lib/tmp-state.mjs";

const OBSERVE_OP = "observe.record";
const CRYSTALLIZE_OP = "observe.crystallize";

// The sensory filter: a re-read of the same file (or the same grep) within a
// short window carries no new information, and every observation is one
// committed row (260–330 ms and one part per insert). Read-shaped actions
// repeated within LOOM_OBSERVE_DEDUPE_S seconds in one session are not posted
// again; edits, commands and errors always are. 0 disables.
export const DEDUPE_WINDOW_S = envNumber("LOOM_OBSERVE_DEDUPE_S", 60, { min: 0 });
const DEDUPED_ACTIONS = new Set(["file_read"]);

/** The identity of a read-shaped observation: tool + the files it named
 *  (or the command text); "" for anything that is never deduplicated. */
export function dedupeKey(observation) {
  if (!observation || !DEDUPED_ACTIONS.has(observation.action_type) || observation.error) return "";
  const files = Array.isArray(observation.file_paths) ? [...observation.file_paths].sort().join("|") : "";
  const what = files || commandText(parsedToolInput(observation.tool_input)).trim();
  return what ? `${observation.tool_name}:${what}` : "";
}

/** The tool input object behind an observation's (possibly truncated) JSON text. */
function parsedToolInput(text) {
  try {
    return JSON.parse(String(text ?? ""));
  } catch {
    return {};
  }
}

/** {suppress, state}: suppress when `key` was posted within `windowS` of
 *  `now`; the returned state records this posting (bounded to 200 keys). */
export function decideDedupe(state, key, now, windowS = DEDUPE_WINDOW_S) {
  const s = state && typeof state === "object" ? { ...state } : {};
  if (!key || windowS <= 0) return { suppress: false, state: s };
  const last = Number(s[key] || 0);
  if (last && now - last < windowS * 1000) return { suppress: true, state: s };
  s[key] = now;
  const keys = Object.keys(s);
  if (keys.length > 200) for (const k of keys.sort((a, b) => s[a] - s[b]).slice(0, keys.length - 200)) delete s[k];
  return { suppress: false, state: s };
}

/** `value` as text with secrets redacted, then truncated. Each string is
 *  redacted before JSON escaping can hide a pattern's word boundary, and the
 *  JSON once more for `"password": "…"` pairs; redacting before the cut keeps
 *  a truncated key from slipping past its pattern. */
function scrubbed(value, max, token = resolveToken()) {
  const text =
    typeof value === "string"
      ? value
      : JSON.stringify(value ?? "", (_, v) => (typeof v === "string" ? redactHead(v, max, token) : v));
  return truncate(redactHead(text, max, token), max);
}

// Room kept for the mark of a cut: `…[123456 chars elided]`.
const CUT_MARK_CHARS = 24;

/** `text` without its middle: the start and the end whose forms in the sent
 *  text (`written`: the text itself, or its JSON string body) are at most
 *  `headRoom` and `tailRoom` characters, the end from a line start when it
 *  holds one, around a mark that says how much was left out (the mark the
 *  server writes where it cuts): of `total` characters, when `text` is
 *  itself the ends of a longer one. `text` itself when it fits. */
export function withoutMiddle(text, headRoom, tailRoom, written = (s) => s, total = text.length) {
  let end = 0;
  for (let used = 0; end < text.length; end++) {
    used += written(text[end]).length;
    if (used > headRoom) break;
  }
  let start = text.length;
  for (let used = 0; start > end; start--) {
    used += written(text[start - 1]).length;
    if (used > tailRoom) break;
  }
  if (start <= end) return text;
  // An end that begins a line is kept whole; one inside a line gives that line up.
  const line = text[start - 1] === "\n" ? -1 : text.indexOf("\n", start);
  if (line >= 0 && line < text.length - 1) start = line;
  const left = Math.max(start - end, total - end - (text.length - start));
  return `${text.slice(0, end)}…[${left} chars elided]${text.slice(start)}`;
}

/** What a command tool was given or what it printed, as text of at most `max`
 *  characters that keeps its END: a test runner's verdict is in the last
 *  lines of its output, where the start of a long run is collection noise,
 *  and the line that runs the tests is the last of a command that first
 *  writes a file. `head` is the share of the room the start keeps: none of
 *  an output, half of a command. A string is cut as it is; an object stays
 *  the JSON it was, and its strings (the output streams, the command) are
 *  the ones cut: the short ones stay whole and the long ones share the room
 *  that leaves, so two long streams both keep their end. Redacted as
 *  `scrubbed` does, each string and then the JSON, before the cut. */
function scrubbedEnds(value, max, head = 0, token = resolveToken()) {
  const ends = (v) => {
    const [first, last] = [head ? redactHead(v, max, token) : "", redactTail(v, max, token)];
    return first === last ? last : first + last;
  };
  // `total`: the length of the text `v` is the ends of, which the mark counts from.
  const cut = (v, room, total, written) =>
    withoutMiddle(v, Math.floor(room * head), room - Math.floor(room * head), written, total);
  if (typeof value === "string") return cut(ends(value), max - CUT_MARK_CHARS, value.length);
  const safe = JSON.parse(JSON.stringify(value ?? "", (_, v) => (typeof v === "string" ? ends(v) : v)));
  const text = (v) => redactHead(JSON.stringify(v), max, token);
  const written = (v) => JSON.stringify(v).slice(1, -1);
  const strings = Object.keys(safe && !Array.isArray(safe) ? safe : {}).filter((k) => typeof safe[k] === "string");
  // The JSON's own length: `text` returns only the start of a long one.
  if (JSON.stringify(safe).length <= max || !strings.length) return truncate(text(safe), max);
  // Shortest first: each takes what it needs of an equal share of the room left.
  strings.sort((a, b) => written(safe[a]).length - written(safe[b]).length);
  let room = max - text({ ...safe, ...Object.fromEntries(strings.map((k) => [k, ""])) }).length;
  strings.forEach((key, i) => {
    const share = Math.floor(room / (strings.length - i));
    if (written(safe[key]).length > share) {
      safe[key] = cut(safe[key], share - CUT_MARK_CHARS, String(value[key]).length, written);
    }
    room -= written(safe[key]).length;
  });
  return truncate(text(safe), max);
}

// The server's limit on a call id, an agent id and an agent type.
const HOST_ID_MAX = 200;

/** The call's own identity and cost, as the host sent them: how long it took,
 *  which call it was, and which subagent made it. A field the host leaves out,
 *  or sends as the wrong kind, is left out here too. An id is redacted like any
 *  other text the hook sends, and then sent whole or not at all: the server
 *  takes 1 to 200 characters, and a cut id would equal every other id that
 *  starts the same. */
function hostCallFields(payload) {
  const text = (v) => {
    if (typeof v !== "string") return undefined;
    // 201: room to see that the redacted id is over the limit.
    const safe = redactHead(v, HOST_ID_MAX + 1);
    return safe && safe.length <= HOST_ID_MAX ? safe : undefined;
  };
  const duration = typeof payload.duration_ms === "number" ? payload.duration_ms : NaN;
  const fields = {
    duration_ms: Number.isFinite(duration) && duration >= 0 ? Math.round(duration) : undefined,
    tool_use_id: text(payload.tool_use_id),
    agent_id: text(payload.agent_id),
    agent_type: text(payload.agent_type),
  };
  return Object.fromEntries(Object.entries(fields).filter(([, v]) => v !== undefined));
}

export function buildObservation(event, payload, scope) {
  const toolName = payload.tool_name || "unknown";
  const toolInput = payload.tool_input || {};
  const toolResponse = payload.tool_response || "";
  const isError = isErrorEvent(event, payload);
  const actionType = inferActionType(toolName, isError);
  const ranCommand = inferActionType(toolName, false) === "command_run";
  const files = extractFiles(toolInput);
  const errText = isError
    ? payload.error ||
      (toolResponse && (toolResponse.error || toolResponse.stderr || toolResponse.message)) ||
      toolResponse
    : "";
  return {
    org: scope.org,
    namespace: scope.namespace,
    agent: scope.agent,
    // Redacted on the client before it leaves the machine (best effort).
    tool_input: ranCommand ? scrubbedEnds(toolInput, 800, 0.5) : scrubbed(toolInput, 800),
    tool_output: ranCommand ? scrubbedEnds(toolResponse, 800) : scrubbed(toolResponse, 800),
    error: isError ? (ranCommand ? scrubbedEnds(errText, 600) : scrubbed(errText, 600)) : null,
    file_paths: files,
    session_id: payload.session_id || "-",
    // The session's run (loom-run.mjs opens it on the first prompt), so the
    // observation joins the run ledger without the agent doing anything.
    run_id: sessionRunId(payload.session_id) || "-",
    // Heuristic, zero-token. Server defers embedding/extraction.
    memory_type: "episodic",
    action_type: actionType,
    tool_name: toolName,
    tags: [...scope.tags, `action:${actionType}`],
    metadata: {
      project: scope.project,
      // The repository by its remote, not its folder, and
      // where in it the agent was working.
      ...(scope.repo ? { repo_id: scope.repo.id, repo_slug: scope.repo.slug } : {}),
      ...(scope.relDir ? { rel_dir: scope.relDir } : {}),
      event,
      ...hostCallFields(payload),
    },
    observed_at: new Date().toISOString(),
  };
}

// ---------------------------------------------------------------------------
// Code-plane outcome signals. When a loom_code_* MCP tool returns,
// stash its trace_run_id + returned paths, and the repository it answered
// for, in a per-session temp file; a later Read of a returned path (10-min
// window) reports `opened_file`, a later grep after a code search reports
// `fell_back_grep`, each to that repository's namespace. Free per-query
// relevance labels in loom.code_search_outcome. All fire-and-forget. The code
// hook reads the same stash (lib/code-policy.mjs).
// ---------------------------------------------------------------------------

const CODE_OUTCOME_OP = "code.outcome";

/** Repo paths a code op's response points at, whatever its shape. Exported
 *  for tests via handleCodeSignals' behaviour; kept tiny and total. */
export function codeResponsePaths(body) {
  const out = new Set();
  const take = (rows, key = "path") => {
    if (!Array.isArray(rows)) return;
    for (const r of rows) {
      const v = r && typeof r === "object" ? r[key] : r;
      if (typeof v === "string" && v) out.add(v);
    }
  };
  take(body.results); // search
  take(body.definitions); // symbol, trace
  take(body.citations); // ask
  take(body.edges); // callers / callees (call-site file)
  take(body.impacted_symbols); // impact
  take(body.touched_symbols);
  take(body.matches); // grep
  take(body.related?.matches);
  take(body.related?.definitions);
  take(body.related?.dependencies);
  take(body.evidence); // verify
  take(body.frames); // trace (resolved frames)
  take(body.paths, null); // history (plain strings)
  if (Array.isArray(body.definitions)) {
    for (const definition of body.definitions) take(definition?.examples);
  }
  return [...out].slice(0, 50);
}

/** Why a grep followed a code answer, from the server's closed vocabulary:
 *  the answer abstained, or it came back with no path to
 *  open, or the agent grepped despite an answer it could have used. The
 *  hook cannot know more than that; the server records anything else as
 *  "unattributed". Exported for tests. */
export function fallbackReason(row) {
  if (!row) return "unattributed";
  if (row.abstained) return "abstained";
  if (!Array.isArray(row.paths) || row.paths.length === 0) return "empty";
  return "preference";
}

/** The repository a code answer was for: the namespace the call named, else
 *  the checkout's cached entry's (what the MCP connection's code-scope header
 *  bound), else ''; the org the call named, else the entry's for the entry's
 *  namespace, else '' (the token's). Exported for tests. */
export function answerScope(toolInput, cwd) {
  const named = (k) => (typeof toolInput?.[k] === "string" ? toolInput[k] : "");
  const root = gitToplevel(cwd);
  const cached = root ? readCache(root) : null;
  const entry = cached?.indexed && cached.namespace ? cached : null;
  const namespace = named("namespace") || String(entry?.namespace || "");
  const org = named("org") || (entry && namespace === entry.namespace ? String(entry.org || "") : "");
  return { org, namespace };
}

/** The span a Read covered, as CodeOutcomeInput.spans wants it: "start-end"
 *  from offset/limit (limit defaults to Claude Code's 2000, clipped to the
 *  file when it can be counted), "" for a whole-file read. Credit for an
 *  opened_file should land on the unit whose lines were read,
 *  not on every unit of the path. Exported for tests. */
export function readSpanOf(toolInput, countLines = countFileLines) {
  const offset = toolInput.offset;
  const limit = toolInput.limit;
  if (offset == null && limit == null) return "";
  const start = Math.max(1, Math.floor(Number(offset) || 1));
  const want = limit != null && Number(limit) > 0 ? Math.floor(Number(limit)) : 2000;
  const total = countLines(String(toolInput.file_path || ""));
  const end = total > 0 ? Math.min(total, start + want - 1) : start + want - 1;
  return end >= start ? `${start}-${end}` : "";
}

function countFileLines(abs) {
  try {
    const st = fs.statSync(abs);
    if (!st.isFile() || st.size > 4 * 1024 * 1024) return 0;
    const buf = fs.readFileSync(abs);
    let n = 0;
    for (let i = 0; i < buf.length; i++) if (buf[i] === 10) n++;
    return n + (buf.length && buf[buf.length - 1] !== 10 ? 1 : 0);
  } catch {
    return 0;
  }
}

function handleCodeSignals(payload, scope, opts) {
  const sessionId = payload.session_id || "-";
  const toolName = normalizeToolName(payload.tool_name || "");
  const toolInput = payload.tool_input || {};
  const resp = payload.tool_response || {};

  // 1) a loom_code_* tool returned -> stash its trace + paths
  if (CODE_TRACED_TOOL_RE.test(toolName)) {
    const body = resp && typeof resp === "object" ? resp.structuredContent || resp : {};
    const traceId = body.trace_run_id || "";
    const abstained = body.abstain === true || body.verdict === "not_established";
    const paths = codeResponsePaths(body);
    if (traceId) {
      const rows = readCodeStash(sessionId);
      rows.push({ ts: Date.now(), traceId, paths, abstained, ...answerScope(toolInput, payload.cwd) });
      writeCodeStash(sessionId, rows);
    }
    return;
  }

  // An answer with no repository is not reported: its outcome would land on
  // the token's default namespace. An empty org is the token's.
  const stash = readCodeStash(sessionId).filter((r) => r.namespace);
  if (!stash.length) return;

  // 2) Read of a returned path -> opened_file on the latest matching trace.
  const follows = followsCodeAnswer(toolName, toolInput);
  if (follows === "read") {
    const opened = toolInput.file_path;
    for (const row of stash.reverse()) {
      if (row.paths.some((p) => opened.endsWith(p) || p.endsWith(opened))) {
        postFireAndForget(
          CODE_OUTCOME_OP,
          {
            org: row.org,
            namespace: row.namespace,
            trace_run_id: row.traceId,
            action: "opened_file",
            targets: [opened],
            spans: [readSpanOf(toolInput)],
            source: "plugin_hook",
          },
          opts,
        );
        return;
      }
    }
    return;
  }

  // 3) grep right after a code search -> fell_back_grep on the newest trace
  if (follows === "grep") {
    const latest = stash[stash.length - 1];
    postFireAndForget(
      CODE_OUTCOME_OP,
      {
        org: latest.org,
        namespace: latest.namespace,
        trace_run_id: latest.traceId,
        action: "fell_back_grep",
        targets: [],
        source: "plugin_hook",
        reason: fallbackReason(latest),
      },
      opts,
    );
  }
}

async function main() {
  const event = (process.argv[2] || "").trim();
  const payload = await readStdinJson();
  const resolvedEvent = event || payload.hook_event_name || "PostToolUse";
  const afterTool = resolvedEvent === "PostToolUse" || resolvedEvent === "PostToolUseFailure";
  const view = offView(payload);
  const { off } = view;
  // The checkout is looked up once, for the run's report and the
  // observation: a Codex hook runs alone, with no process that shares git's
  // answers between scripts.
  let checkout;
  const checkoutOf = () => (checkout ??= lookupCheckout(payload.cwd));
  // The run's live state first, also off the record, where only the wait it
  // clears or the turn it reopens is sent (lib/run-progress.mjs).
  if (afterTool && planeEnabled("ledger") && runLedgerEnabled()) {
    try {
      await afterToolProgress(resolvedEvent, payload, { view, checkout: checkoutOf });
    } catch {
      /* a lost report heals at the next one */
    }
  }
  if (resolvedEvent === "SessionEnd") removeFile(codeStashPath(payload.session_id));
  // Off the record: no observation, no crystallize, no stash, no count, and
  // no post of the code hook's events, which wait for the idle sweep.
  if (off) {
    scheduleExit(0);
    return;
  }
  if ((resolvedEvent === "Stop" || resolvedEvent === "SessionEnd") && planeEnabled("code")) {
    try {
      // The code hook's events of the session go now, not at the next sweep.
      (await import("../lib/code-events.mjs")).flushSession(payload.session_id);
    } catch {
      /* the spool stays for the idle sweep */
    }
  }
  // Which store a call saved to, for the run's close. Codex starts this script
  // itself after a tool call; under Claude Code loom-record counts the call.
  if (
    resolvedEvent === "PostToolUse" &&
    hookClient() === "codex" &&
    path.basename(process.argv[1] || "") === "loom-capture.mjs" &&
    planeEnabled("ledger") &&
    runLedgerEnabled()
  ) {
    (await import("../lib/store-writes.mjs")).noteStoreWrite(payload);
  }

  const token = resolveToken();
  const serverUrl = resolveServerUrl();
  // No creds → do nothing, fast. Don't block the agent on a misconfig.
  if (!token) {
    scheduleExit(0);
    return;
  }

  const { scope } = checkoutOf();
  const opts = { token, serverUrl };

  if (afterTool && planeEnabled("code")) {
    try {
      handleCodeSignals(payload, scope, opts);
    } catch {
      /* outcome telemetry must never block capture */
    }
  }
  if (!planeEnabled("memory")) {
    scheduleExit(0);
    return;
  }
  if (afterTool) {
    try {
      // Remember what a Loom memory tool served, for the
      // run hook's run.complete(recalled_keys) at SessionEnd.
      const tool = normalizeToolName(payload.tool_name || "");
      if (MEMORY_SERVED_TOOL_RE.test(tool)) {
        const keys = servedMemoryKeys(payload.tool_response || {});
        if (keys.length) appendRecalledStash(payload.session_id || "-", keys);
      }
    } catch {
      /* the stash is best-effort */
    }
  }

  if (resolvedEvent === "PreCompact" || resolvedEvent === "Stop" || resolvedEvent === "SessionEnd") {
    // Crystallize: ask the server to run its deferred extraction over the
    // session's episodic rows. Fire-and-forget — we do not wait for the
    // (potentially LLM-heavy) work to finish.
    postFireAndForget(
      CRYSTALLIZE_OP,
      {
        org: scope.org,
        namespace: scope.namespace,
        agent: scope.agent,
        session_id: payload.session_id || "-",
        reason: resolvedEvent === "PreCompact" ? "pre_compact" : "session_end",
        tags: scope.tags,
      },
      opts,
    );
  } else if (shouldObserve(payload.tool_name)) {
    // PostToolUse / PostToolUseFailure → record one episodic observation.
    // (A loom tool call or a meta tool is not one.)
    const observation = buildObservation(resolvedEvent, payload, scope);
    const key = dedupeKey(observation);
    let post = true;
    if (key) {
      const dp = sessionStatePath("capture-seen", payload.session_id);
      const d = decideDedupe(readJsonFile(dp), key, Date.now());
      post = !d.suppress;
      writeJsonFile(dp, d.state);
    }
    if (post) postFireAndForget(OBSERVE_OP, observation, opts);
  }

  // Hard, unref'd exit. The post is detached; this guarantees we never hold
  // the prompt boundary open past the grace window.
  scheduleExit(0);
}

if (process.env.LOOM_HOOK_NO_MAIN !== "1") runHookMain(main);
