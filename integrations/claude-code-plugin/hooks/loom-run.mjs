#!/usr/bin/env node
// loom-run — the run ledger hooks.
//
//   UserPromptSubmit  → on the FIRST prompt of a session, run.begin with the
//                       prompt as the goal (run_id = cc-<session_id>, or
//                       the id the server answers instead). Under Claude
//                       Code loom-record's hook keeps the begin in the run
//                       state and its detached process asks it here, so the
//                       prompt does not wait for the answer.
//                       Every prompt then reports the run's live state
//                       (run.progress): the turn open, no wait, and with the
//                       begin the checkout's branch, HEAD and merge base.
//   Stop, Interrupt, PermissionRequest, Notification, PreToolUse
//                     → run.progress with the turn or wait the event set
//                       (lib/run-progress.mjs); at Stop also the branch, HEAD
//                       and, where the namespace records conversations, the
//                       first sentence of the reply as `doing`.
//   SessionEnd        → run.complete with the transcript's last assistant
//                       text as final_response, the checks the session
//                       reported, again under their ids (lib/run-checks.mjs),
//                       and the commits made since the run began
//                       (lib/run-code.mjs).
//                       outcome:"none" — the hook knows the run ended, not
//                       whether it succeeded, and it never guesses which
//                       memories were used.
//
// Every observe.record the capture hook posts carries the same run_id, so
// run.get shows the session's observations, writes and cost without the
// agent doing anything. What only the agent knows — memories_used, a
// reflection — arrives through the run.complete MCP tool when it calls it;
// the server treats a second complete on the same run as a replace.
//
// Bounded; a viewer-only token gets a 403 and nothing is
// recorded. LOOM_RUN_LEDGER=off disables.

import {
  planeEnabled,
  postBoundedResult,
  readStdinJson,
  requestTimeoutMs,
  resolveScope,
  resolveServerUrl,
  resolveToken,
  runHookMain,
  scheduleExit,
} from "../lib/loom-client.mjs";
import { readRecording } from "../lib/recording.mjs";
import { endChecks, fitChecks, sessionChecks, withoutRefusedChecks } from "../lib/run-checks.mjs";
import { GIT_MS, ownCommitsSince } from "../lib/run-code.mjs";
import {
  SIGNAL_EVENTS,
  checkoutFacts,
  endRunState,
  firstSentence,
  jobSignal,
  noteSignal,
  progressBody,
  reportsTurns,
  sendProgress,
} from "../lib/run-progress.mjs";
import { parseLines, readTail } from "../lib/transcript.mjs";
import {
  beginBody,
  completeBody,
  keepRunBegin,
  lastAssistantText,
  markedBegin,
  readRecalledStash,
  readRunState,
  runLedgerEnabled,
  writeRunBegun,
} from "../lib/run-hook.mjs";
import { keptObjs, keptTurns, offView, parseSwitch, stripSwitch } from "../lib/session-switches.mjs";
import { sessionStatePath, writeJsonFile } from "../lib/tmp-state.mjs";
import { appendTurn, lastAssistant, readJournal } from "../lib/turn-journal.mjs";

const ENABLED = planeEnabled("ledger") && runLedgerEnabled();

async function main() {
  const event = process.argv[2] || "";
  if (!ENABLED) {
    scheduleExit(0);
    return;
  }
  const token = resolveToken();
  if (!token) {
    scheduleExit(0);
    return;
  }
  const payload = await readStdinJson();
  const sessionId = payload.session_id || "";
  if (!sessionId) {
    scheduleExit(0);
    return;
  }
  const scope = resolveScope(payload.cwd || process.cwd());
  // Started by a host, the script answers inside the short budget a host gives
  // an event. In loom-record's detached copy (a job file is its fourth
  // argument) nothing waits for it, and a request has the hooks' own bound.
  const timeoutMs = process.argv[4] ? requestTimeoutMs() : Math.min(1500, requestTimeoutMs());
  const opts = { token, serverUrl: resolveServerUrl(), timeoutMs };
  const sp = sessionStatePath("run", sessionId);

  // An off session's run gets only its mark: a begin with its goal withheld,
  // a close with no final text, reports of its turn and wait alone
  // (lib/off-record-gate.mjs lets nothing else out).
  const view = offView(payload);
  // The turn and wait this event set, stamped: written here when the host
  // started this script (Codex, the generic wiring), handed over in the job by
  // Claude Code's launcher, which wrote it before it started this copy.
  const turns = reportsTurns();
  const inHook = !process.argv[4];
  const signal = inHook
    ? SIGNAL_EVENTS.has(event)
      ? noteSignal(event, payload, { turns })
      : null
    : jobSignal(payload);
  const progress = (fields) => progressBody(scope, sessionId, fields, { marker: signal, turns, off: view.off });

  if (event === "UserPromptSubmit") {
    const prompt = String(payload.prompt || "");
    // Every prompt goes to the turn journal: the consumers
    // read it when the client hands them no parseable transcript. A switch
    // line goes in alone, which marks the span's edges for them; the text of
    // a prompt typed off the record never does.
    const sw = parseSwitch(prompt);
    if (sw.kind === "off-record" || sw.kind === "on-record") appendTurn(sessionId, "user", `loom: ${sw.kind}`);
    if (!view.off) appendTurn(sessionId, "user", stripSwitch(prompt));
    // On disk before it is asked, with the body every retry re-sends (the README's
    // hooks table has the retry rules): a SessionEnd or a second prompt that comes
    // before the answer finds a begin to ask again. loom-record keeps it in the hook
    // and starts this script in a detached process on a job file. That process asks
    // only what it finds kept: a begin sent after a SessionEnd has asked it and closed
    // the run would open the run again. A prompt that is only a switch begins nothing,
    // so the goal is the person's next prompt (Claude Code's launcher blocks it first).
    const kept = process.argv[4]
      ? readRunState(sessionId)
      : sw.kind && !sw.rest
        ? null
        : keepRunBegin(payload, () => scope, { view });
    if (kept?.attempted && kept.body && !kept.refused && !(await begin(kept, payload, view, opts))) {
      scheduleExit(0);
      return;
    }
    // Whether this prompt began the run or an earlier one did: the turn is open.
    if (readRunState(sessionId).begun) await sendProgress(progress({ last_action: "prompt" }), opts);
    scheduleExit(0);
    return;
  }

  // Each report needs the run's begin answered: one before it sends nothing,
  // and the next heals.
  if (SIGNAL_EVENTS.has(event) && event !== "UserPromptSubmit") {
    if (!signal || !readRunState(sessionId).begun) return scheduleExit(0);
    if (event === "Stop") {
      const fields = view.off ? {} : { ...checkoutFacts(payload.cwd), ...doingField(payload, scope, view) };
      await sendProgress(progress(fields), opts);
    } else {
      // A wait or an interrupt: under Codex the hook posts and exits inside the
      // event's budget; a Claude Code copy, which nothing waits on, takes the
      // hooks' own bound.
      await sendProgress(
        progress({}),
        inHook ? { ...opts, timeoutMs: Math.min(700, opts.timeoutMs), wait: true } : opts,
      );
    }
    return scheduleExit(0);
  }

  if (event === "SessionEnd") {
    // The live-state marker goes also where no run was begun: each prompt and
    // wait wrote it whatever the begin answered. Claude Code's launcher
    // removes it in the hook.
    if (inHook) endRunState(sessionId);
    // Read before a request is awaited: loom-session-memory, which runs
    // beside this script, removes the stash.
    const recalled = readRecalledStash(sessionId);
    // The session's checks, each sent when it ran, go again with the close;
    // none off the record. The log goes here, also where no run was begun,
    // and not with the marker: Claude Code's launcher removes that before
    // this copy runs.
    const checks = view.off ? [] : sessionChecks(sessionId);
    endChecks(sessionId);
    let state = readRunState(sessionId);
    let deadline;
    if (!state.begun && state.attempted) {
      // Asked with no answer: the begin may have opened a run. Asked again, it answers
      // that run's id (or opens one, which this hook then closes), with the body first sent.
      // Begin and complete share one deadline inside Codex's one-second SessionEnd budget.
      deadline = Date.now() + 900;
      const beginOpts = { ...opts, timeoutMs: Math.min(opts.timeoutMs, 400) };
      const res = await postBoundedResult(
        "run.begin",
        markedBegin(state.body || beginBody(scope, payload, "", view), view),
        beginOpts,
      );
      const runId = res.status >= 200 && res.status < 300 && res.body ? res.body.run_id : "";
      if (typeof runId === "string" && runId) writeRunBegun(sessionId, runId);
      // No answer: stamped anew, so one the prompt's own ask gets after this hook is
      // dropped. It would mark begun a run that has no close to come. An answer that
      // ask got during this wait is on disk already and stays: begun, it is closed below.
      else if (readRunState(sessionId).at === state.at) writeJsonFile(sp, { ...state, at: Date.now() });
      state = readRunState(sessionId);
    }
    if (!state.begun) {
      scheduleExit(0);
      return;
    } // no run to close
    const transcript = payload.transcript_path || "";
    const finalText =
      (transcript ? lastAssistantText(keptObjs(parseLines(readTail(transcript)), view)) : "") ||
      lastAssistant(keptTurns(readJournal(sessionId), view));
    // Which store the session saved to, loaded here only: this script runs at every prompt.
    const { storeWritesAtEnd } = await import("../lib/store-writes.mjs");
    const counts = storeWritesAtEnd(payload, { view });
    // The commits made since the run began, from the start its begin kept (a run
    // begun by an older plugin has none), read before the state is rewritten
    // below. None for a session that went off the record: the range could hold
    // a commit made while it was off. A read inside the begin's deadline keeps
    // room for the close, and none is made with less than 100 ms of it left.
    const gitMs = deadline === undefined ? GIT_MS : Math.min(GIT_MS, deadline - Date.now() - 300);
    const commits =
      view.everOff || gitMs < 100
        ? []
        : ownCommitsSince(payload.cwd, state.start_head, { since: state.at, timeoutMs: gitMs });
    // Awaited, then an exit at once: a host gives its SessionEnd hooks a
    // short shared budget (Codex one second), and a process that lingers
    // past its own request is reported as cancelled even after the row
    // landed. loom-record runs this script beside others in one process,
    // where scheduleExit leaves the exit to it.
    const extras = { ...(checks.length ? { checks } : {}), ...(commits.length ? { commits } : {}) };
    const body = fitChecks(completeBody(scope, payload, finalText, process.env, recalled, view, counts, extras));
    // No longer begun, so a resumed session's next prompt opens a new run. The
    // id stays for the other SessionEnd hooks, which run beside this one; the
    // stale-file sweep removes it later.
    writeJsonFile(sp, { run_id: state.run_id });
    // A close asked inside the begin's deadline gets what is left of it, null
    // once it has passed: body and state preparation spend the same budget
    // as the requests.
    const completeOpts = () => {
      if (deadline === undefined) return opts;
      const remaining = deadline - Date.now();
      return remaining > 0 ? { ...opts, timeoutMs: Math.min(opts.timeoutMs, remaining) } : null;
    };
    const first = completeOpts();
    if (!first) return scheduleExit(0, 0);
    const res = await postBoundedResult("run.complete", body, first);
    // Refused for the run's limit of check ids, the close goes again without them.
    const again = withoutRefusedChecks(body, res);
    const retry = again && completeOpts();
    if (retry) await postBoundedResult("run.complete", again, retry);
    // The stash is removed by loom-session-memory, the last SessionEnd hook.
    return scheduleExit(0, 0);
  }
  scheduleExit(0);
}

/** Ask the begin `kept` holds for the session of `payload`, the checkout's facts
 *  added unless the session is off (`view`); false when a later hook has written
 *  the run state meanwhile. */
async function begin(kept, payload, view, opts) {
  // Awaited: the server may answer another id than the derived one, and later hooks use it.
  const sessionId = payload.session_id;
  const sp = sessionStatePath("run", sessionId);
  const { at } = kept;
  const facts = view.off ? null : checkoutFacts(payload.cwd);
  const body = { ...markedBegin(kept.body, view), ...facts };
  const res = await postBoundedResult("run.begin", body, opts);
  // A SessionEnd or a later prompt that came before the answer has written its own
  // state: marked begun now, a run SessionEnd closed would keep a resumed session's
  // next prompt from opening one.
  if (readRunState(sessionId).at !== at) return false;
  const runId = res.status >= 200 && res.status < 300 && res.body ? res.body.run_id : "";
  // 408, 429 and a 2xx with no usable id may still have opened the run.
  const transient = res.status === 408 || res.status === 429 || res.status >= 500 || res.status < 300;
  // The begin's HEAD is where the session's commits start.
  if (typeof runId === "string" && runId) writeRunBegun(sessionId, runId, { startHead: facts?.head_sha });
  else if (transient) writeJsonFile(sp, { attempted: true, body, at: Date.now() });
  else if (kept.retry) writeJsonFile(sp, { refused: true, attempted: true, body, at: Date.now() });
  else writeJsonFile(sp, { refused: true, at: Date.now() });
  return true;
}

/** `{doing}` with the first sentence of the reply that ended the turn, where the
 *  namespace's Record conversations switch reads on as last cached; {} where it
 *  reads off or unknown. */
function doingField(payload, scope, view) {
  if (readRecording(resolveServerUrl(), scope.org, scope.namespace) !== true) return {};
  const transcript = payload.transcript_path || "";
  const text =
    (typeof payload.last_assistant_message === "string" ? payload.last_assistant_message : "") ||
    (transcript ? lastAssistantText(keptObjs(parseLines(readTail(transcript)), view)) : "") ||
    lastAssistant(keptTurns(readJournal(payload.session_id), view));
  const doing = firstSentence(text);
  return doing ? { doing } : {};
}

runHookMain(main);
