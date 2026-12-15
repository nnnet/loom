#!/usr/bin/env node
// loom-prompt-pack — UserPromptSubmit. LOOM_PROMPT_PACK, else the install
// option `prompt_pack`, says `auto`, `on` or `off`, and LOOM_PROMPT_CONTEXT=off
// (the option `prompt_context`) keeps it off. `auto`, when nothing is set:
// the prompt is searched only in the index of the checkout's own repository,
// the one at its `origin` remote, on the server and with the token this
// session uses (lib/repo-scope.mjs: the entry SessionStart writes, and the
// hooks around a read, a search or an edit renew once it has lapsed). An
// index matched through `upstream`, another remote, a fork's parent or the
// configured `code_repo`, and one whose name matches on another host, is
// another repository's: the prompt is not sent to it. Where no lookup has
// answered in the last ten minutes the hook asks itself (`code.repos`, which
// names the checkout's remotes and no prompt text). `on`: the prompt is searched in
// whatever index the lookup matched to the checkout. `off`: no request.
//
// Select one bounded lookup for a qualifying indexed-code question: symbol,
// callers or impact for a clear named target, otherwise search. Self-contained
// and local-only tasks skip it. Render the actual evidence without a cross-turn
// cache; later prompts may follow working-tree or index changes. Each unit of
// a search answer is held to the place test on its own (`places` in
// lib/prompt-pack.mjs). In Python, C and C++, TypeScript and JavaScript, Go,
// Rust and Java source a definition passes, and leading comments, imports
// and module-level code do not. In C#, PHP, Kotlin, Swift and Scala source
// every unit passes but the leading comments and imports: their parsers write
// a class's fields and properties outside any definition. A unit of any other
// file passes whatever its kind. Module-level code passes as the first result of
// an answer the pick model worded `high` or `medium` (below): the model read
// the prompt against its candidates and put that unit first. A test or a
// file of a test data directory passes when the prompt asks for tests or
// names its file, a document when the prompt asks for
// documentation or names its file, and a numbered Python migration, a C or
// C++ file in a directory below a directory named `external`, a top-level
// `extern` or `release` directory, a packaging script and the top-level
// `pyproject.toml` only when the prompt names the file. A class and its
// own methods send one pointer, a range over 200 lines gives way to a
// definition the answer holds inside it, and is otherwise sent as its first
// line and its length. An answer with no unit that passes sends nothing. The
// test does not say a pointer is where the fix is made: an answer that holds
// only other places is sent too.
//
// Below the pointers of a search answer goes one test line, when the first
// pointer sent whose definition the prompt names is a Python file with exactly one
// tracked test file named after it, in a checkout that configures pytest
// (`promptCheck` in lib/test-gate.mjs): that test's command, written the way
// the checkout runs pytest. It costs no request, a session gets a test once,
// and the test gate does not name it again at edit time. Otherwise nothing
// is said about tests, and nothing where LOOM_TEST_GATE says off or block:
// the line is the test gate's.
//
// A search whose query reads as a bug report (twelve words or more, or a word
// such as `error` or `crash`) asks the server's pick model
// (LOOM_CODE_SEARCH_PICK_MODEL) to choose the pointers. It carries what is left
// of the prompt's bound, less 300 ms and 60,000 ms at most, as the server's
// deadline, so a pick that would run late is skipped or cut and the ranking
// comes back without it. The model says one word, which decides what is sent
// (`pointerBlock` in lib/prompt-pack.mjs). `high` or `medium`: the answer opens
// with its picks, and at most 3 pointers are sent from its top where the index
// labels it low-risk or it meets a set LOOM_PROMPT_PACK_MIN_CONF, the first pick
// alone where only the word admits it (the reply marks no other unit as a
// pick), and none when the first is no place to edit. `low`:
// none. No word (no pick model, a pick skipped, cut or failed, a pick call the
// server's inference gateway refused for the caller): the answer as any other
// prompt's. Under the pointers of a `high` answer goes the server's one sentence
// on the cause, when it wrote one, labelled as a candidate a model wrote and
// nothing checked: a second call of the pick model, inside the same bound.
//
//   LOOM_PROMPT_PACK=auto|on|off    as above; unset, auto
//   LOOM_PROMPT_PACK_MIN_CONF=0.7   skip below this retrieval_confidence; unset, skip
//                                   unless the index labels its answer low-risk (from
//                                   0.7 by default) or the pick model worded it high
//                                   or medium. A search with no semantic leg reads
//                                   0.5: 0.5 or lower sends its pointers too
//   LOOM_PROMPT_PACK_TOP_K=3        pointers per prompt
//   LOOM_PROMPT_PACK_TIMEOUT_MS=2500 the bound of a prompt that asks for no pick (one
//                                   that does not read as a bug report, and a named
//                                   question whatever it reads as): the repository
//                                   lookup, the answer and the test line share it
//   LOOM_PROMPT_PACK_PICK_TIMEOUT_MS=6000 that bound for a searched prompt that reads as
//                                   a bug report, in place of the one above and on every
//                                   server. The server starts a pick only with 2,600 ms
//                                   of its deadline left: under about 2,900 ms plus what
//                                   the lookup and the search take, no pick is made
// A prompt waits no longer than its bound where the repository lookup is cached. A
// lookup that is asked gives each of its requests 500 ms at least, whatever is left of
// the bound (MIN_STATUS_MS in lib/repo-scope.mjs), so on a slow server the hook ends
// later: 500 ms past the bound when the listing used it up and the index's status is
// still asked for, and 1,500 ms past it at most (7,500 ms for a bug report, 4,000 ms
// for another prompt), when the lookup waited the whole bound for another process's
// lookup of the checkout and then made its own three requests. No search is sent after
// a lookup that used the bound up.
// Under Claude Code the launcher (loom-record) stops waiting for this hook's answer
// after twice the request bound plus nine seconds, 15,000 ms at that bound's floor:
// neither bound holds past that, and a pick still running then is no answer.

import {
  envNumber,
  gateAdvises,
  gitToplevel,
  planeEnabled,
  postBounded,
  promptPointersMode,
  readStdinJson,
  resolveServerUrl,
  resolveToken,
  runHookMain,
  scheduleExit,
} from "../lib/loom-client.mjs";
import { CACHE_TTL_MS } from "../lib/repo-due.mjs";
import { lastLookup, lookupIndexedRepo, ownIndexed, resolveIndexedRepo, standsFor } from "../lib/repo-scope.mjs";
import {
  checkPointer,
  codeLookup,
  lookupBody,
  packPayload,
  pickAsked,
  pickDeadline,
  pointerBlock,
  PROMPT_TIMEOUT_MS,
  renderPack,
} from "../lib/prompt-pack.mjs";
import { symbolAnswerText } from "../lib/code-shunt.mjs";
import { renderBlast } from "../lib/blast-radius.mjs";
import { recalledDataBlock } from "../lib/prompt-recall.mjs";
import { noRecallNow, offView, stripSwitch } from "../lib/session-switches.mjs";

// `auto`, `on` or `off`; off too in a mode without the code plane.
const POINTERS = planeEnabled("code") ? promptPointersMode() : "off";
// The user's prompt waits on this lookup; pointers that arrive later help no one. The
// bound of a prompt that asks for no pick: its repository lookup, answer and test line.
const TIMEOUT_MS = Math.round(envNumber("LOOM_PROMPT_PACK_TIMEOUT_MS", PROMPT_TIMEOUT_MS, { min: 200 }));
// Unset, the gate is the index's own low-risk label, which a picked answer is not held to.
const MIN_CONF = envNumber("LOOM_PROMPT_PACK_MIN_CONF", null, { min: 0, max: 1 });
const TOP_K = Math.round(envNumber("LOOM_PROMPT_PACK_TOP_K", 3, { min: 1, max: 5 }));
// A prompt the listwise pick is asked for waits for the server's model call: its bound
// in place of the one above, from the repository lookup on and on a server with no pick
// model too.
const PICK_TIMEOUT_MS = Math.round(envNumber("LOOM_PROMPT_PACK_PICK_TIMEOUT_MS", 6000, { min: 200 }));
// The test line is the test gate's: sent in the modes that name a test at edit time.
const TEST_LINE = gateAdvises();

const CONSUMER = "claude-code-prompt-pack";
// The lookups a session makes as it starts: SessionStart's, and the MCP headers helper's.
const START_LOOKUPS = new Set(["claude-code-session-start", "claude-code-mcp-headers"]);

/** The index the prompt is searched in: the resolver every hook shares
 *  (lib/repo-scope.mjs — its cache, its candidates), which names the
 *  checkout's remotes to the server and nothing of the prompt.
 *
 *  `on`: whatever index that resolver matched to the checkout.
 *
 *  `auto`: only the index of the checkout's own repository (`ownIndexed`).
 *  The last lookup's answer stands for ten minutes, whatever it says and
 *  also when the server gave none: within them the hook asks nothing where
 *  the answer is not that index. A server that is away, or one that refuses
 *  the lookup, so costs the prompts of that time no second bound. The hook
 *  asks itself where there is no such answer, once where the lookup the
 *  session made as it started went unanswered, so the one prompt of a
 *  headless run is not left without pointers, and where an unanswered lookup
 *  had less time than the prompt's bound (`standsFor`: the code hook's 2 s).
 *  A lookup that fails leaves the prompt unsent. `timeoutMs` is the prompt's
 *  bound. */
async function indexedRepo(root, timeoutMs) {
  const lookup = { consumer: CONSUMER, timeoutMs };
  if (POINTERS === "on") return resolveIndexedRepo(root, lookup);
  const last = lastLookup(root);
  const stands =
    last &&
    Date.now() - last.ts < CACHE_TTL_MS &&
    standsFor(last, timeoutMs) &&
    !(last.unresolved && START_LOOKUPS.has(last.by));
  const entry = stands ? last : (await lookupIndexedRepo(root, lookup)).entry;
  return ownIndexed(entry) ? entry : { indexed: false };
}

function requestLookup(op, body, options) {
  if (op === "code.symbol") return postBounded("code.symbol", body, options);
  if (op === "code.callers") return postBounded("code.callers", body, options);
  if (op === "code.impact") return postBounded("code.impact", body, options);
  return postBounded("code.search", body, options);
}

function renderLookup(lookup, body, response, repo) {
  if (!response || response.abstain || response.ambiguous) return "";
  if (lookup.op === "code.symbol") {
    const text = symbolAnswerText(response, { asOf: repo.asOf, namespace: repo.namespace });
    const definition = response.definitions?.[0];
    const signature = definition?.signature;
    const answer = text && signature ? `${text} Signature: ${String(signature).slice(0, 160)}` : text;
    if (!answer || !lookup.includeBody || response.definitions.length !== 1 || definition.elided || !definition.body)
      return answer;
    return `${answer}\n${recalledDataBlock(definition.body)}`;
  }
  if (lookup.op === "code.impact") return renderBlast(lookup.name, response, { maxNames: TOP_K });
  const results = (response.edges || [])
    .filter((e) => e.path && e.line && e.from_symbol)
    .map((e) => ({
      path: e.path,
      start_line: e.line,
      symbol: `${e.from_symbol} --${e.edge_kind || "unspecified"}--> ${e.to_symbol || "target not returned"}`,
    }));
  const precision =
    response.epistemic === "exact"
      ? "exact for returned indexed relationships"
      : `counts are floors (${(response.causes || []).join(", ") || "indexed code only"})`;
  const bounded = response.truncated ? "; response truncated" : "";
  return renderPack(
    { results },
    {
      cap: TOP_K,
      header: `Loom code.callers returned indexed relationships (showing at most ${TOP_K}); ${precision}${bounded}:`,
    },
  ).text;
}

/** The test line for the pointers of a search answer that were sent, or "":
 *  for the file `checkPointer` reads from them, inside what is left of the
 *  prompt's bound, which ends at `until`. It loads the test gate's library only
 *  for a prompt that has such a file, and the test is noted so the gate does
 *  not name it again. */
async function testLine(pointers, prompt, root, payload, until) {
  const rel = checkPointer(pointers, prompt);
  const left = until - Date.now();
  if (!rel || left <= 0) return "";
  const { promptCheck, remember } = await import("../lib/test-gate.mjs");
  const check = promptCheck(root, rel, prompt, { sessionId: payload.session_id, timeoutMs: Math.min(left, 2000) });
  if (!check) return "";
  remember(payload.session_id, "named", [check.test]);
  return check.text;
}

async function main() {
  if (POINTERS === "off") {
    scheduleExit(0);
    return;
  }
  const token = resolveToken();
  if (!token) {
    scheduleExit(0);
    return;
  }
  const payload = await readStdinJson();
  // Off the record or under `loom: no-recall`: no lookup.
  const view = offView(payload);
  if (view.off || noRecallNow(payload, view, "UserPromptSubmit")) {
    scheduleExit(0);
    return;
  }
  const started = Date.now();
  // Under Codex and the generic wiring the payload still holds the switch line.
  const prompt = stripSwitch(String(payload.prompt || ""));
  const lookup = codeLookup(prompt, token);
  if (!lookup) {
    scheduleExit(0);
    return;
  }
  // One bound for the pointers, chosen before any request: the repository lookup, the
  // answer and the test line share it.
  const pick = pickAsked(lookup, token);
  const bound = pick ? PICK_TIMEOUT_MS : TIMEOUT_MS;
  const until = started + bound;

  const cwd = payload.cwd || process.cwd();
  const root = gitToplevel(cwd);
  if (!root) {
    scheduleExit(0);
    return;
  }
  const repo = await indexedRepo(root, bound);
  if (!repo.indexed) {
    scheduleExit(0);
    return;
  }

  const body = lookupBody(repo, lookup, { topK: TOP_K, token });
  const left = until - Date.now();
  // The repository lookup used the bound up: the prompt goes on without pointers.
  if (!body || left <= 0) {
    scheduleExit(0);
    return;
  }
  // The server skips a pick it cannot finish by the deadline, cuts one that runs past it,
  // and answers with the ranking it has: without a deadline a late pick is no answer at all.
  if (pick) body.deadline_ms = pickDeadline(left);
  const options = { token, serverUrl: resolveServerUrl(), timeoutMs: left };
  const res = await requestLookup(lookup.op, body, options);
  // A search answer sends its places to edit, and the test line reads the same ones.
  const sent =
    lookup.op === "code.search" ? pointerBlock(body, res, prompt, { topK: TOP_K, minConfidence: MIN_CONF }) : null;
  const text = sent ? sent.text : renderLookup(lookup, body, res, repo);
  const check = TEST_LINE && text && sent ? await testLine(sent.pointers, prompt, root, payload, until) : "";
  scheduleExit(0);
  const context = [text, check].filter(Boolean).join("\n");
  return context ? packPayload(context) : undefined;
}

runHookMain(main);
