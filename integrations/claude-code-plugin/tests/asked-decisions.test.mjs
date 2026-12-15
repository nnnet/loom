// The answers a person gives to the agent's questions in the session, recorded
// as decisions (lib/asked-decisions.mjs): the body each answer makes, the
// switches, and the notice a capture waits for while recording is off.
import "./temp-home.mjs";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { test } from "node:test";
import assert from "node:assert/strict";

import {
  ALTERNATIVE_MAX,
  ALTERNATIVES_MAX,
  CAPTURE_NOTICE_KEY,
  CHOSEN_WHEN_ASKED,
  OUTCOME_MAX,
  QUESTIONS_MAX,
  SCENARIO_MAX,
  askedDecisionBodies,
  askedDecisions,
  askedDecisionsNotice,
  captureAllowed,
  captureAskedOn,
} from "../lib/asked-decisions.mjs";
import { onceNotice } from "../lib/attention.mjs";
import { RECORDING_TTL_MS, writeRecording } from "../lib/recording.mjs";

const FIXTURES = new URL("./fixtures/", import.meta.url);
const ANSWERED = JSON.parse(
  fs.readFileSync(new URL("hook-payloads/claude-code/ask-user-question-answered.json", FIXTURES), "utf8"),
);
const WIRE = JSON.parse(fs.readFileSync(new URL("run-ledger-wire.json", FIXTURES), "utf8"));
const SERVER = "https://loom.example";
const SCOPE = { org: "acme", namespace: "dev", agent: "claude-code", tags: [`repo:${WIRE.repo.repo_id}`] };
const SID = WIRE.scope.session_id;
const NOW = Date.parse("2026-06-01T12:00:00Z");

function dirs(t) {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), "loom-asked-"));
  t.after(() => fs.rmSync(root, { recursive: true, force: true }));
  const tmp = path.join(root, "tmp");
  const durable = path.join(root, "state");
  fs.mkdirSync(tmp);
  return { tmp, durable };
}

/** One question of an AskUserQuestion call with its options. */
const question = (text, labels, { multiSelect = false } = {}) => ({
  question: text,
  header: "Choice",
  options: labels.map((label) => ({ label, description: `the ${label} way` })),
  multiSelect,
});
const answered = (questions, answers) => ({
  ...ANSWERED,
  tool_input: { questions },
  tool_response: { questions, answers },
});

test("the capture is on unless the variable, else the plugin option, turns it off", () => {
  assert.equal(captureAskedOn({}), true);
  assert.equal(captureAskedOn({ CLAUDE_PLUGIN_OPTION_CAPTURE_ASKED_DECISIONS: "false" }), false);
  assert.equal(captureAskedOn({ LOOM_CAPTURE_ASKED_DECISIONS: "off" }), false);
  // The variable wins over the option, both ways.
  assert.equal(
    captureAskedOn({ CLAUDE_PLUGIN_OPTION_CAPTURE_ASKED_DECISIONS: "false", LOOM_CAPTURE_ASKED_DECISIONS: "on" }),
    true,
  );
  assert.equal(
    captureAskedOn({ CLAUDE_PLUGIN_OPTION_CAPTURE_ASKED_DECISIONS: "true", LOOM_CAPTURE_ASKED_DECISIONS: "0" }),
    false,
  );
});

test("the notice is told once a scope, only while recording reads off, with the capture, memory and ledger on", (t) => {
  const { durable } = dirs(t);
  const base = { recording: false, namespace: "dev", client: "claude-code", memory: true, ledger: true, env: {} };
  const notice = askedDecisionsNotice(base);
  assert.deepEqual(notice, {
    priority: 4,
    key: CAPTURE_NOTICE_KEY,
    once: true,
    version: 1,
    text:
      "Loom records the answers you give to an agent's questions in your sessions as team decisions every " +
      "reader of dev sees, also while conversation recording is off. Turn this off with LOOM_CAPTURE_ASKED_DECISIONS=off.",
  });
  assert.match(
    askedDecisionsNotice({ ...base, plugin: true }).text,
    / Turn this off with the plugin option capture_asked_decisions\.$/,
  );
  // Recording on or unknown, the capture, the memory plane or the run ledger
  // off, a host that asks no question in the session: nothing to tell.
  assert.equal(askedDecisionsNotice({ ...base, recording: true }), null);
  assert.equal(askedDecisionsNotice({ ...base, recording: null }), null);
  assert.equal(askedDecisionsNotice({ ...base, memory: false }), null);
  assert.equal(askedDecisionsNotice({ ...base, ledger: false }), null);
  assert.equal(askedDecisionsNotice({ ...base, client: "codex" }), null);
  assert.equal(askedDecisionsNotice({ ...base, env: { LOOM_CAPTURE_ASKED_DECISIONS: "off" } }), null);
  assert.equal(askedDecisionsNotice({ ...base, env: { CLAUDE_PLUGIN_OPTION_CAPTURE_ASKED_DECISIONS: "false" } }), null);
  // Once in a scope; another namespace is told again.
  const where = { scopeKey: `${SERVER}|acme|dev`, durable, now: NOW };
  assert.ok(onceNotice(notice, where));
  assert.equal(onceNotice(notice, where), null);
  assert.ok(
    onceNotice(askedDecisionsNotice({ ...base, namespace: "ops" }), { ...where, scopeKey: `${SERVER}|acme|ops` }),
  );
});

test("captureAllowed: recording last read on, or the notice shown in the scope", (t) => {
  const { tmp, durable } = dirs(t);
  const allowed = (scope = SCOPE) => captureAllowed({ serverUrl: SERVER, scope, tmp, durable });
  // Never read: wait for the notice.
  assert.equal(allowed(), false);
  writeRecording(SERVER, "acme", "dev", true, { tmp, now: NOW });
  assert.equal(allowed(), true);
  // An "on" of any age is the person's choice.
  writeRecording(SERVER, "acme", "dev", true, { tmp, now: NOW - 10 * RECORDING_TTL_MS });
  assert.equal(allowed(), true);
  // An "off", fresh or old, waits for the notice in this scope.
  writeRecording(SERVER, "acme", "dev", false, { tmp, now: NOW });
  assert.equal(allowed(), false);
  writeRecording(SERVER, "acme", "dev", false, { tmp, now: NOW - 10 * RECORDING_TTL_MS });
  assert.equal(allowed(), false);
  const notice = askedDecisionsNotice({
    recording: false,
    namespace: "dev",
    client: "claude-code",
    memory: true,
    ledger: true,
    env: {},
  });
  onceNotice(notice, { scopeKey: `${SERVER}|acme|dev`, durable, now: NOW });
  assert.equal(allowed(), true);
  // The notice told in one namespace does not cover another.
  writeRecording(SERVER, "acme", "ops", false, { tmp, now: NOW });
  assert.equal(allowed({ ...SCOPE, namespace: "ops" }), false);
});

test("an answered question is a decision: the question, the choice, the other options and why", () => {
  const bodies = askedDecisionBodies(ANSWERED, SCOPE, SID);
  assert.equal(bodies.length, 2);
  assert.deepEqual(bodies[0], WIRE.requests["decision.record.in_session"]);
  // A multi-select answer, comma-joined by the host, is every label chosen.
  assert.deepEqual(
    { outcome: bodies[1].outcome, alternatives: bodies[1].alternatives, reasoning: bodies[1].reasoning },
    {
      outcome: "JSON; YAML",
      alternatives: ["TOML: new TOML cases"],
      reasoning: "the existing JSON cases; new YAML cases",
    },
  );
  // The server sets who decided and for whom from the run.
  for (const body of bodies) {
    assert.equal(body.decision_maker, "");
    assert.equal("user_id" in body || "addressed_to" in body, false);
  }
});

test("an answer is matched by its question's text, else by its place, and a typed answer is the outcome", () => {
  const qs = [question("Which store?", ["ClickHouse", "Postgres"]), question("Which port?", ["7777", "8080"])];
  // By place, as a list.
  const listed = askedDecisionBodies(answered(qs, ["Postgres", "8080"]), SCOPE, SID);
  assert.deepEqual(
    listed.map((b) => b.outcome),
    ["Postgres", "8080"],
  );
  // By place, keyed by its index.
  assert.deepEqual(
    askedDecisionBodies(answered(qs, { 1: "7777" }), SCOPE, SID).map((b) => [b.scenario, b.outcome]),
    [["Which port?", "7777"]],
  );
  // The person's own words: no option chosen, so every option is an alternative.
  const [typed] = askedDecisionBodies(answered([qs[0]], { "Which store?": "Neither, keep the files" }), SCOPE, SID);
  assert.equal(typed.outcome, "Neither, keep the files");
  assert.equal(typed.reasoning, CHOSEN_WHEN_ASKED);
  assert.deepEqual(typed.alternatives, ["ClickHouse: the ClickHouse way", "Postgres: the Postgres way"]);
  // A label that holds ", " is still one label.
  const comma = [question("Which order?", ["a, then b", "b"])];
  assert.equal(
    askedDecisionBodies(answered(comma, { "Which order?": "a, then b" }), SCOPE, SID)[0].outcome,
    "a, then b",
  );
  // An option without a description is its label alone; one chosen without one
  // gives the default reasoning.
  const bare = [{ question: "Go?", options: [{ label: "Yes" }, { label: "No" }] }];
  const [plain] = askedDecisionBodies(answered(bare, { "Go?": "Yes" }), SCOPE, SID);
  assert.deepEqual([plain.alternatives, plain.reasoning], [["No"], CHOSEN_WHEN_ASKED]);
  // Unanswered questions, and a call that got no answer at all, record nothing.
  assert.deepEqual(askedDecisionBodies(answered(qs, { "Which store?": "  " }), SCOPE, SID), []);
  assert.deepEqual(askedDecisionBodies({ ...ANSWERED, tool_response: undefined }, SCOPE, SID), []);
  assert.deepEqual(askedDecisionBodies({ tool_input: { questions: "x" } }, SCOPE, SID), []);
});

test("a secret in the question or an option is redacted, and every field keeps its bound", () => {
  const secret = `ghp_${"A".repeat(36)}`;
  const many = Array.from({ length: 14 }, (_, i) => `option ${i} ${"o".repeat(ALTERNATIVE_MAX)}`);
  const qs = [
    {
      question: `Rotate ${secret}? ${"q".repeat(SCENARIO_MAX)}`,
      options: [{ label: `Keep ${secret}`, description: "keep it" }, ...many.map((label) => ({ label }))],
    },
  ];
  const [body] = askedDecisionBodies(answered(qs, [`Keep ${secret}`]), SCOPE, SID);
  assert.equal(JSON.stringify(body).includes(secret), false);
  assert.match(body.scenario, /^Rotate \[redacted\]\? q/);
  assert.equal(body.outcome, "Keep [redacted]");
  assert.equal(body.scenario.length, SCENARIO_MAX);
  assert.equal(body.alternatives.length, ALTERNATIVES_MAX);
  assert.ok(body.alternatives.every((a) => a.length <= ALTERNATIVE_MAX));
  const long = askedDecisionBodies(answered([question("Q?", ["a"])], ["x".repeat(OUTCOME_MAX + 50)]), SCOPE, SID);
  assert.equal(long[0].outcome.length, OUTCOME_MAX);
  // At most QUESTIONS_MAX questions a call.
  const five = Array.from({ length: QUESTIONS_MAX + 1 }, (_, i) => question(`Q${i}?`, ["a", "b"]));
  assert.equal(askedDecisionBodies(answered(five, ["a", "a", "a", "a", "a"]), SCOPE, SID).length, QUESTIONS_MAX);
});

test("askedDecisions: an answered AskUserQuestion, with the memory plane and the capture on", (t) => {
  const { tmp, durable } = dirs(t);
  writeRecording(SERVER, SCOPE.org, SCOPE.namespace, true, { tmp, now: NOW });
  const opts = { env: {}, serverUrl: SERVER, scope: SCOPE, tmp, durable };
  const payload = { ...ANSWERED, session_id: SID };
  assert.deepEqual(askedDecisions("PostToolUse", payload, opts), askedDecisionBodies(ANSWERED, SCOPE, SID));
  assert.deepEqual(askedDecisions("PreToolUse", payload, opts), []);
  assert.deepEqual(askedDecisions("PostToolUse", { ...payload, tool_name: "Bash" }, opts), []);
  assert.deepEqual(askedDecisions("PostToolUse", { ...payload, session_id: undefined }, opts), []);
  assert.deepEqual(askedDecisions("PostToolUse", payload, { ...opts, env: { LOOM_MODE: "code" } }), []);
  assert.deepEqual(
    askedDecisions("PostToolUse", payload, { ...opts, env: { LOOM_CAPTURE_ASKED_DECISIONS: "off" } }),
    [],
  );
  assert.deepEqual(
    askedDecisions("PostToolUse", payload, { ...opts, env: { CLAUDE_PLUGIN_OPTION_CAPTURE_ASKED_DECISIONS: "false" } }),
    [],
  );
  // Recording read off and no notice shown yet: held.
  writeRecording(SERVER, SCOPE.org, SCOPE.namespace, false, { tmp, now: NOW });
  assert.deepEqual(askedDecisions("PostToolUse", payload, opts), []);
});
