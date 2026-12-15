import { describe, expect, it } from "vitest";
import type { CheckSummary } from "../api";
import { repositoryText } from "../test/opNames";
import {
  answeredViaWords,
  checkPhrase,
  checksLine,
  decisionMaker,
  detailsHidden,
  failingCheck,
  isMyActor,
  LINK_SOURCE_WORDS,
  linkedTo,
  linkSourceWords,
  PENDING_CAUSE_WORDS,
  PLUGIN_CLIENTS,
  questionFor,
  requirementWords,
  shortHome,
  stateWords,
  type StateFacts,
  summaryEmpty,
  UNREAD_QUESTION,
  visibleToLine,
  whoOf,
} from "./runWords";

// The sentences of a run, word for word: the run detail prints them, and the CLI prints the
// fixture's share of them (tests/fixtures/run_words.json), so the two cannot drift.

type Fixture = {
  answered_via: Record<string, string>;
  link_source: Record<string, string>;
  pending_cause: Record<string, string>;
  unread_question: string;
  plugin_clients: string[];
  summary_empty: { plugin_active: string; plugin_closed: string; other: string };
};
// null in a frontend-only checkout, which has no tests tree.
const text = await repositoryText("tests/fixtures", "run_words.json");
const fixture = text === null ? null : (JSON.parse(text) as Fixture);

const NOW = Date.parse("2026-09-21T12:00:00Z");
const check = (over: Partial<CheckSummary>): CheckSummary => ({
  name: "pytest",
  latest: "pass",
  streak: 1,
  failures: 0,
  last_ran_at: "2026-09-21T11:50:00Z",
  ...over,
});
const facts = (over: Partial<StateFacts>): StateFacts => ({
  state: "working",
  reason: "",
  client: "claude-code",
  checks: [],
  state_since: "2026-09-21T11:48:00Z",
  last_activity_at: "2026-09-21T11:58:00Z",
  started_at: "2026-09-21T11:00:00Z",
  ...over,
});
const YOU = whoOf("human:me@example.com", true);
const MAYA = whoOf("human:maya", false);
const SERVICE = whoOf("process:factory-bot", false);

describe("stateWords", () => {
  // Fails when a state reads another lead, detail, colour or time than the table's.
  it.each([
    ["working", facts({}), YOU, "Working", "last activity", "success", "2026-09-21T11:58:00Z"],
    [
      "a question, own run",
      facts({ state: "waiting_on_person", reason: "question" }),
      YOU,
      "Waiting on you",
      "question, asked",
      "info",
      "2026-09-21T11:48:00Z",
    ],
    [
      "a blocked task, a person's run",
      facts({ state: "waiting_on_person", reason: "task_blocked" }),
      MAYA,
      "Waiting on maya",
      "task blocked",
      "info",
      "2026-09-21T11:48:00Z",
    ],
    [
      "a permission prompt, a service's run",
      facts({ state: "waiting_on_person", reason: "permission" }),
      SERVICE,
      "Waiting on a person",
      "permission prompt shown",
      "info",
      "2026-09-21T11:48:00Z",
    ],
    [
      "a question asked in the session",
      facts({ state: "waiting_on_person", reason: "asked_in_session" }),
      YOU,
      "Waiting on you",
      "question in the session, asked",
      "info",
      "2026-09-21T11:48:00Z",
    ],
    [
      "a turn that ended",
      facts({ state: "waiting_on_person", reason: "turn_ended" }),
      MAYA,
      "Waiting on maya",
      "replied",
      "info",
      "2026-09-21T11:48:00Z",
    ],
    [
      "a reason this build does not know",
      facts({ state: "waiting_on_person", reason: "something_new" }),
      YOU,
      "Waiting on you",
      "",
      "info",
      "2026-09-21T11:48:00Z",
    ],
    [
      "a repeated failure",
      facts({ state: "stuck", reason: "repeated_failure", checks: [check({ latest: "fail", streak: 3 })] }),
      YOU,
      "Stuck",
      "pytest failing, 3 in a row",
      "warning",
      null,
    ],
    [
      "idle",
      facts({ state: "stuck", reason: "idle" }),
      YOU,
      "Stuck",
      "last activity",
      "warning",
      "2026-09-21T11:58:00Z",
    ],
    [
      "no live status from a plugin",
      facts({ state: "unknown", reason: "no_live_signal", client: "codex" }),
      YOU,
      "No live status",
      "update the Loom plugin and start a new session",
      "neutral",
      null,
    ],
    [
      "no live status from another client",
      facts({ state: "unknown", reason: "no_live_signal", client: "sdk-python" }),
      YOU,
      "No live status",
      "this client does not report it",
      "neutral",
      null,
    ],
    ["completed", facts({ state: "completed" }), YOU, "Completed", "ended", "success", "2026-09-21T11:48:00Z"],
    ["failed", facts({ state: "failed" }), YOU, "Failed", "ended", "danger", "2026-09-21T11:48:00Z"],
    ["cancelled", facts({ state: "cancelled" }), YOU, "Cancelled", "ended", "neutral", "2026-09-21T11:48:00Z"],
  ] as const)("%s", (_, s, who, lead, detail, tone, time) => {
    expect(stateWords(s, who, NOW)).toEqual({ lead, detail, tone, time });
  });

  // Fails when a run that has just begun is said to report nothing, or one that never did
  // keeps reading as starting.
  it("reads Starting for 60 s after the run began, then No live status", () => {
    const unknown = (startedAt: string) => facts({ state: "unknown", client: "claude-code", started_at: startedAt });
    expect(stateWords(unknown("2026-09-21T11:59:30Z"), YOU, NOW)).toMatchObject({ lead: "Starting", detail: "" });
    expect(stateWords(unknown("2026-09-21T11:58:00Z"), YOU, NOW).lead).toBe("No live status");
  });
});

describe("checks", () => {
  it("phrases a check by its latest result and its streak", () => {
    expect(checkPhrase(check({ latest: "fail", streak: 1 }))).toBe("pytest failing");
    expect(checkPhrase(check({ latest: "error", streak: 3 }))).toBe("pytest failing, 3 in a row");
    expect(checkPhrase(check({ latest: "pass" }))).toBe("pytest passing");
    expect(checkPhrase(check({ latest: "skipped" }))).toBe("pytest skipped");
    expect(checksLine([check({ latest: "fail", streak: 2 }), check({ name: "ruff" })])).toBe(
      "pytest failing, 2 in a row; ruff passing",
    );
  });

  // Fails when the stuck chip names a check that passes, or a shorter streak.
  it("names the failing check with the longest streak, the newest on a tie", () => {
    const old = check({ name: "mypy", latest: "fail", streak: 2, last_ran_at: "2026-09-21T11:00:00Z" });
    const recent = check({ name: "ruff", latest: "error", streak: 2, last_ran_at: "2026-09-21T11:30:00Z" });
    expect(failingCheck([check({ streak: 9 }), old, recent])).toBe(recent);
    expect(failingCheck([check({ name: "eslint", latest: "fail", streak: 4 }), recent])?.name).toBe("eslint");
    expect(failingCheck([check({})])).toBeNull();
  });
});

describe("who", () => {
  it("names the viewer, a person or a service", () => {
    expect(whoOf("human:maya", true)).toEqual({ kind: "you" });
    expect(whoOf("human:maya", false)).toEqual({ kind: "person", name: "maya" });
    expect(whoOf("process:ci", false)).toEqual({ kind: "service" });
    expect(isMyActor("human:Maya@Example.com", "maya@example.com")).toBe(true);
    expect(isMyActor("process:maya@example.com", "maya@example.com")).toBe(false);
  });

  it("says whom a question is for", () => {
    expect(questionFor("", "me@example.com")).toBe("For anyone");
    expect(questionFor("human:me@example.com", "me@example.com")).toBe("For you");
    expect(questionFor("human:maya", "me@example.com")).toBe("For maya");
  });
});

describe("paths and audiences", () => {
  // Fails when a home directory stays spelled out, or a path outside one is touched.
  it("writes a home directory as ~", () => {
    expect(shortHome("/Users/maya/wt/api")).toBe("~/wt/api");
    expect(shortHome("/home/maya/wt/api")).toBe("~/wt/api");
    expect(shortHome("/root/wt/api")).toBe("~/wt/api");
    expect(shortHome("C:\\Users\\maya\\wt\\api")).toBe("~\\wt\\api");
    expect(shortHome("/srv/wt/api")).toBe("/srv/wt/api");
    expect(shortHome("/rootless/api")).toBe("/rootless/api");
  });

  it("says who sees the viewer's run", () => {
    expect(
      visibleToLine([
        { kind: "you", name: "" },
        { kind: "namespace_readers", name: "my-team" },
        { kind: "repo_maintainers", name: "acme/api" },
        { kind: "repo_readers", name: "acme/web" },
      ]),
    ).toBe("Visible to: you, readers of my-team, maintainers of acme/api, readers of acme/web's code");
    expect(visibleToLine([])).toBe("");
  });

  it("says whom to ask for a run's details", () => {
    expect(detailsHidden("human:maya", "personal-maya")).toBe(
      "Details hidden: ask maya for read on personal-maya, or share a team namespace.",
    );
    expect(detailsHidden("process:factory-bot", "factory")).toBe(
      "Details hidden: ask an admin of factory for read, or share a team namespace.",
    );
  });
});

describe("the fixture's sentences", () => {
  // Fails when a sentence the CLI prints from the fixture reads otherwise here.
  it("answered-via, link-source, pending-cause and unread-question words equal the fixture", () => {
    if (fixture === null) return;
    for (const [via, sentence] of Object.entries(fixture.answered_via)) {
      expect(answeredViaWords(via, "<maker>")).toBe(sentence);
    }
    expect(LINK_SOURCE_WORDS).toEqual(fixture.link_source);
    expect(PENDING_CAUSE_WORDS).toEqual(fixture.pending_cause);
    expect(UNREAD_QUESTION).toBe(fixture.unread_question);
  });

  // Fails when the dashboard and the CLI disagree on which runs a plugin fills the summary
  // of, or on the words for a missing one.
  it("plugin clients and empty-summary words equal the fixture", () => {
    if (fixture === null) return;
    expect([...PLUGIN_CLIENTS]).toEqual(fixture.plugin_clients);
    const words = fixture.summary_empty;
    for (const client of fixture.plugin_clients) {
      expect(summaryEmpty("active", client)).toBe(words.plugin_active);
      expect(summaryEmpty("completed", client)).toBe(words.plugin_closed);
    }
    expect(summaryEmpty("active", "my-agent")).toBe(words.other);
  });

  // Fails when the maker's actor prefix (`human:`, `process:`) is printed: an answer records
  // its maker as the answering token's actor label.
  it("fills the maker an agent's answer names, with its run", () => {
    expect(answeredViaWords("mcp", decisionMaker("human:maya", "cc-1234"))).toBe(
      "answered by an agent (maya, run cc-1234)",
    );
    expect(answeredViaWords("agent_http", decisionMaker("process:sa:factory-a1b2c3"))).toBe(
      "answered by an agent's shell (Factory bot)",
    );
    expect(decisionMaker("claude-code")).toBe("claude-code");
    expect(answeredViaWords("", "anyone")).toBe("");
    expect(answeredViaWords("carrier_pigeon", "anyone")).toBe("");
  });
});

describe("the detail's lines", () => {
  // Fails when a run no plugin fills the summary of is said to have had recording off.
  it("words a summary that is not there yet, a requirement and a linked commit", () => {
    expect(summaryEmpty("active", "claude-code")).toBe("Written when the run ends.");
    expect(summaryEmpty("completed", "codex")).toBe("Not recorded: conversation recording is off for this session.");
    expect(summaryEmpty("completed", "")).toBe("No summary recorded.");
    expect(summaryEmpty("active", "my-agent")).toBe("No summary recorded.");
    expect(requirementWords(true)).toBe("covered");
    expect(requirementWords(false)).toBe("no passing check");
    expect(linkedTo(812, "branch")).toBe("PR #812 · by branch");
    expect(linkedTo(812, "")).toBe("PR #812");
  });

  // Fails when a link source a newer server sends prints "undefined".
  it("words a link source this build does not know as none", () => {
    expect(linkSourceWords("trailer")).toBe("by trailer");
    expect(linkSourceWords("carrier_pigeon")).toBe("");
    expect(linkedTo(812, "carrier_pigeon")).toBe("PR #812");
  });
});
