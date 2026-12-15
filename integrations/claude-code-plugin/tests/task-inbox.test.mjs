// The session-start task inbox line — one line when work waits, silence otherwise.
import "./temp-home.mjs";
import fs from "node:fs";
import { test } from "node:test";
import assert from "node:assert/strict";
import {
  CACHE_TTL_MS,
  cacheIsFresh,
  countsBody,
  formatAge,
  questionsNotice,
  questionsWaiting,
  renderTaskLine,
  summarizeCounts,
} from "../lib/task-inbox.mjs";

const NOW = Date.parse("2026-09-20T12:00:00Z");
const row = (inbox, status, n, oldest) => ({ inbox, status, n, oldest });
const asked = (inbox, n, forMe) => ({ inbox, status: "blocked", blocked_on: "human", for_me: forMe, n });
const WIRE = JSON.parse(fs.readFileSync(new URL("./fixtures/run-ledger-wire.json", import.meta.url), "utf8"));

test("countsBody: the caller's own scope, nothing else", () => {
  assert.deepEqual(countsBody({ org: "acme", namespace: "private", agent: "claude-code" }), {
    org: "acme",
    namespace: "private",
    agent: "claude-code",
  });
  assert.equal(countsBody({ org: "acme", namespace: "private" }).agent, "-");
});

test("summarizeCounts: triage + todo across inboxes, the busiest inbox, the oldest waiting item", () => {
  const s = summarizeCounts(
    {
      counts: [
        row("private-bot", "triage", 2, "2026-09-20 11:20:00"),
        row("private-bot", "todo", 3, "2026-09-20 11:50:00"),
        row("private-bot", "done", 40, "2026-09-01 00:00:00"), // finished work never counts
        row("review", "todo", 1, "2026-09-20T11:58:00Z"),
        row("review", "in_progress", 1, "2026-09-20 11:00:00"),
      ],
    },
    NOW,
  );
  assert.equal(s.triage, 2);
  assert.equal(s.todo, 4);
  assert.equal(s.inbox, "private-bot");
  assert.equal(s.inboxes, 2);
  assert.equal(s.oldestMs, 40 * 60 * 1000);
});

test("renderTaskLine: the one line, in the documented shape", () => {
  const s = summarizeCounts(
    {
      counts: [
        row("private-bot", "triage", 2, "2026-09-20 11:20:00"),
        row("private-bot", "todo", 3, "2026-09-20 11:50:00"),
      ],
    },
    NOW,
  );
  assert.equal(
    renderTaskLine(s),
    "Loom task inbox: 2 in triage, 3 to do in private-bot (oldest 40 min) — pull with the loom `tasks` toolset (task.pull)",
  );
  // one part when the other is zero; several inboxes named by the busiest
  assert.equal(
    renderTaskLine(summarizeCounts({ counts: [row("bot", "todo", 1, null), row("other", "todo", 1, null)] }, NOW)),
    "Loom task inbox: 2 to do in bot +1 more — pull with the loom `tasks` toolset (task.pull)",
  );
  assert.equal(renderTaskLine(summarizeCounts({ counts: [row("bot", "triage", 5, null)] }, NOW)).split("\n").length, 1);
});

test("renderTaskLine: silence on an empty board, an error, a 404, junk", () => {
  assert.equal(renderTaskLine(summarizeCounts({ counts: [] }, NOW)), "");
  assert.equal(renderTaskLine(summarizeCounts({ counts: [row("bot", "done", 9, null)] }, NOW)), "");
  assert.equal(renderTaskLine(summarizeCounts(null, NOW)), ""); // postBounded → null on 404 / 403 / timeout
  assert.equal(renderTaskLine(summarizeCounts({ detail: "nope" }, NOW)), "");
  assert.equal(renderTaskLine(summarizeCounts({ counts: [null, { status: "todo", n: "x" }] }, NOW)), "");
});

test("formatAge: minutes, hours, days; unknown is empty", () => {
  assert.equal(formatAge(40 * 60 * 1000), "40 min");
  assert.equal(formatAge(20 * 1000), "1 min");
  assert.equal(formatAge(3 * 3600 * 1000), "3 h");
  assert.equal(formatAge(3 * 86400 * 1000), "3 d");
  assert.equal(formatAge(null), "");
  assert.equal(formatAge(undefined), "");
});

test("cacheIsFresh: a minute per scope, and only a real entry", () => {
  assert.equal(CACHE_TTL_MS, 60_000);
  const questions = { n: 0, inbox: "", inboxes: 0 };
  assert.equal(cacheIsFresh({ ts: NOW - 30_000, line: "", questions }, NOW), true); // an empty board is cached too
  assert.equal(cacheIsFresh({ ts: NOW - 61_000, line: "x", questions }, NOW), false);
  assert.equal(cacheIsFresh({ ts: NOW, questions }, NOW), false);
  // An entry written before the question count is read again.
  assert.equal(cacheIsFresh({ ts: NOW - 30_000, line: "" }, NOW), false);
  assert.equal(cacheIsFresh(null, NOW), false);
});

test("the agent's line leaves out the question inboxes, whatever their rows", () => {
  const counts = [
    row("bot", "todo", 1, null),
    row("questions-dev", "todo", 4, null),
    row("questions-dev", "triage", 2, null),
    asked("questions-dev", 3, true),
  ];
  assert.equal(
    renderTaskLine(summarizeCounts({ counts }, NOW)),
    "Loom task inbox: 1 to do in bot — pull with the loom `tasks` toolset (task.pull)",
  );
  assert.equal(renderTaskLine(summarizeCounts({ counts: [asked("questions-dev", 3, true)] }, NOW)), "");
});

test("questionsWaiting counts the blocked questions marked for the caller, in question inboxes only", () => {
  assert.deepEqual(questionsWaiting(WIRE.responses["task.counts"]), { n: 2, inbox: "questions-dev", inboxes: 1 });
  const counts = [
    asked("questions-dev", 2, true),
    asked("questions-dev", 3, false), // a teammate's
    asked("questions-ops", 1, true),
    { ...asked("questions-dev", 5, true), status: "done" },
    asked("bot", 4, true), // a blocked task outside a question inbox
    asked("questions-dev", 0, true),
  ];
  assert.deepEqual(questionsWaiting({ counts }), { n: 3, inbox: "questions-dev", inboxes: 2 });
  // A server that marks no row (one older than the question counts) answers none.
  const unmarked = { counts: [{ inbox: "questions-dev", status: "blocked", n: 2 }] };
  assert.deepEqual(questionsWaiting(unmarked), { n: 0, inbox: "", inboxes: 0 });
  assert.deepEqual(questionsWaiting(null), { n: 0, inbox: "", inboxes: 0 });
  assert.deepEqual(questionsWaiting({ counts: [null, { inbox: 7 }] }), { n: 0, inbox: "", inboxes: 0 });
});

test("questionsNotice: the use-case page quotes the session-start notice as the plugin words it", () => {
  // A Windows clone can hold the page with CRLF line ends.
  const page = fs
    .readFileSync(new URL("../../../docs/use-cases/parallel-coding-agents.md", import.meta.url), "utf8")
    .replaceAll("\r\n", "\n");
  const { text } = questionsNotice({ n: 1, inbox: "questions-my-team", inboxes: 1 }, { systemMessage: true });
  assert.ok(page.includes(`\n${text}\n`), text);
});

test("questionsNotice: the person's text, singular and plural, over one, two and three inboxes", () => {
  assert.equal(questionsNotice({ n: 0, inbox: "", inboxes: 0 }), null);
  assert.equal(questionsNotice(undefined), null);
  const one = questionsNotice({ n: 1, inbox: "questions-dev", inboxes: 1 }, { systemMessage: true });
  assert.deepEqual(one, {
    priority: 4,
    key: "agent-questions",
    text: "1 agent question for you in questions-dev: answer it in the Loom dashboard or with `loom questions`.",
  });
  // No marker: the day's throttle alone, so a count that waits is told again.
  assert.equal(one.once, undefined);
  assert.equal(
    questionsNotice({ n: 2, inbox: "questions-dev", inboxes: 2 }).text,
    "2 agent questions for you in questions-dev and 1 other inbox: answer them in the Loom dashboard.",
  );
  assert.equal(
    questionsNotice({ n: 5, inbox: "questions-dev", inboxes: 3 }, { systemMessage: true }).text,
    "5 agent questions for you in questions-dev and 2 other inboxes: answer them in the Loom dashboard" +
      " or with `loom questions`.",
  );
});
