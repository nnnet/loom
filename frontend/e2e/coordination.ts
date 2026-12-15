import type { Page } from "@playwright/test";
import { isRecord, NAMESPACE } from "./fixtures";

// The run-coordination answers the dashboard reads, played over `installApi`: call
// `installCoordination` after it. Playwright runs the most recently registered matching
// route first, so these answer before the generic switch without editing it.

export interface CoordinationScenario {
  /** `run.get` by run id: what each answer carries over a found run (a `run` row of its
   *  own included). An id not named answers `found: false`, as for a run that is not there. */
  runDetails?: Record<string, Record<string, unknown>>;
}

/** The request bodies each op was sent, by op name, for assertions. */
export type CoordinationCalls = Record<string, Record<string, unknown>[]>;

/** The run.get answer that holds no run (RunGetOutput in server/tasks/api/models_run.py). */
const NO_RUN = {
  found: false,
  run: null,
  recalled: -1,
  recalled_keys: [],
  memories_written: [],
  observations: 0,
  turns: 0,
  unpriced_turns: 0,
  cost_usd: 0,
  elapsed_seconds: 0,
  over_budget: [],
};

export async function installCoordination(page: Page, scenario: CoordinationScenario): Promise<CoordinationCalls> {
  const calls: CoordinationCalls = {};
  const record = (op: string, body: Record<string, unknown>) => {
    (calls[op] ??= []).push(body);
  };
  const bodyOf = (raw: unknown): Record<string, unknown> => (isRecord(raw) ? raw : {});
  const { runDetails } = scenario;
  if (runDetails) {
    await page.route("**/v1/run.get", async (route) => {
      const body = bodyOf(route.request().postDataJSON());
      record("run.get", body);
      const extras = runDetails[String(body.run_id ?? "")];
      await route.fulfill({ json: extras ? { ...NO_RUN, found: true, recalled: 0, ...extras } : NO_RUN });
    });
  }
  return calls;
}

/** A closed run (RunRow) with every field the replay reads. */
function runRow(runId: string, now: number): Record<string, unknown> {
  const at = (minutesAgo: number) => new Date(now - minutesAgo * 60_000).toISOString();
  return {
    run_id: runId,
    agent: "claude-code",
    user_id: "-",
    session_id: "s-detail",
    goal: "Rename Invoice.total to amount",
    user_request: "",
    expected_outcome: "",
    environment: "claude-code",
    model: "claude-sonnet-5",
    consumer: "",
    status: "completed",
    started_at: at(90),
    completed_at: at(5),
    duration_ms: 85 * 60_000,
    final_response: "",
    confidence: 0,
    memories_used: [],
    memories_written: [],
    metadata: {},
    budget_usd: 0,
    budget_seconds: 0,
    grade: "",
    grade_source: "",
    grade_reason: "",
    graded_at: "",
    namespace: NAMESPACE,
  };
}

/** The run detail of one closed coding run: a summary, two checks, a requirement no passing
 *  check covers, one commit linked to a merged PR and one pending while PR history is off,
 *  intents that have expired, a decision asked in the session and a question an earlier
 *  decision settled. */
export function runDetailSeed(now: number, runId = "cc-detail"): Record<string, unknown> {
  const at = (minutesAgo: number) => new Date(now - minutesAgo * 60_000).toISOString();
  const repo = "0123456789";
  return {
    run: runRow(runId, now),
    own: true,
    state: {
      state: "completed",
      reason: "completed",
      state_since: at(5),
      repo: "acme/api",
      repo_id: repo,
      branch: "feat/invoice-rename",
      head_sha: "",
      base_commit: "",
      task_id: "",
      turn_open: false,
      waiting: "",
      waiting_since: "",
      live_signal_at: at(89),
      last_activity_at: at(5),
      doing: "",
      last_action: "",
      presence: "off",
      client: "claude-code",
      actor: "human:e2e@example.com",
    },
    summary: { done: "Renamed Invoice.total to amount across billing.", dropped: ["Rounding each line"] },
    requirements: [
      { id: "R1", text: "Totals keep two decimals", covered: true },
      { id: "R2", text: "Refunds keep the tax line", covered: false },
    ],
    checks: [
      { name: "pytest", latest: "pass", streak: 2, failures: 1, last_ran_at: at(10), requirements: ["R1"] },
      { name: "ruff", latest: "fail", streak: 1, failures: 1, last_ran_at: at(12) },
    ],
    check_runs: [
      {
        check_id: "c-2",
        name: "pytest",
        command: "pytest tests/billing",
        result: "pass",
        summary: "124 passed",
        requirement: "R1",
        source: "hook",
        subagent: "",
        ran_at: at(10),
        duration_ms: 4200,
        actor: "human:e2e@example.com",
      },
      {
        check_id: "c-1",
        name: "ruff",
        command: "ruff check billing",
        result: "fail",
        summary: "2 errors",
        requirement: "",
        source: "hook",
        subagent: "",
        ran_at: at(12),
        duration_ms: 300,
        actor: "human:e2e@example.com",
      },
    ],
    code: {
      prs: [
        {
          repo_id: repo,
          pr_number: 812,
          source: "explicit",
          merged: true,
          merged_at: at(30),
          merge_sha: "f".repeat(40),
        },
      ],
      commits: [
        {
          sha: "a".repeat(40),
          repo_id: repo,
          branch: "feat/invoice-rename",
          subject: "Rename the total",
          committed_at: at(60),
          pr_number: 812,
          state: "linked",
          source: "branch",
          merged: true,
          merged_at: at(30),
        },
        {
          sha: "b".repeat(40),
          repo_id: repo,
          branch: "feat/invoice-rename",
          subject: "Keep the old name readable",
          committed_at: at(20),
          pr_number: 0,
          state: "pending",
          source: "",
          merged: false,
          merged_at: "",
        },
      ],
      pending: [{ sha: "b".repeat(40), repo_id: repo, cause: "pr_history_off" }],
    },
    intents: [],
    intents_expired: true,
    decisions: [
      {
        memory_key: "decision/invoice-name",
        namespace: NAMESPACE,
        category: "",
        scenario: "What to call the invoice total",
        reasoning: "",
        outcome: "Call it amount",
        alternatives: ["Keep total"],
        decision_maker: "human:e2e@example.com",
        run_id: runId,
        made_at: at(70),
        answered_via: "in_session",
        addressed_to: "human:e2e@example.com",
      },
    ],
    questions: [
      {
        question_id: "q-settled",
        title: "Round per line or per total?",
        status: "settled_by_precedent",
        inbox: `questions-${NAMESPACE}`,
        inbox_namespace: NAMESPACE,
        addressed_to: "",
        asked_at: at(40),
        deadline: "",
        answer: {
          choice: "total",
          label: "Round the total",
          text: "",
          note: "",
          answered_by: "human:e2e@example.com",
          answered_via: "dashboard",
          answered_at: at(400),
          decision_key: "decision/rounding",
          decision_namespace: NAMESPACE,
          decision_record_id: "r-1",
        },
      },
    ],
  };
}
