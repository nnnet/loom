import userEvent from "@testing-library/user-event";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import type { MyNamespaceEntry, QuestionSummary, RunGetResponse, RunRow, RunStateView } from "../../api";
import { useStore } from "../../lib/state";
import { axeViolations } from "../../test/axe";
import { cleanup, render, screen, within } from "../../test/rtl";
import { RunDetailHead, RunDetailSections } from "./RunDetail";

// A run's detail draws its head and its sections from run.get, in the order a person reads
// a run, each only when its field is in the answer.

vi.mock("../../api", async (importOriginal) => {
  const actual = await importOriginal<typeof import("../../api")>();
  return { ...actual, listMine: vi.fn(async () => []), isAuthDisabled: () => true };
});

const run = { run_id: "cc-1234", started_at: "2026-09-21T11:00:00Z", status: "active" } as RunRow;

const state = (over: Partial<RunStateView> = {}): RunStateView => ({
  state: "working",
  reason: "",
  state_since: "2026-09-21T11:40:00Z",
  repo: "acme/api",
  repo_id: "0123456789",
  branch: "feat/invoice-rename",
  head_sha: "",
  base_commit: "",
  task_id: "",
  turn_open: true,
  waiting: "",
  waiting_since: "",
  live_signal_at: "2026-09-21T11:00:05Z",
  last_activity_at: "2026-09-21T11:58:00Z",
  doing: "",
  last_action: "",
  presence: "off",
  client: "claude-code",
  actor: "human:maya",
  ...over,
});

const question = (over: Partial<QuestionSummary> = {}): QuestionSummary => ({
  question_id: "q-1",
  title: "Round invoices per line or per total?",
  status: "open",
  inbox: "questions-team",
  inbox_namespace: "team",
  addressed_to: "",
  asked_at: "2026-09-21T11:30:00Z",
  answer: null,
  ...over,
});

const base: RunGetResponse = {
  found: true,
  run,
  recalled: 0,
  recalled_keys: [],
  memories_written: [],
  observations: 0,
  turns: 0,
  cost_usd: 0,
  unpriced_turns: 0,
  elapsed_seconds: 0,
  over_budget: [],
};

const full: RunGetResponse = {
  ...base,
  own: false,
  state: state(),
  summary: { done: "Renamed Invoice.total to amount", dropped: ["Rounding per line"] },
  requirements: [{ id: "R1", text: "Totals round to cents", covered: false }],
  checks: [{ name: "pytest", latest: "fail", streak: 3, failures: 10, last_ran_at: "2026-09-21T11:50:00Z" }],
  check_runs: [
    {
      check_id: "c1",
      name: "pytest",
      command: "pytest tests/billing",
      result: "fail",
      summary: "3 failed, 120 passed",
      requirement: "R1",
      source: "hook",
      subagent: "",
      ran_at: "2026-09-21T11:50:00Z",
      duration_ms: 1200,
      actor: "human:maya",
    },
  ],
  code: {
    prs: [
      {
        repo_id: "0123456789",
        pr_number: 812,
        source: "explicit",
        merged: true,
        merged_at: "2026-09-21T11:55:00Z",
        merge_sha: "f".repeat(40),
      },
    ],
    commits: [
      {
        sha: "a".repeat(40),
        repo_id: "0123456789",
        branch: "feat/invoice-rename",
        subject: "Rename the total",
        committed_at: "2026-09-21T11:20:00Z",
        pr_number: 812,
        state: "linked",
        source: "branch",
        merged: true,
        merged_at: "2026-09-21T11:55:00Z",
      },
      {
        sha: "b".repeat(40),
        repo_id: "0123456789",
        branch: "feat/invoice-rename",
        subject: "Keep the old name readable",
        committed_at: "2026-09-21T11:25:00Z",
        pr_number: 0,
        state: "pending",
        source: "",
        merged: false,
        merged_at: "",
      },
    ],
    pending: [{ sha: "b".repeat(40), repo_id: "0123456789", cause: "pr_history_off" }],
  },
  intents: [
    {
      repo_id: "0123456789",
      path: "billing/models.py",
      symbol: "",
      source: "edited",
      kind: "path",
      first_seen: "2026-09-21T11:10:00Z",
      last_seen: "2026-09-21T11:20:00Z",
    },
    {
      repo_id: "0123456789",
      path: "billing/models.py",
      symbol: "billing.models.Invoice",
      source: "declared",
      kind: "symbol",
      first_seen: "2026-09-21T11:10:00Z",
      last_seen: "2026-09-21T11:20:00Z",
    },
    {
      repo_id: "0123456789",
      path: "billing/report.py",
      symbol: "billing.models.Invoice",
      source: "edited",
      kind: "radius",
      first_seen: "2026-09-21T11:10:00Z",
      last_seen: "2026-09-21T11:20:00Z",
    },
  ],
  intents_expired: false,
  decisions: [
    {
      memory_key: "decision/rounding",
      namespace: "",
      scenario: "Rounding of invoice totals",
      outcome: "Round the total, not each line",
      reasoning: "",
      alternatives: ["Round each line"],
      decision_maker: "human:maya",
      run_id: "cc-1234",
      made_at: "2026-09-21T11:35:00Z",
      answered_via: "mcp",
    },
  ],
  questions: [question()],
};

const ORDER = ["Summary", "Checks", "Commits and PRs", "Intents", "Decisions", "Questions"];

function sections(detail: RunGetResponse, status: "active" | "completed" = "active") {
  return render(<RunDetailSections detail={detail} namespace="team" status={status} />);
}

describe("RunDetailSections", () => {
  beforeEach(() => {
    window.history.replaceState(null, "", "/runs?namespace=team&run=cc-1234");
    useStore.setState({
      identity: { org: "dev", namespace: "team", agent: "loom-ui" },
      whoami: { authenticated: true, subject: "me@example.com", org: "dev", namespaces: ["team"], roles: [] },
      view: "runs",
    });
  });
  afterEach(() => {
    cleanup();
    useStore.setState({ identity: null, whoami: null, myNamespaces: null });
  });

  // Fails when a section moves, or a full answer leaves one out.
  it("draws every section of a full answer, in order", async () => {
    const { container } = sections(full);
    expect(screen.getAllByRole("heading", { level: 3 }).map((h) => h.textContent)).toEqual(ORDER);
    expect(screen.getByText("Renamed Invoice.total to amount")).toBeInTheDocument();
    expect(screen.getByText("Rounding per line")).toBeInTheDocument();
    expect(screen.getByText("3 in a row")).toBeInTheDocument();
    expect(screen.getByText("10 failures")).toBeInTheDocument();
    expect(screen.getByText("no passing check")).toBeInTheDocument();
    expect(screen.getByText("PR #812")).toBeInTheDocument();
    expect(screen.getByText("PR #812 · by branch")).toBeInTheDocument();
    expect(screen.getByText("Waiting for PR history: an operator turns it on")).toBeInTheDocument();
    expect(screen.getByText("answered by an agent (maya, run cc-1234)")).toBeInTheDocument();
    expect(screen.getByText("For anyone")).toBeInTheDocument();
    expect(await axeViolations(container)).toEqual([]);
  });

  // Fails when two runs' sections on one screen share the list id each disclosure controls.
  it("lists every check result behind a disclosure", async () => {
    render(
      <>
        <RunDetailSections detail={full} namespace="team" status="active" />
        <RunDetailSections detail={full} namespace="team" status="active" />
      </>,
    );
    const [all, other] = screen.getAllByRole("button", { name: "All check results (1)" });
    expect(all).toHaveAttribute("aria-expanded", "false");
    expect(screen.queryByText("pytest tests/billing")).toBeNull();
    await userEvent.click(all);
    expect(all).toHaveAttribute("aria-expanded", "true");
    const list = document.getElementById(all.getAttribute("aria-controls") ?? "");
    expect(list).toHaveTextContent("pytest tests/billing");
    expect(list).toHaveTextContent("3 failed, 120 passed");
    expect(other.getAttribute("aria-controls")).not.toBe(all.getAttribute("aria-controls"));
  });

  // Fails when an empty field draws nothing, which reads as a server that did not send it.
  it("says what each empty section holds", () => {
    sections(
      {
        ...base,
        state: state({ state: "completed" }),
        summary: null,
        requirements: [],
        checks: [],
        check_runs: [],
        code: { commits: [], prs: [], pending: [] },
        intents: [],
        intents_expired: false,
        decisions: [],
        questions: [],
      },
      "completed",
    );
    for (const line of [
      "Not recorded: conversation recording is off for this session.",
      "No checks reported",
      "No requirements declared for this run.",
      "No commits linked yet",
      "No edited or declared paths",
      "No decisions recorded under this run",
      "No questions asked",
    ]) {
      expect(screen.getByText(line)).toBeInTheDocument();
    }
  });

  // Fails when a run no plugin fills the summary of, such as a curator pass, is said to
  // have had recording off.
  it("says a closed run with no live state recorded no summary", () => {
    sections(
      {
        ...base,
        run: { ...run, run_id: "cur-1790000000", status: "completed" },
        state: null,
        summary: null,
        requirements: [],
        checks: [],
        check_runs: [],
        code: { commits: [], prs: [], pending: [] },
        intents: [],
        intents_expired: false,
        decisions: [],
        questions: [],
      },
      "completed",
    );
    expect(screen.getByText("No summary recorded.")).toBeInTheDocument();
    expect(screen.queryByText("Not recorded: conversation recording is off for this session.")).toBeNull();
  });

  // Fails when an active plugin run whose live state could not be read is said to have no
  // summary coming: its environment still names its client.
  it("words a missing summary by the run's environment when its live state is unread", () => {
    sections({
      ...base,
      run: { ...run, environment: "claude-code" },
      state: null,
      summary: null,
      degraded: ["run_get: state_failed"],
    });
    expect(screen.getByText("Written when the run ends.")).toBeInTheDocument();
    expect(screen.queryByText("No summary recorded.")).toBeNull();
  });

  // Fails when a part run.get could not read, which it answers empty, is drawn as a run that
  // has none: no checks, uncovered requirements, no code, no paths, no decisions, or a
  // question waiting in an inbox the viewer does not read.
  it("says which parts it could not read, in place of their empty lines", () => {
    const empty: RunGetResponse = {
      ...full,
      state: state({ state: "waiting_on_person", reason: "question" }),
      checks: [],
      check_runs: [],
      code: { commits: [], prs: [], pending: [] },
      intents: [],
      decisions: [],
      questions: [],
    };
    sections({
      ...empty,
      degraded: [
        "run_get: checks_failed (the checks store did not answer)",
        "run_get: code_failed",
        "run_get: intents_failed",
        "run_get: decisions_failed",
        "run_get: questions_failed",
      ],
    });
    expect(screen.getAllByRole("heading", { level: 3 }).map((h) => h.textContent)).toEqual(ORDER);
    for (const line of [
      "Couldn't read this run's checks, or which requirements they cover.",
      "Couldn't read this run's commits and PRs.",
      "Couldn't read this run's edited and declared paths.",
      "Couldn't read this run's decisions.",
      "Couldn't read this run's questions.",
    ]) {
      expect(screen.getByText(line)).toBeInTheDocument();
    }
    for (const line of [
      "No checks reported",
      "no passing check",
      "No commits linked yet",
      "No edited or declared paths",
      "No decisions recorded under this run",
      "No questions asked",
      "It waits on a question in an inbox you do not read.",
    ]) {
      expect(screen.queryByText(line)).toBeNull();
    }
    cleanup();
    // The intents are read with the live state: a state that could not be read leaves them
    // unread, and the other parts as they are. The head says it could not read the state,
    // rather than drawing nothing as for a run that has none.
    const unreadState = { ...empty, state: null, degraded: ["run_get: state_failed"] };
    render(
      <>
        <RunDetailHead detail={unreadState} />
        <RunDetailSections detail={unreadState} namespace="team" status="active" />
      </>,
    );
    expect(screen.getByText("Couldn't read this run's live state.")).toBeInTheDocument();
    expect(screen.getByText("Couldn't read this run's edited and declared paths.")).toBeInTheDocument();
    expect(screen.getByText("No checks reported")).toBeInTheDocument();
    expect(screen.getByText("No questions asked")).toBeInTheDocument();
  });

  // Fails when a server a release behind is drawn as a run with no checks, no code, ...
  it("draws no section a release-behind answer did not send", () => {
    const { container } = sections(base);
    expect(container).toBeEmptyDOMElement();
  });

  it("says when the run's intents have expired, and leaves other files' radius rows out", () => {
    sections({ ...base, intents: [], intents_expired: true });
    expect(screen.getByText("Edited paths are kept for 30 days.")).toBeInTheDocument();
    cleanup();
    sections(full);
    const table = screen.getByRole("table", { name: "Intents" });
    expect(within(table).getByText("billing/models.py")).toBeInTheDocument();
    expect(within(table).getByText("billing.models.Invoice")).toBeInTheDocument();
    expect(within(table).queryByText("billing/report.py")).toBeNull();
  });

  // Fails when a decision opens in the page's namespace rather than the run's.
  it("opens a decision in the run's namespace", async () => {
    useStore.setState({ identity: { org: "dev", namespace: "elsewhere", agent: "loom-ui" } });
    const inspect = vi.spyOn(useStore.getState(), "inspect");
    useStore.setState({ inspect });
    sections(full);
    await userEvent.click(screen.getByRole("button", { name: "Open" }));
    expect(inspect).toHaveBeenCalledWith("decision/rounding", expect.objectContaining({ namespace: "team" }));
    inspect.mockRestore();
  });

  // Fails when the question's inbox is opened in the page's namespace, where it is not.
  it("Answer in Tasks switches to the question's namespace, then opens it there", async () => {
    sections({ ...full, questions: [question({ inbox: "questions-ops", inbox_namespace: "ops" })] });
    await userEvent.click(screen.getByRole("button", { name: "Answer in Tasks" }));
    expect(useStore.getState().identity?.namespace).toBe("ops");
    expect(useStore.getState().view).toBe("tasks");
    expect(window.location.pathname + window.location.search).toBe("/tasks?namespace=ops&inbox=questions-ops&task=q-1");
  });

  it("shows an answered question's answer and a settled one's decision", async () => {
    const answer = {
      choice: "total",
      label: "Round the total",
      text: "",
      note: "",
      answered_by: "human:me@example.com",
      answered_via: "dashboard",
      answered_at: "2026-09-21T11:45:00Z",
      decision_key: "decision/q-2",
      decision_namespace: "team",
      decision_record_id: "r-2",
    };
    sections({
      ...full,
      questions: [
        question({ question_id: "q-2", status: "answered", answer }),
        question({ question_id: "q-3", status: "settled_by_precedent", addressed_to: "human:me@example.com", answer }),
      ],
    });
    expect(screen.getByText("Answered")).toBeInTheDocument();
    expect(screen.getByText(/answered in the dashboard/)).toBeInTheDocument();
    expect(screen.getByText("For you")).toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "Answer in Tasks" })).toBeNull();
    expect(screen.getByRole("button", { name: "Settled by precedent" })).toBeInTheDocument();
  });

  // Fails when an agent's answer prints the answering token's actor label.
  it("names the agent that answered by its actor's name", () => {
    sections({
      ...full,
      questions: [
        question({
          status: "answered",
          answer: {
            choice: "total",
            label: "Round the total",
            text: "",
            note: "",
            answered_by: "process:sa:factory-a1b2c3",
            answered_via: "agent_http",
            answered_at: "2026-09-21T11:45:00Z",
            decision_key: "decision/q-1",
            decision_namespace: "team",
            decision_record_id: "r-1",
          },
        }),
      ],
    });
    expect(screen.getByText(/answered by an agent's shell \(Factory bot\)/)).toBeInTheDocument();
  });

  // Fails when a precedent in a namespace the viewer does not read is linked: the inspector
  // would open on a namespace that refuses them.
  it("links a settled question's precedent only in a namespace the viewer reads", () => {
    const settled = (ns: string) =>
      question({
        question_id: `q-${ns}`,
        status: "settled_by_precedent",
        answer: {
          choice: "total",
          label: `Round the total (${ns})`,
          text: "",
          note: "",
          answered_by: "",
          answered_via: "",
          answered_at: "2026-09-21T11:45:00Z",
          decision_key: "decision/rounding",
          decision_namespace: ns,
          decision_record_id: "r-1",
        },
      });
    useStore.setState({
      myNamespaces: [{ namespace: "shared", role: "viewer", status: "active" } as MyNamespaceEntry],
    });
    sections({ ...full, questions: [settled("private"), settled("shared")] });
    const lines = screen.getAllByRole("listitem").filter((li) => li.textContent?.includes("Round the total ("));
    const [elsewhere, shared] = lines;
    expect(elsewhere).toHaveTextContent("Round the total (private)");
    expect(within(elsewhere).queryByRole("button", { name: "Settled by precedent" })).toBeNull();
    expect(within(shared).getByRole("button", { name: "Settled by precedent" })).toBeInTheDocument();
  });
});

describe("RunDetailHead", () => {
  beforeEach(() => {
    window.history.replaceState(null, "", "/runs?namespace=team&run=cc-1234");
    useStore.setState({ identity: { org: "dev", namespace: "team", agent: "loom-ui" }, view: "runs" });
  });
  afterEach(() => {
    cleanup();
    useStore.setState({ identity: null });
  });

  it("draws nothing for a run with no live state", () => {
    const { container } = render(<RunDetailHead detail={base} />);
    expect(container).toBeEmptyDOMElement();
  });

  // Fails when the head drops the person, the client or the branch, or prints a worktree
  // the server did not send.
  it("names the state, the person, the client and the branch; the worktree only when sent", async () => {
    const { container, rerender } = render(<RunDetailHead detail={full} />);
    expect(screen.getByText("Working")).toBeInTheDocument();
    expect(screen.getByText("maya")).toBeInTheDocument();
    expect(screen.getByText("claude-code")).toBeInTheDocument();
    expect(screen.getByText("feat/invoice-rename")).toBeInTheDocument();
    expect(container).not.toHaveTextContent("~/");
    expect(container).not.toHaveTextContent("Visible to");
    rerender(
      <RunDetailHead
        detail={{ ...full, own: true, cwd: "/home/maya/wt/api", visible_to: [{ kind: "you", name: "" }] }}
      />,
    );
    expect(screen.getByText("~/wt/api")).toBeInTheDocument();
    expect(screen.getByText("Visible to: you")).toBeInTheDocument();
    expect(screen.getByText("you")).toBeInTheDocument();
    expect(await axeViolations(container)).toEqual([]);
  });

  // Fails when a run whose state names no actor, such as one whose state row expired and
  // run.get read from the run row alone, is called a service's run beside a plugin's client.
  it("names nobody for a run whose state names no actor", () => {
    render(<RunDetailHead detail={{ ...full, state: state({ state: "completed", actor: "" }) }} />);
    expect(screen.getByText("Completed")).toBeInTheDocument();
    expect(screen.getByText("claude-code")).toBeInTheDocument();
    expect(screen.queryByText("a service run")).toBeNull();
  });

  it("links the oldest waiting question beside a question chip", () => {
    render(
      <RunDetailHead
        detail={{
          ...full,
          state: state({ state: "waiting_on_person", reason: "question" }),
          questions: [
            question({ question_id: "q-new", asked_at: "2026-09-21T11:40:00Z" }),
            question({ question_id: "q-old", asked_at: "2026-09-21T11:20:00Z", status: "expired" }),
            question({ question_id: "q-done", asked_at: "2026-09-21T11:00:00Z", status: "answered" }),
          ],
        }}
      />,
    );
    expect(screen.getByText("Waiting on maya")).toBeInTheDocument();
    screen.getByRole("button", { name: "Answer in Tasks" }).click();
    expect(new URLSearchParams(window.location.search).get("task")).toBe("q-old");
  });

  // Fails when a run waiting on questions the viewer cannot read offers a link to nothing, or
  // its Questions section claims it asked none.
  it("a question chip with no readable waiting question shows the chip alone, and the section says why", () => {
    const detail = { ...full, state: state({ state: "waiting_on_person", reason: "question" }), questions: [] };
    render(
      <>
        <RunDetailHead detail={detail} />
        <RunDetailSections detail={detail} namespace="team" status="active" />
      </>,
    );
    expect(screen.getByText("Waiting on maya")).toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "Answer in Tasks" })).toBeNull();
    expect(screen.getByText("It waits on a question in an inbox you do not read.")).toBeInTheDocument();
    expect(screen.queryByText("No questions asked")).toBeNull();
  });
});
