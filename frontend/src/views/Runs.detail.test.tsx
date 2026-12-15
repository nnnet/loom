import { act, cleanup, fireEvent, render, screen, waitFor, within } from "../test/rtl";
import userEvent from "@testing-library/user-event";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { ApiError, type RunGetResponse, type RunRelianceResponse, type RunRow } from "../api";
import { useStore } from "../lib/state";
import { must } from "../test/must";
import { EMPTY_WHY, RUNS_FIELDS, Runs, hasNoMemoryActivity } from "./Runs";

// A run with no memory activity is folded whether loom inferred it or a program declared
// it; every empty field on the replay says who fills it; the list filters by agent;
// recalled keys open the memory and the replay links to Recall history for the run.

const listRuns = vi.fn<typeof import("../api").listRuns>();
const getRun = vi.fn();
const getRunReliance = vi.fn<(...args: unknown[]) => Promise<RunRelianceResponse>>();
vi.mock("../api", async (importOriginal) => {
  const actual = await importOriginal<typeof import("../api")>();
  return {
    ...actual,
    // The page reads run.list a page at a time; these tests answer with the rows alone.
    listRunsPage: async (...args: Parameters<typeof actual.listRunsPage>) => {
      const runs = await listRuns(...args);
      return { runs, total: runs.length, paged: true };
    },
    getRun: (...args: unknown[]) => getRun(...args),
    getRunReliance: (...args: unknown[]) => getRunReliance(...args),
    listMine: vi.fn(async () => []),
    isAuthDisabled: () => false,
  };
});

// A replay figure: the value under its label, and what its (i) says.
async function stat(dialog: HTMLElement, label: string): Promise<HTMLElement> {
  const term = await within(dialog).findByText(label, { selector: "dt" });
  return must(term.nextElementSibling as HTMLElement | null, `${label} value`);
}
async function helpOf(dialog: HTMLElement, label: string): Promise<string> {
  const about = within(dialog).getByRole("button", { name: `About ${label}` });
  act(() => about.focus());
  const text = (await screen.findByRole("tooltip")).textContent ?? "";
  act(() => about.blur());
  await waitFor(() => expect(screen.queryByRole("tooltip")).toBeNull());
  return text;
}

const row = (over: Partial<RunRow> = {}): RunRow => ({
  run_id: "r-hollow",
  agent: "reporter",
  user_id: "-",
  session_id: "-",
  goal: "ISSUE_TRIAGE issue_114194",
  user_request: "",
  expected_outcome: "",
  environment: "",
  model: "",
  consumer: "",
  status: "completed",
  started_at: "2026-09-21T17:00:00Z",
  completed_at: "2026-09-21T17:00:00Z",
  duration_ms: 17,
  final_response: "",
  confidence: 0,
  memories_used: [],
  memories_written: [],
  metadata: { work_type: "ISSUE_TRIAGE" },
  budget_usd: 0,
  budget_seconds: 0,
  grade: "",
  grade_source: "",
  grade_reason: "",
  graded_at: "",
  ...over,
});
const full = row({
  run_id: "r-full",
  agent: "claude-code",
  session_id: "s-1",
  memories_used: ["fact_a"],
  memories_written: ["note_b"],
  duration_ms: 90_000,
  goal: "fix the thing",
});

// One memory the run was served and its agent reported, as the run's read answers it.
const served = {
  kind: "memory",
  key: "fact_a",
  state: "reported",
  revisions: [{ versions: ["1796308329123456789"] }],
  last_served_at: "2026-09-21T17:00:01.000Z",
};

const detail = (over: Partial<RunGetResponse> = {}): RunGetResponse => ({
  found: true,
  run: null,
  recalled: 0,
  recalled_keys: [],
  memories_written: [],
  observations: 0,
  turns: 0,
  cost_usd: 0,
  unpriced_turns: 0,
  elapsed_seconds: 0,
  over_budget: [],
  ...over,
});

describe("hasNoMemoryActivity", () => {
  it("folds an explicit hollow run and an implicit one alike; a run with any memory activity is not folded", () => {
    expect(hasNoMemoryActivity(row())).toBe(true);
    expect(hasNoMemoryActivity(row({ metadata: { implicit: true } }))).toBe(true);
    expect(hasNoMemoryActivity(row({ memories_used: ["k"] }))).toBe(false);
    expect(hasNoMemoryActivity(row({ memories_written: ["k"] }))).toBe(false);
  });
});

describe("Runs page", () => {
  beforeEach(() => {
    vi.clearAllMocks();
    getRun.mockResolvedValue(detail());
    getRunReliance.mockResolvedValue({ found: true, items: [], truncated: false });
    // The open run is in the address: a run the test before left open would open here.
    window.history.replaceState(null, "", "/runs");
    useStore.setState({
      authed: true,
      identity: { org: "dev", namespace: "ns", agent: "loom-ui" },
      view: "runs",
      recallRunFilter: null,
    });
  });
  afterEach(() => {
    cleanup();
    useStore.setState({ identity: null, whoami: null, recallRunFilter: null });
  });

  it("asks run.list to fold runs with no memory activity, and refetches everything on the toggle", async () => {
    // The fold is the server's WHERE, so the page never sees the hollow rows until the
    // reader asks — the newest page of a chatty consumer can all be hollow, and slicing
    // after LIMIT would leave the page empty.
    listRuns.mockImplementation(async (_id, opts) => (opts?.memoryActivity === "with" ? [full] : [row(), full]));
    render(<Runs />);
    expect(await screen.findByText("fix the thing")).toBeInTheDocument();
    expect(screen.queryByText("ISSUE_TRIAGE issue_114194")).toBeNull();
    const [, first] = listRuns.mock.calls[0];
    expect(first?.memoryActivity).toBe("with");
    expect(first?.limit).toBe(50);
    fireEvent.click(screen.getByText("Show runs with no memory activity"));
    await waitFor(() => expect(listRuns).toHaveBeenCalledTimes(2));
    const [, second] = listRuns.mock.calls[1];
    expect(second?.memoryActivity).toBe("");
    expect(await screen.findByText("ISSUE_TRIAGE issue_114194")).toBeInTheDocument();
    expect(screen.getByText("no memory activity")).toBeInTheDocument();
    // The label stays put; the checked state says the folded runs are shown.
    const toggle = screen.getByRole("checkbox", { name: "Show runs with no memory activity" });
    expect(toggle).toHaveAttribute("aria-checked", "true");
    expect(screen.queryByText("Hide runs with no memory activity")).toBeNull();
  });

  it("says so when the folded page is empty, without claiming there are no runs", async () => {
    listRuns.mockImplementation(async (_id, opts) => (opts?.memoryActivity === "with" ? [] : [row()]));
    render(<Runs />);
    expect(await screen.findByText("No runs with memory activity")).toBeInTheDocument();
    expect(screen.queryByText("No runs yet")).toBeNull();
    // The empty state's own action unfolds them.
    fireEvent.click(screen.getByRole("button", { name: "Show runs with no memory activity" }));
    expect(await screen.findByText("ISSUE_TRIAGE issue_114194")).toBeInTheDocument();
  });

  it("filters by agent through run.list", async () => {
    listRuns.mockResolvedValue([row(), full]);
    render(<Runs />);
    await screen.findByText("fix the thing");
    await userEvent.click(await screen.findByRole("button", { name: "Agent" }));
    // Click UI's Select items carry no option role; they are addressed by value.
    await userEvent.click(
      must(document.querySelector<HTMLElement>('[cui-select-item][data-value="reporter"]'), "reporter item"),
    );
    await waitFor(() => expect(listRuns).toHaveBeenCalledTimes(2));
    const [, opts] = listRuns.mock.calls[1];
    expect(opts?.agent).toBe("reporter");
  });

  it("another namespace reads its runs for every agent, not the agent picked in the last", async () => {
    listRuns.mockResolvedValue([row(), full]);
    render(<Runs />);
    await screen.findByText("fix the thing");
    await userEvent.click(await screen.findByRole("button", { name: "Agent" }));
    await userEvent.click(
      must(document.querySelector<HTMLElement>('[cui-select-item][data-value="reporter"]'), "reporter item"),
    );
    await waitFor(() => expect(listRuns.mock.calls.at(-1)?.[1]?.agent).toBe("reporter"));
    const before = useStore.getState().identity!;
    act(() => useStore.setState({ identity: { ...before, namespace: `${before.namespace}-2` } }));
    await waitFor(() => expect(listRuns.mock.calls.at(-1)?.[0]).toMatchObject({ namespace: `${before.namespace}-2` }));
    expect(listRuns.mock.calls.at(-1)?.[1]?.agent).toBe("");
  });

  it("the replay of a hollow run says what each empty field would have needed", async () => {
    listRuns.mockResolvedValue([row()]);
    render(<Runs />);
    fireEvent.click(await screen.findByText("Show runs with no memory activity"));
    fireEvent.click(await screen.findByRole("button", { name: "ISSUE_TRIAGE issue_114194" }));
    const dialog = await screen.findByRole("dialog");
    await waitFor(() => expect(getRun).toHaveBeenCalledTimes(1));
    expect(within(dialog).getByText(/reported no memory activity/)).toBeInTheDocument();
    expect(within(dialog).getByText(EMPTY_WHY.used)).toBeInTheDocument();
    expect(within(dialog).getByText(EMPTY_WHY.written)).toBeInTheDocument();
    expect(await stat(dialog, "Recalled")).toHaveTextContent("0");
    expect(await helpOf(dialog, "Recalled")).toContain(EMPTY_WHY.recalledZero);
    // No top-level session: turns and cost cannot be joined, and the page says so.
    expect(within(dialog).getAllByText("no session")).toHaveLength(2);
    expect(await helpOf(dialog, "Turns")).toContain(EMPTY_WHY.noSession);
    expect(await helpOf(dialog, "Cost")).toContain(EMPTY_WHY.noSession);
    expect(within(dialog).queryByText(/inferred from a connection/)).toBeNull();
  });

  it("the replay of a hollow run the sweep closed does not say its agent completed it", async () => {
    listRuns.mockResolvedValue([row({ metadata: { closed_by: "idle" }, duration_ms: 1 })]);
    render(<Runs />);
    fireEvent.click(await screen.findByText("Show runs with no memory activity"));
    fireEvent.click(await screen.findByRole("button", { name: "ISSUE_TRIAGE issue_114194" }));
    const dialog = await screen.findByRole("dialog");
    await waitFor(() => expect(getRun).toHaveBeenCalledTimes(1));
    expect(within(dialog).getByText(/the agent started it and never completed it, naming nothing/)).toBeInTheDocument();
    expect(within(dialog).getByText("Idle-closed")).toBeInTheDocument();
  });

  it("detail title reads Goal withheld", async () => {
    const off = row({
      run_id: "r-off",
      agent: "claude-code",
      session_id: "s-1",
      goal: "(off the record)",
      metadata: { off_record: true, off_record_spans: 1 },
    });
    listRuns.mockResolvedValue([off]);
    getRun.mockResolvedValue(detail({ run: off }));
    render(<Runs />);
    fireEvent.click(await screen.findByRole("button", { name: "Goal withheld: off the record" }));
    const dialog = await screen.findByRole("dialog", { name: "Goal withheld: off the record" });
    await waitFor(() => expect(getRun).toHaveBeenCalledTimes(1));
    expect(within(dialog).getByText("Off the record")).toBeInTheDocument();
    // An off-the-record run relied on and wrote nothing by design: it is not said to be hollow.
    expect(within(dialog).queryByText(/reported no memory activity/)).toBeNull();
  });

  it("breakdown shows no data for null", async () => {
    // A Codex session whose hooks saw no Loom tool and whose memories folder the scan
    // could not read whole: those counts are not known.
    const codex = row({
      ...full,
      agent: "codex",
      metadata: { store_writes: { client: "codex", loom: null, native: 2, harness: null, owner: "person:0" } },
    });
    listRuns.mockResolvedValue([codex]);
    // run.get reads the run's memories live: one written after the close counts too.
    getRun.mockResolvedValue(detail({ run: codex, memories_written: ["note_b", "note_late"] }));
    render(<Runs />);
    fireEvent.click(await screen.findByRole("button", { name: "fix the thing" }));
    const dialog = await screen.findByRole("dialog");
    await waitFor(() => expect(getRun).toHaveBeenCalledTimes(1));
    expect(within(dialog).getByRole("heading", { name: "Where this run saved" })).toBeInTheDocument();
    expect(await stat(dialog, "Agent saves to Loom")).toHaveTextContent("no data");
    expect(await stat(dialog, "Agent saves to Codex memories")).toHaveTextContent("2");
    expect(await stat(dialog, "Written by the harness to Codex memories")).toHaveTextContent("no data");
    expect(await stat(dialog, "Hook captures")).toHaveTextContent("2");
  });

  it("a run with no store-write counts draws no breakdown", async () => {
    listRuns.mockResolvedValue([full]);
    getRun.mockResolvedValue(detail({ run: full }));
    render(<Runs />);
    fireEvent.click(await screen.findByRole("button", { name: "fix the thing" }));
    const dialog = await screen.findByRole("dialog");
    await waitFor(() => expect(getRun).toHaveBeenCalledTimes(1));
    expect(within(dialog).queryByText("Where this run saved")).toBeNull();
  });

  it("a replay that could not load says why", async () => {
    listRuns.mockResolvedValue([row()]);
    getRun.mockRejectedValue(new Error("the run store did not answer"));
    render(<Runs />);
    fireEvent.click(await screen.findByText("Show runs with no memory activity"));
    fireEvent.click(await screen.findByRole("button", { name: "ISSUE_TRIAGE issue_114194" }));
    const dialog = await screen.findByRole("dialog");
    expect(
      await within(dialog).findByText("Couldn't load the replay: the run store did not answer"),
    ).toBeInTheDocument();
  });

  // Fails when a failed read leaves the replay with no way to ask again, or the focus on
  // nothing once Retry leaves.
  it("a replay that could not load reads the run again on Retry", async () => {
    listRuns.mockResolvedValue([full]);
    getRun
      .mockRejectedValueOnce(new Error("the run store did not answer"))
      .mockResolvedValue(detail({ run: full, checks: [], summary: { done: "fixed the thing", dropped: [] } }));
    render(<Runs />);
    fireEvent.click(await screen.findByRole("button", { name: "fix the thing" }));
    const dialog = await screen.findByRole("dialog");
    await within(dialog).findByText("Couldn't load the replay: the run store did not answer");
    fireEvent.click(within(dialog).getByRole("button", { name: "Retry" }));
    // The button leaves with the error: the focus goes to the section's heading.
    expect(within(dialog).getByRole("heading", { name: "Recalled, observed, cost" })).toHaveFocus();
    expect(await within(dialog).findByText("fixed the thing")).toBeInTheDocument();
    expect(getRun).toHaveBeenCalledTimes(2);
    expect(within(dialog).queryByText(/Couldn't load the replay/)).toBeNull();
  });

  // Fails when the replay drops the run's live state or its sections, or draws a section a
  // server a release behind did not send.
  it("the replay shows the run's state and sections when run.get carries them, and none when it does not", async () => {
    listRuns.mockResolvedValue([full]);
    getRun.mockResolvedValue(
      detail({
        run: full,
        own: true,
        state: {
          state: "working",
          reason: "",
          state_since: "",
          repo: "acme/api",
          repo_id: "0123456789",
          branch: "feat/invoice",
          head_sha: "",
          base_commit: "",
          task_id: "",
          turn_open: true,
          waiting: "",
          waiting_since: "",
          live_signal_at: "2026-09-21T17:00:05Z",
          last_activity_at: "2026-09-21T17:01:00Z",
          doing: "",
          last_action: "",
          presence: "off",
          client: "claude-code",
          actor: "human:dev@example.com",
        },
        checks: [],
        decisions: [],
      }),
    );
    render(<Runs />);
    fireEvent.click(await screen.findByRole("button", { name: "fix the thing" }));
    const dialog = await screen.findByRole("dialog");
    expect(await within(dialog).findByText("Working")).toBeInTheDocument();
    expect(within(dialog).getByText("feat/invoice")).toBeInTheDocument();
    expect(within(dialog).getByRole("heading", { name: "Checks" })).toBeInTheDocument();
    expect(within(dialog).getByText("No checks reported")).toBeInTheDocument();
    expect(within(dialog).getByText("No decisions recorded under this run")).toBeInTheDocument();
    // Not sent, not drawn.
    expect(within(dialog).queryByRole("heading", { name: "Summary" })).toBeNull();
    expect(within(dialog).queryByRole("heading", { name: "Questions" })).toBeNull();
    cleanup();
    window.history.replaceState(null, "", "/runs");

    getRun.mockResolvedValue(detail({ run: full }));
    render(<Runs />);
    fireEvent.click(await screen.findByRole("button", { name: "fix the thing" }));
    const behind = await screen.findByRole("dialog");
    await within(behind).findByText("Observations");
    for (const name of ["Summary", "Checks", "Commits and PRs", "Intents", "Decisions", "Questions"]) {
      expect(within(behind).queryByRole("heading", { name })).toBeNull();
    }
  });

  it("a recalled key opens the memory and the replay links to Recall history for the run", async () => {
    listRuns.mockResolvedValue([full]);
    getRun.mockResolvedValue(detail({ recalled: 2, recalled_keys: ["fact_a", "fact_c"], turns: 3, cost_usd: 0.0123 }));
    render(<Runs />);
    fireEvent.click(await screen.findByRole("button", { name: "fix the thing" }));
    const dialog = await screen.findByRole("dialog");
    expect(await within(dialog).findByText("fact_c")).toBeInTheDocument();
    fireEvent.click(within(dialog).getByRole("button", { name: "fact_c" }));
    expect(useStore.getState().inspectedMemoryKey).toBe("fact_c");
    expect(within(dialog).getByText("$0.0123")).toBeInTheDocument();
    fireEvent.click(within(dialog).getByRole("button", { name: /Recall history for this run/ }));
    expect(useStore.getState().view).toBe("recall");
    expect(useStore.getState().recallRunFilter).toBe("r-full");
  });

  it("copies the whole run id and session id, though the dialog shows them cut", async () => {
    const writeText = vi.fn().mockResolvedValue(undefined);
    Object.assign(navigator, { clipboard: { writeText } });
    const runId = "run-0b7e4c2a-9f1d-4d8e-a3c5-6e2f1b9d7a40-claude-code";
    const sessionId = "session-5d1c9e7b-2a4f-4b6e-8c3d-9f0a1e2b3c4d";
    const long = { ...full, run_id: runId, session_id: sessionId };
    listRuns.mockResolvedValue([long]);
    getRun.mockResolvedValue(detail({ run: long }));
    render(<Runs />);
    fireEvent.click(await screen.findByRole("button", { name: "fix the thing" }));
    const dialog = await screen.findByRole("dialog");
    // The session id is shown cut to fit the header.
    expect(within(dialog).queryByText(`session ${sessionId}`)).toBeNull();
    await act(async () => {
      fireEvent.click(within(dialog).getByRole("button", { name: "Copy run id" }));
    });
    expect(writeText).toHaveBeenLastCalledWith(runId);
    await act(async () => {
      fireEvent.click(within(dialog).getByRole("button", { name: "Copy session id" }));
    });
    expect(writeText).toHaveBeenLastCalledWith(sessionId);
    expect(writeText).toHaveBeenCalledTimes(2);
  });

  it("offers no session id to copy on a run without a session", async () => {
    listRuns.mockResolvedValue([{ ...full, session_id: "-" }]);
    render(<Runs />);
    fireEvent.click(await screen.findByRole("button", { name: "fix the thing" }));
    const dialog = await screen.findByRole("dialog");
    expect(within(dialog).getByRole("button", { name: "Copy run id" })).toBeInTheDocument();
    expect(within(dialog).queryByRole("button", { name: "Copy session id" })).toBeNull();
  });

  it("shows the verdict run.get carries, which the list row does not", async () => {
    useStore.setState({ whoami: { authenticated: true, subject: "alice", org: "dev", roles: ["admin"] } });
    // run.list answers with RUNS_FIELDS alone, so the row has no grade fields.
    const listed = Object.fromEntries(RUNS_FIELDS.map((f) => [f, full[f as keyof RunRow]])) as unknown as RunRow;
    listRuns.mockResolvedValue([listed]);
    getRun.mockResolvedValue(detail({ run: { ...full, grade: "fail", grade_source: "ci", grade_reason: "red" } }));
    render(<Runs />);
    fireEvent.click(await screen.findByRole("button", { name: "fix the thing" }));
    const dialog = await screen.findByRole("dialog");
    expect(await within(dialog).findByText("Graded as did not hold by ci: red")).toBeInTheDocument();
    expect(within(dialog).getByRole("button", { name: "Regrade: held up" })).toBeInTheDocument();
  });

  it("shows the run's budget and which part of it the run went past", async () => {
    const budgeted = { ...full, budget_usd: 1, budget_seconds: 1800 };
    listRuns.mockResolvedValue([budgeted]);
    getRun.mockResolvedValue(detail({ run: budgeted, cost_usd: 1.25, elapsed_seconds: 42, over_budget: ["cost"] }));
    render(<Runs />);
    fireEvent.click(await screen.findByRole("button", { name: "fix the thing" }));
    const dialog = await screen.findByRole("dialog");
    const budget = await stat(dialog, "Budget");
    expect(budget).toHaveTextContent("$1.00 · 30m 0s · 42s elapsed · over cost");
  });

  it("shows a spend just past its budget to the place it went over", async () => {
    const budgeted = { ...full, budget_usd: 1 };
    listRuns.mockResolvedValue([budgeted]);
    getRun.mockResolvedValue(detail({ run: budgeted, cost_usd: 1.000004, over_budget: ["cost"] }));
    render(<Runs />);
    fireEvent.click(await screen.findByRole("button", { name: "fix the thing" }));
    const dialog = await screen.findByRole("dialog");
    expect(await within(dialog).findByText("$1.000004")).toBeInTheDocument();
    expect(await stat(dialog, "Budget")).toHaveTextContent("$1.00 · over cost");
  });

  it("spells a large spend with thousands separators, as the hint does", async () => {
    listRuns.mockResolvedValue([full]);
    getRun.mockResolvedValue(detail({ cost_usd: 12345 }));
    render(<Runs />);
    fireEvent.click(await screen.findByRole("button", { name: "fix the thing" }));
    const dialog = await screen.findByRole("dialog");
    expect(await within(dialog).findByText("$12,345.00")).toBeInTheDocument();
  });

  it("a run with a time budget that has just begun shows 0s elapsed", async () => {
    const budgeted = { ...full, budget_seconds: 60 };
    listRuns.mockResolvedValue([budgeted]);
    getRun.mockResolvedValue(detail({ run: budgeted, elapsed_seconds: 0 }));
    render(<Runs />);
    fireEvent.click(await screen.findByRole("button", { name: "fix the thing" }));
    const dialog = await screen.findByRole("dialog");
    expect(await stat(dialog, "Budget")).toHaveTextContent("60s · 0s elapsed");
  });

  it("names the turns it could not price", async () => {
    listRuns.mockResolvedValue([full]);
    getRun.mockResolvedValue(detail({ turns: 3, unpriced_turns: 2 }));
    render(<Runs />);
    fireEvent.click(await screen.findByRole("button", { name: "fix the thing" }));
    const dialog = await screen.findByRole("dialog");
    expect(await stat(dialog, "Turns")).toHaveTextContent("(2 unpriced)");
    expect(await helpOf(dialog, "Turns")).toContain(EMPTY_WHY.unpriced);
  });

  it("a run without a budget shows a dash", async () => {
    listRuns.mockResolvedValue([full]);
    render(<Runs />);
    fireEvent.click(await screen.findByRole("button", { name: "fix the thing" }));
    const dialog = await screen.findByRole("dialog");
    expect(await stat(dialog, "Budget")).toHaveTextContent("—");
  });

  it("drops a run.list answer that lands after the status filter changed", async () => {
    let answerAll: (v: RunRow[]) => void = () => {};
    listRuns
      .mockImplementationOnce(() => new Promise((r) => (answerAll = r)))
      .mockResolvedValueOnce([
        row({ run_id: "r-failed", status: "failed", goal: "the failed one", memories_used: ["k"] }),
      ]);
    render(<Runs />);
    await waitFor(() => expect(listRuns).toHaveBeenCalledTimes(1));
    const statuses = screen.getByRole("group", { name: "Filter runs by status" });
    expect(within(statuses).getByRole("button", { name: "All" })).toHaveAttribute("aria-pressed", "true");
    fireEvent.click(within(statuses).getByRole("button", { name: "Failed" }));
    expect(within(statuses).getByRole("button", { name: "Failed" })).toHaveAttribute("aria-pressed", "true");
    await waitFor(() => expect(listRuns).toHaveBeenCalledTimes(2));
    expect(listRuns.mock.calls[1][1]?.status).toBe("failed");
    expect(await screen.findByText("the failed one")).toBeInTheDocument();
    answerAll([full]);
    await new Promise((r) => setTimeout(r, 0));
    expect(screen.queryByText("fix the thing")).toBeNull();
    expect(screen.getByText("the failed one")).toBeInTheDocument();
  });

  it("the drawer for run Y never shows run X's replay when X's run.get lands last", async () => {
    const other = row({ run_id: "r-other", goal: "the other run", memories_used: ["k"] });
    listRuns.mockResolvedValue([full, other]);
    let answerX: (v: RunGetResponse) => void = () => {};
    getRun
      .mockImplementationOnce(() => new Promise((r) => (answerX = r)))
      .mockResolvedValueOnce(detail({ recalled: 1, recalled_keys: ["key_from_y"] }));
    render(<Runs />);
    fireEvent.click(await screen.findByRole("button", { name: "fix the thing" }));
    let dialog = await screen.findByRole("dialog");
    fireEvent.click(within(dialog).getByRole("button", { name: "Close" }));
    await waitFor(() => expect(screen.queryByRole("dialog")).toBeNull());
    fireEvent.click(screen.getByRole("button", { name: "the other run" }));
    dialog = await screen.findByRole("dialog");
    expect(await within(dialog).findByText("key_from_y")).toBeInTheDocument();
    answerX(detail({ recalled: 1, recalled_keys: ["key_from_x"] }));
    await new Promise((r) => setTimeout(r, 0));
    expect(within(dialog).queryByText("key_from_x")).toBeNull();
    expect(within(dialog).getByText("key_from_y")).toBeInTheDocument();
  });

  it("opens with what the run read, and keeps the memories the agent relied on", async () => {
    listRuns.mockResolvedValue([full]);
    getRunReliance.mockResolvedValue({ found: true, items: [served], truncated: false });
    render(<Runs />);
    fireEvent.click(await screen.findByRole("button", { name: "fix the thing" }));
    const dialog = await screen.findByRole("dialog");
    expect(await within(dialog).findByRole("table", { name: "What this run read" })).toBeInTheDocument();
    expect(getRunReliance).toHaveBeenCalledWith({ org: "dev", namespace: "ns" }, "r-full", []);
    const headings = within(dialog)
      .getAllByRole("heading", { level: 3 })
      .map((h) => h.textContent);
    expect(headings[0]).toBe("What this run read");
    expect(headings).toContain("Memories the agent relied on");
    // The reported key is still a chip of its own section, beside the item's row above.
    expect(within(dialog).getAllByRole("button", { name: "fact_a" })).toHaveLength(2);
  });

  it("a run opened in an MCP session says its list holds that session's reads", async () => {
    listRuns.mockResolvedValue([row({ ...full, metadata: { session_run: `mcp-${"5e".repeat(20)}` } })]);
    getRunReliance.mockResolvedValue({ found: true, items: [served], truncated: false });
    render(<Runs />);
    fireEvent.click(await screen.findByRole("button", { name: "fix the thing" }));
    const dialog = await screen.findByRole("dialog");
    await within(dialog).findByRole("table", { name: "What this run read" });
    expect(dialog).toHaveTextContent("The list also holds the reads that session made while the run was open");
  });

  it("a run that names no session's run is not said to list a session's reads", async () => {
    listRuns.mockResolvedValue([full]);
    getRunReliance.mockResolvedValue({ found: true, items: [served], truncated: false });
    render(<Runs />);
    fireEvent.click(await screen.findByRole("button", { name: "fix the thing" }));
    const dialog = await screen.findByRole("dialog");
    await within(dialog).findByRole("table", { name: "What this run read" });
    expect(dialog).not.toHaveTextContent("reads that session made");
  });

  it("an inferred run with reads on record is not said to have recalled nothing", async () => {
    listRuns.mockResolvedValue([row({ metadata: { implicit: true } })]);
    getRunReliance.mockResolvedValue({ found: true, items: [served], truncated: false });
    render(<Runs />);
    fireEvent.click(await screen.findByText("Show runs with no memory activity"));
    fireEvent.click(await screen.findByRole("button", { name: "ISSUE_TRIAGE issue_114194" }));
    const dialog = await screen.findByRole("dialog");
    expect(await within(dialog).findByRole("table", { name: "What this run read" })).toBeInTheDocument();
    const alert = within(dialog).getByText(/inferred from a connection/);
    expect(alert).toHaveTextContent("the agent named nothing it relied on and wrote nothing under it");
    expect(dialog).not.toHaveTextContent(/recalled and wrote nothing|did no memory work/);
  });

  it("the Recalled help says what the figure counts, and that what the run read can differ", async () => {
    for (const text of [EMPTY_WHY.recalledOff, EMPTY_WHY.recalledZero]) {
      expect(text).toContain("What this run read is recorded separately and can differ.");
      expect(text).not.toMatch(/does not record searches|no search was recorded/);
    }
    expect(EMPTY_WHY.recalledOff).toContain("recall history, which this deployment does not keep");
  });

  it("a server that does not serve the read draws no section and keeps the reported chips", async () => {
    listRuns.mockResolvedValue([full]);
    getRunReliance.mockRejectedValue(new ApiError({ status: 404 }));
    render(<Runs />);
    fireEvent.click(await screen.findByRole("button", { name: "fix the thing" }));
    const dialog = await screen.findByRole("dialog");
    await waitFor(() => expect(getRunReliance).toHaveBeenCalledTimes(1));
    expect(await stat(dialog, "Recalled")).toHaveTextContent("0");
    expect(within(dialog).queryByRole("heading", { name: "What this run read" })).toBeNull();
    expect(within(dialog).queryByRole("alert")).toBeNull();
    expect(within(dialog).getByRole("button", { name: "fact_a" })).toBeInTheDocument();
  });

  it("recalled n/a when the trace log is off, with no link to a history that cannot exist", async () => {
    listRuns.mockResolvedValue([full]);
    getRun.mockResolvedValue(detail({ recalled: -1 }));
    render(<Runs />);
    fireEvent.click(await screen.findByRole("button", { name: "fix the thing" }));
    const dialog = await screen.findByRole("dialog");
    expect(await stat(dialog, "Recalled")).toHaveTextContent("n/a");
    expect(await helpOf(dialog, "Recalled")).toContain(EMPTY_WHY.recalledOff);
    expect(within(dialog).queryByRole("button", { name: /Recall history for this run/ })).toBeNull();
  });
});
