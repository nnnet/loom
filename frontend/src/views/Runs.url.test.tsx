import { act, cleanup, render, screen, waitFor, within } from "../test/rtl";
import userEvent from "@testing-library/user-event";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import {
  ApiError,
  type Coverage,
  getRunReliance,
  listRunsPage,
  type MyNamespaceEntry,
  PASS_AGENT,
  type QuestionSummary,
  type RunGetResponse,
  type RunRow,
} from "../api";
import { toastError } from "../components/Toast";
import { readPlace } from "../lib/place";
import { NO_RUN_HERE } from "../lib/runWords";
import { useStore } from "../lib/state";
import { Runs } from "./Runs";

// The open run is the page's address: `?run=<id>` opens that run, opening and closing one
// writes and drops the key in the entry (no new entry), and a namespace switch drops it.

const getRun = vi.fn<(id: { org: string; namespace: string }, runId: string) => Promise<RunGetResponse>>();
vi.mock("../api", async (importOriginal) => {
  const actual = await importOriginal<typeof import("../api")>();
  return {
    ...actual,
    listRunsPage: vi.fn(async () => ({ runs: [listed], total: 1, paged: true })),
    getRun: (id: { org: string; namespace: string }, runId: string) => getRun(id, runId),
    getRunReliance: vi.fn(async () => ({ found: true, items: [], truncated: false })),
    listMine: vi.fn(async () => []),
    isAuthDisabled: () => false,
  };
});
vi.mock("../components/Toast", () => ({ toast: vi.fn(), toastError: vi.fn(), ToastViewport: () => null }));

const row = (over: Partial<RunRow>): RunRow => ({
  run_id: "r-listed",
  agent: "claude-code",
  user_id: "-",
  session_id: "s-1",
  goal: "fix the thing",
  user_request: "",
  expected_outcome: "",
  environment: "",
  model: "",
  consumer: "",
  status: "completed",
  started_at: "2026-09-21T17:00:00Z",
  completed_at: "2026-09-21T17:01:30Z",
  duration_ms: 90_000,
  final_response: "",
  confidence: 0,
  memories_used: ["fact_a"],
  memories_written: [],
  metadata: {},
  budget_usd: 0,
  budget_seconds: 0,
  grade: "",
  grade_source: "",
  grade_reason: "",
  graded_at: "",
  ...over,
});
// The one run on the list's page, and a run the page does not list.
const listed = row({});
const elsewhere = row({ run_id: "r-linked", goal: "restore the backup" });

const answer = (run: RunRow | null): RunGetResponse => ({
  found: run !== null,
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
});

const SCOPE = { org: "dev", namespace: "ns" };
const HOME = "/runs?namespace=ns";
const address = () => window.location.pathname + window.location.search;
const MISSING = NO_RUN_HERE;

function show(at: string) {
  window.history.replaceState(null, "", at);
  return render(<Runs />);
}

/** The list's own container, which takes the focus when no row opened what closed. */
const list = () => document.getElementById("runs-list");

describe("Runs keeps the open run in its address", () => {
  beforeEach(() => {
    vi.clearAllMocks();
    getRun.mockImplementation(async (_id, runId) =>
      answer([listed, elsewhere].find((r) => r.run_id === runId) ?? null),
    );
    useStore.setState({
      authed: true,
      whoami: null,
      identity: { ...SCOPE, agent: "loom-ui" },
      deniedNamespace: null,
      view: "runs",
    });
  });
  afterEach(() => {
    cleanup();
    useStore.setState({ identity: null });
  });

  // Fails when a link opens only a run on the list's page, or reads the run twice.
  it("opens the run the address names", async () => {
    show(`${HOME}&run=r-linked`);
    const dialog = await screen.findByRole("dialog", { name: "restore the backup" });
    expect(within(dialog).getByText("r-linked")).toBeInTheDocument();
    expect(getRun).toHaveBeenCalledTimes(1);
    expect(getRun).toHaveBeenCalledWith(SCOPE, "r-linked");
    expect(address()).toBe(`${HOME}&run=r-linked`);
    // No row opened it: closing hands the focus to the list.
    await userEvent.click(within(dialog).getByRole("button", { name: "Close" }));
    await waitFor(() => expect(screen.queryByRole("dialog")).toBeNull());
    await waitFor(() => expect(list()).toHaveFocus());
    expect(address()).toBe(HOME);
  });

  // Fails when a refused read draws anything a missing run does not: a notice of its own,
  // an error, the id the link carried.
  it("an unknown or unreadable run shows one not-found state", async () => {
    const refused = new ApiError({ status: 403, code: "AUTH_INSUFFICIENT", message: "not this token's to read" });
    const drawn: string[] = [];
    for (const read of [async () => answer(null), () => Promise.reject(refused)]) {
      getRun.mockImplementation(read);
      const page = show(`${HOME}&run=r-gone`);
      const notice = (await screen.findByText(MISSING)).closest("[role='status']");
      expect(notice).not.toBeNull();
      // The list under the notice has answered, so each page is compared whole.
      await screen.findByRole("button", { name: "fix the thing" });
      expect(screen.queryByRole("dialog")).toBeNull();
      expect(page.container.textContent).not.toContain("r-gone");
      drawn.push(page.container.textContent ?? "");
      page.unmount();
    }
    expect(new Set(drawn).size).toBe(1);
    expect(toastError).not.toHaveBeenCalled();
  });

  // Fails when a dismissed notice comes back on a reload, or leaves the focus on nothing.
  it("dismissing the not-found notice clears the parameter", async () => {
    show(`${HOME}&run=r-gone`);
    const notice = (await screen.findByText(MISSING)).closest<HTMLElement>("[role='status']");
    await userEvent.click(within(notice as HTMLElement).getByRole("button", { name: "close" }));
    expect(screen.queryByText(MISSING)).toBeNull();
    expect(address()).toBe(HOME);
    // The button pressed leaves with the notice.
    expect(list()).toHaveFocus();
  });

  // Fails when a read that did not answer is shown as a run that does not exist.
  it("a read that fails for another reason says so and keeps the address", async () => {
    const down = new ApiError({ status: 503, message: "the run store did not answer" });
    getRun.mockRejectedValue(down);
    show(`${HOME}&run=r-linked`);
    await waitFor(() => expect(toastError).toHaveBeenCalledWith("Couldn't open the run", down, { read: true }));
    expect(screen.queryByText(MISSING)).toBeNull();
    expect(screen.queryByRole("dialog")).toBeNull();
    expect(address()).toBe(`${HOME}&run=r-linked`);
  });

  // Fails when the search as of a finished run opened from the list reads the instant the
  // run started: a list row carries no completion time, so the link waits for run.get.
  it("Search as of this run waits for the run's own read and takes its completion time", async () => {
    vi.mocked(listRunsPage).mockResolvedValueOnce({ runs: [row({ completed_at: "" })], total: 1, paged: true });
    let settle!: (r: RunGetResponse) => void;
    getRun.mockImplementation(
      () =>
        new Promise<RunGetResponse>((resolve) => {
          settle = resolve;
        }),
    );
    show(HOME);
    await userEvent.click(await screen.findByRole("button", { name: "fix the thing" }));
    const dialog = await screen.findByRole("dialog", { name: "fix the thing" });
    await waitFor(() => expect(vi.mocked(getRunReliance)).toHaveBeenCalled());
    await act(async () => {});
    expect(within(dialog).queryByRole("button", { name: "Search as of this run" })).toBeNull();
    await act(async () => settle(answer(listed)));
    await userEvent.click(await screen.findByRole("button", { name: "Search as of this run" }));
    expect(new URLSearchParams(window.location.search).get("known_as_of")).toBe("2026-09-21T17:01:30.000Z");
  });

  // Fails when a closed run reopens on a reload, or when opening one adds a history entry.
  it("closing the run clears the parameter", async () => {
    show(HOME);
    const before = window.history.length;
    const goal = await screen.findByRole("button", { name: "fix the thing" });
    await userEvent.click(goal);
    const dialog = await screen.findByRole("dialog", { name: "fix the thing" });
    expect(address()).toBe(`${HOME}&run=r-listed`);
    await userEvent.click(within(dialog).getByRole("button", { name: "Close" }));
    await waitFor(() => expect(screen.queryByRole("dialog")).toBeNull());
    expect(address()).toBe(HOME);
    // Opening and closing a run is not a navigation, and the row that opened it has the focus.
    expect(window.history.length).toBe(before);
    expect(goal).toHaveFocus();
  });

  // Fails when the run of the namespace left stays open, stays in the address, or is asked
  // of the namespace switched to.
  it("a namespace switch clears the run", async () => {
    show(`${HOME}&run=r-linked`);
    await screen.findByRole("dialog", { name: "restore the backup" });
    act(() => useStore.getState().setIdentity({ org: "dev", namespace: "other", agent: "loom-ui" }));
    await waitFor(() => expect(screen.queryByRole("dialog")).toBeNull());
    expect(address()).toBe("/runs?namespace=other");
    await screen.findByRole("button", { name: "fix the thing" });
    expect(getRun.mock.calls.map(([id]) => id.namespace)).toEqual(["ns"]);
    expect(screen.queryByText(MISSING)).toBeNull();
  });

  // Fails when a run of another namespace is read in the page's, goes unnamed under the
  // page's header, or keeps its namespace in the address after it closes.
  it("opens a run of the namespace the address names, and closing drops both keys", async () => {
    show(`${HOME}&run=r-linked&run_namespace=other`);
    const dialog = await screen.findByRole("dialog", { name: "restore the backup" });
    expect(getRun).toHaveBeenCalledTimes(1);
    expect(getRun).toHaveBeenCalledWith({ org: "dev", namespace: "other" }, "r-linked");
    expect(within(dialog).getByText("other")).toBeInTheDocument();
    // What it was served is read in the run's namespace too.
    await waitFor(() => expect(vi.mocked(getRunReliance)).toHaveBeenCalled());
    expect(vi.mocked(getRunReliance).mock.calls[0][0]).toEqual({ org: "dev", namespace: "other" });
    await userEvent.click(within(dialog).getByRole("button", { name: "Close" }));
    await waitFor(() => expect(screen.queryByRole("dialog")).toBeNull());
    expect(address()).toBe(HOME);
  });

  // Fails when a run in a namespace the viewer cannot read says more than a missing one.
  it("a run in a namespace that refuses the read shows the one not-found state", async () => {
    getRun.mockRejectedValue(new ApiError({ status: 403, code: "AUTH_INSUFFICIENT", message: "not this token's" }));
    const page = show(`${HOME}&run=r-linked&run_namespace=private`);
    await screen.findByText(MISSING);
    expect(getRun).toHaveBeenCalledWith({ org: "dev", namespace: "private" }, "r-linked");
    expect(page.container.textContent).not.toContain("private");
    expect(toastError).not.toHaveBeenCalled();
  });

  // Fails when a switch leaves the run's namespace in the address, so the namespace switched
  // to reopens another namespace's run.
  it("a namespace switch drops the run and its namespace", async () => {
    show(`${HOME}&run=r-linked&run_namespace=other`);
    await screen.findByRole("dialog", { name: "restore the backup" });
    act(() => useStore.getState().setIdentity({ org: "dev", namespace: "third", agent: "loom-ui" }));
    await waitFor(() => expect(screen.queryByRole("dialog")).toBeNull());
    expect(address()).toBe("/runs?namespace=third");
    expect(getRun).toHaveBeenCalledTimes(1);
  });

  // Fails when opening a listed run keeps another namespace's run key in the address.
  it("a run opened from the list names no other namespace", async () => {
    show(`${HOME}&run_namespace=other`);
    await userEvent.click(await screen.findByRole("button", { name: "fix the thing" }));
    const dialog = await screen.findByRole("dialog", { name: "fix the thing" });
    expect(address()).toBe(`${HOME}&run=r-listed`);
    expect(getRun).toHaveBeenCalledWith(SCOPE, "r-listed");
    expect(within(dialog).queryByText("other")).toBeNull();
  });

  // Fails when the entry a navigation leaves does not name the open run, or when arriving
  // on it opens nothing.
  it("Back from a document opened from the run restores the run", async () => {
    const Page = () => (useStore((s) => s.view) === "runs" ? <Runs /> : <h1>Library</h1>);
    window.history.replaceState(null, "", HOME);
    render(<Page />);
    await userEvent.click(await screen.findByRole("button", { name: "fix the thing" }));
    await screen.findByRole("dialog", { name: "fix the thing" });
    // What the run's read list does for a document: a navigation, so a new entry.
    act(() => useStore.getState().openDocument("docs/a.md"));
    expect(address()).toBe("/library?namespace=ns&doc=docs%2Fa.md");
    await waitFor(() => expect(screen.queryByRole("dialog")).toBeNull());
    const landed = new Promise((resolve) => window.addEventListener("popstate", resolve, { once: true }));
    window.history.back();
    await landed;
    expect(address()).toBe(`${HOME}&run=r-listed`);
    // App's part of Back: the view the entry names, and the place it remembers.
    act(() => useStore.getState().arriveFromHistory("runs", readPlace(window.history.state)));
    await screen.findByRole("dialog", { name: "fix the thing" });
    expect(address()).toBe(`${HOME}&run=r-listed`);
  });

  // Fails when the page keeps the run it had open over what the entry reached names.
  it("Back and Forward open the run their entry names, or none", async () => {
    show(HOME);
    await screen.findByRole("button", { name: "fix the thing" });
    window.history.replaceState(null, "", `${HOME}&run=r-linked`);
    act(() => void window.dispatchEvent(new PopStateEvent("popstate")));
    await screen.findByRole("dialog", { name: "restore the backup" });
    window.history.replaceState(null, "", HOME);
    act(() => void window.dispatchEvent(new PopStateEvent("popstate")));
    await waitFor(() => expect(screen.queryByRole("dialog")).toBeNull());
  });
});

// A run of another namespace (`?run_namespace=`) is read there, and everything the replay
// opens or does for it goes there too: its memories, its grade, its precedent's decision.
describe("Runs replays a run of another namespace in that namespace", () => {
  const RUN_THERE = `${HOME}&run=r-linked&run_namespace=other`;
  const inspected = () => {
    const { inspectedMemoryKey, inspectedScope } = useStore.getState();
    return [inspectedMemoryKey, inspectedScope?.namespace];
  };
  const mine = (namespace: string, role: MyNamespaceEntry["role"]): MyNamespaceEntry => ({
    namespace,
    role,
    visibility: "private",
    description: "",
    joined_at: null,
    is_new: false,
  });
  // A question the run asked that a decision of the namespace `decisions` settled.
  const settled: QuestionSummary = {
    question_id: "q-1",
    title: "Restore from the nightly or the hourly backup?",
    status: "settled_by_precedent",
    inbox: "questions-other",
    inbox_namespace: "other",
    addressed_to: "",
    asked_at: "2026-09-21T17:00:30Z",
    answer: {
      choice: "nightly",
      label: "The nightly backup",
      text: "",
      note: "",
      answered_by: "human:ada",
      answered_via: "dashboard",
      answered_at: "2026-09-20T09:00:00Z",
      decision_key: "decision/backups",
      decision_namespace: "decisions",
      decision_record_id: "d-1",
    },
  };

  beforeEach(() => {
    vi.clearAllMocks();
    getRun.mockImplementation(async (_id, runId) =>
      runId === elsewhere.run_id ? { ...answer(elsewhere), questions: [settled] } : answer(listed),
    );
    // The run read one memory of its own namespace, which the answer leaves unnamed.
    vi.mocked(getRunReliance).mockResolvedValue({
      found: true,
      items: [
        {
          kind: "memory",
          key: "deploy_window",
          state: "returned",
          revisions: [],
          last_served_at: "2026-09-21T17:00:10Z",
        },
      ],
      truncated: false,
    });
    useStore.setState({
      authed: true,
      whoami: { authenticated: true, subject: "ada", org: "dev", roles: [] },
      // The viewer reads the namespace the precedent was decided in: its link opens there.
      myNamespaces: [mine("ns", "writer"), mine("other", "viewer"), mine("decisions", "viewer")],
      identity: { ...SCOPE, agent: "loom-ui" },
      deniedNamespace: null,
      view: "runs",
    });
  });
  afterEach(() => {
    cleanup();
    useStore.setState({
      identity: null,
      whoami: null,
      myNamespaces: null,
      inspectedMemoryKey: null,
      inspectedScope: null,
    });
    vi.mocked(getRunReliance).mockImplementation(async () => ({ found: true, items: [], truncated: false }));
  });

  // Fails when a memory of the run is opened in the page's namespace, where the same key is
  // another memory or none, or a precedent's decision anywhere but where it was recorded.
  it("opens the run's memories in its namespace, and a precedent's decision in that decision's", async () => {
    show(RUN_THERE);
    const dialog = await screen.findByRole("dialog", { name: "restore the backup" });
    const read = await within(dialog).findByRole("table", { name: "What this run read" });
    await userEvent.click(within(read).getByRole("button", { name: "deploy_window" }));
    expect(inspected()).toEqual(["deploy_window", "other"]);
    await userEvent.click(within(dialog).getByRole("button", { name: "fact_a" }));
    expect(inspected()).toEqual(["fact_a", "other"]);
    await userEvent.click(within(dialog).getByRole("button", { name: "Settled by precedent" }));
    expect(inspected()).toEqual(["decision/backups", "decisions"]);
  });

  // Fails when a run of another namespace links to the recall history or a search of the
  // page's namespace, which hold nothing of it.
  it("offers neither the recall history nor a search as of the run", async () => {
    show(`${HOME}&run=r-linked`);
    const here = await screen.findByRole("dialog", { name: "restore the backup" });
    expect(await within(here).findByRole("button", { name: "Recall history for this run" })).toBeInTheDocument();
    expect(await within(here).findByRole("button", { name: "Search as of this run" })).toBeInTheDocument();
    cleanup();
    show(RUN_THERE);
    const there = await screen.findByRole("dialog", { name: "restore the backup" });
    await within(there).findByRole("table", { name: "What this run read" });
    expect(within(there).queryByRole("button", { name: "Recall history for this run" })).toBeNull();
    expect(within(there).queryByRole("button", { name: "Search as of this run" })).toBeNull();
  });

  // Fails when the grade of another namespace's run is offered by the role on the page's.
  it("offers the grade by the role on the run's namespace", async () => {
    show(RUN_THERE);
    const dialog = await screen.findByRole("dialog", { name: "restore the backup" });
    const held = await within(dialog).findByRole("button", { name: "Held up" });
    expect(held).toHaveAccessibleDescription("Needs writer on other. An admin of it can grant that.");
  });
});

// The agent filter starts from the page's address: `?agent=<name>` opens the page on that
// agent's runs, and the Curator tab's "Pass history" link names the curator's.
describe("Runs starts from the agent its address names", () => {
  // A curator pass's row, a run a caller filed under the curator's name, and what the page
  // asked run.list for.
  const pass = row({
    run_id: "cur-1800000000",
    agent: PASS_AGENT,
    session_id: "-",
    goal: "Curator pass (scheduled)",
    environment: "worker",
    memories_used: [],
    memories_written: [],
    metadata: { mode: "findings", outcome: "ok", counts: { flagged: 2 }, unavailable: {}, duration_ms: 12 },
  });
  const named = row({ run_id: "r-named", agent: PASS_AGENT, goal: "named like the curator", memories_used: [] });
  const asked = () => vi.mocked(listRunsPage).mock.calls.map(([, opts]) => [opts?.agent, opts?.memoryActivity]);

  beforeEach(() => {
    vi.clearAllMocks();
    // The namespace's runs: the curator's are the two above and report no memory, so the
    // fold hides them; every other agent's is the listed one.
    vi.mocked(listRunsPage).mockImplementation(async (_id, opts) => {
      const all = [pass, named, listed];
      const runs = all.filter(
        (r) =>
          (!opts?.agent || r.agent === opts.agent) && (opts?.memoryActivity !== "with" || r.memories_used.length > 0),
      );
      return { runs, total: runs.length, paged: true };
    });
    getRun.mockImplementation(async (_id, runId) => answer([pass, named].find((r) => r.run_id === runId) ?? null));
    useStore.setState({
      authed: true,
      whoami: null,
      identity: { ...SCOPE, agent: "loom-ui" },
      deniedNamespace: null,
      view: "runs",
    });
  });
  afterEach(() => {
    cleanup();
    useStore.setState({ identity: null });
    vi.mocked(listRunsPage).mockImplementation(async () => ({ runs: [listed], total: 1, paged: true }));
  });

  // Fails when `?agent=loom-curator` opens an unfiltered list, or the folded list, which
  // holds no pass and says "No runs with memory activity".
  it("starts from the agent in the address with the fold off", async () => {
    show(`${HOME}&agent=loom-curator`);
    await screen.findByRole("button", { name: "Curator pass (scheduled)" });
    // One read, of the curator's runs, with nothing folded away.
    expect(asked()).toEqual([[PASS_AGENT, ""]]);
    expect(screen.queryByRole("button", { name: "fix the thing" })).toBeNull();
    expect(screen.queryByText("No runs with memory activity")).toBeNull();
    // The controls say what the list holds.
    expect(screen.getByRole("button", { name: "Agent" })).toHaveTextContent(PASS_AGENT);
    expect(screen.getByRole("checkbox", { name: "Show runs with no memory activity" })).toBeChecked();
    expect(address()).toBe(`${HOME}&agent=loom-curator`);
  });

  // Fails when the address keeps naming an agent the list no longer filters by, so a reload
  // shows another list than the one on screen.
  it("clearing the filters drops the agent from the address", async () => {
    vi.mocked(listRunsPage).mockImplementation(async (_id, opts) => ({
      runs: opts?.agent ? [] : [listed],
      total: opts?.agent ? 0 : 1,
      paged: true,
    }));
    show(`${HOME}&agent=nobody`);
    await userEvent.click(await screen.findByRole("button", { name: "Clear filters" }));
    await screen.findByRole("button", { name: "fix the thing" });
    expect(address()).toBe(HOME);
    expect(asked().at(-1)).toEqual(["", ""]);
  });

  // Fails when a pick on the page is written to the address: the address opens an agent's
  // runs with nothing folded away, another list than the pick shows while the fold is on.
  it("a pick on the page leaves the address naming no agent", async () => {
    const other = row({ run_id: "r-other", agent: "reporter", goal: "file the report" });
    vi.mocked(listRunsPage).mockImplementation(async (_id, opts) => {
      const runs = [listed, other].filter((r) => !opts?.agent || r.agent === opts.agent);
      return { runs, total: runs.length, paged: true };
    });
    show(HOME);
    await screen.findByRole("button", { name: "file the report" });
    await userEvent.click(screen.getByRole("button", { name: "Agent" }));
    // Click UI's Select items carry no option role; they are addressed by value.
    await userEvent.click(document.querySelector<HTMLElement>('[cui-select-item][data-value="reporter"]')!);
    await waitFor(() => expect(asked().at(-1)).toEqual(["reporter", "with"]));
    expect(screen.queryByRole("button", { name: "fix the thing" })).toBeNull();
    expect(address()).toBe(HOME);
  });

  // Fails when the address of the namespace switched to keeps the agent of the one left,
  // while its list shows every agent.
  it("a namespace switch drops the agent", async () => {
    show(`${HOME}&agent=loom-curator`);
    await screen.findByRole("button", { name: "Curator pass (scheduled)" });
    act(() => useStore.getState().setIdentity({ org: "dev", namespace: "other", agent: "loom-ui" }));
    await screen.findByRole("button", { name: "fix the thing" });
    expect(address()).toBe("/runs?namespace=other");
    expect(asked().at(-1)?.[0]).toBe("");
  });

  // Fails when the namespace boot settles on, which is no switch and leaves the address as
  // it is, lists every agent while the address names one.
  it("a namespace settled at boot keeps the agent the address names", async () => {
    const linked = "/runs?agent=loom-curator";
    show(linked);
    await screen.findByRole("button", { name: "Curator pass (scheduled)" });
    act(() => useStore.getState().bootIdentity({ org: "dev", namespace: "joined", agent: "loom-ui" }));
    await waitFor(() => expect(vi.mocked(listRunsPage).mock.calls.at(-1)?.[0].namespace).toBe("joined"));
    expect(asked().at(-1)).toEqual([PASS_AGENT, ""]);
    await screen.findByRole("button", { name: "Curator pass (scheduled)" });
    expect(screen.getByRole("button", { name: "Agent" })).toHaveTextContent(PASS_AGENT);
    expect(address()).toBe(linked);
  });

  // Fails when the page without the key starts filtered or unfolded.
  it("starts on every agent with the fold on when the address names none", async () => {
    show(HOME);
    await screen.findByRole("button", { name: "fix the thing" });
    expect(asked()).toEqual([["", "with"]]);
  });

  // Fails when a pass row is drawn as a run with no memory activity, or its replay says the
  // agent reported none or offers a grade: a pass is the server's record and is owed neither.
  it("draws a curator pass with its run id, and its replay without the memory note or a grade", async () => {
    show(`${HOME}&agent=loom-curator`);
    const goal = await screen.findByRole("button", { name: "Curator pass (scheduled)" });
    expect(screen.getByText("cur-1800000000")).toBeInTheDocument();
    // The run a caller filed under the curator's name is a run that reported nothing.
    expect(screen.queryByText("r-named")).toBeNull();
    expect(screen.getAllByText("no memory activity")).toHaveLength(1);

    await userEvent.click(goal);
    const replay = await screen.findByRole("dialog", { name: "Curator pass (scheduled)" });
    // run.get has answered: the figures are drawn, and the grade would be.
    await within(replay).findByText("Observations");
    expect(within(replay).queryByText(/reported no memory activity/)).toBeNull();
    expect(within(replay).queryByText("Did it hold up?")).toBeNull();
    await userEvent.click(within(replay).getByRole("button", { name: "Close" }));
    await waitFor(() => expect(screen.queryByRole("dialog")).toBeNull());

    // The caller's run keeps both.
    await userEvent.click(screen.getByRole("button", { name: "named like the curator" }));
    const other = await screen.findByRole("dialog", { name: "named like the curator" });
    expect(await within(other).findByText("Did it hold up?")).toBeInTheDocument();
    expect(within(other).getByText(/reported no memory activity/)).toBeInTheDocument();
  });
});

// A memory's "Runs that read this" opens the page on `?served_key=<key>`: the list keeps the
// runs that were served the memory, and a chip says so and removes the filter.
describe("Runs starts from the memory its address names", () => {
  const asked = () => vi.mocked(listRunsPage).mock.calls.map(([, opts]) => [opts?.servedKey, opts?.memoryActivity]);
  /** The one chip that names the key the list is filtered to; null when no key is. */
  const chip = () => screen.queryByText("Served: deploy/window");
  // What run.list answers beside the runs that were served a key.
  const COVERAGE: Coverage = {
    clock: "record",
    known_as_of: "2026-09-21T17:00:00Z",
    namespace: "ns",
    complete: true,
    gaps: [],
    summary: "Receipts as recorded now in namespace ns: complete.",
  };

  beforeEach(() => {
    vi.clearAllMocks();
    vi.mocked(listRunsPage).mockImplementation(async (_id, opts) => ({
      runs: [listed],
      total: 1,
      paged: true,
      coverage: opts?.servedKey ? COVERAGE : null,
    }));
    useStore.setState({
      authed: true,
      whoami: null,
      identity: { ...SCOPE, agent: "loom-ui" },
      deniedNamespace: null,
      view: "runs",
    });
  });
  afterEach(() => {
    cleanup();
    useStore.setState({ identity: null });
  });

  // Fails when the key in the address is not sent, or the fold hides a run that was served
  // the memory and reported none.
  it("asks for the runs that were served the key, with the fold off, and says so in a chip", async () => {
    show(`${HOME}&served_key=deploy%2Fwindow`);
    await screen.findByRole("button", { name: "fix the thing" });
    expect(asked()).toEqual([["deploy/window", ""]]);
    expect(chip()).toBeInTheDocument();
    expect(address()).toBe(`${HOME}&served_key=deploy%2Fwindow`);
  });

  // Fails when the chip leaves the key in the address or in the read.
  it("removing the chip lists every run and drops the key from the address", async () => {
    show(`${HOME}&served_key=deploy%2Fwindow`);
    await userEvent.click(await screen.findByRole("button", { name: "Stop filtering by deploy/window" }));
    await waitFor(() => expect(asked().at(-1)?.[0]).toBe(""));
    expect(chip()).toBeNull();
    expect(address()).toBe(HOME);
  });

  // Fails when the address of the namespace switched to keeps the key of the one left.
  it("a namespace switch drops the key", async () => {
    show(`${HOME}&served_key=deploy%2Fwindow`);
    await screen.findByRole("button", { name: "fix the thing" });
    act(() => useStore.getState().setIdentity({ org: "dev", namespace: "other", agent: "loom-ui" }));
    await waitFor(() => expect(asked().at(-1)?.[0]).toBe(""));
    expect(address()).toBe("/runs?namespace=other");
  });

  // Fails when the page without the key sends one.
  it("sends no key when the address names none", async () => {
    show(HOME);
    await screen.findByRole("button", { name: "fix the thing" });
    expect(asked()).toEqual([["", "with"]]);
    expect(chip()).toBeNull();
  });

  // Fails when "Runs that read this", chosen while the page is open (a memory opened from a
  // run's read list), changes the address alone: the list stays every run, with no chip,
  // folded, and the run stays open though the address no longer names it.
  it("a navigation to the key while the page is open filters the list and closes the run", async () => {
    getRun.mockImplementation(async (_id, runId) => answer(runId === listed.run_id ? listed : null));
    show(HOME);
    await userEvent.click(await screen.findByRole("button", { name: "fix the thing" }));
    await screen.findByRole("dialog", { name: "fix the thing" });
    act(() => useStore.getState().navigate("runs", { query: { served_key: "deploy/window" } }));
    await waitFor(() => expect(asked().at(-1)).toEqual(["deploy/window", ""]));
    expect(chip()).toBeInTheDocument();
    await waitFor(() => expect(screen.queryByRole("dialog")).toBeNull());
    expect(address()).toBe(`${HOME}&served_key=deploy%2Fwindow`);
    // Back to the entry without the key lists every run again.
    window.history.replaceState(null, "", HOME);
    act(() => void window.dispatchEvent(new PopStateEvent("popstate")));
    await waitFor(() => expect(asked().at(-1)?.[0]).toBe(""));
    expect(chip()).toBeNull();
  });

  // Fails when a move of the address while the page is open takes the key alone: the list
  // keeps the agent of the address left, or stays unfolded on an address that names no key
  // and no agent, and a reload of the same address shows other runs.
  it("a navigation to the key takes the agent and the fold from the address too", async () => {
    const last = () => {
      const opts = vi.mocked(listRunsPage).mock.calls.at(-1)?.[1];
      return [opts?.agent ?? "", opts?.servedKey ?? "", opts?.memoryActivity ?? ""];
    };
    show(`${HOME}&agent=reporter`);
    await waitFor(() => expect(last()).toEqual(["reporter", "", ""]));
    act(() => useStore.getState().navigate("runs", { query: { served_key: "deploy/window" } }));
    await waitFor(() => expect(last()).toEqual(["", "deploy/window", ""]));
    // Back to an entry that names neither lists every agent's runs with the fold on.
    window.history.replaceState(null, "", HOME);
    act(() => void window.dispatchEvent(new PopStateEvent("popstate")));
    await waitFor(() => expect(last()).toEqual(["", "", "with"]));
    // Forward to the key, then Back to the entry that names the agent: its runs, unfolded.
    window.history.replaceState(null, "", `${HOME}&served_key=deploy%2Fwindow`);
    act(() => void window.dispatchEvent(new PopStateEvent("popstate")));
    await waitFor(() => expect(last()).toEqual(["", "deploy/window", ""]));
    window.history.replaceState(null, "", `${HOME}&agent=reporter`);
    act(() => void window.dispatchEvent(new PopStateEvent("popstate")));
    await waitFor(() => expect(last()).toEqual(["reporter", "", ""]));
  });

  // Fails when the page of a server that did not read the key, which is every run, is drawn
  // under the chip as the runs that read the memory.
  it("an answer with no coverage is not drawn as the runs that read the key", async () => {
    vi.mocked(listRunsPage).mockImplementation(async () => ({ runs: [listed], total: 1, paged: true }));
    show(`${HOME}&served_key=deploy%2Fwindow`);
    const alert = await screen.findByRole("alert");
    expect(alert).toHaveTextContent("its answer carries no coverage");
    expect(screen.queryByRole("button", { name: "fix the thing" })).toBeNull();
    expect(chip()).toBeInTheDocument();
    // Without the key the same page is the list.
    await userEvent.click(screen.getByRole("button", { name: "Stop filtering by deploy/window" }));
    await screen.findByRole("button", { name: "fix the thing" });
    expect(screen.queryByRole("alert")).toBeNull();
  });

  // Fails when a search, a sort or an agent chosen after such an answer draws its rows,
  // which are every run, under the chip while the next read is out, or for good against a
  // server whose list the page searches itself.
  it("an answer with no coverage stays undrawn while another filter is read", async () => {
    vi.mocked(listRunsPage).mockImplementation(async () => ({ runs: [listed], total: 1, paged: true }));
    show(`${HOME}&served_key=deploy%2Fwindow`);
    await screen.findByRole("alert");
    vi.mocked(listRunsPage).mockImplementationOnce(() => new Promise(() => {}));
    await userEvent.type(screen.getByRole("textbox", { name: "Search runs" }), "fix");
    await waitFor(() => expect(vi.mocked(listRunsPage).mock.calls.at(-1)?.[1]).toMatchObject({ q: "fix" }));
    expect(screen.queryByRole("button", { name: "fix the thing" })).toBeNull();
    expect(screen.getByRole("alert")).toHaveTextContent("its answer carries no coverage");
  });

  // Fails when a document's key is asked as a memory's, or the chip leaves the kind in the
  // address, where the next key would be read under it.
  it("a document's key is asked with its kind, and removing the chip drops both keys", async () => {
    const kinds = () => vi.mocked(listRunsPage).mock.calls.map(([, opts]) => [opts?.servedKey, opts?.servedKind]);
    show(`${HOME}&served_key=docs%3A%2F%2Frunbook&served_kind=document`);
    await screen.findByRole("button", { name: "fix the thing" });
    expect(kinds()).toEqual([["docs://runbook", "document"]]);
    // The chip names the key, not its kind.
    expect(screen.getByText("Served: docs://runbook")).toBeInTheDocument();
    await userEvent.click(screen.getByRole("button", { name: "Stop filtering by docs://runbook" }));
    await waitFor(() => expect(kinds().at(-1)).toEqual(["", "memory"]));
    expect(address()).toBe(HOME);
    // A move of the kind alone is a move: the same name as a skill is another list.
    act(() => useStore.getState().navigate("runs", { query: { served_key: "deploy-notes", served_kind: "document" } }));
    await waitFor(() => expect(kinds().at(-1)).toEqual(["deploy-notes", "document"]));
    act(() => useStore.getState().navigate("runs", { query: { served_key: "deploy-notes", served_kind: "skill" } }));
    await waitFor(() => expect(kinds().at(-1)).toEqual(["deploy-notes", "skill"]));
  });

  // Fails when a kind the build does not know is sent, which the server refuses, or a kind
  // with no key filters the list.
  it("a kind the page does not know is read as a memory", async () => {
    const kinds = () => vi.mocked(listRunsPage).mock.calls.map(([, opts]) => [opts?.servedKey, opts?.servedKind]);
    show(`${HOME}&served_key=deploy%2Fwindow&served_kind=procedure`);
    await screen.findByRole("button", { name: "fix the thing" });
    expect(kinds()).toEqual([["deploy/window", "memory"]]);
    cleanup();
    vi.mocked(listRunsPage).mockClear();
    show(`${HOME}&served_kind=document`);
    await screen.findByRole("button", { name: "fix the thing" });
    expect(kinds()).toEqual([["", "memory"]]);
  });

  // Fails when an answer with no coverage for a document's key is drawn as the runs that
  // were served it: a server that does not read the key ignores its kind with it.
  it("an answer with no coverage is not drawn for a document's key either", async () => {
    vi.mocked(listRunsPage).mockImplementation(async () => ({ runs: [listed], total: 1, paged: true }));
    show(`${HOME}&served_key=docs%3A%2F%2Frunbook&served_kind=document`);
    expect(await screen.findByRole("alert")).toHaveTextContent("its answer carries no coverage");
    expect(screen.queryByRole("button", { name: "fix the thing" })).toBeNull();
  });

  // Fails when a list that leaves out runs the memory was served to reads as the whole list.
  it("a cut answer says so in the server's sentence", async () => {
    const summary = "Receipts as recorded now in namespace ns: incomplete.";
    vi.mocked(listRunsPage).mockImplementation(async () => ({
      runs: [listed],
      total: 1,
      paged: true,
      coverage: { ...COVERAGE, complete: false, gaps: [{ kind: "receipts", reason: "cut" }], summary },
    }));
    show(`${HOME}&served_key=deploy%2Fwindow`);
    await screen.findByRole("button", { name: "fix the thing" });
    expect(screen.getByText(summary)).toBeInTheDocument();
    expect(screen.getByText("incomplete")).toBeInTheDocument();
  });
});
