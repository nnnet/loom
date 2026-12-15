import { act, render, screen, within } from "../test/rtl";
import userEvent from "@testing-library/user-event";

/** The badge reads leave after paint + idle. This wait goes through the same `afterPaint`,
 *  behind them: it ends once every read scheduled before it has left and the answers that
 *  were ready are drawn, however late the runner is. */
async function painted(): Promise<void> {
  await act(async () => {
    await new Promise<void>((resolve) => {
      afterPaint(resolve);
    });
  });
}
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import type { MyNamespaceEntry, ReviewCounts, WhoAmI } from "../api";
import { afterPaint } from "../lib/afterPaint";
import { DOCS_URL } from "../lib/docsLinks";
import { useStore, viewHref } from "../lib/state";
import { Sidebar } from "./Sidebar";
import { MobileNav } from "./MobileNav";
import { invalidateShared } from "../lib/sharedReads";

// The Admin drawer — and the cost.budget_status / agents.connected polls that badge it —
// exist only for an admin of the current namespace, so a viewer-only token sees no admin
// entry and draws no AUTH_INSUFFICIENT 403s. The Review queue is a rail entry for every
// role, with the conflicts.list count for a role that is known.

vi.mock("../api", async (importOriginal) => {
  const actual = await importOriginal<typeof import("../api")>();
  return {
    ...actual,
    // The membership read the rail falls back to when the store holds none: it fails.
    listMine: vi.fn(async () => Promise.reject(new Error("offline"))),
    countReview: vi.fn(async () => ({ total: 0, proposals: 0 })),
    getBudgetStatus: vi.fn(async () => ({ over_cap: false })),
    countNewAgents: vi.fn(async () => 0), // The badge asks for a number
  };
});
// The sidebar asks through sharedHasAutoResolved, which calls api/audit.
vi.mock("../api/audit", async (importOriginal) => ({
  ...(await importOriginal<typeof import("../api/audit")>()),
  hasAutoResolved: vi.fn(async () => false),
}));
vi.mock("../api/reviewDraftCounts", () => ({
  countReviewDrafts: vi.fn(async () => ({ skillDrafts: 0, documentDrafts: 0 })),
}));
// The Review queue's dot asks through sharedUpstreamProbe: no note waits.
vi.mock("../api/upstreamProbe", () => ({
  readUpstreamProbe: vi.fn(async () => ({ flagged: 0, lowerBound: false, edges: false })),
}));
// The Runs badge's read: no run needs the viewer unless a test says so.
vi.mock("../api/runsNeedYou", async (importOriginal) => ({
  ...(await importOriginal<typeof import("../api/runsNeedYou")>()),
  runsNeedingYou: vi.fn(async () => 0),
}));
import { getBudgetStatus, countNewAgents, countReview, listMine } from "../api";
import { readUpstreamProbe } from "../api/upstreamProbe";
import { hasAutoResolved } from "../api/audit";
import { countReviewDrafts } from "../api/reviewDraftCounts";
import { runsNeedingYou } from "../api/runsNeedYou";
import { ApiError } from "../lib/errors";

const row = (namespace: string, role: MyNamespaceEntry["role"]): MyNamespaceEntry => ({
  namespace,
  role,
  visibility: "private",
  description: "",
  joined_at: null,
  is_new: false,
});

function seed(whoami: WhoAmI, mine: MyNamespaceEntry[] | null) {
  useStore.setState({
    authed: true,
    whoami,
    myNamespaces: mine,
    identity: { org: "dev", namespace: "team-a", agent: "loom-ui" },
    view: "memories",
    sidebarCollapsed: false,
  });
}

const viewer: WhoAmI = {
  authenticated: true,
  subject: "v@example.com",
  org: "dev",
  roles: ["VIEWER"],
  namespaces: ["team-a"],
};

describe("Sidebar admin drawer", () => {
  beforeEach(() => {
    invalidateShared(); // the budget read is shared with the Usage page
    // The store's sidebar state reads localStorage at module load; the
    // matchMedia-free jsdom renders the desktop rail (`hidden md:flex` is a
    // class, not a media query in jsdom).
    vi.clearAllMocks();
  });
  afterEach(() => {
    useStore.setState({ whoami: null, myNamespaces: null, identity: null });
  });

  // Fails if a viewer gets the drawer, or makes a read that badges only the drawer's entries.
  it("is hidden for a viewer, and only the review count is read", async () => {
    seed(viewer, [row("team-a", "viewer")]);
    render(<Sidebar />);
    expect(screen.getByText("Memories")).toBeInTheDocument();
    expect(screen.queryByRole("button", { name: /Admin/ })).not.toBeInTheDocument();
    // Let any effect that would have polled run.
    await painted();
    expect(countReview).toHaveBeenCalledTimes(1);
    expect(getBudgetStatus).not.toHaveBeenCalled();
    expect(countNewAgents).not.toHaveBeenCalled();
    expect(hasAutoResolved).not.toHaveBeenCalled();
    expect(countReviewDrafts).not.toHaveBeenCalled();
  });

  // Fails if a viewer has no rail entry, if its count is not read or not drawn, or if the
  // entry opens a tab instead of the page.
  it("a viewer's entry shows its count", async () => {
    sessionStorage.clear();
    vi.mocked(countReview).mockResolvedValueOnce({ total: 2, proposals: 1 });
    seed(viewer, [row("team-a", "viewer")]);
    render(<Sidebar />);
    await painted();
    expect(countReview).toHaveBeenCalledTimes(1);
    expect(countReview).toHaveBeenCalledWith({ org: "dev", namespace: "team-a" }, { fresh: false });
    const entry = screen.getByRole("link", { name: /Review queue/ });
    expect(entry).toHaveTextContent("3");
    expect(entry).toHaveAttribute("href", viewHref("admin:review_queue"));
    expect(entry).toHaveAccessibleDescription(/picked above/);
    await userEvent.setup().click(entry);
    expect(useStore.getState().view).toBe("admin:review_queue");
    expect(entry).toHaveAttribute("aria-current", "page");
    // Opening the page opens no drawer: a viewer has none.
    expect(screen.queryByRole("button", { name: /Admin/ })).not.toBeInTheDocument();
  });

  // Fails if a writer keeps a second entry, if the one entry sits outside Context, or if
  // it carries no count.
  it("a writer has one entry, in Context, with its count", async () => {
    sessionStorage.clear();
    vi.mocked(countReview).mockResolvedValueOnce({ total: 0, proposals: 4 });
    seed({ ...viewer, roles: ["WRITER"] }, [row("team-a", "writer")]);
    render(<Sidebar />);
    await painted();
    const entries = screen.getAllByRole("link", { name: /Review queue/ });
    expect(entries).toHaveLength(1);
    expect(entries[0]).toHaveTextContent("4");
    // The entry follows Memories in the rail's first group.
    const links = within(screen.getByRole("navigation", { name: "Sections" })).getAllByRole("link");
    expect(links.slice(0, 2).map((a) => a.getAttribute("href"))).toEqual([
      viewHref("memories"),
      viewHref("admin:review_queue"),
    ]);
    expect(screen.queryByText("Review")).not.toBeInTheDocument();
    expect(countReviewDrafts).toHaveBeenCalledExactlyOnceWith(
      { org: "dev", namespace: "team-a" },
      { skills: false, documents: true },
    );
    expect(getBudgetStatus).not.toHaveBeenCalled();
  });

  // Fails if a role that could not be read loses the way to the page, or if the rail reads
  // a count for it: a token-only principal would draw a 403 every minute.
  it.each([
    ["a failed membership read", null],
    ["no grant on the namespace", []],
  ] as const)("a role that could not be read shows the entry, no badge, and polls no count: %s", async (_why, mine) => {
    sessionStorage.setItem(
      "loom_badge_v1:badges:dev/team-a",
      JSON.stringify({ at: Date.now(), v: { conflicts: 3, autoResolved: false, overCap: false, newAgents: 0 } }),
    );
    seed(viewer, mine === null ? null : [...mine]);
    render(<Sidebar />);
    await painted();
    expect(screen.getByRole("link", { name: "Review queue" })).not.toHaveTextContent(/\d/);
    expect(countReview).not.toHaveBeenCalled();
    expect(countReviewDrafts).not.toHaveBeenCalled();
    expect(getBudgetStatus).not.toHaveBeenCalled();
  });

  // Fails if the rail draws the entry before the role is read: on a code namespace it
  // would then take the entry away.
  it("a role still loading shows no entry", async () => {
    let answer: (rows: MyNamespaceEntry[]) => void = () => {};
    vi.mocked(listMine).mockReturnValueOnce(new Promise<MyNamespaceEntry[]>((r) => (answer = r)));
    seed(viewer, null);
    render(<Sidebar />);
    await painted();
    expect(screen.queryByRole("link", { name: /Review queue/ })).not.toBeInTheDocument();
    expect(countReview).not.toHaveBeenCalled();
    await act(async () => answer([{ ...row("team-a", "viewer"), kind: "code" }]));
    await painted();
    expect(screen.queryByRole("link", { name: /Review queue/ })).not.toBeInTheDocument();
    expect(countReview).not.toHaveBeenCalled();
  });

  // Fails if a count that could not be read hides the entry or draws a number.
  it("a failed count shows no badge and keeps the entry", async () => {
    sessionStorage.clear();
    vi.mocked(countReview).mockRejectedValueOnce(new Error("offline"));
    seed(viewer, [row("team-a", "viewer")]);
    render(<Sidebar />);
    await painted();
    expect(countReview).toHaveBeenCalledTimes(1);
    expect(screen.getByRole("link", { name: "Review queue" })).not.toHaveTextContent(/\d/);
  });

  // The collapsed rail shows icons only: the count is part of the link's name.
  it("names the count in the collapsed rail's entry", async () => {
    sessionStorage.clear();
    vi.mocked(countReview).mockResolvedValueOnce({ total: 0, proposals: 3 });
    seed(viewer, [row("team-a", "viewer")]);
    useStore.setState({ sidebarCollapsed: true });
    render(<Sidebar />);
    await painted();
    expect(screen.getByRole("link", { name: "Review queue, 3" })).toBeInTheDocument();
  });

  it("is shown for an admin grant on the current namespace, and the polls run", async () => {
    seed({ ...viewer, roles: ["WRITER"] }, [row("team-a", "admin")]);
    render(<Sidebar />);
    expect(screen.getByRole("button", { name: /Admin/ })).toBeInTheDocument();
    await painted();
    expect(countReview).toHaveBeenCalledTimes(1);
    expect(getBudgetStatus).toHaveBeenCalledTimes(1);
  });

  it("is hidden when the admin grant is on a different namespace", () => {
    seed({ ...viewer, roles: ["WRITER"] }, [row("team-b", "admin"), row("team-a", "writer")]);
    render(<Sidebar />);
    expect(screen.queryByRole("button", { name: /Admin/ })).not.toBeInTheDocument();
  });

  // A token-only principal (jwt-only namespace access, no user row) has an empty or
  // failed list_mine. The drawer gate is fail-open on "unknown", so the polls need their
  // own positive admin signal or that principal fires conflicts.list + cost.budget_status
  // every 30 s and draws AUTH_INSUFFICIENT each time.
  it("a viewer whose list_mine is empty polls nothing", async () => {
    seed(viewer, []);
    render(<Sidebar />);
    await painted();
    expect(countReview).not.toHaveBeenCalled();
    expect(getBudgetStatus).not.toHaveBeenCalled();
    expect(countNewAgents).not.toHaveBeenCalled();
  });

  it("a viewer whose list_mine failed (unknown role) polls nothing", async () => {
    seed(viewer, null);
    render(<Sidebar />);
    await painted();
    expect(countReview).not.toHaveBeenCalled();
    expect(getBudgetStatus).not.toHaveBeenCalled();
    expect(countNewAgents).not.toHaveBeenCalled();
  });

  it("an admin claim polls even when list_mine failed", async () => {
    seed({ ...viewer, roles: ["ADMIN"] }, null);
    render(<Sidebar />);
    await painted();
    expect(countReview).toHaveBeenCalledTimes(1);
    expect(getBudgetStatus).toHaveBeenCalledTimes(1);
    expect(countNewAgents).toHaveBeenCalledTimes(1);
  });

  // A badge belongs to the namespace it was read for: a switch must not carry the previous
  // namespace's numbers onto the new one's entries, nor into its session cache.
  it("a namespace switch reads the new namespace's agents count on its first read", async () => {
    sessionStorage.clear();
    vi.mocked(countNewAgents).mockResolvedValueOnce(3).mockResolvedValueOnce(1);
    const admin: WhoAmI = { ...viewer, roles: ["WRITER"] };
    seed(admin, [row("team-a", "admin"), row("team-b", "admin")]);
    useStore.setState({ view: "admin:agents" });
    render(<Sidebar />);
    await painted();
    expect(screen.getByRole("link", { name: /Agents/ })).toHaveTextContent("3");
    // Two more reads in team-a; the agents count is asked only every fifth one.
    for (let i = 0; i < 2; i++) {
      act(() => useStore.setState({ whoami: { ...admin } }));
      await painted();
    }
    expect(countNewAgents).toHaveBeenCalledTimes(1);
    act(() => useStore.setState({ identity: { org: "dev", namespace: "team-b", agent: "loom-ui" } }));
    await painted();
    expect(countNewAgents).toHaveBeenCalledTimes(2);
    expect(countNewAgents).toHaveBeenLastCalledWith(expect.objectContaining({ namespace: "team-b" }));
    expect(screen.getByRole("link", { name: /Agents/ })).toHaveTextContent("1");
    const cached: unknown = JSON.parse(sessionStorage.getItem("loom_badge_v1:badges:dev/team-b") ?? "null");
    expect(cached).toMatchObject({ v: { newAgents: 1 } });
  });

  it("a switch to a namespace that is not polled clears the previous namespace's badges", async () => {
    sessionStorage.clear();
    vi.mocked(countReview).mockResolvedValueOnce({ total: 4, proposals: 0 });
    seed({ ...viewer, roles: ["WRITER"] }, [row("team-a", "admin")]);
    useStore.setState({ view: "admin:health" });
    render(<Sidebar />);
    await painted();
    expect(screen.getByRole("link", { name: /Review queue/ })).toHaveTextContent("4");
    // team-b's role is unknown (list_mine failed): the drawer stays (fail-open) but nothing
    // is polled, so nothing from team-a may stay on it.
    act(() =>
      useStore.setState({ identity: { org: "dev", namespace: "team-b", agent: "loom-ui" }, myNamespaces: null }),
    );
    await painted();
    expect(screen.getByRole("button", { name: /Admin/ })).toBeInTheDocument();
    expect(screen.getByRole("link", { name: /Review queue/ })).not.toHaveTextContent(/\d/);
    expect(countReview).toHaveBeenCalledTimes(1);
  });

  // With no open conflict, the queue's Auto-resolved tab still has something to show:
  // the entry appears, with no count, so it is reachable without its URL.
  it("shows the Review queue when Loom recently retired a memory on its own", async () => {
    sessionStorage.clear();
    vi.mocked(hasAutoResolved).mockResolvedValueOnce(true);
    seed({ ...viewer, roles: ["WRITER"] }, [row("team-a", "admin")]);
    useStore.setState({ view: "admin:health" });
    render(<Sidebar />);
    await painted();
    expect(hasAutoResolved).toHaveBeenCalledWith({ org: "dev", namespace: "team-a" });
    expect(screen.getByRole("link", { name: /Review queue/ })).not.toHaveTextContent(/\d/);
  });

  // An empty queue stays reachable: the entry is listed with no number.
  it("lists the Review queue with nothing pending, with no count", async () => {
    sessionStorage.clear();
    seed({ ...viewer, roles: ["WRITER"] }, [row("team-a", "admin")]);
    useStore.setState({ view: "admin:health" });
    render(<Sidebar />);
    await painted();
    expect(hasAutoResolved).toHaveBeenCalledTimes(1);
    expect(screen.getByRole("link", { name: "Review queue" })).not.toHaveTextContent(/\d/);
  });

  // The count is the review items waiting, open conflicts plus pending proposals, from one read.
  it("counts pending proposals with the open conflicts", async () => {
    sessionStorage.clear();
    vi.mocked(countReview).mockResolvedValueOnce({ total: 2, proposals: 3 });
    seed({ ...viewer, roles: ["WRITER"] }, [row("team-a", "admin")]);
    useStore.setState({ view: "admin:health" });
    render(<Sidebar />);
    await painted();
    expect(countReview).toHaveBeenCalledTimes(1);
    expect(countReview).toHaveBeenCalledWith({ org: "dev", namespace: "team-a" }, { fresh: false });
    expect(screen.getByRole("link", { name: /Review queue/ })).toHaveTextContent("5");
  });

  it("shows proposals waiting alone, with no open conflict", async () => {
    sessionStorage.clear();
    vi.mocked(countReview).mockResolvedValueOnce({ total: 0, proposals: 1 });
    seed({ ...viewer, roles: ["WRITER"] }, [row("team-a", "admin")]);
    useStore.setState({ view: "admin:health" });
    render(<Sidebar />);
    await painted();
    expect(screen.getByRole("link", { name: /Review queue/ })).toHaveTextContent("1");
  });

  // A server that does not count proposals answers the conflicts alone.
  it("counts the open conflicts when the answer has no proposals count", async () => {
    sessionStorage.clear();
    vi.mocked(countReview).mockResolvedValueOnce({ total: 2 });
    seed({ ...viewer, roles: ["WRITER"] }, [row("team-a", "admin")]);
    useStore.setState({ view: "admin:health" });
    render(<Sidebar />);
    await painted();
    expect(screen.getByRole("link", { name: /Review queue/ })).toHaveTextContent("2");
  });

  // The badge sums the drafts the caller may decide on. A missing draft count leaves
  // the other badge counts visible.
  it("adds waiting drafts to the Review queue badge", async () => {
    sessionStorage.clear();
    vi.mocked(countReview).mockResolvedValueOnce({ total: 2, proposals: 3 });
    vi.mocked(countReviewDrafts).mockResolvedValueOnce({ skillDrafts: 4, documentDrafts: 2 });
    seed({ ...viewer, roles: ["WRITER"] }, [row("team-a", "admin")]);
    useStore.setState({ view: "admin:health" });
    const counted = render(<Sidebar />);
    await painted();
    expect(countReviewDrafts).toHaveBeenCalledTimes(1);
    expect(countReviewDrafts).toHaveBeenCalledWith(
      { org: "dev", namespace: "team-a" },
      { skills: true, documents: true },
    );
    expect(screen.getByRole("link", { name: /Review queue/ })).toHaveTextContent("11");
    expect(useStore.getState().adminBadges?.skillDrafts).toBe(4);
    expect(useStore.getState().adminBadges?.documentDrafts).toBe(2);
    counted.unmount();

    // A count that failed is unknown: the other counts stand, and it is no zero.
    sessionStorage.clear();
    invalidateShared();
    vi.mocked(countReview).mockResolvedValueOnce({ total: 2, proposals: 0 });
    vi.mocked(countReviewDrafts).mockRejectedValueOnce(new Error("refused"));
    const refused = render(<Sidebar />);
    await painted();
    expect(screen.getByRole("link", { name: /Review queue/ })).toHaveTextContent("2");
    expect(useStore.getState().adminBadges?.skillDrafts ?? null).toBeNull();
    refused.unmount();

    // Alone, it draws no number, and neither does a server that answers no count.
    for (const unknown of [
      () => Promise.reject(new Error("refused")),
      async () => ({ skillDrafts: null, documentDrafts: null }),
    ]) {
      sessionStorage.clear();
      invalidateShared();
      vi.mocked(countReviewDrafts).mockImplementationOnce(unknown);
      const alone = render(<Sidebar />);
      await painted();
      expect(screen.getByRole("link", { name: "Review queue" })).not.toHaveTextContent(/\d/);
      alone.unmount();
    }

    // A writer counts the document drafts alone.
    sessionStorage.clear();
    invalidateShared();
    vi.mocked(countReviewDrafts).mockClear();
    vi.mocked(countReviewDrafts).mockResolvedValueOnce({ skillDrafts: null, documentDrafts: 3 });
    seed({ ...viewer, roles: ["WRITER"] }, [row("team-a", "writer")]);
    render(<Sidebar />);
    await painted();
    expect(countReviewDrafts).toHaveBeenCalledWith(
      { org: "dev", namespace: "team-a" },
      { skills: false, documents: true },
    );
    expect(screen.getByRole("link", { name: /Review queue/ })).toHaveTextContent("3");
    // Five draws of the sidebar, each with its badge reads.
  }, 15_000);

  // One upstream change can flag hundreds of memories: the entry says notes wait with a
  // dot, never a count. Fails if the notes join the number, if no dot shows while notes
  // wait, or if a count cut short at 0 takes the dot away.
  it("puts a dot on the Review queue while upstream notes wait", async () => {
    sessionStorage.clear();
    vi.mocked(readUpstreamProbe).mockResolvedValueOnce({ flagged: 993, lowerBound: false, edges: true });
    seed({ ...viewer, roles: ["WRITER"] }, [row("team-a", "viewer")]);
    const first = render(<Sidebar />);
    await painted();
    const entry = screen.getByRole("link", { name: /Review queue/ });
    expect(within(entry).getByRole("img", { name: "upstream changes waiting" })).toBeInTheDocument();
    expect(entry).not.toHaveTextContent(/\d/);
    first.unmount();

    // A count cut short at 0 keeps the dot as it was.
    invalidateShared();
    vi.mocked(readUpstreamProbe).mockResolvedValueOnce({ flagged: 0, lowerBound: true, edges: true });
    render(<Sidebar />);
    await painted();
    expect(screen.getByRole("img", { name: "upstream changes waiting" })).toBeInTheDocument();
  });

  // A decision on a skill's page changes how many drafts wait. Fails if the badge keeps
  // the number it held: the read after a decision goes past the answer the sidebar and
  // the Review queue page share.
  it("reads the count again after a decision", async () => {
    sessionStorage.clear();
    vi.mocked(countReviewDrafts)
      .mockResolvedValueOnce({ skillDrafts: 2, documentDrafts: 0 })
      .mockResolvedValueOnce({ skillDrafts: 1, documentDrafts: 0 });
    seed({ ...viewer, roles: ["WRITER"] }, [row("team-a", "admin")]);
    useStore.setState({ view: "admin:health" });
    render(<Sidebar />);
    await painted();
    expect(screen.getByRole("link", { name: /Review queue/ })).toHaveTextContent("2");
    act(() => useStore.setState((s) => ({ reviewDecisions: s.reviewDecisions + 1 })));
    await painted();
    expect(countReviewDrafts).toHaveBeenCalledTimes(2);
    expect(screen.getByRole("link", { name: /Review queue/ })).toHaveTextContent("1");
  });

  // A decision reads the counts again for the namespace shown, and an answer read before
  // the decision is dropped even when it lands after the new one.
  it("reads the counts again after a Review queue decision and drops the earlier answer", async () => {
    sessionStorage.clear();
    let before: (r: ReviewCounts) => void = () => {};
    vi.mocked(countReview)
      .mockReturnValueOnce(new Promise<ReviewCounts>((r) => (before = r)))
      .mockResolvedValueOnce({ total: 0, proposals: 1 });
    seed({ ...viewer, roles: ["WRITER"] }, [row("team-a", "admin")]);
    useStore.setState({ view: "admin:health" });
    render(<Sidebar />);
    await painted();
    act(() => useStore.setState((s) => ({ reviewDecisions: s.reviewDecisions + 1 })));
    await painted();
    expect(countReview).toHaveBeenCalledTimes(2);
    expect(countReview).toHaveBeenLastCalledWith({ org: "dev", namespace: "team-a" }, { fresh: true });
    expect(screen.getByRole("link", { name: /Review queue/ })).toHaveTextContent("1");
    await act(async () => before({ total: 0, proposals: 2 }));
    expect(screen.getByRole("link", { name: /Review queue/ })).toHaveTextContent("1");
  });

  // A decision made in team-a that lands after a switch to team-b reads team-b's counts
  // again and leaves them as read, with nothing taken off.
  it("reads the namespace shown again after a decision made in another one", async () => {
    sessionStorage.clear();
    vi.mocked(countReview)
      .mockResolvedValueOnce({ total: 0, proposals: 3 })
      .mockResolvedValueOnce({ total: 1, proposals: 1 })
      .mockResolvedValueOnce({ total: 1, proposals: 1 });
    seed({ ...viewer, roles: ["WRITER"] }, [row("team-a", "admin"), row("team-b", "admin")]);
    useStore.setState({ view: "admin:health" });
    render(<Sidebar />);
    await painted();
    expect(screen.getByRole("link", { name: /Review queue/ })).toHaveTextContent("3");
    act(() => useStore.setState({ identity: { org: "dev", namespace: "team-b", agent: "loom-ui" } }));
    await painted();
    expect(screen.getByRole("link", { name: /Review queue/ })).toHaveTextContent("2");
    act(() => useStore.setState((s) => ({ reviewDecisions: s.reviewDecisions + 1 })));
    await painted();
    expect(countReview).toHaveBeenCalledTimes(3);
    expect(countReview).toHaveBeenLastCalledWith({ org: "dev", namespace: "team-b" }, { fresh: true });
    expect(screen.getByRole("link", { name: /Review queue/ })).toHaveTextContent("2");
  });

  // A decision drops only the deciding replica's cached count: the read it starts counts
  // fresh, and the minute's polls after it read the cache again.
  it("counts fresh after a decision and from the cache on the minute's polls", async () => {
    const intervals = vi.spyOn(globalThis, "setInterval");
    try {
      sessionStorage.clear();
      seed({ ...viewer, roles: ["WRITER"] }, [row("team-a", "admin")]);
      useStore.setState({ view: "admin:health" });
      render(<Sidebar />);
      await painted();
      act(() => useStore.setState((s) => ({ reviewDecisions: s.reviewDecisions + 1 })));
      await painted();
      const [minute] = intervals.mock.calls.filter(([, ms]) => ms === 60_000).pop() ?? [];
      // A minute later: the count the decision's read shared has expired.
      const now = vi.spyOn(Date, "now").mockReturnValue(Date.now() + 60_000);
      act(() => (minute as () => void)());
      await painted();
      now.mockRestore();
      const id = { org: "dev", namespace: "team-a" };
      expect(vi.mocked(countReview).mock.calls).toEqual([
        [id, { fresh: false }],
        [id, { fresh: true }],
        [id, { fresh: false }],
      ]);
    } finally {
      intervals.mockRestore();
    }
  });

  // A fresh read cut off by a re-run never shows its answer, so the next read counts fresh.
  it("counts fresh again when the read after a decision is cut off", async () => {
    sessionStorage.clear();
    let cutOff: (r: ReviewCounts) => void = () => {};
    seed({ ...viewer, roles: ["WRITER"] }, [row("team-a", "admin")]);
    useStore.setState({ view: "admin:health" });
    render(<Sidebar />);
    await painted();
    vi.mocked(countReview).mockReturnValueOnce(new Promise<ReviewCounts>((r) => (cutOff = r)));
    act(() => useStore.setState((s) => ({ reviewDecisions: s.reviewDecisions + 1 })));
    await painted();
    act(() => useStore.setState((s) => ({ whoami: { ...(s.whoami as WhoAmI) } })));
    await painted();
    await act(async () => cutOff({ total: 0, proposals: 0 }));
    const id = { org: "dev", namespace: "team-a" };
    expect(vi.mocked(countReview).mock.calls).toEqual([
      [id, { fresh: false }],
      [id, { fresh: true }],
      [id, { fresh: true }],
    ]);
  });

  // A refused fresh read shows no count, so the decision waits for the next fresh read.
  it("counts fresh again after a refused read until a count is shown", async () => {
    sessionStorage.clear();
    vi.mocked(countReview).mockResolvedValueOnce({ total: 0, proposals: 1 });
    seed({ ...viewer, roles: ["WRITER"] }, [row("team-a", "admin")]);
    useStore.setState({ view: "admin:health" });
    render(<Sidebar />);
    await painted();
    expect(screen.getByRole("link", { name: /Review queue/ })).toHaveTextContent("1");
    vi.mocked(countReview).mockRejectedValueOnce(new Error("refused"));
    act(() => useStore.setState((s) => ({ reviewDecisions: s.reviewDecisions + 1 })));
    await painted();
    act(() => useStore.setState((s) => ({ whoami: { ...(s.whoami as WhoAmI) } })));
    await painted();
    expect(screen.getByRole("link", { name: /Review queue/ })).not.toHaveTextContent("1");
    // A minute later: the count the last read shared has expired.
    const now = vi.spyOn(Date, "now").mockReturnValue(Date.now() + 60_000);
    act(() => useStore.setState((s) => ({ whoami: { ...(s.whoami as WhoAmI) } })));
    await painted();
    now.mockRestore();
    const id = { org: "dev", namespace: "team-a" };
    expect(vi.mocked(countReview).mock.calls).toEqual([
      [id, { fresh: false }],
      [id, { fresh: true }],
      [id, { fresh: true }],
      [id, { fresh: false }],
    ]);
  });

  // The count is on the rail's entry. Fails if the Admin button repeats it, in its name or
  // as a badge, or if opening the page opens the drawer.
  it("the Admin button shows no count while its drawer is closed", async () => {
    sessionStorage.clear();
    vi.mocked(countReview).mockResolvedValueOnce({ total: 0, proposals: 2 });
    seed({ ...viewer, roles: ["WRITER"] }, [row("team-a", "admin")]);
    render(<Sidebar />);
    await painted();
    const button = screen.getByRole("button", { name: "Admin" });
    expect(button).toHaveAttribute("aria-expanded", "false");
    expect(button).not.toHaveTextContent(/\d/);
    const entry = screen.getByRole("link", { name: /Review queue/ });
    expect(entry).toHaveTextContent("2");
    await userEvent.setup().click(entry);
    expect(useStore.getState().view).toBe("admin:review_queue");
    expect(button).toHaveAttribute("aria-expanded", "false");
  });

  it("is shown for a platform admin regardless of grants, with the Users entry", async () => {
    seed({ ...viewer, roles: ["PLATFORM_ADMIN"] }, []);
    render(<Sidebar />);
    expect(screen.getByRole("button", { name: /Admin/ })).toBeInTheDocument();
    expect(screen.getByRole("button", { name: /Admin/ })).toHaveAttribute("aria-expanded", "false");
  });
});

describe("the admin list on every width", () => {
  beforeEach(() => {
    sessionStorage.clear();
    invalidateShared();
    vi.clearAllMocks();
  });
  afterEach(() => {
    vi.restoreAllMocks();
    useStore.setState({ whoami: null, myNamespaces: null, identity: null, adminBadges: null });
  });

  it("names the audit feed Audit log, apart from the rail's Activity group", () => {
    seed({ ...viewer, roles: ["WRITER"] }, [row("team-a", "admin")]);
    useStore.setState({ view: "admin:health" });
    render(<Sidebar />);
    expect(screen.getByRole("link", { name: "Audit log" })).toHaveAttribute("href", viewHref("admin:activity"));
    expect(screen.queryByRole("link", { name: "Activity" })).toBeNull();
  });

  it("is the same on the phone's More sheet: the drawer's entries in its order, and the rail's Review queue with its count", async () => {
    vi.mocked(countReview).mockResolvedValueOnce({ total: 3, proposals: 0 });
    seed({ ...viewer, roles: ["PLATFORM_ADMIN"] }, [row("team-a", "admin")]);
    useStore.setState({ view: "admin:health" });
    render(<Sidebar />);
    await painted();
    const drawer = screen.getByRole("button", { name: /Admin/ }).parentElement as HTMLElement;
    const hrefs = (el: HTMLElement) =>
      within(el)
        .getAllByRole("link")
        .map((a) => a.getAttribute("href"));
    const sidebar = hrefs(drawer);
    expect(sidebar[0]).toBe(viewHref("admin:guardrails"));
    expect(sidebar).not.toContain(viewHref("admin:review_queue"));
    expect(sidebar).toContain(viewHref("admin:settings"));
    expect(screen.getByRole("link", { name: /Review queue/ })).toHaveTextContent("3");
    render(<MobileNav />);
    await userEvent.setup().click(screen.getByRole("button", { name: "More" }));
    const sheet = await screen.findByRole("dialog", { name: "More" });
    const admin = within(sheet).getAllByRole("navigation", { name: /^(Review|Observe|Access|Deployment)$/ });
    expect(admin.flatMap(hrefs)).toEqual(sidebar);
    const context = within(sheet).getByRole("navigation", { name: "Context" });
    expect(within(context).getByRole("link", { name: /Review queue/ })).toHaveTextContent("3");
    // A draw of the sidebar and of the phone's More sheet, and the links of both read by role.
  }, 15_000);

  it("keeps the sheet's Review queue past the badge cache's minute: the sheet reads the store", async () => {
    vi.mocked(countReview).mockResolvedValueOnce({ total: 3, proposals: 0 });
    seed({ ...viewer, roles: ["WRITER"] }, [row("team-a", "admin")]);
    render(<Sidebar />);
    await painted();
    const later = Date.now() + 61_000;
    vi.spyOn(Date, "now").mockReturnValue(later);
    render(<MobileNav />);
    await userEvent.setup().click(screen.getByRole("button", { name: "More" }));
    const sheet = await screen.findByRole("dialog", { name: "More" });
    const context = within(sheet).getByRole("navigation", { name: "Context" });
    expect(within(context).getByRole("link", { name: /Review queue/ })).toHaveTextContent("3");
  });

  it("redraws the open sheet when a new badge answer lands", async () => {
    seed({ ...viewer, roles: ["WRITER"] }, [row("team-a", "admin")]);
    useStore.setState({ adminBadges: { conflicts: 3, autoResolved: false, overCap: false, newAgents: 0 } });
    render(<MobileNav />);
    await userEvent.setup().click(screen.getByRole("button", { name: "More" }));
    const sheet = await screen.findByRole("dialog", { name: "More" });
    const review = () => within(sheet).getByRole("link", { name: /Review queue/ });
    expect(review()).toHaveTextContent("3");
    act(() => useStore.setState({ adminBadges: { conflicts: 5, autoResolved: false, overCap: false, newAgents: 0 } }));
    expect(review()).toHaveTextContent("5");
  });

  // Fails if the sheet's Review queue count leaves the waiting skill drafts out, or draws
  // a draft count that is not known as a number.
  it("draws the same sum on the More sheet, waiting skill drafts included", async () => {
    const badges = { conflicts: 1, proposals: 1, autoResolved: false, overCap: false, newAgents: 0 };
    seed({ ...viewer, roles: ["WRITER"] }, [row("team-a", "admin")]);
    useStore.setState({ adminBadges: { ...badges, skillDrafts: 2 } });
    render(<MobileNav />);
    await userEvent.setup().click(screen.getByRole("button", { name: "More" }));
    const sheet = await screen.findByRole("dialog", { name: "More" });
    const review = () => within(sheet).getByRole("link", { name: /Review queue/ });
    expect(review()).toHaveTextContent("4");
    act(() => useStore.setState({ adminBadges: { ...badges, skillDrafts: null } }));
    expect(review()).toHaveTextContent("2");
  });

  it("drops the previous namespace's Review queue from the open sheet on a namespace switch", async () => {
    vi.mocked(countReview).mockResolvedValueOnce({ total: 3, proposals: 0 });
    seed({ ...viewer, roles: ["WRITER"] }, [row("team-a", "admin"), row("team-b", "admin")]);
    render(<Sidebar />);
    await painted();
    render(<MobileNav />);
    await userEvent.setup().click(screen.getByRole("button", { name: "More" }));
    const sheet = await screen.findByRole("dialog", { name: "More" });
    const context = () => within(sheet).getByRole("navigation", { name: "Context" });
    expect(within(context()).getByRole("link", { name: /Review queue/ })).toHaveTextContent("3");
    act(() => useStore.setState({ identity: { org: "dev", namespace: "team-b", agent: "loom-ui" } }));
    expect(within(context()).getByRole("link", { name: /Review queue/ })).not.toHaveTextContent("3");
    await painted();
    expect(within(context()).getByRole("link", { name: /Review queue/ })).not.toHaveTextContent("3");
  });

  it("shows no badge from the other org after an org switch", async () => {
    vi.mocked(countReview).mockResolvedValueOnce({ total: 3, proposals: 0 });
    seed({ ...viewer, roles: ["PLATFORM_ADMIN"] }, null);
    useStore.setState({ view: "admin:health" });
    render(<Sidebar />);
    await painted();
    expect(screen.getByRole("link", { name: /Review queue/ })).toHaveTextContent("3");
    act(() => useStore.setState({ identity: { org: "other", namespace: "team-a", agent: "loom-ui" } }));
    expect(screen.getByRole("link", { name: /Review queue/ })).not.toHaveTextContent("3");
    await painted();
    expect(countReview).toHaveBeenLastCalledWith({ org: "other", namespace: "team-a" }, { fresh: false });
    expect(screen.getByRole("link", { name: /Review queue/ })).not.toHaveTextContent("3");
  });

  it("draws Usage's warning dot and the Agents count on the More sheet", async () => {
    seed({ ...viewer, roles: ["WRITER"] }, [row("team-a", "admin")]);
    useStore.setState({ adminBadges: { conflicts: null, autoResolved: false, overCap: true, newAgents: 2 } });
    render(<MobileNav />);
    await userEvent.setup().click(screen.getByRole("button", { name: "More" }));
    const sheet = await screen.findByRole("dialog", { name: "More" });
    const admin = within(sheet).getByRole("navigation", { name: "Observe" });
    const usage = within(admin).getByRole("link", { name: /Usage/ });
    expect(within(usage).getByRole("img", { name: "Attention required" })).toBeInTheDocument();
    expect(within(admin).getByRole("link", { name: /Agents/ })).toHaveTextContent("2");
  });

  it("writes nothing once unmounted while a read is out", async () => {
    let settle: (r: ReviewCounts) => void = () => {};
    vi.mocked(countReview).mockReturnValueOnce(new Promise<ReviewCounts>((r) => (settle = r)));
    seed({ ...viewer, roles: ["WRITER"] }, [row("team-a", "admin")]);
    const { unmount } = render(<Sidebar />);
    await painted();
    expect(countReview).toHaveBeenCalledTimes(1);
    unmount();
    await act(async () => settle({ total: 3, proposals: 0 }));
    expect(useStore.getState().adminBadges).toBeNull();
    expect(sessionStorage.getItem("loom_badge_v1:badges:dev/team-a")).toBeNull();
  });

  it("hides a badge whose read fails, though the session remembered one", async () => {
    sessionStorage.setItem(
      "loom_badge_v1:badges:dev/team-a",
      JSON.stringify({ at: Date.now(), v: { conflicts: 3, autoResolved: false, overCap: false, newAgents: 0 } }),
    );
    vi.mocked(countReview).mockRejectedValueOnce(new Error("offline"));
    seed({ ...viewer, roles: ["WRITER"] }, [row("team-a", "admin")]);
    useStore.setState({ view: "admin:health" });
    render(<Sidebar />);
    expect(screen.getByRole("link", { name: /Review queue/ })).toHaveTextContent("3");
    await painted();
    expect(screen.getByRole("link", { name: "Review queue" })).not.toHaveTextContent(/\d/);
  });

  it("shows the reads' answers together, once the slowest settles", async () => {
    let settle: (n: number) => void = () => {};
    vi.mocked(countNewAgents).mockReturnValueOnce(new Promise<number>((r) => (settle = r)));
    vi.mocked(countReview).mockResolvedValueOnce({ total: 3, proposals: 0 });
    seed({ ...viewer, roles: ["WRITER"] }, [row("team-a", "admin")]);
    useStore.setState({ view: "admin:health" });
    render(<Sidebar />);
    await painted();
    expect(screen.getByRole("link", { name: /Review queue/ })).not.toHaveTextContent("3");
    await act(async () => settle(2));
    expect(screen.getByRole("link", { name: /Review queue/ })).toHaveTextContent("3");
    expect(screen.getByRole("link", { name: /Agents/ })).toHaveTextContent("2");
  });
});

describe("Sidebar collapsed rail", () => {
  afterEach(() => {
    useStore.setState({ whoami: null, myNamespaces: null, identity: null, sidebarCollapsed: false });
  });

  // Fails if a route of the Memories section leaves the rail with no current entry.
  it.each(["recall", "copy-rules"] as const)("keeps Memories current on its %s tab", (view) => {
    seed(viewer, [row("team-a", "viewer")]);
    useStore.setState({ view });
    render(<Sidebar />);
    expect(screen.getByRole("link", { name: "Memories" })).toHaveAttribute("aria-current", "page");
  });

  // The rail shows icons only, so each entry names itself in the shared tooltip, reachable
  // from the keyboard as well as on hover.
  it("names a rail entry in a tooltip on keyboard focus", async () => {
    seed(viewer, [row("team-a", "viewer")]);
    useStore.setState({ sidebarCollapsed: true });
    render(<Sidebar />);
    const link = screen.getByRole("link", { name: "Memories" });
    expect(screen.queryByRole("tooltip")).not.toBeInTheDocument();
    act(() => link.focus());
    expect(await screen.findByRole("tooltip")).toHaveTextContent("Memories");
  });

  it("draws no tooltip on the expanded sidebar, where the label is visible", async () => {
    const user = userEvent.setup();
    seed(viewer, [row("team-a", "viewer")]);
    render(<Sidebar />);
    await user.hover(screen.getByRole("link", { name: "Memories" }));
    // Past the tooltip's open delay.
    await act(async () => {
      await new Promise((r) => setTimeout(r, 400));
    });
    expect(screen.queryByRole("tooltip")).not.toBeInTheDocument();
    // The scope hint is the link's description instead.
    expect(screen.getByRole("link", { name: "Memories" })).toHaveAccessibleDescription(/picked above/);
  });

  // Click UI's slide-out is |← (toward the rail's edge) and slide-in is →|.
  it("points the toggle the way it moves the rail", () => {
    seed(viewer, [row("team-a", "viewer")]);
    const { unmount } = render(<Sidebar />);
    const glyph = (name: string) =>
      screen.getByRole("button", { name }).querySelector("svg")?.getAttribute("aria-label");
    expect(glyph("Collapse sidebar")).toBe("slide-out");
    unmount();
    useStore.setState({ sidebarCollapsed: true });
    render(<Sidebar />);
    expect(glyph("Expand sidebar")).toBe("slide-in");
  });

  it.each([false, true])("links Documentation to the docs site in a new tab (collapsed: %s)", (collapsed) => {
    seed(viewer, [row("team-a", "viewer")]);
    useStore.setState({ sidebarCollapsed: collapsed });
    render(<Sidebar />);
    const docs = screen.getByRole("link", { name: "Documentation (opens in a new tab)" });
    expect(docs).toHaveAttribute("href", DOCS_URL);
    expect(docs).toHaveAttribute("target", "_blank");
    expect(docs).toHaveAttribute("rel", "noreferrer");
  });
});

describe("the Runs rail badge", () => {
  beforeEach(() => {
    vi.clearAllMocks();
    sessionStorage.clear();
  });
  afterEach(() => {
    useStore.setState({
      whoami: null,
      myNamespaces: null,
      identity: null,
      runsNeedYou: null,
      membershipSettled: false,
    });
  });

  // Fails when the badge counts one namespace, or draws a bare number with no name.
  it("counts the viewer's runs that need them in every namespace they read", async () => {
    vi.mocked(runsNeedingYou).mockResolvedValueOnce(2);
    seed(viewer, [row("team-a", "viewer"), row("ops", "writer")]);
    render(<Sidebar />);
    await painted();
    expect(runsNeedingYou).toHaveBeenCalledWith("dev", ["ops", "team-a"]);
    const entry = screen.getByRole("link", { name: /^Runs/ });
    expect(within(entry).getByRole("img", { name: "2 runs need you" })).toHaveTextContent("2");
    expect(entry).toHaveAccessibleDescription(/History lists the namespace picked above/);
  });

  // Fails when a namespace switch that keeps the set of namespaces drops the badge until a
  // read answers, or reads it again.
  it("keeps the count, and reads nothing, when the selected namespace changes", async () => {
    vi.mocked(runsNeedingYou).mockResolvedValueOnce(2);
    seed(viewer, [row("team-a", "viewer"), row("ops", "writer")]);
    render(<Sidebar />);
    await painted();
    act(() => useStore.setState({ identity: { org: "dev", namespace: "ops", agent: "loom-ui" } }));
    await painted();
    expect(runsNeedingYou).toHaveBeenCalledTimes(1);
    expect(screen.getByRole("img", { name: "2 runs need you" })).toBeInTheDocument();
  });

  it("names the count in the collapsed rail's entry", async () => {
    vi.mocked(runsNeedingYou).mockResolvedValueOnce(1);
    seed(viewer, [row("team-a", "viewer")]);
    useStore.setState({ sidebarCollapsed: true });
    render(<Sidebar />);
    await painted();
    expect(screen.getByRole("link", { name: "Runs, 1 run needs you" })).toBeInTheDocument();
  });

  // Fails when a count of none, or a server without the op, draws a badge.
  it.each([
    ["no run needs the viewer", async () => 0],
    ["the server does not filter by person", async () => null],
    ["the server has no run.active", async () => Promise.reject(new ApiError({ status: 404, code: "", message: "" }))],
  ])("draws no badge when %s", async (_case, answer) => {
    vi.mocked(runsNeedingYou).mockImplementationOnce(answer as () => Promise<number | null>);
    seed(viewer, [row("team-a", "viewer")]);
    render(<Sidebar />);
    await painted();
    expect(runsNeedingYou).toHaveBeenCalledTimes(1);
    expect(screen.getByRole("link", { name: "Runs" })).not.toHaveTextContent(/\d/);
  });

  // Fails when the badge reads before the membership read settles, or for a role-less user.
  it("reads nothing before the membership list is known, or when it holds no namespace", async () => {
    seed(viewer, null);
    const { unmount } = render(<Sidebar />);
    await painted();
    expect(runsNeedingYou).not.toHaveBeenCalled();
    unmount();
    seed(viewer, []);
    useStore.setState({ membershipSettled: true });
    render(<Sidebar />);
    await painted();
    expect(runsNeedingYou).not.toHaveBeenCalled();
  });
});
