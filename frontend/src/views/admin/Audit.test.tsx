/** An audit row's subject is JSON text from the server; one that parses to something other
 *  than an object ("null", an array, garbage) renders as a row with no details, never throws. */
import { act, cleanup, render, screen, waitFor, within, fireEvent } from "../../test/rtl";
import userEvent from "@testing-library/user-event";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import * as api from "../../api";
import type { AuditEntry } from "../../api";
import { useStore } from "../../lib/state";
import { Audit, eventLabel, summarize } from "./Audit";
import { ProblemsBanner } from "../../components/ProblemsBanner";
import { ApiError } from "../../lib/errors";

vi.mock("../../api", async (importOriginal) => {
  const actual = await importOriginal<typeof import("../../api")>();
  return {
    ...actual,
    listAuditLog: vi.fn(async (): Promise<Awaited<ReturnType<typeof actual.listAuditLog>>> => ({ rows: [] })),
    listErasures: vi.fn(async () => ({ rows: [] })),
    getExposureSummary: vi.fn(async () => ({ namespace_rows: 0, rows: [] })),
  };
});

// The health answer the page and the problem notice both read: none, unless a case says so.
const health = vi.hoisted(() => ({ read: vi.fn(async (): Promise<Record<string, unknown> | null> => null) }));
vi.mock("../../lib/sharedReads", async (importOriginal) => ({
  ...(await importOriginal<typeof import("../../lib/sharedReads")>()),
  sharedHealth: health.read,
}));

const row = (actor: string, subject: string, event_type = "namespace.register"): AuditEntry => ({
  ts: new Date().toISOString(),
  event_type,
  actor,
  subject,
  request_id: "",
});

beforeEach(() => {
  useStore.setState({ identity: { org: "dev", namespace: "ns1", agent: "loom-ui" } });
});
afterEach(() => {
  cleanup();
  // Each case starts on the default answers: a queued answer a case did not read is dropped.
  vi.mocked(api.listAuditLog).mockReset();
  health.read.mockReset();
  vi.clearAllMocks();
  useStore.setState({ whoami: null });
  window.history.replaceState(null, "", "/admin/activity");
  sessionStorage.clear();
});

describe("Audit rows", () => {
  it("summarises an object subject and offers its details", async () => {
    vi.mocked(api.listAuditLog).mockResolvedValueOnce({
      rows: [row("alice", '{"namespace":"team","visibility":"org"}')],
    });
    render(<Audit />);
    expect(await screen.findByText("Created namespace team (org)")).toBeTruthy();
    expect(screen.getByRole("button", { name: /Details/ })).toBeTruthy();
  });

  it("renders a subject that is JSON null, an array or garbage as an empty subject", async () => {
    vi.mocked(api.listAuditLog).mockResolvedValueOnce({
      rows: [row("alice", "null"), row("bob", '["team"]'), row("carol", "{not json")],
    });
    render(<Audit />);
    expect(await screen.findAllByText("Created namespace (private)")).toHaveLength(3);
    const table = screen.getByRole("table", { name: "Audit events" });
    for (const actor of ["alice", "bob", "carol"]) expect(within(table).getByText(actor)).toBeTruthy();
    // Details holds the event type alone: no subject to print.
    fireEvent.click(screen.getAllByRole("button", { name: /Details/ })[0]);
    expect(screen.getByText("namespace.register")).toBeTruthy();
    expect(table.querySelector("pre")).toBeNull();
  });

  it("labels an event type it has no sentence for from the type, the type itself in Details", async () => {
    vi.mocked(api.listAuditLog).mockResolvedValueOnce({
      rows: [row("alice", '{"namespace":"team"}', "webhook.rotate")],
    });
    render(<Audit />);
    expect(await screen.findByText("Webhook rotate — team")).toBeTruthy();
    expect(screen.queryByText(/webhook\.rotate/)).toBeNull();
    fireEvent.click(screen.getByRole("button", { name: /Details/ }));
    expect(screen.getByText("webhook.rotate")).toBeTruthy();
  });

  it("builds a plain label from the type, with the group's dashboard name", () => {
    expect(eventLabel("memory.restore")).toBe("Memory restore");
    expect(eventLabel("grants.revoke")).toBe("Access revoke");
    expect(eventLabel("knowledge.source_add")).toBe("Library source add");
    expect(eventLabel("code.repo.add")).toBe("Repository add");
    expect(summarize("blacklist.add", {})).toBe("Added a guardrail pattern");
    expect(summarize("code.scip_ingest", { namespace: "code-acme", seq: 0, total_parts: 3 })).toBe(
      "Received part 1 of 3 of exact cross-file calls for code-acme",
    );
    expect(summarize("code.scip_ingest", {})).toBe("Received exact cross-file calls");
    expect(eventLabel("blacklist.custom")).toBe("Guardrail custom");
    expect(eventLabel("custom")).toBe("Other event");
  });

  // Fails when a run's record reads as a bare event name, a preview reads as a run, or a
  // record without its source counts does not say so.
  it("a withheld run row says Source counts withheld", () => {
    const run = { rule_id: "runbooks", revision: 3, dry_run: false, applied: 4 };
    expect(summarize("memory.copy_rule.run", { ...run, matched: 9 })).toBe("Ran copy rule runbooks");
    expect(summarize("memory.copy_rule.run", { ...run, source_counts: "withheld" })).toBe(
      "Ran copy rule runbooks. Source counts withheld",
    );
    expect(summarize("memory.copy_rule.run", { rule_id: "runbooks", dry_run: true, source_counts: "withheld" })).toBe(
      "Previewed copy rule runbooks. Source counts withheld",
    );
    // A record that does not say it wrote is a preview.
    expect(summarize("memory.copy_rule.run", { rule_id: "runbooks" })).toBe("Previewed copy rule runbooks");
  });

  it("shows the summary, not the raw event type, until Details opens", async () => {
    vi.mocked(api.listAuditLog).mockResolvedValueOnce({
      rows: [row("alice", '{"namespace":"team","visibility":"org"}')],
    });
    render(<Audit />);
    expect(await screen.findByText("Created namespace team (org)")).toBeTruthy();
    expect(screen.queryByText("namespace.register")).toBeNull();
    fireEvent.click(screen.getByRole("button", { name: /Details/ }));
    expect(screen.getByText("namespace.register")).toBeTruthy();
  });

  it("reads a hashed text value as no value", async () => {
    const hashed = '{"sha256":"ab12","chars":31}';
    vi.mocked(api.listAuditLog).mockResolvedValueOnce({
      rows: [
        row("alice", `{"memory_key":"k1","reason":${hashed}}`, "memory.delete"),
        row("bob", `{"memory_key":"k2","reason":"stale"}`, "memory.delete"),
        row("carol", `{"memory_key":"k3","outcome":${hashed}}`, "memory.outcome"),
      ],
    });
    render(<Audit />);
    expect(await screen.findByText('Deleted memory "k1"')).toBeTruthy();
    expect(screen.getByText('Deleted "k2" — stale')).toBeTruthy();
    expect(screen.getByText('Recorded outcome for "k3"')).toBeTruthy();
    expect(screen.queryByText(/object Object/)).toBeNull();
  });

  it("says when Loom retired memories on its own, and when one was restored", async () => {
    vi.mocked(api.listAuditLog).mockResolvedValueOnce({
      rows: [
        row("process:loom", '{"reason":"conflict_resolver","count":3,"retired":[]}', "memory.auto_supersede"),
        row("process:loom", '{"reason":"value_update","count":1,"retired":[]}', "memory.auto_supersede"),
        row("alice", '{"reason":"kept_in_review","count":2,"retired":[]}', "memory.auto_supersede"),
        row("alice", '{"memory_key":"user_city","memory_id":"m1"}', "memory.unsupersede"),
      ],
    });
    render(<Audit />);
    expect(
      await screen.findByText(
        "Loom retired 3 memories automatically (replaced by a later statement of the same attribute)",
      ),
    ).toBeTruthy();
    expect(screen.getByText("Loom retired 1 memory automatically (replaced by an updated value)")).toBeTruthy();
    expect(
      screen.getByText("Loom retired 2 memories automatically (replaced by a session memory kept in review)"),
    ).toBeTruthy();
    expect(screen.getByText('Restored "user_city" after it was retired')).toBeTruthy();
  });

  it("says when Loom kept memories a lower-standing source would have replaced", async () => {
    const refused = (count: number) =>
      `{"reason":"lower_standing_successor","path":"value_update","count":${count},"kept":[]}`;
    vi.mocked(api.listAuditLog).mockResolvedValueOnce({
      rows: [
        row("process:loom", refused(1), "memory.auto_supersede_refused"),
        row("process:loom", refused(2), "memory.auto_supersede_refused"),
      ],
    });
    render(<Audit />);
    expect(
      await screen.findByText(
        "Loom kept 1 memory that a lower-standing source would have replaced, and flagged it for review",
      ),
    ).toBeTruthy();
    expect(
      screen.getByText(
        "Loom kept 2 memories that a lower-standing source would have replaced, and flagged them for review",
      ),
    ).toBeTruthy();
  });

  it("describes a restates_flagged event", async () => {
    const flagged = (count: number) =>
      `{"memory_id":"s1","memory_key":"staging_deploy_day","count":${count},"flagged":[],"already":[]}`;
    vi.mocked(api.listAuditLog).mockResolvedValueOnce({
      rows: [
        row("process:loom", flagged(1), "memory.restates_flagged"),
        row("human:ana", flagged(3), "memory.restates_flagged"),
      ],
    });
    render(<Audit />);
    expect(
      await screen.findByText('Flagged 1 memory that restates the replaced value of "staging_deploy_day"'),
    ).toBeTruthy();
    expect(screen.getByText('Flagged 3 memories that restate the replaced value of "staging_deploy_day"')).toBeTruthy();
  });

  it("says what a decision's review did, and when its confirmation was shown anew", async () => {
    const reviewed = (action: string) => `{"memory_id":"m1","action":"${action}","participant":true}`;
    vi.mocked(api.listAuditLog).mockResolvedValueOnce({
      rows: [
        row("human:ana", reviewed("confirm"), "decision.review"),
        row("human:ben", reviewed("withdraw"), "decision.review"),
        row("human:ben", '{"memory_id":"m1","cause":"withdraw"}', "decision.review.projection"),
      ],
    });
    render(<Audit />);
    expect(await screen.findByText("Decision confirmed")).toBeTruthy();
    expect(screen.getByText("Confirmation withdrawn")).toBeTruthy();
    expect(screen.getByText("Confirmation shown on the decision updated")).toBeTruthy();
  });

  it("does not count a retirement the re-read could not confirm as done", async () => {
    const unsure = '{"memory_id":"m2","unconfirmed":"true"}';
    vi.mocked(api.listAuditLog).mockResolvedValueOnce({
      rows: [
        row(
          "process:loom",
          `{"reason":"newest_wins_contradiction","count":1,"retired":[${unsure}]}`,
          "memory.auto_supersede",
        ),
        row(
          "process:loom",
          `{"reason":"newest_wins_contradiction","count":3,"retired":[{"memory_id":"m1"},${unsure},{"memory_id":"m3"}]}`,
          "memory.auto_supersede",
        ),
      ],
    });
    render(<Audit />);
    expect(
      await screen.findByText(
        "Loom may have retired 1 memory automatically (replaced by a newer write (namespace policy))",
      ),
    ).toBeTruthy();
    expect(
      screen.getByText(
        "Loom retired 2 memories automatically (replaced by a newer write (namespace policy)), and may have retired 1 more",
      ),
    ).toBeTruthy();
  });
});

describe("Audit filter", () => {
  // The toolbar's live count is the one region that says it (ListToolbar); a second sr-only
  // status of the page's own said every count twice. While loading, the only status is
  // the table's skeleton.
  it("announces how many events it shows from the toolbar's live count alone", async () => {
    vi.mocked(api.listAuditLog).mockResolvedValueOnce({
      rows: [row("alice", "{}"), row("bob", "{}"), row("bob", "{}")],
    });
    render(<Audit />);
    const live = () =>
      document.querySelector<HTMLElement>('search[aria-label="Filter audit events"] [aria-live="polite"]');
    const region = live();
    expect(region).not.toBeNull();
    expect(screen.getAllByRole("status").map((s) => s.getAttribute("aria-label"))).toEqual(["Loading audit events"]);
    await waitFor(() => expect(region).toHaveTextContent("3 events"));
    expect(screen.queryAllByRole("status")).toEqual([]);
    await userEvent.setup().type(screen.getByRole("textbox", { name: "Filter audit events" }), "alice");
    expect(live()).toBe(region);
    expect(region).toHaveTextContent("1 of 3 loaded events match");
  });

  it("matches a word of the summary a row shows", async () => {
    vi.mocked(api.listAuditLog).mockResolvedValueOnce({
      rows: [row("alice", '{"namespace":"team"}'), row("bob", '{"namespace":"ops"}', "namespace.leave")],
    });
    render(<Audit />);
    await screen.findByText("Created namespace team (private)");
    await userEvent.setup().type(screen.getByRole("textbox", { name: "Filter audit events" }), "created");
    expect(screen.getByText("Created namespace team (private)")).toBeInTheDocument();
    expect(screen.queryByText("Left ops")).toBeNull();
  });

  it("still matches the event type, which only Details shows", async () => {
    vi.mocked(api.listAuditLog).mockResolvedValueOnce({
      rows: [row("alice", '{"namespace":"team"}'), row("bob", '{"namespace":"ops"}', "namespace.leave")],
    });
    render(<Audit />);
    await screen.findByText("Left ops");
    await userEvent.setup().type(screen.getByRole("textbox", { name: "Filter audit events" }), "namespace.leave");
    expect(screen.getByText("Left ops")).toBeInTheDocument();
    expect(screen.queryByText("Created namespace team (private)")).toBeNull();
  });

  it("counts the events at the end of the toolbar, and nowhere else", async () => {
    vi.mocked(api.listAuditLog).mockResolvedValueOnce({ rows: [row("alice", "{}"), row("bob", "{}")] });
    render(<Audit />);
    await screen.findAllByText("Created namespace (private)");
    const bar = document.querySelector<HTMLElement>('search[aria-label="Filter audit events"]');
    expect(bar).toHaveTextContent("2 events");
    expect(within(bar!).getByRole("textbox", { name: "Filter audit events" })).toBeInTheDocument();
  });
});

describe("Audit counts over a partial load", () => {
  it("counts the loaded events with a + and says a filter covers only those", async () => {
    vi.mocked(api.listAuditLog).mockResolvedValueOnce({
      rows: [row("alice", "{}"), row("bob", "{}")],
      next_cursor: "c1",
    });
    render(<Audit />);
    await screen.findAllByText("Created namespace (private)");
    const bar = document.querySelector<HTMLElement>('search[aria-label="Filter audit events"]');
    expect(bar).toHaveTextContent("2+ events");
    await userEvent.setup().type(screen.getByRole("textbox", { name: "Filter audit events" }), "carol");
    expect(await screen.findByText(/No loaded events match/)).toBeInTheDocument();
  });
});

describe("Audit failure", () => {
  it("says a failed read failed, with its request id and Retry, never 'No audit events'", async () => {
    vi.mocked(api.listAuditLog).mockRejectedValueOnce(
      new ApiError({ status: 503, message: "audit store down", requestId: "req-3" }),
    );
    render(<Audit />);
    expect(await screen.findByText("Couldn't load audit events")).toBeInTheDocument();
    expect(screen.getByText(/req-3/)).toBeInTheDocument();
    expect(screen.queryByText(/No audit events/)).toBeNull();
    vi.mocked(api.listAuditLog).mockResolvedValueOnce({ rows: [row("alice", '{"namespace":"team"}')] });
    fireEvent.click(screen.getByRole("button", { name: "Retry" }));
    expect(await screen.findByText(/Created namespace team/)).toBeInTheDocument();
  });

  it("says a failed erasures read failed, with Retry", async () => {
    vi.mocked(api.listErasures).mockRejectedValueOnce(new ApiError({ status: 500, message: "boom" }));
    render(<Audit />);
    fireEvent.mouseDown(screen.getByRole("tab", { name: /Erasures/ }));
    expect(await screen.findByText("Couldn't load erasures")).toBeInTheDocument();
    fireEvent.click(screen.getByRole("button", { name: "Retry" }));
    expect(await screen.findByText("No erasures yet")).toBeInTheDocument();
  });
});

describe("Audit exposure tab", () => {
  afterEach(() => useStore.setState({ whoami: null, myNamespaces: null }));
  const signIn = (role: "admin" | "writer") =>
    useStore.setState({
      whoami: { authenticated: true, subject: "alice", org: "dev", roles: ["writer"] },
      myNamespaces: [{ namespace: "ns1", role, status: "active" } as never],
    });

  it("shows a writer the tab with the role it needs, and reads nothing for it", async () => {
    signIn("writer");
    render(<Audit />);
    fireEvent.mouseDown(await screen.findByRole("tab", { name: /Exposure/ }));
    expect(await screen.findByText("Needs admin on ns1. An admin of it can grant that.")).toBeInTheDocument();
    expect(api.getExposureSummary).not.toHaveBeenCalled();
  });

  it("keeps the open tab when the role that reads it goes, and says what it needs", async () => {
    signIn("admin");
    render(<Audit />);
    fireEvent.mouseDown(await screen.findByRole("tab", { name: /Exposure/ }));
    await waitFor(() => expect(screen.getByRole("tab", { name: /Exposure/ })).toHaveAttribute("aria-selected", "true"));
    act(() => signIn("writer"));
    expect(await screen.findByText("Needs admin on ns1. An admin of it can grant that.")).toBeInTheDocument();
    expect(screen.getByRole("tab", { name: /Exposure/ })).toHaveAttribute("aria-selected", "true");
  });
});

describe("Audit table", () => {
  it("draws the first read as the table's header over a skeleton, marked busy", async () => {
    vi.mocked(api.listAuditLog).mockReturnValueOnce(new Promise(() => {}));
    render(<Audit />);
    const table = await screen.findByRole("table", { name: "Audit events" });
    expect(table).toHaveAttribute("aria-busy", "true");
    // The first read waits 300 ms before its loader shows, like every loader
    // (ui/LoadingSkeleton), under the header row already in place.
    expect(within(table).queryByText("Loading data")).toBeNull();
    expect(within(table).getByRole("status", { name: "Loading audit events" })).toBeInTheDocument();
  });

  it("draws the erasures' first read as the table's header over a skeleton", async () => {
    vi.mocked(api.listErasures).mockReturnValueOnce(new Promise(() => {}));
    render(<Audit />);
    fireEvent.mouseDown(screen.getByRole("tab", { name: /Erasures/ }));
    const table = await screen.findByRole("table", { name: "Erasures" });
    expect(within(table).queryByText("Loading data")).toBeNull();
    expect(within(table).getByRole("status", { name: "Loading erasures" })).toBeInTheDocument();
  });

  it("puts each event in a row under Event, By and When headers", async () => {
    vi.mocked(api.listAuditLog).mockResolvedValueOnce({
      rows: [row("alice", '{"namespace":"team","visibility":"org"}')],
    });
    render(<Audit />);
    await screen.findByText("Created namespace team (org)");
    const table = screen.getByRole("table", { name: "Audit events" });
    expect(
      within(table)
        .getAllByRole("columnheader")
        .map((h) => h.textContent),
    ).toEqual(["Event", "By", "When"]);
    const cells = within(within(table).getAllByRole("row")[1]).getAllByRole("cell");
    expect(cells[0]).toHaveTextContent("Created namespace team (org)");
    expect(cells[1]).toHaveTextContent("alice");
    expect(within(cells[2]).getByText("just now").tagName).toBe("TIME");
  });
});

// A namespace's history is longer than one read: "Load more" asks for the next, older page
// with the cursor the last one answered, and adds it under the rows already shown.
describe("Audit: older events", () => {
  it("loads the next page under the first, and stops at the last", async () => {
    vi.mocked(api.listAuditLog)
      .mockResolvedValueOnce({ rows: [row("alice", '{"namespace":"team","visibility":"org"}')], next_cursor: "c1" })
      .mockResolvedValueOnce({ rows: [row("bob", '{"namespace":"ops","visibility":"org"}')], next_cursor: null });
    render(<Audit />);
    await screen.findByText("Created namespace team (org)");
    fireEvent.click(screen.getByRole("button", { name: "Load more" }));
    expect(await screen.findByText("Created namespace ops (org)")).toBeTruthy();
    expect(screen.getByText("Created namespace team (org)")).toBeTruthy();
    expect(vi.mocked(api.listAuditLog).mock.calls[1][1]).toMatchObject({ cursor: "c1" });
    expect(screen.queryByRole("button", { name: "Load more" })).toBeNull();
  });

  // A namespace switch while an older page is in flight: the answer belongs to the old
  // namespace, so it is dropped, its request aborted, and the new list's button is idle.
  it("drops an older page that lands after the namespace changed", async () => {
    let land: (v: Awaited<ReturnType<typeof api.listAuditLog>>) => void = () => {};
    vi.mocked(api.listAuditLog)
      .mockResolvedValueOnce({ rows: [row("alice", '{"namespace":"team","visibility":"org"}')], next_cursor: "c1" })
      .mockImplementationOnce(() => new Promise((resolve) => (land = resolve)))
      .mockResolvedValueOnce({ rows: [row("carol", '{"namespace":"two","visibility":"org"}')], next_cursor: "c2" });
    render(<Audit />);
    await screen.findByText("Created namespace team (org)");
    fireEvent.click(screen.getByRole("button", { name: "Load more" }));
    const signal = vi.mocked(api.listAuditLog).mock.calls[1][1]?.signal;
    act(() => useStore.setState({ identity: { org: "dev", namespace: "ns2", agent: "loom-ui" } }));
    await screen.findByText("Created namespace two (org)");
    expect(signal?.aborted).toBe(true);
    await act(async () => land({ rows: [row("bob", '{"namespace":"ops","visibility":"org"}')], next_cursor: null }));
    expect(screen.queryByText("Created namespace ops (org)")).toBeNull();
    expect(screen.getByRole("button", { name: "Load more" })).not.toHaveAttribute("aria-busy");
  });

  // The button unmounts with the last page; focus goes to the first row it added, and stays
  // on the button while more remain.
  it("keeps focus on the button while more remain, then moves it to the first new row", async () => {
    vi.mocked(api.listAuditLog)
      .mockResolvedValueOnce({ rows: [row("alice", '{"namespace":"team","visibility":"org"}')], next_cursor: "c1" })
      .mockResolvedValueOnce({ rows: [row("bob", '{"namespace":"ops","visibility":"org"}')], next_cursor: "c2" })
      .mockResolvedValueOnce({ rows: [row("dave", '{"namespace":"last","visibility":"org"}')], next_cursor: null });
    render(<Audit />);
    await screen.findByText("Created namespace team (org)");
    const button = screen.getByRole("button", { name: "Load more" });
    button.focus();
    fireEvent.click(button);
    await screen.findByText("Created namespace ops (org)");
    await waitFor(() => expect(document.activeElement).toBe(screen.getByRole("button", { name: "Load more" })));
    fireEvent.click(screen.getByRole("button", { name: "Load more" }));
    await screen.findByText("Created namespace last (org)");
    await waitFor(() =>
      expect(document.activeElement).toBe(screen.getByText("Created namespace last (org)").closest("tr")),
    );
  });

  // The reader moved on while the last page read: the focus stays where they put it.
  it("leaves the focus where the reader moved it while the last page read", async () => {
    let answer: (v: { rows: AuditEntry[]; next_cursor: null }) => void = () => {};
    vi.mocked(api.listAuditLog)
      .mockResolvedValueOnce({ rows: [row("alice", '{"namespace":"team","visibility":"org"}')], next_cursor: "c1" })
      .mockImplementationOnce(() => new Promise((r) => (answer = r)));
    render(<Audit />);
    await screen.findByText("Created namespace team (org)");
    const button = screen.getByRole("button", { name: "Load more" });
    button.focus();
    fireEvent.click(button);
    const filter = screen.getByRole("textbox", { name: "Filter audit events" });
    filter.focus();
    await act(async () =>
      answer({ rows: [row("dave", '{"namespace":"last","visibility":"org"}')], next_cursor: null }),
    );
    await screen.findByText("Created namespace last (org)");
    expect(filter).toHaveFocus();
  });

  // The last page holds only system events, hidden by default: no new row to focus, so the
  // focus goes to the last row shown rather than falling to the page.
  it("moves focus to the last row shown when every row of the last page is hidden", async () => {
    const system: AuditEntry = { ...row("worker", "{}"), event_type: "worker.failed" };
    vi.mocked(api.listAuditLog)
      .mockResolvedValueOnce({ rows: [row("alice", '{"namespace":"team","visibility":"org"}')], next_cursor: "c1" })
      .mockResolvedValueOnce({ rows: [system, system], next_cursor: null });
    render(<Audit />);
    await screen.findByText("Created namespace team (org)");
    const button = screen.getByRole("button", { name: "Load more" });
    button.focus();
    fireEvent.click(button);
    await waitFor(() => expect(screen.queryByRole("button", { name: "Load more" })).toBeNull());
    await waitFor(() =>
      expect(document.activeElement).toBe(screen.getByText("Created namespace team (org)").closest("tr")),
    );
  });
});

// The calls the page made, as the options `listAuditLog` took.
const sent = () => vi.mocked(api.listAuditLog).mock.calls.map((c) => c[1] ?? {});
const lastSent = () => sent()[sent().length - 1];
const toolbar = () => document.querySelector<HTMLElement>('search[aria-label="Filter audit events"]') as HTMLElement;
const signIn = (whoami: Partial<api.WhoAmI> = {}) =>
  useStore.setState({ whoami: { authenticated: true, subject: "alice", org: "dev", roles: ["writer"], ...whoami } });
const at = (address: string) => window.history.replaceState(null, "", address);
const period = () => screen.getByRole("group", { name: "Time window" });
/** How many days back a sent `since` reaches, to the minute. */
const daysBack = (since: unknown) => Math.round((Date.now() - new Date(String(since)).getTime()) / 60_000) / (24 * 60);

// The actor, the event type and the period are the server's filters: each change is a new
// first read, and the browser never drops a row by its actor.
describe("Audit: filters the server applies", () => {
  // Fails when the page filters the loaded rows by actor: events past the first page and
  // the caller's memory writes, whose actor is `human:<subject>`, would never match.
  it("Only my actions asks the server for both spellings of the caller, from the first page", async () => {
    signIn();
    vi.mocked(api.listAuditLog)
      .mockResolvedValueOnce({ rows: [row("bob", '{"namespace":"team"}')], next_cursor: "c1" })
      .mockResolvedValueOnce({ rows: [row("human:alice", '{"memory_key":"k"}', "memory.set")] });
    render(<Audit />);
    await screen.findByText("Created namespace team (private)");
    fireEvent.click(screen.getByRole("checkbox", { name: "Only my actions" }));
    expect(await screen.findByText('Saved memory "k"')).toBeInTheDocument();
    expect(sent()).toHaveLength(2);
    expect(sent()[1]).toMatchObject({ actor: ["alice", "human:alice"] });
    expect(sent()[1]).not.toHaveProperty("cursor");
    expect(within(screen.getByRole("table", { name: "Audit events" })).getByText("human:alice")).toBeInTheDocument();
    expect(screen.queryByText("Created namespace team (private)")).toBeNull();
  });

  // Fails when the second spelling is always `human:`: a service account's memory writes
  // are recorded as `process:<subject>`.
  it("a service account's second spelling is process:", async () => {
    signIn({ subject: "bot", is_service_account: true });
    render(<Audit />);
    fireEvent.click(await screen.findByRole("checkbox", { name: "Only my actions" }));
    await waitFor(() => expect(lastSent()).toMatchObject({ actor: ["bot", "process:bot"] }));
  });

  // Fails when an older page drops a filter or moves the period's start: the list would
  // mix rows of two questions.
  it("Load more keeps the filters and the period's start", async () => {
    signIn();
    at("/admin/activity?period=30&actor=human%3Aana&event=memory.set");
    vi.mocked(api.listAuditLog)
      .mockResolvedValueOnce({ rows: [row("human:ana", '{"memory_key":"a"}', "memory.set")], next_cursor: "c1" })
      .mockResolvedValueOnce({ rows: [row("human:ana", '{"memory_key":"b"}', "memory.set")], next_cursor: null });
    render(<Audit />);
    await screen.findByText('Saved memory "a"');
    fireEvent.click(screen.getByRole("button", { name: "Load more" }));
    await screen.findByText('Saved memory "b"');
    const [first, second] = sent();
    expect(first).toMatchObject({ actor: ["human:ana"], event_type: "memory.set" });
    expect(second).toMatchObject({
      cursor: "c1",
      actor: ["human:ana"],
      event_type: "memory.set",
      since: first.since,
      limit: 100,
    });
  });

  // Fails when the button filters in the browser, leaves the checkbox ticked beside the
  // chip, or offers a filter the op refuses (an empty actor).
  it("Only this actor in a row's Details sets a chip and unticks Only my actions", async () => {
    signIn();
    vi.mocked(api.listAuditLog).mockResolvedValue({
      rows: [row("human:ana", '{"memory_key":"a"}', "memory.set"), row("", '{"memory_key":"b"}', "memory.set")],
    });
    render(<Audit />);
    fireEvent.click(await screen.findByRole("checkbox", { name: "Only my actions" }));
    await waitFor(() => expect(sent()).toHaveLength(2));
    await screen.findByText('Saved memory "a"');
    const details = screen.getAllByRole("button", { name: /Details/ });
    fireEvent.click(details[1]);
    // A row with no actor offers the event type alone.
    expect(screen.queryByRole("button", { name: "Only this actor" })).toBeNull();
    expect(screen.getByRole("button", { name: "Only this event type" })).toBeInTheDocument();
    fireEvent.click(details[1]);
    fireEvent.click(details[0]);
    fireEvent.click(screen.getByRole("button", { name: "Only this actor" }));
    await waitFor(() => expect(sent()).toHaveLength(3));
    expect(lastSent()).toMatchObject({ actor: ["human:ana"] });
    expect(within(toolbar()).getByText("Actor: human:ana")).toBeInTheDocument();
    const remove = within(toolbar()).getByRole("button", { name: "Remove filter: actor human:ana" });
    // The button pressed leaves with its row: focus is on the chip's Remove button.
    expect(remove).toHaveFocus();
    expect(window.location.search).toBe("?actor=human%3Aana");
    expect(screen.getByRole("checkbox", { name: "Only my actions" })).not.toBeChecked();
    // The chip names that actor: its rows do not offer the filter again.
    await screen.findByText('Saved memory "a"');
    fireEvent.click(screen.getAllByRole("button", { name: /Details/ })[0]);
    expect(screen.queryByRole("button", { name: "Only this actor" })).toBeNull();
  });

  // Fails when the chip and the checkbox are both in force: the list would be of two
  // actor filters while the server took one.
  it("ticking Only my actions removes the actor chip", async () => {
    signIn();
    at("/admin/activity?actor=human%3Aana");
    render(<Audit />);
    await waitFor(() => expect(lastSent()).toMatchObject({ actor: ["human:ana"] }));
    fireEvent.click(screen.getByRole("checkbox", { name: "Only my actions" }));
    await waitFor(() => expect(lastSent()).toMatchObject({ actor: ["alice", "human:alice"] }));
    expect(window.location.search).toBe("");
    expect(screen.queryByText("Actor: human:ana")).toBeNull();
    expect(screen.getByRole("checkbox", { name: "Only my actions" })).toBeChecked();
  });

  // Fails when the chip shows the raw type, or the read sends the label.
  it("Only this event type sets a chip and sends the exact type", async () => {
    vi.mocked(api.listAuditLog).mockResolvedValue({
      rows: [row("alice", '{"memory_key":"k1"}', "memory.delete"), row("bob", '{"namespace":"team"}')],
    });
    render(<Audit />);
    await screen.findByText('Deleted memory "k1"');
    fireEvent.click(screen.getAllByRole("button", { name: /Details/ })[0]);
    fireEvent.click(screen.getByRole("button", { name: "Only this event type" }));
    await waitFor(() => expect(lastSent()).toMatchObject({ event_type: "memory.delete" }));
    expect(within(toolbar()).getByText("Event: Memory delete")).toBeInTheDocument();
    expect(within(toolbar()).getByRole("button", { name: "Remove filter: event Memory delete" })).toHaveFocus();
    expect(window.location.search).toBe("?event=memory.delete");
    // The chip names that type: its rows do not offer the filter again.
    await screen.findByText('Deleted memory "k1"');
    fireEvent.click(screen.getAllByRole("button", { name: /Details/ })[0]);
    expect(screen.queryByRole("button", { name: "Only this event type" })).toBeNull();
    expect(screen.getByRole("button", { name: "Only this actor" })).toBeInTheDocument();
  });

  it("removing a chip reads again without it", async () => {
    at("/admin/activity?actor=alice&event=memory.set");
    render(<Audit />);
    await waitFor(() => expect(lastSent()).toMatchObject({ actor: ["alice"], event_type: "memory.set" }));
    fireEvent.click(screen.getByRole("button", { name: "Remove filter: actor alice" }));
    await waitFor(() => expect(sent()).toHaveLength(2));
    expect(lastSent()).not.toHaveProperty("actor");
    expect(lastSent()).toMatchObject({ event_type: "memory.set" });
    expect(window.location.search).toBe("?event=memory.set");
    fireEvent.click(screen.getByRole("button", { name: "Remove filter: event Memory set" }));
    await waitFor(() => expect(sent()).toHaveLength(3));
    expect(lastSent()).not.toHaveProperty("event_type");
    expect(window.location.search).toBe("");
  });

  // Fails when the period is fixed at seven days, or a choice is lost on a reload.
  it("the period buttons set since and the address", async () => {
    render(<Audit />);
    await waitFor(() => expect(sent()).toHaveLength(1));
    expect(daysBack(sent()[0].since)).toBe(7);
    fireEvent.click(within(period()).getByRole("button", { name: "30 days" }));
    await waitFor(() => expect(sent()).toHaveLength(2));
    expect(daysBack(sent()[1].since)).toBe(30);
    expect(window.location.search).toBe("?period=30");
    fireEvent.click(within(period()).getByRole("button", { name: "7 days" }));
    await waitFor(() => expect(sent()).toHaveLength(3));
    expect(daysBack(sent()[2].since)).toBe(7);
    expect(window.location.search).toBe("");
  });

  // Fails when the answer to the filter left lands under the new one.
  it("a new read aborts the one before", async () => {
    let land: (v: Awaited<ReturnType<typeof api.listAuditLog>>) => void = () => {};
    vi.mocked(api.listAuditLog)
      .mockImplementationOnce(() => new Promise((resolve) => (land = resolve)))
      .mockResolvedValueOnce({ rows: [row("bob", '{"namespace":"ops"}')] });
    render(<Audit />);
    await waitFor(() => expect(sent()).toHaveLength(1));
    fireEvent.click(within(period()).getByRole("button", { name: "90 days" }));
    await screen.findByText("Created namespace ops (private)");
    expect(sent()[0].signal?.aborted).toBe(true);
    expect(daysBack(sent()[1].since)).toBe(90);
    await act(async () => land({ rows: [row("alice", '{"namespace":"late"}')] }));
    expect(screen.queryByText("Created namespace late (private)")).toBeNull();
  });

  // An answer of the read before can land while the filter change is applied (the same
  // turn as the press) or after the new read started. Either way it belongs to the filter
  // left: it draws no row, no cursor and no error under the new one.
  describe.each([
    ["after the new read started", false],
    ["in the turn the filter changed", true],
  ])("an answer of the filter left that lands %s", (_when, sameTurn) => {
    /** Press "30 days", and let `late` land in the same turn or once the new rows are drawn. */
    const changeFilter = async (late: () => void) => {
      const press = () => fireEvent.click(within(period()).getByRole("button", { name: "30 days" }));
      if (sameTurn) {
        await act(async () => {
          press();
          late();
        });
        await screen.findByText("Created namespace two (private)");
      } else {
        press();
        await screen.findByText("Created namespace two (private)");
        await act(async () => late());
      }
    };

    // Fails when an older page of the filter left is added under the new one.
    it("drops an older page", async () => {
      let land: (v: Awaited<ReturnType<typeof api.listAuditLog>>) => void = () => {};
      vi.mocked(api.listAuditLog)
        .mockResolvedValueOnce({ rows: [row("alice", '{"namespace":"one"}')], next_cursor: "c1" })
        .mockImplementationOnce(() => new Promise((resolve) => (land = resolve)))
        .mockResolvedValueOnce({ rows: [row("bob", '{"namespace":"two"}')], next_cursor: "c2" });
      render(<Audit />);
      await screen.findByText("Created namespace one (private)");
      fireEvent.click(screen.getByRole("button", { name: "Load more" }));
      await waitFor(() => expect(sent()).toHaveLength(2));
      await changeFilter(() => land({ rows: [row("carol", '{"namespace":"late"}')], next_cursor: null }));
      expect(sent()[1].signal?.aborted).toBe(true);
      expect(daysBack(sent()[2].since)).toBe(30);
      expect(screen.queryByText("Created namespace late (private)")).toBeNull();
      expect(screen.queryByText("Created namespace one (private)")).toBeNull();
      // The new list keeps its own cursor, and its button is idle.
      expect(screen.getByRole("button", { name: "Load more" })).not.toHaveAttribute("aria-busy");
      expect(toolbar()).toHaveTextContent("1+ events");
    });

    // Fails when the failure of the read before is drawn over the rows of the new one.
    it("draws no error of a first page that failed", async () => {
      let fail: (e: unknown) => void = () => {};
      vi.mocked(api.listAuditLog)
        .mockImplementationOnce(() => new Promise((_resolve, reject) => (fail = reject)))
        .mockResolvedValueOnce({ rows: [row("bob", '{"namespace":"two"}')] });
      render(<Audit />);
      await waitFor(() => expect(sent()).toHaveLength(1));
      await changeFilter(() => fail(new ApiError({ status: 503, message: "audit store down" })));
      expect(screen.queryByText("Couldn't load audit events")).toBeNull();
      expect(screen.getByText("Created namespace two (private)")).toBeInTheDocument();
      expect(toolbar()).toHaveTextContent("1 event");
    });
  });

  it("an unknown period in the address reads as 7 days", async () => {
    at("/admin/activity?period=365");
    render(<Audit />);
    await waitFor(() => expect(sent()).toHaveLength(1));
    expect(daysBack(sent()[0].since)).toBe(7);
    expect(within(period()).getByRole("button", { name: "7 days" })).toHaveAttribute("aria-pressed", "true");
  });

  // Fails when the page starts on its defaults and reads the address after: a copied link
  // would show seven days of every actor first.
  it("the address opens the page on its period, actor and event", async () => {
    at("/admin/activity?period=30&actor=alice&event=memory.set");
    render(<Audit />);
    await waitFor(() => expect(sent()).toHaveLength(1));
    expect(sent()[0]).toMatchObject({ actor: ["alice"], event_type: "memory.set" });
    expect(daysBack(sent()[0].since)).toBe(30);
    expect(within(toolbar()).getByText("Actor: alice")).toBeInTheDocument();
    expect(within(toolbar()).getByText("Event: Memory set")).toBeInTheDocument();
    // An empty value reads as no filter.
    cleanup();
    vi.mocked(api.listAuditLog).mockClear();
    at("/admin/activity?actor=&event=");
    render(<Audit />);
    await waitFor(() => expect(sent()).toHaveLength(1));
    expect(sent()[0]).not.toHaveProperty("actor");
    expect(sent()[0]).not.toHaveProperty("event_type");
    expect(screen.queryByRole("button", { name: /Remove filter/ })).toBeNull();
  });
});

describe("Audit: states under a filter", () => {
  // Fails when no rows under a filter reads as an empty log, or Clear filters leaves a
  // filter in force.
  it("a filtered read with no rows offers Clear filters, which drops the chips and the checkbox", async () => {
    signIn();
    at("/admin/activity?period=30&actor=nobody&event=memory.set");
    render(<Audit />);
    expect(await screen.findByText("No events match the filters in force")).toBeInTheDocument();
    expect(screen.queryByText(/No audit events/)).toBeNull();
    vi.mocked(api.listAuditLog).mockResolvedValueOnce({ rows: [row("bob", '{"namespace":"ops"}')] });
    fireEvent.click(screen.getByRole("button", { name: "Clear filters" }));
    expect(await screen.findByText("Created namespace ops (private)")).toBeInTheDocument();
    expect(lastSent()).not.toHaveProperty("actor");
    expect(lastSent()).not.toHaveProperty("event_type");
    // The period bounds the read and stays.
    expect(window.location.search).toBe("?period=30");
    expect(daysBack(lastSent().since)).toBe(30);
    expect(screen.getByRole("checkbox", { name: "Only my actions" })).not.toBeChecked();
    expect(screen.getByRole("checkbox", { name: "Include system events" })).toBeChecked();
  });

  it("Clear filters unticks Only my actions when it is the filter that matched nothing", async () => {
    signIn();
    render(<Audit />);
    fireEvent.click(await screen.findByRole("checkbox", { name: "Only my actions" }));
    expect(await screen.findByText("No events match the filters in force")).toBeInTheDocument();
    fireEvent.click(screen.getByRole("button", { name: "Clear filters" }));
    await waitFor(() => expect(sent()).toHaveLength(3));
    expect(lastSent()).not.toHaveProperty("actor");
    expect(screen.getByRole("checkbox", { name: "Only my actions" })).not.toBeChecked();
  });

  it("an empty period is the empty state, named by its period", async () => {
    at("/admin/activity?period=30");
    render(<Audit />);
    expect(await screen.findByText("No audit events in the last 30 days.")).toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "Clear filters" })).toBeNull();
  });

  // Fails when the filters leave with the rows: a filter the server refused could not be
  // removed, and Retry would ask another question.
  it("a failed read keeps the filters in the toolbar", async () => {
    signIn();
    at("/admin/activity?actor=alice");
    vi.mocked(api.listAuditLog).mockRejectedValueOnce(new ApiError({ status: 422, message: "actor too long" }));
    render(<Audit />);
    expect(await screen.findByText("Couldn't load audit events")).toBeInTheDocument();
    expect(within(toolbar()).getByRole("button", { name: "Remove filter: actor alice" })).toBeInTheDocument();
    expect(within(toolbar()).getByRole("group", { name: "Time window" })).toBeInTheDocument();
    expect(within(toolbar()).getByRole("checkbox", { name: "Only my actions" })).toBeInTheDocument();
    expect(within(toolbar()).getByRole("checkbox", { name: "Include system events" })).toBeInTheDocument();
    fireEvent.click(screen.getByRole("button", { name: "Retry" }));
    await waitFor(() => expect(sent()).toHaveLength(2));
    expect(sent()[1]).toMatchObject({ actor: ["alice"], limit: 100 });
    expect(daysBack(sent()[1].since)).toBe(7);
  });

  // Fails when the page claims a filter the server did not apply: by hiding it, by
  // filtering in the browser, or by reading again.
  it("a server that ignored the actor filter is named, and its rows are drawn as answered", async () => {
    signIn();
    const NOTE = "This server is a release behind and ignored the actor filter. The list shows every actor.";
    vi.mocked(api.listAuditLog)
      .mockResolvedValueOnce({ rows: [row("alice", '{"namespace":"one"}')] })
      .mockResolvedValueOnce({
        rows: [row("alice", '{"namespace":"one"}'), row("bob", '{"namespace":"two"}')],
        ignored_args: ["actor"],
      });
    render(<Audit />);
    await screen.findByText("Created namespace one (private)");
    expect(screen.queryByText(NOTE)).toBeNull();
    fireEvent.click(screen.getByRole("checkbox", { name: "Only my actions" }));
    const note = await screen.findByText(NOTE);
    expect(note.closest('[role="status"]')).not.toBeNull();
    expect(screen.getByText("Created namespace one (private)")).toBeInTheDocument();
    expect(screen.getByText("Created namespace two (private)")).toBeInTheDocument();
    expect(screen.getByRole("checkbox", { name: "Only my actions" })).toBeChecked();
    expect(sent()).toHaveLength(2);
    // The next first read clears the note.
    fireEvent.click(screen.getByRole("checkbox", { name: "Only my actions" }));
    await waitFor(() => expect(sent()).toHaveLength(3));
    await waitFor(() => expect(screen.queryByText(NOTE)).toBeNull());
  });

  it("an older page that names the ignored actor filter turns the note on", async () => {
    at("/admin/activity?actor=alice");
    vi.mocked(api.listAuditLog)
      .mockResolvedValueOnce({ rows: [row("alice", '{"namespace":"one"}')], next_cursor: "c1" })
      .mockResolvedValueOnce({ rows: [row("bob", '{"namespace":"two"}')], ignored_args: ["actor"] });
    render(<Audit />);
    await screen.findByText("Created namespace one (private)");
    expect(screen.queryByText(/ignored the actor filter/)).toBeNull();
    fireEvent.click(screen.getByRole("button", { name: "Load more" }));
    expect(await screen.findByText(/ignored the actor filter/)).toBeInTheDocument();
    expect(screen.getByText("Created namespace two (private)")).toBeInTheDocument();
  });

  it("an empty answer that names the ignored actor filter is the empty state, not the filtered one", async () => {
    at("/admin/activity?actor=alice");
    vi.mocked(api.listAuditLog).mockResolvedValueOnce({ rows: [], ignored_args: ["actor"] });
    render(<Audit />);
    expect(await screen.findByText("No audit events in the last 7 days.")).toBeInTheDocument();
    expect(screen.getByText(/ignored the actor filter/)).toBeInTheDocument();
    expect(screen.queryByText("No events match the filters in force")).toBeNull();
  });
});

describe("Audit: what the loaded rows cover", () => {
  // Fails when the box reads as a search of the log: it covers the loaded rows only.
  it("the text box counts the loaded rows it matched and asks the server nothing", async () => {
    vi.mocked(api.listAuditLog).mockResolvedValueOnce({
      rows: [row("alice", "{}"), row("bob", "{}"), row("bob", "{}")],
    });
    render(<Audit />);
    await screen.findAllByText("Created namespace (private)");
    const box = screen.getByRole("textbox", { name: "Filter audit events" });
    expect(box).toHaveAttribute("placeholder", "Filter the loaded events");
    await userEvent.setup().type(box, "alice");
    expect(toolbar()).toHaveTextContent("1 of 3 loaded events match");
    expect(sent()).toHaveLength(1);
  });

  it("says how far the loaded rows reach beside Load more", async () => {
    vi.mocked(api.listAuditLog)
      .mockResolvedValueOnce({ rows: [row("alice", "{}"), row("bob", "{}")], next_cursor: "c1" })
      .mockResolvedValueOnce({ rows: [row("carol", "{}")], next_cursor: null });
    render(<Audit />);
    expect(
      await screen.findByText("Showing the newest 2 events of the last 7 days. Load more to look further back."),
    ).toBeInTheDocument();
    fireEvent.click(screen.getByRole("button", { name: "Load more" }));
    await waitFor(() => expect(screen.queryByRole("button", { name: "Load more" })).toBeNull());
    // The last page is loaded: nothing is further back.
    expect(screen.queryByText(/Showing the newest/)).toBeNull();
  });

  it("reads '1 event' for one loaded row, in the chosen period", async () => {
    at("/admin/activity?period=90");
    vi.mocked(api.listAuditLog).mockResolvedValueOnce({ rows: [row("alice", "{}")], next_cursor: "c1" });
    render(<Audit />);
    expect(
      await screen.findByText("Showing the newest 1 event of the last 90 days. Load more to look further back."),
    ).toBeInTheDocument();
  });

  // Fails when the page reads "the newest 0 events" over a page of hidden system events.
  it("draws no sentence over a page of hidden system events, and keeps Load more", async () => {
    const system: AuditEntry = { ...row("worker", "{}"), event_type: "worker.failed" };
    vi.mocked(api.listAuditLog).mockResolvedValueOnce({ rows: [system, system], next_cursor: "c1" });
    render(<Audit />);
    expect(await screen.findByRole("button", { name: "Load more" })).toBeInTheDocument();
    expect(screen.queryByText(/Showing the newest/)).toBeNull();
    expect(screen.getByText(/No loaded events match/)).toBeInTheDocument();
  });
});

describe("Audit: a row's namespace and request", () => {
  // Fails when an org-wide reader cannot tell which namespace a row is from, or when a
  // namespace reader is shown a column that repeats one name.
  it("an org-wide reader gets a Namespace column, a namespace reader none", async () => {
    const FIELDS = ["ts", "event_type", "actor", "subject", "namespace", "request_id"];
    const answer = {
      rows: [
        { ...row("alice", '{"namespace":"team"}'), namespace: "team-alerts" },
        { ...row("bob", '{"namespace":"ops"}'), namespace: "" },
      ],
    };
    signIn({ roles: ["org_admin"] });
    vi.mocked(api.listAuditLog).mockResolvedValue(answer);
    render(<Audit />);
    await screen.findByText("Created namespace team (private)");
    const headers = () =>
      within(screen.getByRole("table", { name: "Audit events" }))
        .getAllByRole("columnheader")
        .map((h) => h.textContent);
    expect(headers()).toEqual(["Event", "Namespace", "By", "When"]);
    const rowsOf = () => within(screen.getByRole("table", { name: "Audit events" })).getAllByRole("row");
    expect(within(rowsOf()[1]).getAllByRole("cell")[1]).toHaveTextContent("team-alerts");
    expect(within(rowsOf()[2]).getAllByRole("cell")[1]).toHaveTextContent("—");
    expect(sent()[0].fields).toEqual(FIELDS);
    expect(vi.mocked(api.listAuditLog).mock.calls[0][0]).toEqual({ org: "dev" });

    cleanup();
    vi.mocked(api.listAuditLog).mockClear();
    signIn();
    render(<Audit />);
    await screen.findByText("Created namespace team (private)");
    expect(headers()).toEqual(["Event", "By", "When"]);
    expect(screen.queryByText("team-alerts")).toBeNull();
    expect(sent()[0].fields).toEqual(FIELDS);
    expect(vi.mocked(api.listAuditLog).mock.calls[0][0]).toEqual({ org: "dev", namespace: "ns1" });
  });

  it("Details shows the request id with a copy button, and no line without one", async () => {
    vi.mocked(api.listAuditLog).mockResolvedValueOnce({
      rows: [{ ...row("alice", '{"namespace":"team"}'), request_id: "req-7f3a" }, row("bob", '{"namespace":"ops"}')],
    });
    render(<Audit />);
    await screen.findByText("Created namespace team (private)");
    const [first, second] = screen.getAllByRole("button", { name: /Details/ });
    fireEvent.click(second);
    expect(screen.queryByText(/Request/)).toBeNull();
    expect(screen.queryByRole("button", { name: "Copy the request id" })).toBeNull();
    fireEvent.click(first);
    expect(screen.getByText("req-7f3a")).toHaveClass("font-mono");
    expect(screen.getByText("req-7f3a").parentElement).toHaveTextContent("Request req-7f3a");
    expect(screen.getByRole("button", { name: "Copy the request id" })).toHaveTextContent("Copy");
  });

  /** The link beside a request id in an open Details, as the page it opens and its query. */
  const requestLinks = () =>
    screen.queryAllByRole("link", { name: "What this request served" }).map((link) => {
      const to = new URL(link.getAttribute("href") ?? "", window.location.origin);
      return [to.pathname, Object.fromEntries(to.searchParams)];
    });

  // Fails when the id of a row of the page's namespace is text alone, or its link opens
  // another page, another namespace or another request.
  it("the request id links to what the request served", async () => {
    vi.mocked(api.listAuditLog).mockResolvedValueOnce({
      rows: [{ ...row("alice", '{"namespace":"team"}'), namespace: "ns1", request_id: "req-7f3a" }],
    });
    render(<Audit />);
    await screen.findByText("Created namespace team (private)");
    fireEvent.click(screen.getByRole("button", { name: /Details/ }));
    expect(requestLinks()).toEqual([["/runs", { namespace: "ns1", request: "req-7f3a" }]]);
  });

  // Fails when a request of another namespace gets a link: the Runs page would read it in
  // the page's namespace and say it served nothing.
  it("a row of another namespace, and a row with none, show the request id and no link", async () => {
    signIn({ roles: ["org_admin"] });
    vi.mocked(api.listAuditLog).mockResolvedValueOnce({
      rows: [
        { ...row("alice", '{"namespace":"team"}'), namespace: "team-alerts", request_id: "req-other" },
        { ...row("bob", '{"namespace":"ops"}'), namespace: "", request_id: "req-none" },
        { ...row("carol", '{"namespace":"docs"}'), request_id: "req-absent" },
      ],
    });
    render(<Audit />);
    await screen.findByText("Created namespace team (private)");
    for (const details of screen.getAllByRole("button", { name: /Details/ })) fireEvent.click(details);
    for (const id of ["req-other", "req-none", "req-absent"]) expect(screen.getByText(id)).toHaveClass("font-mono");
    expect(screen.getAllByRole("button", { name: "Copy the request id" })).toHaveLength(3);
    expect(requestLinks()).toEqual([]);
  });
});

// The server counts the audit rows a process could not write and lists the problem on
// `/v1/health`; the one page whose list may be short says so.
describe("Audit: the incomplete-log notice", () => {
  const DROPPED = {
    code: "audit_writes_dropped",
    severity: "warn",
    message: "3 audit rows could not be written by this process (memory.set).",
    fix: "Check the audit table's inserts.",
  };
  const FIRST = "This log may be incomplete.";
  const SECOND = "Some audit events could not be written, so they may be missing from this list.";
  const THIRD = "The problem notice on this page says what to do.";
  /** The page's notice: the status that holds its first sentence. */
  const notice = async () => (await screen.findByText(FIRST)).closest<HTMLElement>('[role="status"]') as HTMLElement;
  const both = () => (
    <>
      <ProblemsBanner />
      <Audit />
    </>
  );

  // Fails when the notice repeats the server's count, which names no tenant: the page
  // cannot know that this list is the one missing a row.
  it("the incomplete-log notice shows while health lists audit_writes_dropped, with no figure", async () => {
    health.read.mockResolvedValue({ status: "ok", problems: [DROPPED] });
    render(both());
    const status = await notice();
    await waitFor(() => expect(status).toHaveTextContent(`${FIRST} ${SECOND} ${THIRD}`));
    expect(status.textContent).not.toMatch(/\d/);
    // Above the toolbar.
    expect(status.compareDocumentPosition(toolbar()) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
  });

  // Fails when the page points at a notice that is not on it: dismissed, never drawn, or
  // drawn from an answer that did not list the problem.
  it("the notice points at the problem notice only while that draws the problem", async () => {
    health.read.mockResolvedValue({ status: "ok", problems: [DROPPED] });
    render(both());
    const status = await notice();
    await waitFor(() => expect(status).toHaveTextContent(THIRD));
    fireEvent.click(screen.getByRole("button", { name: "Dismiss for this session" }));
    expect(status).not.toHaveTextContent(THIRD);
    expect(status).toHaveTextContent(`${FIRST} ${SECOND}`);

    // The banner's read, the first effect to run, found no problem; the page's read did.
    cleanup();
    sessionStorage.clear();
    health.read.mockReset();
    health.read.mockResolvedValueOnce({ status: "ok", problems: [] }).mockResolvedValue({
      status: "ok",
      problems: [DROPPED],
    });
    render(both());
    expect((await notice()).textContent).toBe(`${FIRST} ${SECOND}`);
    expect(screen.queryByTestId("problems-banner")).toBeNull();

    // No banner on the page.
    cleanup();
    health.read.mockReset();
    health.read.mockResolvedValue({ status: "ok", problems: [DROPPED] });
    render(<Audit />);
    expect((await notice()).textContent).toBe(`${FIRST} ${SECOND}`);
  });

  it("no notice without the problem, on a failed health read, or outside the Events tab", async () => {
    const settled = async () => {
      await screen.findByText("No audit events in the last 7 days.");
      await act(async () => {});
    };
    render(<Audit />);
    await settled();
    expect(screen.queryByText(FIRST)).toBeNull();

    cleanup();
    health.read.mockRejectedValue(new Error("health timed out"));
    render(<Audit />);
    await settled();
    expect(screen.queryByText(FIRST)).toBeNull();

    cleanup();
    health.read.mockReset();
    health.read.mockResolvedValue({ status: "ok", problems: [{ ...DROPPED, code: "fake_llm" }] });
    render(<Audit />);
    await settled();
    expect(screen.queryByText(FIRST)).toBeNull();

    cleanup();
    health.read.mockResolvedValue({ status: "ok", problems: [DROPPED] });
    render(<Audit />);
    await notice();
    fireEvent.mouseDown(screen.getByRole("tab", { name: /Erasures/ }));
    await screen.findByText("No erasures yet");
    expect(screen.queryByText(FIRST)).toBeNull();
  });
});
