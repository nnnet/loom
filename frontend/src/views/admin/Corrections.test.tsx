import { act, cleanup, render, screen, waitFor, within } from "../../test/rtl";
import userEvent from "@testing-library/user-event";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import type { MyNamespaceEntry, WhoAmI } from "../../api";
import type { CorrectionDetail, CorrectionRow } from "../../api/corrections";
import { resetNamespaceRoleCache } from "../../lib/namespaceRole";
import { useStore } from "../../lib/state";
import { axeViolations } from "../../test/axe";
import { CorrectionsPanel } from "./Corrections";
import { ReviewQueue } from "./ReviewQueue";

// The Review queue's Corrections tab: the requests it lists and filters with, what a row
// says, the open correction in the address, Cancel, and what the tab shows to a role that
// reads none, when a read fails and when a later page fails. The correction clients are the
// real ones over a stubbed network, so each test reads the request as the server gets it.

// The reads the page's other tabs make when it mounts: nothing waits in any of them.
vi.mock("../../api", async (importOriginal) => ({
  ...(await importOriginal<typeof import("../../api")>()),
  listConflicts: vi.fn(async () => ({ rows: [], next_before_version: null })),
  countReview: vi.fn(async () => ({ total: 0 })),
  listAllowlist: vi.fn(async () => ({ rows: [] })),
  listLearnings: vi.fn(async () => ({ rows: [] })),
  listMemoryDuplicates: vi.fn(async () => ({ clusters: [] })),
  listDocumentDuplicates: vi.fn(async () => ({ doc_clusters: [] })),
  listMine: vi.fn(async () => []),
}));
vi.mock("../../api/audit", async (importOriginal) => ({
  ...(await importOriginal<typeof import("../../api/audit")>()),
  hasAutoResolved: vi.fn(async () => false),
}));
vi.mock("../../api/reviewDraftCounts", () => ({
  countReviewDrafts: vi.fn(async () => ({ skillDrafts: 0, documentDrafts: 0 })),
}));

const QUEUE = "/admin/review_queue";
const ID = "cor-0123456789abcdef0123-01";
const REPORT = "0123456789abcdef0123456789abcdef";
const REPORT_CHIP = "Report 0123456789ab";
const WAIT = { timeout: 5000 };
const address = () => window.location.pathname + window.location.search;

const person: WhoAmI = {
  authenticated: true,
  subject: "o@example.com",
  org: "acme",
  roles: ["USER"],
  namespaces: ["team"],
};

const member = (role: MyNamespaceEntry["role"]): MyNamespaceEntry => ({
  namespace: "team",
  role,
  status: "active",
  visibility: "private",
  description: "",
  joined_at: null,
  is_new: false,
});

/** The signed-in person's role on the namespace the panel lists. */
function seed(role: MyNamespaceEntry["role"]) {
  act(() => {
    useStore.setState({
      identity: { org: "acme", namespace: "team", agent: "loom-ui" },
      whoami: person,
      myNamespaces: [member(role)],
      view: "admin:review_queue",
    });
  });
}

const row = (id: string, over: Partial<CorrectionRow> = {}): CorrectionRow => ({
  correction_id: id,
  state: "open",
  result: "",
  plan_state: "",
  plan_items: 0,
  applied_items: 0,
  opened_by: "ana",
  attempt: 1,
  cost_usd: 0,
  interrupted: false,
  opened_at: "2026-01-02 03:04:05",
  updated_at: "2026-01-02 04:04:05",
  ...over,
});

const detail = (over: Partial<CorrectionDetail> = {}): CorrectionDetail => ({
  ...row(ID),
  limits: { max_stages: 20, max_refs: 50, max_usd: 0, max_idle_s: 3600 },
  inputs: [{ ref: "report:rep-1", kind: "report", revision_text: "4", changed_since: false }],
  stages: [],
  actions: ["cancel"],
  action_reasons: { apply: "state" },
  ...over,
});

const json = (body: unknown, status = 200) => new Response(JSON.stringify(body), { status });
const page = (items: CorrectionRow[], next_cursor = "") => json({ items, next_cursor });
const found = (correction: CorrectionDetail) => json({ found: true, correction });

type Op = "list" | "get" | "cancel";

/** Answers each correction op's calls in turn. A call past an op's last answer lists
 *  nothing, finds no correction, or cancels the one on hand. */
function stubOps(answers: Partial<Record<Op, Response[]>> = {}) {
  const fetchMock = vi.fn(async (url: string, _init?: RequestInit) => {
    const op = /\/v1\/knowledge\.corrections\.(list|get|cancel)$/.exec(String(url))?.[1] as Op | undefined;
    const next = op && answers[op]?.shift();
    if (next) return next;
    if (op === "list") return page([]);
    if (op === "get") return json({ found: false });
    return json({ correction: detail({ state: "cancelled", actions: [] }) });
  });
  vi.stubGlobal("fetch", fetchMock);
  return fetchMock;
}

/** The bodies sent to one op, in order. */
const sent = (fetchMock: ReturnType<typeof stubOps>, op: Op) =>
  fetchMock.mock.calls
    .filter(([url]) => String(url).endsWith(`/v1/knowledge.corrections.${op}`))
    .map(([, init]) => {
      // `consumer` is the transport's own label on every call.
      const { consumer: _, ...body } = JSON.parse(String(init?.body)) as Record<string, unknown>;
      return body;
    });

const rowOf = (id: string) => screen.getByRole("button", { name: id }).closest("tr") as HTMLElement;

describe("The Review queue's Corrections tab", () => {
  beforeEach(() => {
    window.history.replaceState(null, "", `${QUEUE}?tab=corrections`);
    resetNamespaceRoleCache();
  });
  afterEach(() => {
    cleanup();
    vi.unstubAllGlobals();
    useStore.setState({ whoami: null, myNamespaces: null });
  });

  // Fails if the read names an opener or a filter, asks for another page size, a state or
  // a result is not worded, a code this build does not know is hidden, or the interrupted
  // correction is not marked.
  it("lists corrections with their state and marks an interrupted one", async () => {
    const fetchMock = stubOps({
      list: [
        page([
          row("cor-aaaaaaaaaaaaaaaaaaaa-01", { interrupted: true, cost_usd: 0.042 }),
          row("cor-bbbbbbbbbbbbbbbbbbbb-01", { state: "closed", result: "no_correction_needed", opened_by: "ben" }),
          row("cor-cccccccccccccccccccc-02", { state: "closed", result: "awaiting_review", plan_state: "applied" }),
          row("cor-dddddddddddddddddddd-01", { state: "cancelled" }),
          row("cor-eeeeeeeeeeeeeeeeeeee-01", { state: "closed", result: "handed_over", plan_state: "on_hold" }),
        ]),
      ],
    });
    seed("writer");
    const { container } = render(<CorrectionsPanel />);
    await screen.findByRole("table", { name: "Corrections" });
    // One read: the namespace, the page size and nothing else.
    expect(fetchMock).toHaveBeenCalledTimes(1);
    expect(sent(fetchMock, "list")).toEqual([{ org: "acme", namespace: "team", limit: 50 }]);

    const stopped = rowOf("cor-aaaaaaaaaaaaaaaaaaaa-01");
    expect(within(stopped).getByText("Open")).toBeInTheDocument();
    expect(within(stopped).getByText("Interrupted")).toBeInTheDocument();
    expect(within(stopped).getByText("$0.0420")).toBeInTheDocument();
    expect(within(stopped).getByText("ana")).toBeInTheDocument();
    expect(stopped.querySelector("time")).not.toBeNull();

    const closed = rowOf("cor-bbbbbbbbbbbbbbbbbbbb-01");
    expect(within(closed).getByText("Closed")).toBeInTheDocument();
    expect(within(closed).getByText("No correction needed")).toBeInTheDocument();
    expect(within(closed).getByText("ben")).toBeInTheDocument();
    expect(within(closed).queryByText("Interrupted")).toBeNull();
    // No cost and no plan read as a dash.
    expect(within(closed).getAllByText("—")).toHaveLength(2);

    const planned = rowOf("cor-cccccccccccccccccccc-02");
    expect(within(planned).getByText("Plan ready")).toBeInTheDocument();
    expect(within(planned).getByText("Published")).toBeInTheDocument();
    expect(within(rowOf("cor-dddddddddddddddddddd-01")).getByText("Cancelled")).toBeInTheDocument();
    // Codes this build does not know, as the server sent them.
    const unknown = rowOf("cor-eeeeeeeeeeeeeeeeeeee-01");
    expect(within(unknown).getByText("handed_over")).toBeInTheDocument();
    expect(within(unknown).getByText("on_hold")).toBeInTheDocument();
    // The rows in the order served.
    expect(screen.getAllByRole("button", { name: /^cor-/ }).map((b) => b.textContent?.slice(4, 5))).toEqual([
      "a",
      "b",
      "c",
      "d",
      "e",
    ]);
    expect(screen.queryByRole("button", { name: /Load more|Retry/ })).toBeNull();
    expect(await axeViolations(container)).toEqual([]);
  });

  // Fails if a role below writer reads the list, sees an error in place of the role the
  // tab needs, or sees no tab content at all.
  it("shows a viewer what the tab needs", async () => {
    const fetchMock = stubOps();
    seed("viewer");
    render(<CorrectionsPanel />);
    expect(await screen.findByText("Needs writer on team. An admin of it can grant that.")).toBeVisible();
    await act(async () => {});
    expect(fetchMock).not.toHaveBeenCalled();
    expect(screen.queryByRole("alert")).toBeNull();
    expect(screen.queryByRole("table")).toBeNull();
  });

  // Fails if a rejected plan that published changes first drops their count, or a plan
  // that published none prints one.
  it("shows the published count beside a rejected plan", async () => {
    stubOps({
      list: [
        page([
          row("cor-aaaaaaaaaaaaaaaaaaaa-01", {
            state: "closed",
            result: "awaiting_review",
            plan_state: "rejected",
            plan_items: 3,
            applied_items: 1,
          }),
          row("cor-bbbbbbbbbbbbbbbbbbbb-01", {
            state: "closed",
            result: "awaiting_review",
            plan_state: "rejected",
            plan_items: 2,
          }),
          row("cor-cccccccccccccccccccc-01", {
            state: "closed",
            result: "awaiting_review",
            plan_state: "partly_applied",
            plan_items: 4,
            applied_items: 2,
          }),
        ]),
      ],
    });
    seed("admin");
    render(<CorrectionsPanel />);
    await screen.findByRole("table", { name: "Corrections" });
    expect(within(rowOf("cor-aaaaaaaaaaaaaaaaaaaa-01")).getByText("Rejected, 1 of 3 published")).toBeInTheDocument();
    expect(within(rowOf("cor-bbbbbbbbbbbbbbbbbbbb-01")).getByText("Rejected")).toBeInTheDocument();
    expect(
      within(rowOf("cor-cccccccccccccccccccc-01")).getByText("Partly published, 2 of 4 published"),
    ).toBeInTheDocument();
  });

  // Fails if a filter is applied to the rows on hand in place of a read, sends another
  // filter than the server's, or reads on from the cursor of the list it replaced.
  it("sends the plan states for awaiting review and the open state for interrupted", async () => {
    const fetchMock = stubOps({
      list: [
        page([row("cor-aaaaaaaaaaaaaaaaaaaa-01"), row("cor-bbbbbbbbbbbbbbbbbbbb-01")], "after-b"),
        page([row("cor-cccccccccccccccccccc-01", { state: "closed", plan_state: "awaiting_review" })]),
        page([]),
        page([row("cor-aaaaaaaaaaaaaaaaaaaa-01")]),
      ],
    });
    seed("admin");
    render(<CorrectionsPanel />);
    await screen.findByRole("button", { name: "cor-aaaaaaaaaaaaaaaaaaaa-01" });

    await userEvent.click(screen.getByRole("button", { name: "Awaiting review" }));
    await screen.findByRole("button", { name: "cor-cccccccccccccccccccc-01" });
    expect(screen.queryByRole("button", { name: "cor-aaaaaaaaaaaaaaaaaaaa-01" })).toBeNull();

    await userEvent.click(screen.getByRole("button", { name: "Interrupted" }));
    // No row matches: said of the filter, with the way back to every correction.
    expect(await screen.findByText(/No corrections match/)).toBeInTheDocument();
    await userEvent.click(screen.getByRole("button", { name: "Clear filters" }));
    await screen.findByRole("button", { name: "cor-aaaaaaaaaaaaaaaaaaaa-01" });

    // Closed is every correction that is no longer open, whatever became of its plan.
    await userEvent.click(screen.getByRole("button", { name: "Closed" }));
    await waitFor(() => expect(sent(fetchMock, "list")).toHaveLength(5));

    const scope = { org: "acme", namespace: "team", limit: 50 };
    expect(sent(fetchMock, "list")).toEqual([
      scope,
      { ...scope, plan_states: ["awaiting_review", "partly_applied"] },
      { ...scope, states: ["open"], interrupted: true },
      scope,
      { ...scope, states: ["closed", "cancelled"] },
    ]);
  });

  // Fails if a link to a report's corrections lists every correction, if boot drops the
  // filter from the address, if the chip does not name the report, or if removing it keeps
  // the filter in the address or the read, or leaves the focus on nothing.
  it("filters to the report named in the address and removes the filter with its chip", async () => {
    const fetchMock = stubOps({
      list: [page([row(ID)]), page([row(ID), row("cor-bbbbbbbbbbbbbbbbbbbb-01")])],
    });
    window.history.replaceState(null, "", `${QUEUE}?tab=corrections&for_report=${REPORT}`);
    seed("admin");
    // Boot rewrites the address to the keys the view owns.
    act(() => useStore.getState().bootView("admin:review_queue"));
    expect(new URLSearchParams(window.location.search).get("for_report")).toBe(REPORT);
    // In <main>, as App draws the page: its heading is where the focus goes.
    render(
      <main id="main">
        <ReviewQueue />
      </main>,
    );
    await screen.findByRole("button", { name: ID }, WAIT);
    const scope = { org: "acme", namespace: "team", limit: 50 };
    expect(sent(fetchMock, "list")).toEqual([{ ...scope, report_id: REPORT }]);
    expect(screen.getByText(REPORT_CHIP)).toBeVisible();

    await userEvent.click(screen.getByRole("button", { name: "Remove the report filter" }));
    await screen.findByRole("button", { name: "cor-bbbbbbbbbbbbbbbbbbbb-01" });
    expect(new URLSearchParams(window.location.search).has("for_report")).toBe(false);
    expect(sent(fetchMock, "list")).toEqual([{ ...scope, report_id: REPORT }, scope]);
    expect(screen.queryByText(REPORT_CHIP)).toBeNull();
    // The button pressed left with its chip.
    expect(screen.getByRole("heading", { level: 1, name: "Review queue" })).toHaveFocus();
  });

  // Fails if a preset or a later page lists other reports' corrections under the chip.
  it("keeps the report filter under a preset and on the next page", async () => {
    const fetchMock = stubOps({
      list: [
        page([row(ID)]),
        page([row("cor-bbbbbbbbbbbbbbbbbbbb-01", { state: "closed" })], "after-b"),
        page([row("cor-cccccccccccccccccccc-01", { state: "cancelled" })]),
      ],
    });
    window.history.replaceState(null, "", `${QUEUE}?tab=corrections&for_report=${REPORT}`);
    seed("admin");
    render(<CorrectionsPanel />);
    await screen.findByRole("button", { name: ID });
    await userEvent.click(screen.getByRole("button", { name: "Closed" }));
    await screen.findByRole("button", { name: "cor-bbbbbbbbbbbbbbbbbbbb-01" });
    await userEvent.click(screen.getByRole("button", { name: "Load more" }));
    await screen.findByRole("button", { name: "cor-cccccccccccccccccccc-01" });
    const scope = { org: "acme", namespace: "team", limit: 50 };
    const closed = { ...scope, states: ["closed", "cancelled"], report_id: REPORT };
    expect(sent(fetchMock, "list")).toEqual([
      { ...scope, report_id: REPORT },
      closed,
      { ...closed, cursor: "after-b" },
    ]);
    expect(screen.getByText(REPORT_CHIP)).toBeVisible();
  });

  // Fails if a report with no correction reads as a namespace with none, or Clear leaves
  // the report filter on.
  it("an empty answer under a report filter offers to clear it", async () => {
    const fetchMock = stubOps({ list: [page([]), page([row(ID)])] });
    window.history.replaceState(null, "", `${QUEUE}?tab=corrections&for_report=${REPORT}`);
    seed("admin");
    render(<CorrectionsPanel />);
    expect(await screen.findByText(/No corrections match/)).toBeInTheDocument();
    expect(screen.queryByText("No corrections")).toBeNull();
    await userEvent.click(screen.getByRole("button", { name: "Clear filters" }));
    await screen.findByRole("button", { name: ID });
    expect(address()).toBe(`${QUEUE}?tab=corrections`);
    expect(screen.queryByText(REPORT_CHIP)).toBeNull();
    const scope = { org: "acme", namespace: "team", limit: 50 };
    expect(sent(fetchMock, "list")).toEqual([{ ...scope, report_id: REPORT }, scope]);
  });

  // Fails if the report filter stays in the address of a tab that lists no correction.
  it("drops the report filter when the tab changes", async () => {
    stubOps({ list: [page([row(ID)])] });
    window.history.replaceState(null, "", `${QUEUE}?tab=corrections&for_report=${REPORT}`);
    seed("admin");
    render(<ReviewQueue />);
    await screen.findByRole("button", { name: ID }, WAIT);
    await userEvent.click(screen.getByRole("tab", { name: /Duplicates/ }));
    expect(address()).toBe(`${QUEUE}?tab=duplicates`);
  });

  // Fails if an address made up by hand sends a report id the op refuses as too long, in
  // place of one that matches nothing.
  it("cuts a made-up filter at the op's bound", async () => {
    const fetchMock = stubOps();
    window.history.replaceState(null, "", `${QUEUE}?tab=corrections&for_report=%20${"a".repeat(200)}`);
    seed("admin");
    render(<CorrectionsPanel />);
    expect(await screen.findByText(/No corrections match/)).toBeInTheDocument();
    expect(sent(fetchMock, "list")).toEqual([{ org: "acme", namespace: "team", limit: 50, report_id: "a".repeat(64) }]);
  });

  // Fails if opening a row leaves the address as it was, a reload shows the list in place
  // of the correction, or Back keeps the correction in the address.
  it("keeps the open correction in the address across a reload", async () => {
    const fetchMock = stubOps({ list: [page([row(ID)]), page([row(ID)])], get: [found(detail()), found(detail())] });
    seed("writer");
    const first = render(<CorrectionsPanel />);
    await userEvent.click(await screen.findByRole("button", { name: ID }));
    expect(address()).toBe(`${QUEUE}?tab=corrections&correction=${ID}`);
    await screen.findByRole("heading", { name: "Stages" });
    expect(screen.queryByRole("table", { name: "Corrections" })).toBeNull();
    expect(sent(fetchMock, "get")).toEqual([{ org: "acme", namespace: "team", correction_id: ID }]);

    // A reload: the panel mounts again on the same address.
    first.unmount();
    render(<CorrectionsPanel />);
    await screen.findByRole("heading", { name: "Stages" });
    expect(sent(fetchMock, "get")).toHaveLength(2);

    await userEvent.click(screen.getByRole("button", { name: "Back to corrections" }));
    expect(address()).toBe(`${QUEUE}?tab=corrections`);
    // The list that was read when the tab opened, and the row the correction was opened from.
    const opener = await screen.findByRole("button", { name: ID });
    expect(document.activeElement).toBe(opener);
    expect(sent(fetchMock, "list")).toHaveLength(2);
  });

  // Fails if a link that carries a correction and no tab opens another tab, reads no
  // correction, or leaves the address without the tab it opened.
  it("opens the tab from an address that names only a correction", async () => {
    const fetchMock = stubOps({ get: [found(detail())] });
    window.history.replaceState(null, "", `${QUEUE}?correction=${ID}`);
    seed("admin");
    render(<ReviewQueue />);
    await screen.findByRole("heading", { name: "Stages" }, WAIT);
    expect(screen.getByRole("tab", { name: /Corrections/ })).toHaveAttribute("aria-selected", "true");
    expect(sent(fetchMock, "get")).toEqual([{ org: "acme", namespace: "team", correction_id: ID }]);
    // The address names the tab it opened, so the tab outlives the correction: Back to
    // corrections leaves an address a reload opens on this tab.
    expect(address()).toBe(`${QUEUE}?correction=${ID}&tab=corrections`);
    await userEvent.click(screen.getByRole("button", { name: "Back to corrections" }));
    expect(address()).toBe(`${QUEUE}?tab=corrections`);
    // The tab stands last.
    expect(screen.getAllByRole("tab").at(-1)).toHaveTextContent("Corrections");
  });

  // Fails if a correction stays in the address of a tab that opens none.
  it("clears the correction when the tab changes", async () => {
    stubOps({ get: [found(detail())] });
    window.history.replaceState(null, "", `${QUEUE}?tab=corrections&correction=${ID}`);
    seed("admin");
    render(<ReviewQueue />);
    await screen.findByRole("heading", { name: "Stages" }, WAIT);
    expect(address()).toBe(`${QUEUE}?tab=corrections&correction=${ID}`);
    await userEvent.click(screen.getByRole("tab", { name: /Duplicates/ }));
    expect(address()).toBe(`${QUEUE}?tab=duplicates`);
  });

  // Fails if a failed read shows as an empty list, has no Retry, or Retry reads nothing; or
  // if a server without the op gets an error state.
  it("shows the failed state with retry", async () => {
    const fetchMock = stubOps({
      list: [json({ detail: { code: "INTERNAL_ERROR", message: "boom" } }, 500), page([row(ID)])],
    });
    seed("writer");
    const first = render(<CorrectionsPanel />);
    expect(await screen.findByText("Couldn't load corrections")).toBeVisible();
    expect(screen.getByRole("alert")).toBeInTheDocument();
    expect(screen.queryByText("No corrections")).toBeNull();
    await userEvent.click(screen.getByRole("button", { name: "Retry" }));
    expect(await screen.findByRole("button", { name: ID })).toBeInTheDocument();
    expect(sent(fetchMock, "list")).toHaveLength(2);
    first.unmount();

    stubOps({ list: [json({ detail: "Not Found" }, 404)] });
    render(<CorrectionsPanel />);
    expect(await screen.findByText("Corrections are not available on this deployment yet.")).toBeVisible();
    expect(screen.queryByRole("button", { name: "Retry" })).toBeNull();
    expect(screen.queryByRole("alert")).toBeNull();
  });

  // Fails if an empty answer shows a table or an error.
  it("says there are no corrections", async () => {
    stubOps();
    seed("writer");
    render(<CorrectionsPanel />);
    expect(await screen.findByText("No corrections")).toBeVisible();
    expect(screen.queryByRole("table")).toBeNull();
    expect(screen.queryByRole("alert")).toBeNull();
  });

  // Fails if a refused cancel closes the dialog, drops the typed reason, hides the
  // server's words, or a cancel that went through leaves the correction and the list unread.
  it("words a refused cancel in the server's words and keeps the reason", async () => {
    const refusal = "corrections are stored once every replica runs this release";
    const fetchMock = stubOps({
      list: [page([row(ID)]), page([row(ID, { state: "cancelled" })])],
      // The read that opens it, the read before each of the two writes, and the read after
      // the cancel that went through.
      get: [
        found(detail()),
        found(detail()),
        found(detail()),
        found(detail({ state: "cancelled", actions: [], action_reasons: { cancel: "state" } })),
      ],
      cancel: [
        json(
          { detail: { code: "BACKEND_UNAVAILABLE", message: refusal, category: "dependency", retryable: true } },
          503,
        ),
      ],
    });
    window.history.replaceState(null, "", `${QUEUE}?tab=corrections&correction=${ID}`);
    seed("writer");
    render(<CorrectionsPanel />);
    await userEvent.click(await screen.findByRole("button", { name: "Cancel correction…" }));
    const dialog = await screen.findByRole("dialog", { name: "Cancel this correction" });
    const field = within(dialog).getByRole("textbox", { name: "Reason" });
    expect(field).toHaveAttribute("maxlength", "500");

    // No reason, no call.
    await userEvent.click(within(dialog).getByRole("button", { name: "Cancel correction" }));
    expect(within(dialog).getByText("Enter a reason.")).toBeInTheDocument();
    expect(sent(fetchMock, "cancel")).toEqual([]);

    await userEvent.type(field, "  the host stopped  ");
    await userEvent.click(within(dialog).getByRole("button", { name: "Cancel correction" }));
    const alert = await within(dialog).findByRole("alert");
    expect(alert).toHaveTextContent(refusal);
    expect(alert).toHaveTextContent("Try again in a moment.");
    expect(field).toHaveValue("  the host stopped  ");
    expect(sent(fetchMock, "cancel")).toEqual([
      { org: "acme", namespace: "team", correction_id: ID, reason: "the host stopped" },
    ]);
    // A cancel that did not go through reads nothing after it: the one read since the
    // correction opened is the check before the write.
    expect(sent(fetchMock, "get")).toHaveLength(2);

    await userEvent.click(within(dialog).getByRole("button", { name: "Cancel correction" }));
    await waitFor(() => expect(screen.queryByRole("dialog")).toBeNull());
    expect(await screen.findByText("Cancelled")).toBeInTheDocument();
    expect(sent(fetchMock, "cancel")).toHaveLength(2);
    expect(sent(fetchMock, "get")).toHaveLength(4);
    expect(screen.getByRole("button", { name: "Cancel correction…" })).toHaveAccessibleDescription(
      "This correction is already final.",
    );
    // The list behind the correction was read again.
    await waitFor(() => expect(sent(fetchMock, "list")).toHaveLength(2));
  });

  // Fails if a later page that fails drops the rows shown, shows the failure as the whole
  // list's, has no Retry, or Retry reads from the start in place of the page that failed.
  it("keeps the first page when the second fails to load", async () => {
    const fetchMock = stubOps({
      list: [
        page([row("cor-aaaaaaaaaaaaaaaaaaaa-01"), row("cor-bbbbbbbbbbbbbbbbbbbb-01")], "after-b"),
        json({ detail: { code: "BACKEND_TIMEOUT", message: "the store did not answer" } }, 504),
        page([row("cor-ffffffffffffffffffff-01")]),
      ],
    });
    seed("admin");
    render(<CorrectionsPanel />);
    const table = await screen.findByRole("table", { name: "Corrections" });
    const shown = () => [...table.querySelectorAll("[data-row-open]")].map((el) => el.textContent);
    expect(shown()).toEqual(["cor-aaaaaaaaaaaaaaaaaaaa-01", "cor-bbbbbbbbbbbbbbbbbbbb-01"]);

    await userEvent.click(screen.getByRole("button", { name: "Load more" }));
    const alert = await screen.findByRole("alert");
    expect(alert).toHaveTextContent("Couldn't load more corrections:");
    expect(alert).toHaveTextContent("the store did not answer");
    // The rows on hand stay, and the failure is not the whole list's.
    expect(shown()).toEqual(["cor-aaaaaaaaaaaaaaaaaaaa-01", "cor-bbbbbbbbbbbbbbbbbbbb-01"]);
    expect(screen.queryByText("Couldn't load corrections")).toBeNull();
    expect(screen.queryByRole("button", { name: "Load more" })).toBeNull();

    await userEvent.click(screen.getByRole("button", { name: "Retry" }));
    expect(await screen.findByRole("button", { name: "cor-ffffffffffffffffffff-01" })).toBeInTheDocument();
    expect(shown()).toEqual([
      "cor-aaaaaaaaaaaaaaaaaaaa-01",
      "cor-bbbbbbbbbbbbbbbbbbbb-01",
      "cor-ffffffffffffffffffff-01",
    ]);
    expect(screen.queryByRole("alert")).toBeNull();
    expect(screen.queryByRole("button", { name: /Load more|Retry/ })).toBeNull();
    // Retry asks for the page that failed, not for the list from its start.
    const scope = { org: "acme", namespace: "team", limit: 50 };
    expect(sent(fetchMock, "list")).toEqual([scope, { ...scope, cursor: "after-b" }, { ...scope, cursor: "after-b" }]);
  });
});
