import { cleanup, fireEvent, render, screen, waitFor, within } from "../test/rtl";
import userEvent from "@testing-library/user-event";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import {
  ApiError,
  type Coverage,
  type MyNamespaceEntry,
  type RunRelianceItem,
  type RunRelianceResponse,
  type WhoAmI,
} from "../api";
import { useStore } from "../lib/state";
import { must } from "../test/must";
import { opNames } from "../test/opNames";
import { RunReliance } from "./RunReliance";
// Loaded with the file: the control imports the dialog on its first press, and a test's
// time bound is not for that first load.
import "./ReportProblemDialog";

// What a run read: one row per item with the revisions the run was served and one label
// that joins the recall on record with the agent's report. The server derives the state;
// the section words it and never infers one.

const getRunReliance = vi.fn<typeof import("../api").getRunReliance>();
const getRunAsServed = vi.fn<typeof import("../api").getRunAsServed>();
const getRequestServed = vi.fn<typeof import("../api").getRequestServed>();
vi.mock("../api", async (importOriginal) => {
  const actual = await importOriginal<typeof import("../api")>();
  return {
    ...actual,
    getRunReliance: (...args: Parameters<typeof actual.getRunReliance>) => getRunReliance(...args),
    getRunAsServed: (...args: Parameters<typeof actual.getRunAsServed>) => getRunAsServed(...args),
    getRequestServed: (...args: Parameters<typeof actual.getRequestServed>) => getRequestServed(...args),
  };
});

const identity = { org: "dev", namespace: "team" };
// 2026-12-03 14:32:09 UTC and one second later, as epoch nanoseconds.
const V1 = "1796308329123456789";
const V2 = "1796308330123456789";

const item = (over: Partial<RunRelianceItem> = {}): RunRelianceItem => ({
  kind: "memory",
  key: "deploy_window",
  state: "returned",
  revisions: [{ versions: [V1] }],
  last_served_at: "2026-12-03T15:00:00.000Z",
  ...over,
});
const answer = (items: RunRelianceItem[], over: Partial<RunRelianceResponse> = {}): RunRelianceResponse => ({
  found: true,
  items,
  truncated: false,
  ...over,
});

/** What an answer covers, as the server words it. */
const coverage = (over: Partial<Coverage> = {}): Coverage => ({
  clock: "record",
  known_as_of: "2026-12-03T15:00:00Z",
  namespace: "team",
  complete: true,
  gaps: [],
  summary: "Receipts as recorded now in namespace team: complete.",
  ...over,
});

const NOT_LISTED =
  "A read that is not listed may still have happened: its record can expire, fail to be written, be filed under another run, or name an item of a namespace that was not read.";
const STANDING = `Lists the reads Loom recorded under this run for items of this namespace. ${NOT_LISTED}`;
const IGNORED_NOTE = "Other namespaces were not read: this server reads the run's namespace alone.";

/** A namespace row of the signed-in person, as the app holds it. */
const mine = (namespace: string, over: Partial<MyNamespaceEntry> = {}): MyNamespaceEntry => ({
  namespace,
  role: "viewer",
  visibility: "private",
  description: "",
  joined_at: null,
  is_new: false,
  ...over,
});
const REPORT_NOTE =
  "A report names no revision, so for a reported memory the revisions shown are what this run was served, not which one the agent relied on.";
const CUT_NOTE =
  "This list is cut: it keeps every reported item, the items read most recently, and the newest revisions of each.";
const EMPTY =
  "No read is on record for this run, and the agent reported no memory it relied on. A read is listed when its request names this run, as the coding-agent plugins and the SDK's run scope do.";
const SESSION_NOTE =
  "This run was opened in an MCP session. The list also holds the reads that session made while the run was open, which Loom recorded under the session's run.";
// An MCP session's run id, as a run opened in that session stores it in its metadata.
const SESSION_RUN = `mcp-${"5e".repeat(20)}`;

/** A row's chip, by its name: a row that offers a report holds that button too. */
const CHIP = /^key_/;

async function table(): Promise<HTMLElement> {
  return screen.findByRole("table", { name: "What this run read" });
}
/** The table row that holds `key`'s chip. */
async function rowOf(key: string): Promise<HTMLElement> {
  const cell = within(await table()).getByText(key);
  return must(cell.closest("tr"), `row of ${key}`);
}

describe("RunReliance", () => {
  beforeEach(() => {
    vi.clearAllMocks();
    useStore.setState({
      authed: true,
      identity: { ...identity, agent: "loom-ui" },
      view: "runs",
      myNamespaces: null,
    });
  });
  afterEach(() => {
    cleanup();
    useStore.setState({ identity: null, inspectedMemoryKey: null, pendingDocSourceUri: null, myNamespaces: null });
  });

  it("reads the run once, in the namespace the page reads", async () => {
    getRunReliance.mockResolvedValue(answer([item()]));
    render(<RunReliance identity={identity} runId="r1" />);
    await table();
    expect(getRunReliance).toHaveBeenCalledTimes(1);
    expect(getRunReliance).toHaveBeenCalledWith(identity, "r1", []);
    expect(screen.getByRole("heading", { name: "What this run read" })).toBeInTheDocument();
    for (const header of ["Item", "Revision", "Recall and report", "Last read"]) {
      expect(screen.getByRole("columnheader", { name: header })).toBeInTheDocument();
    }
    // A run that read its own namespace keeps its four columns.
    expect(screen.queryByRole("columnheader", { name: "Namespace" })).toBeNull();
  });

  it("shows the namespace of an item read elsewhere", async () => {
    useStore.setState({
      myNamespaces: [mine("team"), mine("platform"), mine("personal-ada"), mine("repo", { kind: "code" })],
    });
    getRunReliance.mockResolvedValue(
      answer([
        item({ key: "own_note", namespace: "team" }),
        item({ key: "shared_runbook", namespace: "platform" }),
        item({ kind: "document", key: "file:///guide.md", namespace: "platform", revisions: [] }),
      ]),
    );
    render(<RunReliance identity={identity} runId="r1" />);
    await table();
    // The person's own place leads; the run's namespace and a repository are never named.
    expect(getRunReliance).toHaveBeenCalledTimes(1);
    expect(getRunReliance).toHaveBeenCalledWith(identity, "r1", ["personal-ada", "platform"]);
    const headers = screen.getAllByRole("columnheader").map((h) => h.textContent);
    expect(headers).toEqual(["Item", "Namespace", "Revision", "Recall and report", "Last read", "Actions"]);
    expect(within(await rowOf("shared_runbook")).getByText("platform")).toBeInTheDocument();
    expect(within(await rowOf("own_note")).getByText("team")).toBeInTheDocument();
    // A memory opens in the namespace that holds it; a document of another namespace opens
    // nothing, since the Library opens the namespace the page reads.
    fireEvent.click(within(await rowOf("shared_runbook")).getByRole("button", { name: "shared_runbook" }));
    expect(useStore.getState().inspectedMemoryKey).toBe("shared_runbook");
    expect(useStore.getState().inspectedScope).toEqual({ namespace: "platform", exact: false });
    expect(within(await rowOf("file:///guide.md")).queryByRole("button")).toBeNull();
    fireEvent.click(within(await rowOf("own_note")).getByRole("button", { name: "own_note" }));
    expect(useStore.getState().inspectedMemoryKey).toBe("own_note");
    expect(useStore.getState().inspectedScope).toEqual({ namespace: "team", exact: false });
    expect(
      screen.getByText(
        `Lists the reads Loom recorded under this run for items of this namespace and of personal-ada, platform. ${NOT_LISTED}`,
      ),
    ).toBeInTheDocument();
  });

  it("two namespaces that hold one key are two rows", async () => {
    useStore.setState({ myNamespaces: [mine("platform")] });
    getRunReliance.mockResolvedValue(
      answer([
        item({ key: "deploy_window", namespace: "team" }),
        item({ key: "deploy_window", namespace: "platform" }),
      ]),
    );
    render(<RunReliance identity={identity} runId="r1" />);
    const rows = within(await table()).getAllByText("deploy_window");
    expect(rows).toHaveLength(2);
  });

  it("offers the run's namespace alone after a refusal", async () => {
    useStore.setState({ myNamespaces: [mine("platform"), mine("research")] });
    getRunReliance
      .mockRejectedValueOnce(
        new ApiError({
          status: 403,
          code: "AUTH_INSUFFICIENT",
          message: "this token cannot read namespace 'research'",
          requestId: "req-3",
        }),
      )
      .mockResolvedValueOnce(answer([item({ namespace: "team" })]));
    render(<RunReliance identity={identity} runId="r1" />);
    const alert = await screen.findByRole("alert");
    expect(alert).toHaveTextContent("Couldn't load what this run read: this token cannot read namespace 'research'");
    expect(screen.queryByRole("table")).toBeNull();
    fireEvent.click(screen.getByRole("button", { name: "Read this namespace alone" }));
    await table();
    expect(getRunReliance).toHaveBeenCalledTimes(2);
    expect(getRunReliance).toHaveBeenLastCalledWith(identity, "r1", []);
    expect(screen.getByText(STANDING)).toBeInTheDocument();
    expect(screen.getByText("2 other namespaces you can read were not read.")).toBeInTheDocument();
    expect(screen.queryByRole("alert")).toBeNull();
    expect(screen.queryByRole("button", { name: "Read this namespace alone" })).toBeNull();
  });

  it("a refusal of a read that named nothing offers no second read", async () => {
    getRunReliance.mockRejectedValue(new ApiError({ status: 403, code: "AUTH_INSUFFICIENT", message: "no" }));
    render(<RunReliance identity={identity} runId="r1" />);
    await screen.findByRole("alert");
    expect(screen.queryByRole("button", { name: "Read this namespace alone" })).toBeNull();
  });

  it("sends at most a hundred names and says how many it left out", async () => {
    const rows = Array.from({ length: 103 }, (_, i) => mine(`ns-${String(i).padStart(3, "0")}`));
    useStore.setState({ myNamespaces: rows });
    getRunReliance.mockResolvedValue(answer([item({ namespace: "team" })]));
    render(<RunReliance identity={identity} runId="r1" />);
    await table();
    const sent = must(getRunReliance.mock.calls[0], "the read")[2];
    expect(sent).toHaveLength(100);
    expect(sent[0]).toBe("ns-000");
    expect(sent[99]).toBe("ns-099");
    expect(
      screen.getByText("3 other namespaces you can read were not read: one read names at most 100."),
    ).toBeInTheDocument();
    // The line names five and counts the rest.
    expect(
      screen.getByText(
        `Lists the reads Loom recorded under this run for items of this namespace and of ns-000, ns-001, ns-002, ns-003, ns-004 and 95 more. ${NOT_LISTED}`,
      ),
    ).toBeInTheDocument();
  });

  it("says other namespaces were not read when the server ignored them", async () => {
    useStore.setState({ myNamespaces: [mine("platform")] });
    // A server a release behind: no namespace on an item, and the argument named as ignored.
    getRunReliance.mockResolvedValue(answer([item()], { ignored_args: ["namespaces"] }));
    render(<RunReliance identity={identity} runId="r1" />);
    await table();
    expect(getRunReliance).toHaveBeenCalledWith(identity, "r1", ["platform"]);
    expect(screen.getByText(IGNORED_NOTE)).toBeInTheDocument();
    expect(screen.getByText(STANDING)).toBeInTheDocument();
    expect(screen.queryByRole("columnheader", { name: "Namespace" })).toBeNull();
    // The item is the run's own: it opens as before.
    fireEvent.click(within(await rowOf("deploy_window")).getByRole("button", { name: "deploy_window" }));
    expect(useStore.getState().inspectedMemoryKey).toBe("deploy_window");
  });

  it("the same namespace rows read the run once", async () => {
    useStore.setState({ myNamespaces: [mine("platform")] });
    getRunReliance.mockResolvedValue(answer([item({ namespace: "team" })]));
    render(<RunReliance identity={identity} runId="r1" />);
    await table();
    // The rows reload with the same names: a new array, the same read.
    useStore.setState({ myNamespaces: [mine("platform")] });
    await new Promise((r) => setTimeout(r, 0));
    expect(getRunReliance).toHaveBeenCalledTimes(1);
    expect(screen.queryByText(IGNORED_NOTE)).toBeNull();
  });

  it("words each state in full", async () => {
    getRunReliance.mockResolvedValue(
      answer([
        item({ key: "k_returned", state: "returned" }),
        item({ key: "k_both", state: "reported_and_served" }),
        item({ key: "k_reported", state: "reported" }),
        item({ key: "k_missing", state: "not_recorded", revisions: [], last_served_at: "" }),
      ]),
    );
    render(<RunReliance identity={identity} runId="r1" />);
    const label = async (key: string) => within(await rowOf(key)).getByText(/Recalled|Reported/).textContent;
    expect(await label("k_returned")).toBe("Recalled");
    expect(await label("k_both")).toBe("Recalled, and reported as relied on");
    expect(await label("k_reported")).toBe("Reported as relied on");
    expect(await label("k_missing")).toBe("Reported as relied on, recall not recorded");
  });

  it("names a memory revision by the time its lowest version was written", async () => {
    getRunReliance.mockResolvedValue(answer([item({ revisions: [{ versions: [V1, V2] }] })]));
    render(<RunReliance identity={identity} runId="r1" />);
    const row = await rowOf("deploy_window");
    expect(within(row).getByText("Dec 3, 2026, 14:32 UTC").closest("time")).toHaveAttribute(
      "datetime",
      "2026-12-03T14:32:09.123Z",
    );
    expect(row).toHaveTextContent("Written Dec 3, 2026, 14:32 UTC");
    expect(row).not.toHaveTextContent(V1);
  });

  it("shows the digits of a memory version that is no write time", async () => {
    getRunReliance.mockResolvedValue(answer([item({ revisions: [{ versions: ["42"] }] })]));
    render(<RunReliance identity={identity} runId="r1" />);
    expect(await rowOf("deploy_window")).toHaveTextContent("Version 42");
  });

  it("names a document revision by its number", async () => {
    getRunReliance.mockResolvedValue(
      answer([item({ kind: "document", key: "docs://runbook", revisions: [{ versions: ["7"] }] })]),
    );
    render(<RunReliance identity={identity} runId="r1" />);
    expect(await rowOf("docs://runbook")).toHaveTextContent("Revision 7");
  });

  it("says a revision held with no version, and an item held with no revision", async () => {
    getRunReliance.mockResolvedValue(
      answer([
        item({ key: "by_hash", revisions: [{ versions: [] }] }),
        item({ key: "no_revision", revisions: [] }),
        item({ key: "no_record", state: "not_recorded", revisions: [], last_served_at: "" }),
      ]),
    );
    render(<RunReliance identity={identity} runId="r1" />);
    expect(within(await rowOf("by_hash")).getByText("Version not recorded")).toBeInTheDocument();
    expect(within(await rowOf("no_revision")).getByText("Revision not recorded")).toBeInTheDocument();
    // A report with no record shows no revision, never the item's latest, and no time.
    const missing = await rowOf("no_record");
    // Click UI's table repeats the column's header in each cell, for its phone layout.
    expect(missing.querySelectorAll("td")[1]).toHaveTextContent(/^Revision$/);
    expect(missing.querySelector("time")).toBeNull();
  });

  it("shows five revisions of an item and counts the rest", async () => {
    const revisions = Array.from({ length: 7 }, (_, i) => ({ versions: [String(7 - i)] }));
    getRunReliance.mockResolvedValue(
      answer([
        item({ kind: "document", key: "docs://long", revisions }),
        item({ kind: "document", key: "docs://six", revisions: revisions.slice(0, 6) }),
      ]),
    );
    render(<RunReliance identity={identity} runId="r1" />);
    const row = await rowOf("docs://long");
    for (const n of [7, 6, 5, 4, 3]) expect(within(row).getByText(String(n))).toBeInTheDocument();
    expect(within(row).queryByText("2")).toBeNull();
    expect(within(row).getByText("and 2 earlier revisions")).toBeInTheDocument();
    expect(within(await rowOf("docs://six")).getByText("and 1 earlier revision")).toBeInTheDocument();
  });

  it("a memory opens in the inspector and a document in the Library", async () => {
    getRunReliance.mockResolvedValue(
      answer([item(), item({ kind: "document", key: "docs://runbook", revisions: [{ versions: ["7"] }] })]),
    );
    render(<RunReliance identity={identity} runId="r1" />);
    fireEvent.click(within(await table()).getByRole("button", { name: "deploy_window" }));
    expect(useStore.getState().inspectedMemoryKey).toBe("deploy_window");
    fireEvent.click(within(await table()).getByRole("button", { name: "docs://runbook" }));
    expect(useStore.getState().pendingDocSourceUri).toBe("docs://runbook");
    expect(useStore.getState().view).toBe("knowledge");
  });

  // Fails when a served skill is a static chip, or its address leaves out the namespace that
  // holds it: the Skills page would then look for the name in the page's namespace.
  it("a skill opens its page on Skills, of another namespace too", async () => {
    window.history.replaceState(null, "", "/runs?namespace=team&run=r1");
    useStore.setState({ myNamespaces: [mine("team"), mine("platform")] });
    getRunReliance.mockResolvedValue(
      answer([
        item({ kind: "skill", key: "deploy-notes" }),
        item({ kind: "skill", key: "release-steps", namespace: "platform" }),
      ]),
    );
    render(<RunReliance identity={identity} runId="r1" />);
    const own = await rowOf("deploy-notes");
    // The kind stays beside the name.
    expect(within(own).getByText("skill")).toBeInTheDocument();
    fireEvent.click(within(own).getByRole("button", { name: "deploy-notes" }));
    expect(useStore.getState().view).toBe("skills");
    expect(window.location.pathname).toBe("/skills");
    expect(new URLSearchParams(window.location.search).get("skill")).toBe("team/deploy-notes");
    expect((window.history.state as { loomBack?: string }).loomBack).toBe("the run");
    fireEvent.click(within(await rowOf("release-steps")).getByRole("button", { name: "release-steps" }));
    expect(new URLSearchParams(window.location.search).get("skill")).toBe("platform/release-steps");
  });

  it("an item of a kind it does not know opens nothing and shows its kind", async () => {
    getRunReliance.mockResolvedValue(answer([item({ kind: "ticket", key: "T-1", revisions: [] })]));
    render(<RunReliance identity={identity} runId="r1" />);
    const row = await rowOf("T-1");
    expect(within(row).queryByRole("button")).toBeNull();
    expect(within(row).getByText("ticket")).toBeInTheDocument();
  });

  it("a state it has no label for draws no badge", async () => {
    getRunReliance.mockResolvedValue(answer([item({ state: "superseded" })]));
    render(<RunReliance identity={identity} runId="r1" />);
    const row = await rowOf("deploy_window");
    expect(row).not.toHaveTextContent(/superseded|Recalled|Reported/);
  });

  it("says what the list covers under the table, in view", async () => {
    getRunReliance.mockResolvedValue(answer([item()]));
    render(<RunReliance identity={identity} runId="r1" />);
    const tableEl = await table();
    const line = screen.getByText(STANDING);
    expect(tableEl.compareDocumentPosition(line) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
    expect(screen.queryByRole("tooltip")).toBeNull();
    expect(screen.queryByText(REPORT_NOTE)).toBeNull();
    expect(screen.queryByText(CUT_NOTE)).toBeNull();
  });

  it("explains a reported row's revisions only when a row is reported, and a cut list only when cut", async () => {
    getRunReliance.mockResolvedValue(answer([item({ state: "reported" })], { truncated: true }));
    render(<RunReliance identity={identity} runId="r1" />);
    await table();
    expect(screen.getByText(REPORT_NOTE)).toBeInTheDocument();
    expect(screen.getByText(CUT_NOTE)).toBeInTheDocument();
    expect(screen.getByText(STANDING)).toBeInTheDocument();
  });

  it("prints a reported version that was not served", async () => {
    getRunReliance.mockResolvedValue(
      answer([
        item({ key: "k_other", state: "reported", reported_version: V2 }),
        item({ key: "k_digits", state: "reported", revisions: [{ versions: ["42"] }], reported_version: "43" }),
        item({ key: "k_unrevised", state: "reported", revisions: [], reported_version: V2 }),
        // Served at the version it reports: the label says so, and no line repeats it.
        item({ key: "k_served", state: "reported_and_served", reported_version: V1 }),
        item({ key: "k_missing", state: "not_recorded", revisions: [], last_served_at: "", reported_version: V2 }),
      ]),
    );
    render(<RunReliance identity={identity} runId="r1" />);
    const other = await rowOf("k_other");
    // Under the revision served, by its write time and its digits: the two versions were
    // written in one minute, so the time alone would print the served one's.
    expect(other).toHaveTextContent(
      `Written Dec 3, 2026, 14:32 UTCReported version written Dec 3, 2026, 14:32 UTC (${V2}), not among the versions served`,
    );
    expect(within(other).getAllByText("Dec 3, 2026, 14:32 UTC")[1].closest("time")).toHaveAttribute(
      "datetime",
      "2026-12-03T14:32:10.123Z",
    );
    expect(await rowOf("k_digits")).toHaveTextContent("Version 42Reported version 43, not among the versions served");
    expect(await rowOf("k_unrevised")).toHaveTextContent(
      `Revision not recordedReported version written Dec 3, 2026, 14:32 UTC (${V2}), not among the versions served`,
    );
    for (const key of ["k_served", "k_missing"]) {
      expect(await rowOf(key)).not.toHaveTextContent("Reported version");
    }
    // Every report names a version: the sentence on a report with none is not drawn.
    expect(screen.queryByText(REPORT_NOTE)).toBeNull();
  });

  it("shows the no-revision sentence only for a report with no version", async () => {
    const named = item({ key: "k_named", state: "reported", reported_version: V2 });
    getRunReliance.mockResolvedValue(answer([named]));
    const { unmount } = render(<RunReliance identity={identity} runId="r1" />);
    await table();
    expect(screen.queryByText(REPORT_NOTE)).toBeNull();
    unmount();
    // One report with no version, from this server or from one that sends no such field.
    for (const bare of [
      item({ key: "k_bare", state: "reported", reported_version: "" }),
      item({ state: "reported" }),
    ]) {
      getRunReliance.mockResolvedValue(answer([named, bare]));
      const drawn = render(<RunReliance identity={identity} runId="r2" />);
      await table();
      expect(screen.getByText(REPORT_NOTE)).toBeInTheDocument();
      expect(await rowOf(bare.key)).not.toHaveTextContent("Reported version");
      drawn.unmount();
    }
  });

  it("a run that names its MCP session's run says the session's reads are listed too", async () => {
    getRunReliance.mockResolvedValue(answer([item()]));
    render(<RunReliance identity={identity} runId="r1" metadata={{ session_run: SESSION_RUN }} />);
    await table();
    const line = screen.getByText(SESSION_NOTE);
    // Under what the list covers: the standing line reads first.
    expect(screen.getByText(STANDING).compareDocumentPosition(line) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
  });

  it("a run with nothing listed that names its MCP session's run still says so", async () => {
    getRunReliance.mockResolvedValue(answer([]));
    render(<RunReliance identity={identity} runId="r1" metadata={{ session_run: SESSION_RUN }} />);
    expect(await screen.findByText(EMPTY)).toBeInTheDocument();
    expect(screen.getByText(SESSION_NOTE)).toBeInTheDocument();
  });

  // The server lists a session's reads only for a stored value of the session-run form.
  it.each([
    ["no metadata", undefined],
    ["no such key", { pr: 7 }],
    ["another run's id", { session_run: "r2" }],
    ["upper case", { session_run: SESSION_RUN.toUpperCase() }],
    ["one digit more", { session_run: `${SESSION_RUN}0` }],
    ["a number", { session_run: 7 }],
  ])("a run that names no session's run (%s) is not said to list a session's reads", async (_, metadata) => {
    getRunReliance.mockResolvedValue(answer([item()]));
    render(<RunReliance identity={identity} runId="r1" metadata={metadata} />);
    await table();
    expect(screen.getByText(STANDING)).toBeInTheDocument();
    expect(screen.queryByText(SESSION_NOTE)).toBeNull();
  });

  it("a run with nothing read or reported says what would fill the list", async () => {
    getRunReliance.mockResolvedValue(answer([]));
    render(<RunReliance identity={identity} runId="r1" />);
    expect(await screen.findByText(EMPTY)).toBeInTheDocument();
    expect(screen.getByText(STANDING)).toBeInTheDocument();
    expect(screen.queryByRole("table")).toBeNull();
  });

  it("a run the namespace does not hold says so", async () => {
    getRunReliance.mockResolvedValue(answer([], { found: false }));
    render(<RunReliance identity={identity} runId="r1" />);
    expect(await screen.findByText("This run was not found in this namespace.")).toBeInTheDocument();
    expect(screen.queryByText(EMPTY)).toBeNull();
    expect(screen.queryByRole("table")).toBeNull();
  });

  it("a failed read is an alert that says why, never the empty text or a label", async () => {
    getRunReliance.mockRejectedValue(
      new ApiError({
        status: 503,
        code: "BACKEND_UNAVAILABLE",
        message: "the store did not answer",
        requestId: "req-9",
      }),
    );
    render(<RunReliance identity={identity} runId="r1" />);
    const alert = await screen.findByRole("alert");
    expect(alert).toHaveTextContent(/^Couldn't load what this run read: .*the store did not answer/);
    expect(alert).toHaveTextContent("req-9");
    expect(screen.getByRole("heading", { name: "What this run read" })).toBeInTheDocument();
    expect(screen.queryByText(EMPTY)).toBeNull();
    expect(screen.queryByText(/Recalled|Reported/)).toBeNull();
  });

  it.each([
    ["404", new ApiError({ status: 404 })],
    ["405", new ApiError({ status: 405 })],
    ["an unknown-operation code", new ApiError({ status: 400, code: "UNKNOWN_OP" })],
  ])("a server that does not serve the read (%s) draws no section", async (_name, error) => {
    getRunReliance.mockRejectedValue(error);
    const { container } = render(<RunReliance identity={identity} runId="r1" />);
    await waitFor(() => expect(getRunReliance).toHaveBeenCalled());
    await waitFor(() => expect(container).toBeEmptyDOMElement());
    expect(screen.queryByRole("heading")).toBeNull();
    expect(screen.queryByRole("alert")).toBeNull();
  });

  describe("of a request", () => {
    const REQUEST = "req-0123456789";
    const NAME = "Served by request req-0123…";
    const requestTable = () => screen.findByRole("table", { name: NAME });

    // Fails when a request's panel says what a run's list covers, or offers a search as of
    // a run it does not have.
    it("a request's panel draws no sentence about a run and no search as of it", async () => {
      getRequestServed.mockResolvedValue(answer([item()], { truncated: true, coverage: coverage() }));
      render(<RunReliance identity={identity} requestId={REQUEST} />);
      await requestTable();
      expect(getRequestServed).toHaveBeenCalledWith(identity, REQUEST, false);
      expect(getRunReliance).not.toHaveBeenCalled();
      expect(screen.getByRole("heading", { level: 2, name: NAME })).toBeInTheDocument();
      expect(screen.getByText(REQUEST)).toBeInTheDocument();
      expect(screen.queryByText(new RegExp(NOT_LISTED.slice(0, 40)))).toBeNull();
      expect(screen.queryByText(/under this run/)).toBeNull();
      expect(screen.queryByRole("button", { name: "Search as of this run" })).toBeNull();
      expect(screen.queryByRole("table", { name: "What this run read" })).toBeNull();
      // The cut sentence and the coverage line are about the list, not a run: they stay.
      expect(screen.getByText(CUT_NOTE)).toBeInTheDocument();
      expect(screen.getByText(coverage().summary)).toBeInTheDocument();
      // A skill the request served says Back to the request.
      cleanup();
      window.history.replaceState(null, "", "/runs?namespace=team");
      getRequestServed.mockResolvedValue(answer([item({ kind: "skill", key: "deploy-notes" })]));
      render(<RunReliance identity={identity} requestId={REQUEST} />);
      fireEvent.click(within(await requestTable()).getByRole("button", { name: "deploy-notes" }));
      expect((window.history.state as { loomBack?: string }).loomBack).toBe("the request");
    });

    // Fails when the text is read through a run's read, which a request has none of.
    it("Show as served on a request reads its text", async () => {
      getRequestServed.mockImplementation(async (_id, _request, text) =>
        answer(
          [
            item({
              revisions: [
                text
                  ? { versions: [V1], match: "hash", served: { value: "ship on Tuesday", since: "current" } }
                  : { versions: [V1] },
              ],
            }),
          ],
          { coverage: coverage() },
        ),
      );
      render(<RunReliance identity={identity} requestId={REQUEST} />);
      await requestTable();
      fireEvent.click(screen.getByRole("checkbox", { name: "Show as served" }));
      expect(await screen.findByText("ship on Tuesday")).toBeInTheDocument();
      expect(getRequestServed).toHaveBeenLastCalledWith(identity, REQUEST, true);
      expect(getRunAsServed).not.toHaveBeenCalled();
      // An answer with no coverage is not drawn as the text the request was served.
      getRequestServed.mockResolvedValue(answer([item()]));
      fireEvent.click(screen.getByRole("checkbox", { name: "Show as served" }));
      await requestTable();
      fireEvent.click(screen.getByRole("checkbox", { name: "Show as served" }));
      expect(await screen.findByRole("alert")).toHaveTextContent("its answer carries no coverage");
      expect(screen.queryByRole("table", { name: NAME })).toBeNull();
    });

    // Fails when a server that does not know the read draws no panel for a request, which
    // reads as the request leaving the page, or draws a line in a run's detail.
    it("a server that does not know the op says so for a request, and draws nothing for a run", async () => {
      getRequestServed.mockRejectedValue(new ApiError({ status: 404 }));
      render(<RunReliance identity={identity} requestId={REQUEST} />);
      expect(
        await screen.findByText(
          "This server is a release behind and cannot show what a request served yet. Try again after the upgrade.",
        ),
      ).toBeInTheDocument();
      expect(screen.getByRole("heading", { name: NAME })).toBeInTheDocument();
      expect(screen.queryByRole("alert")).toBeNull();
      expect(screen.queryByRole("button", { name: "Retry" })).toBeNull();
      cleanup();
      getRunReliance.mockRejectedValue(new ApiError({ status: 404 }));
      const { container } = render(<RunReliance identity={identity} runId="r1" />);
      await waitFor(() => expect(getRunReliance).toHaveBeenCalled());
      await waitFor(() => expect(container).toBeEmptyDOMElement());
    });
  });

  it("draws ten of twelve items, then the rest on Show more", async () => {
    const items = Array.from({ length: 12 }, (_, i) => item({ key: `key_${String(i).padStart(2, "0")}` }));
    getRunReliance.mockResolvedValue(answer(items));
    render(<RunReliance identity={identity} runId="r1" />);
    const tableEl = await table();
    expect(within(tableEl).getAllByRole("button", { name: CHIP })).toHaveLength(10);
    expect(within(tableEl).queryByText("key_10")).toBeNull();
    expect(screen.getByText("Showing 10 of 12")).toBeInTheDocument();
    fireEvent.click(screen.getByRole("button", { name: "Show 2 more" }));
    expect(await within(tableEl).findByText("key_11")).toBeInTheDocument();
    expect(within(tableEl).getAllByRole("button", { name: CHIP })).toHaveLength(12);
    expect(screen.queryByRole("button", { name: /^Show / })).toBeNull();
    expect(screen.queryByText(/^Showing /)).toBeNull();
    // The press removed its button: the focus lands on the first row it added.
    await waitFor(() => expect(within(tableEl).getByRole("button", { name: "key_10" })).toHaveFocus());
  });

  it("ten items draw no Show more", async () => {
    getRunReliance.mockResolvedValue(answer(Array.from({ length: 10 }, (_, i) => item({ key: `key_${i}` }))));
    render(<RunReliance identity={identity} runId="r1" />);
    expect(within(await table()).getAllByRole("button", { name: CHIP })).toHaveLength(10);
    expect(screen.queryByRole("button", { name: /^Show / })).toBeNull();
    expect(screen.queryByText(/^Showing /)).toBeNull();
  });

  it("run Y never shows run X's items when X's answer lands last", async () => {
    let answerX: (v: RunRelianceResponse) => void = () => {};
    getRunReliance
      .mockImplementationOnce(() => new Promise((r) => (answerX = r)))
      .mockResolvedValueOnce(answer([item({ key: "key_from_y" })]));
    const { rerender } = render(<RunReliance key="x" identity={identity} runId="x" />);
    rerender(<RunReliance key="y" identity={identity} runId="y" />);
    expect(await within(await table()).findByText("key_from_y")).toBeInTheDocument();
    answerX(answer([item({ key: "key_from_x" })]));
    await new Promise((r) => setTimeout(r, 0));
    expect(screen.queryByText("key_from_x")).toBeNull();
    expect(screen.getByText("key_from_y")).toBeInTheDocument();
  });

  it("no rendered text names a state or an operation", async () => {
    getRunReliance.mockResolvedValue(
      answer(
        [
          item({ key: "k1", state: "returned" }),
          item({ key: "k2", state: "reported_and_served" }),
          item({ key: "k3", state: "reported" }),
          item({ key: "k4", state: "not_recorded", revisions: [], last_served_at: "" }),
          item({ key: "k5", state: "superseded", revisions: [{ versions: [] }] }),
        ],
        { truncated: true },
      ),
    );
    const { container } = render(<RunReliance identity={identity} runId="r1" />);
    await table();
    const text = container.textContent ?? "";
    for (const state of ["reported_and_served", "not_recorded", "returned", "superseded"]) {
      expect(text).not.toContain(state);
    }
    // "reported" is also a plain word of the labels: only the bare state is ruled out.
    expect(text).not.toMatch(/\breported\b(?! as relied on| item| memory| no memory)/);
    const { names } = await opNames();
    expect(names.has("run.get")).toBe(true);
    for (const op of names) expect(text).not.toContain(op);
  });

  it("marks a revision the run read as of another time, and no other", async () => {
    getRunReliance.mockResolvedValue(
      answer([
        item({ key: "then", revisions: [{ versions: [V1], past_time: true }] }),
        item({ key: "current", revisions: [{ versions: [V2], past_time: false }] }),
      ]),
    );
    render(<RunReliance identity={identity} runId="r1" />);
    expect(within(await rowOf("then")).getByText("Read as of an earlier time")).toBeInTheDocument();
    expect(within(await rowOf("current")).queryByText("Read as of an earlier time")).toBeNull();
  });

  it("a run with no read on record is marked incomplete, with the server's sentence", async () => {
    const summary = "Receipts as recorded now in namespace team: incomplete: 1 item is not recorded.";
    getRunReliance.mockResolvedValue(answer([], { coverage: coverage({ complete: false, summary }) }));
    render(<RunReliance identity={identity} runId="r1" />);
    expect(await screen.findByText(EMPTY)).toBeInTheDocument();
    expect(screen.getByText("incomplete")).toBeInTheDocument();
    expect(screen.getByText(summary)).toBeInTheDocument();
    // Nothing to show the text of: the control is not offered.
    expect(screen.queryByRole("checkbox", { name: "Show as served" })).toBeNull();
  });

  it("a complete answer is marked complete beside the sentence", async () => {
    getRunReliance.mockResolvedValue(answer([item()], { coverage: coverage() }));
    render(<RunReliance identity={identity} runId="r1" />);
    await table();
    expect(screen.getByText(coverage().summary)).toBeInTheDocument();
    expect(screen.getByText("complete")).toBeInTheDocument();
    expect(screen.queryByText("incomplete")).toBeNull();
  });

  // Fails when the section offers no way from a run to a search of what was recorded then.
  it("Search as of this run opens the search page at the time the run completed", async () => {
    window.history.replaceState(null, "", "/runs?namespace=team&run=r1");
    getRunReliance.mockResolvedValue(answer([item()]));
    render(<RunReliance identity={identity} runId="r1" ranAt="2026-12-03 15:04:05.123" />);
    await table();
    fireEvent.click(screen.getByRole("button", { name: "Search as of this run" }));
    expect(useStore.getState().view).toBe("recall");
    expect(window.location.pathname).toBe("/recall");
    expect(new URLSearchParams(window.location.search).get("known_as_of")).toBe("2026-12-03T15:04:05.123Z");
  });

  it("a run with no time offers no search as of it", async () => {
    getRunReliance.mockResolvedValue(answer([item()]));
    render(<RunReliance identity={identity} runId="r1" />);
    await table();
    expect(screen.queryByRole("button", { name: "Search as of this run" })).toBeNull();
  });

  // Fails when a run of another namespace offers a search of the page's namespace as of it.
  it("a run of another namespace than the page's offers no search as of it", async () => {
    getRunReliance.mockResolvedValue(answer([item()]));
    render(<RunReliance identity={{ org: "dev", namespace: "ops" }} runId="r1" ranAt="2026-12-03 15:04:05.123" />);
    await table();
    expect(screen.queryByRole("button", { name: "Search as of this run" })).toBeNull();
  });

  // Fails when the text of a server that did not read the field is drawn: the list alone
  // would read as a run whose items have no text.
  it("Show as served answered with no coverage says the server did not answer, and draws no text", async () => {
    getRunReliance.mockResolvedValue(answer([item()]));
    getRunAsServed.mockResolvedValue(answer([item()]));
    render(<RunReliance identity={identity} runId="r1" />);
    await table();
    fireEvent.click(screen.getByRole("checkbox", { name: "Show as served" }));
    expect(await screen.findByRole("alert")).toHaveTextContent(
      "The server did not answer for the time asked: its answer carries no coverage. Nothing is shown; try again.",
    );
    expect(screen.queryByRole("table", { name: "What this run read" })).toBeNull();
    expect(screen.queryByRole("columnheader", { name: "As served" })).toBeNull();
    // The control stays, so the list without the text is one click away.
    expect(screen.getByRole("checkbox", { name: "Show as served" })).toBeChecked();
  });

  it("Show as served reads the text and draws it beside what each item says now", async () => {
    useStore.setState({ myNamespaces: [mine("team"), mine("kb")] });
    getRunReliance.mockResolvedValue(answer([item()]));
    getRunAsServed.mockResolvedValue(
      answer(
        [
          item({
            key: "edited",
            revisions: [
              { versions: [V1], match: "hash", served: { value: "ship on Tuesday", since: "changed", withheld: "" } },
            ],
            now: { found: true, value: "ship on Friday" },
          }),
          item({
            key: "same",
            revisions: [{ versions: [V1], match: "version", served: { value: { day: 2 }, since: "current" } }],
            now: { found: true, value: null },
          }),
          item({ key: "gone", revisions: [{ versions: [V1], match: "none", served: null }], now: { found: false } }),
          item({
            key: "secret",
            revisions: [{ versions: [V1], match: "version", served: { value: null, withheld: "high" } }],
            now: { found: true, withheld: "high" },
          }),
          item({
            key: "scrubbed",
            revisions: [
              { versions: [V1], match: "version", served: { value: null, redacted_at: "2026-12-03T15:00:00Z" } },
            ],
            now: { found: true, value: null },
          }),
          item({
            kind: "document",
            key: "doc://runbook",
            revisions: [
              {
                versions: ["3"],
                match: "version",
                served: { passages: [{ chunk_idx: 0, text: "Restart the primary first." }], since: "deleted" },
              },
            ],
            now: { found: false },
          }),
          item({
            key: "nearest",
            revisions: [
              { versions: [V2], match: "nearest_version", served: { value: "ship on Monday", since: "current" } },
            ],
            now: { found: true, value: null },
          }),
          item({
            key: "refused",
            revisions: [{ versions: [V1], match: "version", served: { value: null, withheld: "refused" } }],
            now: { found: true, value: null },
          }),
          item({
            kind: "document",
            key: "doc://replaced",
            revisions: [
              {
                versions: ["2"],
                match: "version",
                served: { passages: [{ chunk_idx: 1, text: "Fail over by hand." }], since: "changed" },
              },
            ],
            now: { found: true },
          }),
          // The receipts name no revision: a passage of the row, with no version and no hash.
          item({ key: "unnamed", revisions: [{ versions: [], match: "none" }], now: { found: true, value: null } }),
        ],
        { coverage: coverage() },
      ),
    );
    render(<RunReliance identity={identity} runId="r1" />);
    await table();
    expect(screen.queryByRole("columnheader", { name: "As served" })).toBeNull();
    expect(getRunAsServed).not.toHaveBeenCalled();

    fireEvent.click(screen.getByRole("checkbox", { name: "Show as served" }));
    const edited = await rowOf("edited");
    expect(getRunAsServed).toHaveBeenCalledTimes(1);
    expect(getRunAsServed).toHaveBeenCalledWith(identity, "r1");
    for (const header of ["As served", "Now"]) {
      expect(screen.getByRole("columnheader", { name: header })).toBeInTheDocument();
    }
    expect(within(edited).getByText("ship on Tuesday")).toBeInTheDocument();
    expect(within(edited).getByText("changed since")).toBeInTheDocument();
    expect(within(edited).queryByText("Nearest retained version")).toBeNull();
    expect(within(edited).getByText("ship on Friday")).toBeInTheDocument();
    const same = await rowOf("same");
    expect(within(same).getByText('{"day":2}')).toBeInTheDocument();
    expect(within(same).getByText("unchanged since")).toBeInTheDocument();
    expect(within(same).getByText("Same as served")).toBeInTheDocument();
    const gone = await rowOf("gone");
    expect(within(gone).getByText("Not retained")).toBeInTheDocument();
    expect(within(gone).getByText("Not served today")).toBeInTheDocument();
    // An item with no served text has nothing today's can be the same as.
    const unnamed = await rowOf("unnamed");
    expect(within(unnamed).getByText("Not retained")).toBeInTheDocument();
    expect(within(unnamed).getByText("Served today: open the item to read it")).toBeInTheDocument();
    expect(within(unnamed).queryByText("Same as served")).toBeNull();
    expect(within(await rowOf("secret")).getAllByText("Withheld: open the memory to read it")).toHaveLength(2);
    expect(within(await rowOf("scrubbed")).getByText("Redacted")).toBeInTheDocument();
    // The receipt's version is gone: the text is marked as the nearest one retained.
    const nearest = await rowOf("nearest");
    expect(within(nearest).getByText("Nearest retained version")).toBeInTheDocument();
    expect(within(nearest).getByText("ship on Monday")).toBeInTheDocument();
    // A text a later deletion matches is said to be that, not a text to open the memory for.
    const refused = await rowOf("refused");
    expect(within(refused).getByText("The text matches a deletion and is not shown.")).toBeInTheDocument();
    expect(within(refused).queryByText("Withheld: open the memory to read it")).toBeNull();
    const document = await rowOf("doc://runbook");
    expect(within(document).getByText("Restart the primary first.")).toBeInTheDocument();
    expect(within(document).getByText("deleted since")).toBeInTheDocument();
    // A document's text of today is not in the answer: one ingested again says it changed.
    expect(within(await rowOf("doc://replaced")).getByText("Changed: open the item to read it")).toBeInTheDocument();
    // The text is read in the run's namespace alone, and the line under the list says so.
    expect(screen.getByText("1 other namespace you can read was not read.")).toBeInTheDocument();

    fireEvent.click(screen.getByRole("checkbox", { name: "Show as served" }));
    await waitFor(() => expect(screen.queryByRole("columnheader", { name: "As served" })).toBeNull());
    expect(getRunReliance).toHaveBeenCalledTimes(2);
  });

  describe("a problem report from the list", () => {
    const SHA = "c".repeat(64);
    const writer: WhoAmI = {
      authenticated: true,
      subject: "ada@example.com",
      org: "dev",
      roles: ["WRITER"],
      namespaces: ["team", "platform"],
    };
    interface Call {
      op: string;
      body: Record<string, unknown>;
    }
    let calls: Call[] = [];
    const sentTo = (op: string) => calls.filter((c) => c.op === op).map((c) => c.body);

    /** Answer each op the dialog sends from `routes`; an op with no route fails the test. */
    function serve(routes: Record<string, () => Response>) {
      vi.stubGlobal(
        "fetch",
        vi.fn(async (url: string, init?: RequestInit) => {
          const op = String(url).split("/v1/")[1];
          const { consumer: _every, ...body } = JSON.parse(String(init?.body));
          calls.push({ op, body });
          const route = routes[op];
          if (!route) throw new Error(`the list sent ${op}`);
          return route();
        }),
      );
    }
    const AS_NOW = "This report is about the item as it reads now.";
    const SINCE = "This item changed since the run read it.";
    const filed = () => Response.json({ report_id: "rep-1", state: "open", version: 1 });
    /** The memory as `memory.get` serves it now, at `version`. */
    const memoryNow = (version: string) => () =>
      Response.json({
        found: true,
        memory_key: "deploy_window",
        agent: "ops",
        user_id: "-",
        session_id: "-",
        version_text: version,
        content_sha256: SHA,
      });

    /** Open the report dialog from `key`'s row. */
    async function report(key: string) {
      const user = userEvent.setup();
      await user.click(within(await rowOf(key)).getByRole("button", { name: `Report a problem…: ${key}` }));
      await screen.findByRole("dialog", { name: `Report a problem · ${key}` });
      return user;
    }
    async function file(user: ReturnType<typeof userEvent.setup>) {
      await user.click(await screen.findByRole("radio", { name: "Incorrect" }));
      // One paste: a keystroke at a time draws the dialog once a character.
      await user.click(screen.getByLabelText("What is wrong (required)"));
      await user.paste("The window is Tuesday.");
      await user.click(screen.getByRole("button", { name: "File report" }));
    }

    beforeEach(() => {
      calls = [];
      useStore.setState({
        whoami: writer,
        myNamespaces: [mine("team", { role: "writer" }), mine("platform", { role: "writer" })],
      });
    });
    afterEach(() => {
      vi.unstubAllGlobals();
      useStore.setState({ whoami: null });
    });

    // Fails when `run_id` is missing, or when the memory is read under the dashboard's agent.
    it("files a report about a read item with the run's id", async () => {
      serve({ "memory.get": memoryNow(V1), "knowledge.reports.submit": filed });
      getRunReliance.mockResolvedValue(answer([item()]));
      render(<RunReliance identity={identity} runId="r1" />);
      const user = await report("deploy_window");
      await file(user);
      // Not the list's "reported as relied on": the confirmation names a problem report.
      expect(await screen.findByText("Problem report filed")).toBeVisible();
      expect(sentTo("memory.get")).toEqual([{ ...identity, agent: "*", memory_key: "deploy_window" }]);
      expect(sentTo("knowledge.reports.submit")).toEqual([
        {
          ...identity,
          kind: "incorrect",
          target_kind: "memory",
          target_key: "deploy_window",
          agent: "ops",
          user_id: "-",
          session_id: "-",
          target_version: V1,
          target_sha256: SHA,
          problem: "The window is Tuesday.",
          run_id: "r1",
        },
      ]);
    });

    // Fails when the version of the read record is sent: the server would refuse it, or
    // bind the words to content the person is not looking at.
    it("sends the revision the item has now", async () => {
      serve({ "memory.get": memoryNow(V2), "knowledge.reports.submit": filed });
      getRunReliance.mockResolvedValue(answer([item({ revisions: [{ versions: [V1] }] })]));
      render(<RunReliance identity={identity} runId="r1" />);
      await file(await report("deploy_window"));
      await screen.findByText("Problem report filed");
      expect(sentTo("knowledge.reports.submit")[0].target_version).toBe(V2);
    });

    // Fails when the sentence shows for a document the run read as it is now, or is missing
    // for one that changed.
    it("says a document changed since the run read it", async () => {
      const guide = (revisions: RunRelianceItem["revisions"]) =>
        answer([item({ kind: "document", key: "file:///guide.md", revisions })]);
      serve({
        "knowledge.get": () =>
          Response.json({ found: true, source_uri: "file:///guide.md", doc_id: "doc-4", revision: 4 }),
      });
      getRunReliance.mockResolvedValue(guide([{ versions: ["3"] }]));
      render(<RunReliance identity={identity} runId="r1" />);
      await report("file:///guide.md");
      expect(await screen.findByText(`${AS_NOW} ${SINCE}`)).toBeVisible();
      cleanup();

      // The second of two revisions the run read is the one the document has now.
      getRunReliance.mockResolvedValue(guide([{ versions: ["4"] }, { versions: ["3"] }]));
      render(<RunReliance identity={identity} runId="r1" />);
      await report("file:///guide.md");
      expect(await screen.findByText(AS_NOW)).toBeVisible();
      expect(screen.queryByText(SINCE, { exact: false })).toBeNull();
      cleanup();

      // A read on record without its revision may be of the one the document has now.
      getRunReliance.mockResolvedValue(guide([{ versions: [] }, { versions: ["3"] }]));
      render(<RunReliance identity={identity} runId="r1" />);
      await report("file:///guide.md");
      expect(await screen.findByText(AS_NOW)).toBeVisible();
      expect(screen.queryByText(SINCE, { exact: false })).toBeNull();
    });

    // Fails when a memory's recorded version is compared with the row's: a search hit
    // records the search document's version and a shared-scope hit the shared copy's.
    it("never says a memory changed since the run read it", async () => {
      serve({ "memory.get": memoryNow(V2) });
      getRunReliance.mockResolvedValue(answer([item({ revisions: [{ versions: [V1] }] })]));
      render(<RunReliance identity={identity} runId="r1" />);
      await report("deploy_window");
      expect(await screen.findByText(AS_NOW)).toBeVisible();
      expect(screen.queryByText(SINCE, { exact: false })).toBeNull();
    });

    // Fails when a report filed from a request's row names a run: the request has none, and
    // the server would refuse an id that is no run of the namespace.
    it("a request's rows report a problem that names no run", async () => {
      serve({ "memory.get": memoryNow(V1), "knowledge.reports.submit": filed });
      getRequestServed.mockResolvedValue(answer([item()]));
      render(<RunReliance identity={identity} requestId="req-0123456789" />);
      const table = await screen.findByRole("table", { name: "Served by request req-0123…" });
      const user = userEvent.setup();
      await user.click(within(table).getByRole("button", { name: "Report a problem…: deploy_window" }));
      await screen.findByRole("dialog", { name: "Report a problem · deploy_window" });
      await file(user);
      expect(await screen.findByText("Problem report filed")).toBeVisible();
      const [sent] = sentTo("knowledge.reports.submit");
      expect(sent).toMatchObject({ target_kind: "memory", target_key: "deploy_window", target_version: V1 });
      expect(sent).not.toHaveProperty("run_id");
    });

    // Fails when a report is offered where it could name no revision of a memory or document.
    it("offers no report on a skill row", async () => {
      serve({});
      getRunReliance.mockResolvedValue(
        answer([
          item({ kind: "skill", key: "deploy-checklist" }),
          item({ key: "unrecorded", state: "not_recorded", revisions: [], last_served_at: "" }),
          item({ key: "deploy_window" }),
        ]),
      );
      render(<RunReliance identity={identity} runId="r1" />);
      expect(within(await rowOf("deploy-checklist")).queryByRole("button", { name: /^Report a problem/ })).toBeNull();
      expect(within(await rowOf("unrecorded")).queryByRole("button", { name: /^Report a problem/ })).toBeNull();
      expect(
        within(await rowOf("deploy_window")).getByRole("button", { name: "Report a problem…: deploy_window" }),
      ).toBeInTheDocument();
      expect(calls).toEqual([]);
    });

    it("a run with no row to report keeps its columns", async () => {
      getRunReliance.mockResolvedValue(answer([item({ kind: "skill", key: "deploy-checklist" })]));
      render(<RunReliance identity={identity} runId="r1" />);
      await table();
      expect(screen.getAllByRole("columnheader").map((h) => h.textContent)).toEqual([
        "Item",
        "Revision",
        "Recall and report",
        "Last read",
      ]);
    });

    // Chaos: the item was deleted after the run read it. Fails when a form is offered for
    // it, or a report is sent.
    it("disables the report for an item that is gone", async () => {
      serve({ "memory.get": () => Response.json({ found: false, memory_key: "deploy_window" }) });
      getRunReliance.mockResolvedValue(answer([item()]));
      render(<RunReliance identity={identity} runId="r1" />);
      const user = await report("deploy_window");
      const GONE = "This memory is gone: it was deleted, renamed or replaced. A report names an item that can be read.";
      expect(await screen.findByText(GONE, { selector: "p" })).toBeVisible();
      expect(screen.queryByLabelText("What is wrong (required)")).toBeNull();
      const button = screen.getByRole("button", { name: "File report" });
      expect(button).toHaveAttribute("aria-disabled", "true");
      expect(button).toHaveAccessibleDescription(GONE);
      await user.click(button);
      expect(sentTo("knowledge.reports.submit")).toEqual([]);
    });

    // Fails when an item of another namespace is read or reported in the run's namespace,
    // or when its report names the run: the server refuses a run of another namespace.
    it("reports an item of another namespace in that namespace", async () => {
      useStore.setState({ myNamespaces: [mine("team", { role: "writer" }), mine("platform", { role: "writer" })] });
      serve({
        "knowledge.get": () =>
          Response.json({ found: true, source_uri: "file:///guide.md", doc_id: "doc-4", revision: 4 }),
        "knowledge.reports.submit": filed,
      });
      getRunReliance.mockResolvedValue(
        answer([
          item({ kind: "document", key: "file:///guide.md", namespace: "platform", revisions: [{ versions: ["3"] }] }),
        ]),
      );
      render(<RunReliance identity={identity} runId="r1" />);
      const user = await report("file:///guide.md");
      expect(await screen.findByText(/This item changed since the run read it\.$/)).toBeVisible();
      await file(user);
      await screen.findByText("Problem report filed");
      expect(sentTo("knowledge.get")).toEqual([{ org: "dev", namespace: "platform", source_uri: "file:///guide.md" }]);
      expect(sentTo("knowledge.reports.submit")).toEqual([
        {
          org: "dev",
          namespace: "platform",
          kind: "incorrect",
          target_kind: "document",
          target_key: "file:///guide.md",
          target_doc_id: "doc-4",
          target_version: 4,
          problem: "The window is Tuesday.",
        },
      ]);
    });
  });
});
