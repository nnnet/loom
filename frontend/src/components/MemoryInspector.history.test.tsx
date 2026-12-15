import { act, cleanup, render, screen, waitFor, within } from "../test/rtl";
import userEvent from "@testing-library/user-event";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import type { Coverage, Identity, MemoryDetail, MemoryHistoryEntry, MyNamespaceEntry, WhoAmI } from "../api";
import { absoluteTime } from "../lib/format";
import { resetNamespaceRoleCache } from "../lib/namespaceRole";
import { versionLabel, versionPhrase, WITHHELD_WORDS } from "../lib/pastTimeWords";
import { useStore } from "../lib/state";
import { axeViolations } from "../test/axe";
import { MemoryInspector } from "./MemoryInspector";

// Each history version is labelled against the previous version of the same memory:
// a namespace-wide read interleaves another writer's rows of the key.

const LIVE: MemoryDetail = {
  found: true,
  value: "shared text",
  memory_type: "semantic",
  confidence: 1,
  version: 3,
  pinned: false,
  created_at: "2026-09-18T09:00:00Z",
  updated_at: "2026-09-18T09:00:00Z",
  tags: ["owner:new"],
  status: "active",
  agent: "a",
};

const row = (patch: Partial<MemoryHistoryEntry>): MemoryHistoryEntry => ({
  memory_id: "m-a",
  version: 1,
  value: "shared text",
  content_sha256: "s1",
  created_at: "2026-09-18T09:00:00Z",
  tombstoned_at: null,
  redacted_at: null,
  source_trace: "",
  confidence: 1,
  tags: [],
  ...patch,
});

// Each version has its own written time: an older row is labelled by it.
const HISTORY = [
  row({ version: 3, tags: ["owner:new"], written_at: "2026-09-18T12:00:00Z" }),
  row({
    memory_id: "m-b",
    version: 2,
    verified_at: "2026-09-18T09:00:00Z",
    verified_by: "b",
    lock_mode: "frozen",
    written_at: "2026-09-18T11:00:00Z",
  }),
  row({ version: 1, tags: ["owner:old"], written_at: "2026-09-18T10:00:00Z" }),
];

vi.mock("./Toast", () => ({
  toast: vi.fn(),
  toastError: vi.fn(),
  toastWithId: vi.fn(),
  ToastViewport: () => null,
}));

vi.mock("../api", async (importOriginal) => {
  const actual = await importOriginal<typeof import("../api")>();
  return {
    ...actual,
    getMemory: vi.fn(async () => LIVE),
    setMemory: vi.fn(),
    pinMemory: vi.fn(),
    memoryHistory: vi.fn(async () => ({ rows: HISTORY })),
    memoryRelated: vi.fn(async () => ({ results: [] })),
    memoryLineage: vi.fn(async () => ({ steps: [] })),
    getProvenance: vi.fn(async () => ({ found: false })),
    listMemories: vi.fn(async () => ({ entries: [], total: 0 })),
    conflictKeys: vi.fn(async (): Promise<string[]> => []),
    listMine: vi.fn(async () => []),
  };
});
// 12 memories rest on the key.
vi.mock("../api/upstream", async (importOriginal) => ({
  ...(await importOriginal<typeof import("../api/upstream")>()),
  countDependents: vi.fn(async () => 12),
}));
import { getMemory, memoryHistory, pinMemory, setMemory } from "../api";
import { toast, toastWithId } from "./Toast";

const identity = { org: "dev", namespace: "team", agent: "*" };

beforeEach(() => {
  vi.clearAllMocks();
  sessionStorage.clear();
  vi.mocked(getMemory).mockImplementation(async () => LIVE);
  vi.mocked(memoryHistory).mockImplementation(async () => ({ rows: HISTORY }));
});
afterEach(() => {
  cleanup();
  vi.unstubAllGlobals();
  useStore.setState({ whoami: null, myNamespaces: null, identity: null, inspectedMemoryKey: null });
});

describe("MemoryInspector history labels", () => {
  it("compares a version with its own memory's previous version, not the adjacent row", async () => {
    useStore.setState({ identity, inspectedMemoryKey: "k" });
    render(<MemoryInspector identity={identity} memoryKey="k" onClose={() => {}} onChanged={() => {}} />);
    await screen.findAllByText("shared text");
    await userEvent.click(screen.getByRole("button", { name: /History/ }));
    await waitFor(() => expect(memoryHistory).toHaveBeenCalled());
    expect(await screen.findByText("tags +owner:new −owner:old")).toBeInTheDocument();
    expect(screen.queryByText(/verification revoked|unlocked/)).toBeNull();
  });

  // Fails when the reason is not drawn, is drawn under another version, loses its line
  // break, or its markup becomes elements.
  it("shows why a version was rejected under that version, as text", async () => {
    const reason = "The board withdrew it.\n<b>See the minutes</b>";
    vi.mocked(memoryHistory).mockImplementation(async () => ({
      rows: [row({ version: 2, status: "rejected", rejection_reason: reason }), row({ version: 1 })],
    }));
    useStore.setState({ identity, inspectedMemoryKey: "k" });
    render(<MemoryInspector identity={identity} memoryKey="k" onClose={() => {}} onChanged={() => {}} />);
    await screen.findAllByText("shared text");
    await userEvent.click(screen.getByRole("button", { name: /History/ }));
    const shown = await screen.findAllByTestId("history-rejection-reason");
    expect(shown).toHaveLength(1);
    expect(shown[0].textContent).toBe(`Rejected: ${reason}`);
    expect(shown[0].children).toHaveLength(0);
    expect(shown[0].className).toContain("whitespace-pre-wrap");
    // The rejected version is the newest: its row is the one labelled Current.
    expect(within(shown[0].parentElement as HTMLElement).getByText("Current")).toBeInTheDocument();
  });
});

// An earlier version comes back as a new version over the head the drawer shows: one
// memory.update_by_id that names the head's hash and changes nothing but the value.

/** The server's hash of a value, as memory.get, memory.history and a write answer it. */
const sha = (value: unknown) => `sha:${JSON.stringify(value)}`;

const TEAM = { plan: "team", seats: 5 };
const HEAD: MemoryDetail = {
  ...LIVE,
  memory_id: "m-plan",
  value: { plan: "pro", seats: 9 },
  content_sha256: sha({ plan: "pro", seats: 9 }),
  tags: ["billing"],
  pinned: true,
  expires_at: "2027-01-01T00:00:00Z",
  char_limit: 2000,
};
const version = (n: number, value: unknown, patch: Partial<MemoryHistoryEntry> = {}) =>
  row({
    memory_id: "m-plan",
    version: n,
    version_text: String(n),
    value,
    content_sha256: sha(value),
    written_at: `2026-09-2${n}T09:00:00Z`,
    ...patch,
  });
const VERSIONS = [version(3, HEAD.value), version(2, TEAM), version(1, "free plan")];
/** The restored version in a sentence: its recorded time, in the runner's zone. */
const TEAM_PHRASE = versionPhrase(versionLabel(VERSIONS[1], false));
const RESTORE = "Restore this version";

/** The expand button of a history row, by the row's memory and exact version. */
const historyRow = (id: string) => document.querySelector<HTMLElement>(`[data-history-row="${id}"]`);
const historyRows = () => [...document.querySelectorAll<HTMLElement>("[data-history-row]")];

const person: WhoAmI = {
  authenticated: true,
  subject: "o@example.com",
  org: "dev",
  roles: ["USER"],
  namespaces: ["team"],
};
const grant = (role: MyNamespaceEntry["role"]): MyNamespaceEntry => ({
  namespace: "team",
  role,
  status: "active",
  visibility: "private",
  description: "",
  joined_at: null,
  is_new: false,
});

/** memory.update_by_id as the server answers it for the row whose live hash is `head`: a
 *  write naming another hash is refused and one naming none is taken, as on the server.
 *  `unwritten`: the id reaches no one live row the caller can write, so nothing is written. */
function serve(head: string, state: { refusal?: [number, string]; unwritten?: boolean } = {}) {
  const writes: Record<string, unknown>[] = [];
  const written: { content_sha256: string }[] = [];
  const refuse = (status: number, code: string) =>
    Response.json({ detail: { code, message: `memory.update_by_id refused (${code})` } }, { status });
  vi.stubGlobal(
    "fetch",
    vi.fn(async (url: string, init?: RequestInit) => {
      if (!String(url).endsWith("/v1/memory.update_by_id")) return Response.json({});
      const body = JSON.parse(String(init?.body));
      writes.push(body);
      if (state.unwritten) return Response.json({ updated: false });
      if (state.refusal) return refuse(...state.refusal);
      if (body.if_match_sha256 && body.if_match_sha256 !== head) return refuse(409, "PRECONDITION_FAILED");
      const answer = { updated: true, new_version: 4, content_sha256: sha(body.value) };
      written.push(answer);
      return Response.json(answer);
    }),
  );
  return { writes, written };
}

async function openVersion(
  text: RegExp,
  opts: { role?: MyNamespaceEntry["role"]; head?: MemoryDetail; rows?: MemoryHistoryEntry[] } = {},
) {
  // Each drawer counts its own reads and opens with History closed: a test may open more
  // than one, and the drawer remembers its open sections for the session.
  sessionStorage.clear();
  vi.mocked(getMemory).mockClear();
  vi.mocked(memoryHistory).mockClear();
  vi.mocked(getMemory).mockImplementation(async () => opts.head ?? HEAD);
  vi.mocked(memoryHistory).mockImplementation(async () => ({ rows: opts.rows ?? VERSIONS }));
  resetNamespaceRoleCache();
  useStore.setState({
    authed: true,
    whoami: person,
    myNamespaces: [grant(opts.role ?? "writer")],
    identity,
    inspectedMemoryKey: "k",
  });
  render(<MemoryInspector identity={identity} memoryKey="k" onClose={() => {}} onChanged={() => {}} />);
  await userEvent.click(await screen.findByRole("button", { name: /History/ }));
  await userEvent.click(await screen.findByText(text));
}

const restoreButton = () => screen.findByRole("button", { name: RESTORE });

async function confirmRestore() {
  await userEvent.click(await restoreButton());
  const dialog = await screen.findByRole("dialog", { name: RESTORE });
  await userEvent.click(within(dialog).getByRole("button", { name: "Restore" }));
}

describe("MemoryInspector history restore", () => {
  it("a restore writes the chosen version's value", async () => {
    const server = serve(HEAD.content_sha256 ?? "");
    await openVersion(/"team"/);
    await userEvent.click(await restoreButton());
    // The confirmation shows the text that becomes current and what the write does.
    const dialog = await screen.findByRole("dialog", { name: RESTORE });
    expect(dialog).toHaveTextContent('"plan": "team"');
    expect(dialog).toHaveTextContent(
      `The text of ${TEAM_PHRASE} becomes the current value of k. A new version is written with it; nothing is deleted.`,
    );
    expect(await axeViolations(dialog)).toEqual([]);
    expect(server.writes).toHaveLength(0);
    await userEvent.click(within(dialog).getByRole("button", { name: "Restore" }));
    await waitFor(() => expect(toast).toHaveBeenCalledWith(`Restored ${TEAM_PHRASE} as a new version`, "ok"));
    // The value as the version holds it, an object here: its text form would hash apart.
    expect(server.writes[0]?.value).toEqual(TEAM);
    expect(server.written[0]?.content_sha256).toBe(VERSIONS[1]?.content_sha256);
    await waitFor(() => expect(screen.queryByRole("dialog", { name: RESTORE })).toBeNull());
    // The drawer shows what the write left: the row and its history are read again.
    await waitFor(() => expect(getMemory).toHaveBeenCalledTimes(2));
    await waitFor(() => expect(memoryHistory).toHaveBeenCalledTimes(2));
  });

  it("the restore dialog says how many memories rest on the key", async () => {
    await openVersion(/"team"/);
    await userEvent.click(await restoreButton());
    expect(await screen.findByRole("dialog", { name: RESTORE })).toHaveTextContent(
      "12 memories rest on this key; restoring text other than what they stood behind flags them.",
    );
  });

  it("a restore keeps the head's tags, pin and expiry", async () => {
    const server = serve(HEAD.content_sha256 ?? "");
    await openVersion(/"team"/);
    await confirmRestore();
    await waitFor(() => expect(server.writes).toHaveLength(1));
    // The revision names the row, the value, the head's hash and the row's cap, and nothing
    // else: the tags, the pin, the files and the expiry stay the head's. A memory.set is
    // refused over a pinned head and reads the files again from the restored text.
    expect(server.writes[0]).toEqual({
      consumer: "loom-ui",
      org: "dev",
      memory_id: "m-plan",
      value: TEAM,
      if_match_sha256: HEAD.content_sha256,
      char_limit: 2000,
    });
    expect(setMemory).not.toHaveBeenCalled();
    expect(pinMemory).not.toHaveBeenCalled();
  });

  it("a redacted version offers no restore", async () => {
    const rows = [VERSIONS[0], version(2, "[REDACTED]", { redacted_at: "2026-09-19T09:00:00Z" }), VERSIONS[2]];
    await openVersion(/\[REDACTED\]/, { rows: rows as MemoryHistoryEntry[] });
    // Its diff is open, so its actions are drawn: none restores a scrubbed value.
    await waitFor(() => expect(historyRow("m-plan:2")).toHaveAttribute("aria-expanded", "true"));
    expect(screen.queryByRole("button", { name: "Restore this version" })).toBeNull();
    await userEvent.click(screen.getByText("free plan"));
    expect(await restoreButton()).toBeInTheDocument();
  });

  it("a restore is refused where an edit is", async () => {
    // A read_only lock in force: the button is there, unavailable, and opens nothing.
    await openVersion(/"team"/, { head: { ...HEAD, lock_mode: "read_only", lock_reason: "audited" } });
    expect(await restoreButton()).toHaveAccessibleDescription("Locked read only: unlock it to restore a version.");
    await userEvent.click(await restoreButton());
    expect(screen.queryByRole("dialog", { name: RESTORE })).toBeNull();
    cleanup();

    // A role below writer: the reason an edit gives.
    await openVersion(/"team"/, { role: "viewer" });
    expect(await restoreButton()).toHaveAccessibleDescription("Needs writer on team. An admin of it can grant that.");
    cleanup();

    // A lock set after the drawer read the row: the server refuses, and the row is read again.
    const locked = serve(HEAD.content_sha256 ?? "", { refusal: [423, "LOCKED"] });
    await openVersion(/"team"/);
    await confirmRestore();
    await waitFor(() =>
      expect(toastWithId).toHaveBeenCalledWith("Locked read only: nothing was restored.", "info", expect.anything()),
    );
    await waitFor(() => expect(getMemory).toHaveBeenCalledTimes(2));
    expect(locked.writes).toHaveLength(1);
    cleanup();

    // A value deleted since: no live row takes the write, and the re-read finds none.
    const gone = serve(HEAD.content_sha256 ?? "", { unwritten: true });
    await openVersion(/"team"/);
    vi.mocked(getMemory).mockImplementation(async () => ({ ...HEAD, found: false }));
    await confirmRestore();
    await waitFor(() => expect(toast).toHaveBeenCalledWith("This memory is no longer live", "info"));
    expect(gone.writes).toHaveLength(1);
    expect(toast).not.toHaveBeenCalledWith(`Restored ${TEAM_PHRASE} as a new version`, "ok");
  });

  it("a restore that wrote nothing over a live row says how an edit saves the text", async () => {
    // A live row whose id a second namespace the caller writes also holds (a restored copy
    // keeps the ids): the write by id is taken by neither. An edit writes by the key, and
    // memory.set refuses a changed value over a pinned row, so the pin comes off first.
    const held = serve(HEAD.content_sha256 ?? "", { unwritten: true });
    await openVersion(/"team"/);
    await confirmRestore();
    await waitFor(() =>
      expect(toast).toHaveBeenCalledWith(
        `Nothing was restored. Unpin this memory, then use Edit to save the text of ${TEAM_PHRASE}.`,
        "info",
      ),
    );
    expect(held.writes).toHaveLength(1);
    await waitFor(() => expect(getMemory).toHaveBeenCalledTimes(2));
    expect(toast).not.toHaveBeenCalledWith("This memory is no longer live", "info");
    expect(toast).not.toHaveBeenCalledWith(`Restored ${TEAM_PHRASE} as a new version`, "ok");
    cleanup();

    // The same row without a pin: an edit takes the text as it is.
    vi.mocked(toast).mockClear();
    const unpinned = { ...HEAD, pinned: false };
    serve(unpinned.content_sha256 ?? "", { unwritten: true });
    await openVersion(/"team"/, { head: unpinned });
    await confirmRestore();
    await waitFor(() =>
      expect(toast).toHaveBeenCalledWith(
        `Nothing was restored. Use Edit to save the text of ${TEAM_PHRASE} instead.`,
        "info",
      ),
    );
    expect(toast).not.toHaveBeenCalledWith(expect.stringContaining("Unpin"), "info");
  });

  it("a restore that wrote nothing claims no more when the row cannot be read again", async () => {
    const server = serve(HEAD.content_sha256 ?? "", { unwritten: true });
    await openVersion(/"team"/);
    vi.mocked(getMemory).mockImplementation(async () => {
      throw new Error("the server did not answer");
    });
    await confirmRestore();
    await waitFor(() => expect(toast).toHaveBeenCalledWith("Nothing was restored", "info"));
    expect(server.writes).toHaveLength(1);
    // Whether the row is live is not known: the line says neither that it went nor how to
    // save the text.
    expect(toast).not.toHaveBeenCalledWith("This memory is no longer live", "info");
    expect(toast).not.toHaveBeenCalledWith(expect.stringContaining("Edit"), "info");
    expect(toast).not.toHaveBeenCalledWith(`Restored ${TEAM_PHRASE} as a new version`, "ok");
  });

  it("a head that moved since it was shown refuses the restore", async () => {
    // Another write landed after the drawer read the row: the live hash is no longer its.
    const server = serve(sha("someone else's text"));
    await openVersion(/"team"/);
    await confirmRestore();
    await waitFor(() =>
      expect(toastWithId).toHaveBeenCalledWith(
        "This memory changed since it was opened. Check the current content, then try again.",
        "info",
        expect.anything(),
      ),
    );
    // Sent with the hash the drawer showed; without one the server would have taken it.
    expect(server.writes[0]?.if_match_sha256).toBe(HEAD.content_sha256);
    expect(server.written).toHaveLength(0);
    expect(toast).not.toHaveBeenCalledWith(`Restored ${TEAM_PHRASE} as a new version`, "ok");
    await waitFor(() => expect(getMemory).toHaveBeenCalledTimes(2));
  });

  it("a refusal that leaves the row as shown keeps the confirmation open and says why", async () => {
    serve(HEAD.content_sha256 ?? "", { refusal: [409, "PINNED_CONFLICT"] });
    await openVersion(/"team"/);
    await confirmRestore();
    const dialog = await screen.findByRole("dialog", { name: RESTORE });
    expect(await within(dialog).findByRole("alert")).toHaveTextContent(
      "This text contradicts a pinned memory, so nothing was restored. Unpin that memory or correct it first.",
    );
    expect(toast).not.toHaveBeenCalledWith(`Restored ${TEAM_PHRASE} as a new version`, "ok");
  });
});

// The list reads twenty versions and pages to older ones by the server's cursor. A row is
// named by its recorded time, held by its memory and exact version, and says its period,
// its amendment, why it was redacted, when it was retired and that its text is withheld.

/** `count` versions of one memory, newest first from `newest` down, each written a minute
 *  after the one before and each with its own exact version. */
const versions = (count: number, newest: number): MemoryHistoryEntry[] =>
  Array.from({ length: count }, (_, i) => {
    const n = newest - i;
    return row({
      memory_id: "m-long",
      version: n,
      version_text: String(n),
      value: `text ${n}`,
      content_sha256: `s${n}`,
      written_at: `2026-09-01T00:${String(n).padStart(2, "0")}:00Z`,
    });
  });

type Page = { rows: MemoryHistoryEntry[]; next_cursor?: string | null };

/** memory.history answering the page each cursor names; "" is the read with no cursor. */
const servePages = (pages: Record<string, Page | (() => Promise<Page>)>) =>
  vi.mocked(memoryHistory).mockImplementation(async (_id, _key, _limit, period) => {
    const page = pages[period?.cursor ?? ""];
    return typeof page === "function" ? page() : page;
  });

const NEWEST_20 = { rows: versions(20, 25), next_cursor: "c1" };
const OLDEST_5 = { rows: versions(5, 5) };

/** The drawer on key `k` with History open, read as `role`. */
async function openList(role: MyNamespaceEntry["role"] = "writer", head: MemoryDetail = LIVE) {
  vi.mocked(getMemory).mockImplementation(async () => head);
  resetNamespaceRoleCache();
  useStore.setState({ authed: true, whoami: person, myNamespaces: [grant(role)], identity, inspectedMemoryKey: "k" });
  const view = render(<MemoryInspector identity={identity} memoryKey="k" onClose={() => {}} onChanged={() => {}} />);
  await userEvent.click(await screen.findByRole("button", { name: /History/ }));
  await waitFor(() => expect(historyRows().length).toBeGreaterThan(0));
  return view;
}

const header = () => screen.getByRole("button", { name: /History/ });
const olderButton = () => screen.getByRole("button", { name: "Show older versions" });
/** The block of one row: its checkbox, its button and the lines under it. */
const rowBox = (id: string) => historyRow(id)?.parentElement as HTMLElement;
const ROW_LINES = ["history-period", "history-redaction-reason", "history-retired", "history-withheld"];

describe("MemoryInspector history paging and rows", () => {
  it("reads the newest 20 and offers older versions while a cursor remains", async () => {
    servePages({ "": NEWEST_20 });
    await openList();
    expect(memoryHistory).toHaveBeenCalledTimes(1);
    // Twenty rows, and no cursor: the first page.
    expect(vi.mocked(memoryHistory).mock.calls[0]).toEqual([identity, "k", 20]);
    expect(historyRows()).toHaveLength(20);
    const sentence = screen.getByText("Showing the newest 20 versions");
    expect(sentence).toHaveAttribute("role", "status");
    // A count in the header would read as the total.
    expect(header()).not.toHaveTextContent("versions");
    expect(olderButton()).toBeInTheDocument();
    expect(screen.queryByText("Only this version.")).toBeNull();
  });

  it("Show older versions reads the next page by the cursor and appends it", async () => {
    servePages({ "": NEWEST_20, c1: OLDEST_5 });
    await openList();
    await userEvent.click(olderButton());
    await waitFor(() => expect(historyRows()).toHaveLength(25));
    expect(vi.mocked(memoryHistory).mock.calls[1]).toEqual([identity, "k", 20, { cursor: "c1" }]);
    // Appended after the loaded ones, in the order answered.
    expect(historyRows().map((el) => el.dataset.historyRow)).toEqual(
      [...NEWEST_20.rows, ...OLDEST_5.rows].map((h) => `m-long:${h.version_text}`),
    );
    // No cursor is left: the button and the sentence go, and the count is the total.
    expect(screen.queryByRole("button", { name: "Show older versions" })).toBeNull();
    expect(screen.queryByText(/Showing the newest/)).toBeNull();
    expect(header()).toHaveTextContent("25 versions");
    // The button held the focus: the first version the page added takes it, not the drawer.
    expect(historyRow("m-long:5")).toHaveFocus();
  });

  it("the button keeps the focus while another page is left", async () => {
    servePages({ "": NEWEST_20, c1: { rows: versions(3, 5), next_cursor: "c2" } });
    await openList();
    await userEvent.click(olderButton());
    await waitFor(() => expect(historyRows()).toHaveLength(23));
    expect(olderButton()).toHaveFocus();
    expect(screen.getByRole("status")).toHaveTextContent("Showing the newest 23 versions");
    expect(header()).not.toHaveTextContent("versions");
  });

  it("a failed older page keeps the rows and offers Retry", async () => {
    let fail = true;
    servePages({
      "": NEWEST_20,
      c1: async () => {
        if (fail) throw new Error("This server does not read cursor on memory.history.");
        return OLDEST_5;
      },
    });
    await openList();
    await userEvent.click(olderButton());
    const alert = await screen.findByRole("alert");
    expect(alert).toHaveTextContent("Older versions could not be read.");
    expect(historyRows()).toHaveLength(20);
    expect(screen.getByRole("status")).toHaveTextContent("Showing the newest 20 versions");
    expect(screen.queryByRole("button", { name: "Show older versions" })).toBeNull();
    // The same control reaches the rest: a press sends the cursor again.
    fail = false;
    await userEvent.click(screen.getByRole("button", { name: "Retry" }));
    await waitFor(() => expect(historyRows()).toHaveLength(25));
    expect(vi.mocked(memoryHistory).mock.calls[2]).toEqual([identity, "k", 20, { cursor: "c1" }]);
    expect(screen.queryByRole("alert")).toBeNull();
    expect(screen.queryByRole("button", { name: "Retry" })).toBeNull();
  });

  it("one version and a cursor is a list, not Only this version", async () => {
    // The server's guards can hide every other row of a first page that still has a cursor.
    servePages({ "": { rows: versions(1, 9), next_cursor: "c1" } });
    await openList();
    expect(historyRows()).toHaveLength(1);
    expect(screen.queryByText("Only this version.")).toBeNull();
    expect(screen.getByRole("status")).toHaveTextContent(/^Showing the newest version$/);
    expect(olderButton()).toBeInTheDocument();
  });

  it("an amendment beside the head opens alone", async () => {
    // memory.amend stamps its correction two nanoseconds below the head's new copy: as
    // numbers the two versions are one value, and only the exact text tells them apart.
    const rounded = Number("1790000000000000002");
    expect(rounded).toBe(Number("1790000000000000000"));
    const pair = [
      row({ memory_id: "m-a", version: rounded, version_text: "1790000000000000002", value: "owner is A" }),
      row({
        memory_id: "m-a",
        version: rounded,
        version_text: "1790000000000000000",
        value: "owner was B",
        amend: true,
        written_at: "2026-09-18T08:00:00Z",
      }),
    ];
    servePages({ "": { rows: pair } });
    const logged = vi.spyOn(console, "error").mockImplementation(() => {});
    await openList();
    await userEvent.click(historyRow("m-a:1790000000000000000") as HTMLElement);
    // One difference, under the amendment; the head's row draws none and stays closed.
    await waitFor(() => expect(screen.getAllByText("+ Current")).toHaveLength(1));
    expect(within(rowBox("m-a:1790000000000000000")).getByText("+ Current")).toBeInTheDocument();
    expect(within(rowBox("m-a:1790000000000000002")).queryByText("+ Current")).toBeNull();
    expect(logged.mock.calls.filter((call) => String(call[0]).includes("same key"))).toEqual([]);
    logged.mockRestore();
  });

  it("a row says its period, its amendment, its redaction reason, its retirement and that its text is withheld", async () => {
    const from = "2026-08-01T00:00:00Z";
    const to = "2026-08-15T00:00:00Z";
    const retired = "2026-08-20T00:00:00Z";
    const [head, period, amendment, redacted, gone, withheld, plain] = versions(7, 7);
    servePages({
      "": {
        rows: [
          head,
          { ...period, valid_from: from, valid_basis: "stated", valid_to: to },
          { ...amendment, amend: true },
          { ...redacted, value: null, redacted_at: retired, redaction_reason: "card number|human:ana" },
          { ...gone, retired_at: retired },
          { ...withheld, value: null, withheld: "refused" },
          plain,
        ],
      },
    });
    await openList();
    const line = (n: number, testId: string) => within(rowBox(`m-long:${n}`)).getByTestId(testId);
    expect(line(6, "history-period")).toHaveTextContent(
      `Holds from ${absoluteTime(from)} (date stated) to ${absoluteTime(to)}`,
    );
    expect(line(6, "history-period")).not.toHaveTextContent("Amended period");
    // An amendment with no served period shows its mark alone.
    expect(line(5, "history-period").textContent).toBe("Amended period");
    // The reason, without the actor stored after it; text, as a person's words are drawn.
    expect(line(4, "history-redaction-reason").textContent).toBe("Redacted: card number");
    expect(line(4, "history-redaction-reason").className).toContain("whitespace-pre-wrap");
    expect(line(3, "history-retired").textContent).toBe(`Retired ${absoluteTime(retired)}`);
    expect(line(2, "history-withheld").textContent).toBe(WITHHELD_WORDS);
    // The lines sit under the button, so its name does not grow with them.
    expect(historyRow("m-long:6")).not.toHaveTextContent("Holds from");
    // Each row draws its own line only, and a row with nothing to say draws none.
    const drawn = (n: number) => ROW_LINES.filter((id) => within(rowBox(`m-long:${n}`)).queryByTestId(id));
    expect([7, 6, 5, 4, 3, 2, 1].map(drawn)).toEqual([
      [],
      ["history-period"],
      ["history-period"],
      ["history-redaction-reason"],
      ["history-retired"],
      ["history-withheld"],
      [],
    ]);
  });

  it("a delete shows no period line", async () => {
    const [head, deleted, older] = versions(3, 3);
    const period = { valid_from: "2026-08-01T00:00:00Z", valid_basis: "stated", valid_to: "2026-08-15T00:00:00Z" };
    servePages({
      "": {
        rows: [head, { ...deleted, ...period, amend: true, value: null, tombstoned_at: "2026-09-02T00:00:00Z" }, older],
      },
    });
    await openList();
    expect(within(rowBox("m-long:2")).getByText("· tombstoned")).toBeInTheDocument();
    expect(within(rowBox("m-long:2")).queryByTestId("history-period")).toBeNull();
    expect(screen.queryByText(/Holds from/)).toBeNull();
  });

  it("a server a release behind lists its rows with no way to older ones", async () => {
    // Its rows carry a redaction reason and none of the period fields, and its answer
    // carries no cursor.
    const rows = versions(20, 20).map((h, i) =>
      i === 3 ? { ...h, value: null, redacted_at: "2026-09-02T00:00:00Z", redaction_reason: "card number|" } : h,
    );
    servePages({ "": { rows } });
    await openList();
    expect(historyRows()).toHaveLength(20);
    expect(screen.getByTestId("history-redaction-reason").textContent).toBe("Redacted: card number");
    expect(screen.queryByTestId("history-period")).toBeNull();
    expect(screen.queryByTestId("history-retired")).toBeNull();
    expect(screen.queryByRole("button", { name: "Show older versions" })).toBeNull();
    expect(screen.queryByText(/Showing the newest/)).toBeNull();
    expect(header()).toHaveTextContent("20 versions");
  });

  it("an older page that answers after the drawer moved to another memory is dropped", async () => {
    let answer: (page: Page) => void = () => {};
    const held = new Promise<Page>((resolve) => {
      answer = resolve;
    });
    const other = versions(2, 42).map((h) => ({ ...h, memory_id: "m-other" }));
    vi.mocked(memoryHistory).mockImplementation(async (_id, key, _limit, period) => {
      if (key === "k2") return period?.cursor ? { rows: [] } : { rows: other, next_cursor: "other" };
      return period?.cursor ? held : NEWEST_20;
    });
    const view = await openList();
    await userEvent.click(olderButton());
    await waitFor(() => expect(olderButton()).toHaveAttribute("aria-busy", "true"));
    // The drawer moves on while the page is still being read.
    useStore.setState({ inspectedMemoryKey: "k2" });
    view.rerender(<MemoryInspector identity={identity} memoryKey="k2" onClose={() => {}} onChanged={() => {}} />);
    await waitFor(() => expect(historyRows().map((el) => el.dataset.historyRow)).toEqual(["m-other:42", "m-other:41"]));
    expect(olderButton()).not.toHaveAttribute("aria-busy");
    await act(async () => answer(OLDEST_5));
    // The new memory lists its own rows only, and its button reads its own cursor.
    expect(historyRows().map((el) => el.dataset.historyRow)).toEqual(["m-other:42", "m-other:41"]);
    await userEvent.click(olderButton());
    await waitFor(() =>
      expect(vi.mocked(memoryHistory).mock.calls.at(-1)).toEqual([identity, "k2", 20, { cursor: "other" }]),
    );
  });

  it("an older page asked for while a write's re-read is in flight is dropped once the list is replaced", async () => {
    serve(HEAD.content_sha256 ?? "");
    const answer: Record<string, (page: Page) => void> = {};
    const hold = (name: string) =>
      new Promise<Page>((resolve) => {
        answer[name] = resolve;
      });
    let firstReads = 0;
    vi.mocked(memoryHistory).mockImplementation(async (_id, _key, _limit, period) => {
      if (period?.cursor === "c1") return hold("older");
      if (period?.cursor) return { rows: [] };
      firstReads += 1;
      return firstReads === 1 ? NEWEST_20 : hold("reread");
    });
    await openList("writer", HEAD);
    // A restore writes a new version, and the drawer reads the list again.
    await userEvent.click(historyRow("m-long:24") as HTMLElement);
    await userEvent.click(await restoreButton());
    const dialog = await screen.findByRole("dialog", { name: RESTORE });
    await userEvent.click(within(dialog).getByRole("button", { name: "Restore" }));
    await waitFor(() => expect(screen.queryByRole("dialog", { name: RESTORE })).toBeNull());
    expect(answer.reread).toBeDefined();
    // That read is still in flight: the button sends the cursor of the list on screen.
    await userEvent.click(olderButton());
    await waitFor(() => expect(answer.older).toBeDefined());
    // The list is replaced by one that starts a version higher; then the older page answers.
    const replaced = { rows: versions(20, 26), next_cursor: "c2" };
    await act(async () => answer.reread(replaced));
    await waitFor(() => expect(historyRow("m-long:26")).not.toBeNull());
    await act(async () => answer.older(OLDEST_5));
    // Appended, that page would leave version 6 out between 7 and 5 and take the cursor.
    expect(historyRows().map((el) => el.dataset.historyRow)).toEqual(
      replaced.rows.map((h) => `m-long:${h.version_text}`),
    );
    expect(olderButton()).not.toHaveAttribute("aria-busy");
    await userEvent.click(olderButton());
    await waitFor(() =>
      expect(vi.mocked(memoryHistory).mock.calls.at(-1)).toEqual([identity, "k", 20, { cursor: "c2" }]),
    );
  });

  it("no row, checkbox, dialog or toast reads v{n}", async () => {
    const server = serve(HEAD.content_sha256 ?? "");
    await openVersion(/"team"/);
    const older = versionLabel(VERSIONS[1], false);
    expect(older).toBe(absoluteTime(VERSIONS[1].written_at));
    // The head is Current, and an older row is its recorded time.
    expect(within(historyRow("m-plan:3") as HTMLElement).getByText("Current")).toBeInTheDocument();
    expect(within(historyRow("m-plan:2") as HTMLElement).getByText(older)).toBeInTheDocument();
    expect(screen.getByRole("checkbox", { name: "Compare Current" })).toBeInTheDocument();
    expect(screen.getByRole("checkbox", { name: `Compare ${older}` })).toBeInTheDocument();
    // The open difference: the older side by its time, the newer side Current.
    expect(within(rowBox("m-plan:2")).getByText("+ Current")).toBeInTheDocument();
    expect(within(rowBox("m-plan:2")).getByText((text) => text.startsWith(`− ${older} (`))).toBeInTheDocument();
    await userEvent.click(await restoreButton());
    const dialog = await screen.findByRole("dialog", { name: RESTORE });
    expect(document.body.textContent).not.toMatch(/\bv\d+\b/);
    await userEvent.click(within(dialog).getByRole("button", { name: "Restore" }));
    await waitFor(() => expect(server.writes).toHaveLength(1));
    await waitFor(() => expect(toast).toHaveBeenCalled());
    for (const call of vi.mocked(toast).mock.calls) expect(String(call[0])).not.toMatch(/\bv\d+\b/);
  });

  it("a write reads again as many versions as were shown", async () => {
    vi.stubGlobal(
      "fetch",
      vi.fn(async (url: string) =>
        Response.json(String(url).endsWith("/v1/memory.redact") ? { redacted: true, refused_head: false } : {}),
      ),
    );
    servePages({ "": NEWEST_20, c1: OLDEST_5 });
    await openList("admin");
    await userEvent.click(olderButton());
    await waitFor(() => expect(historyRows()).toHaveLength(25));
    // A version of the second page is redacted.
    await userEvent.click(historyRow("m-long:3") as HTMLElement);
    await userEvent.click(await screen.findByRole("button", { name: "Redact this version" }));
    const dialog = await screen.findByRole("dialog", { name: "Redact this version" });
    await userEvent.type(within(dialog).getByLabelText("Reason"), "card number");
    await userEvent.click(within(dialog).getByRole("button", { name: "Redact" }));
    await waitFor(() => expect(memoryHistory).toHaveBeenCalledTimes(3));
    // One read of the 25 rows shown, with no cursor: the redacted version stays on screen.
    expect(vi.mocked(memoryHistory).mock.calls[2]).toEqual([identity, "k", 25]);
  });
});

// With a time chosen in the address, the History section shows what the key held then,
// read with the time fields. An answer without `coverage` is today's row from a server
// that did not read them: the section shows an error, never that row's value.

const COVERAGE: Coverage = {
  clock: "record",
  known_as_of: "2026-09-01T00:00:00Z",
  as_of: null,
  namespace: "team",
  complete: true,
  gaps: [],
  summary: "Memory as recorded at 2026-09-01 00:00:00 UTC in team. Complete.",
};
const THEN: MemoryDetail = {
  ...LIVE,
  value: "text of then",
  version: 1,
  verdict: "value",
  since: "changed",
  recorded_at: "2026-08-30T10:00:00Z",
  coverage: COVERAGE,
};

describe("MemoryInspector history at another time", () => {
  /** The drawer on key `k` with the History section open, at the address `search`. */
  const openHistory = async (search: string, then: MemoryDetail, filedUnder: Identity = identity) => {
    window.history.replaceState({}, "", `/memories?${search}`);
    vi.mocked(getMemory).mockImplementation(async (_id, _key, opts) =>
      opts?.known_as_of || opts?.as_of ? then : LIVE,
    );
    useStore.setState({ identity: filedUnder, inspectedMemoryKey: "k" });
    render(<MemoryInspector identity={filedUnder} memoryKey="k" onClose={() => {}} onChanged={() => {}} />);
    await screen.findAllByText("shared text");
    await userEvent.click(screen.getByRole("button", { name: /History/ }));
  };

  afterEach(() => window.history.replaceState({}, "", "/"));

  it("shows the value as recorded then, its since badge and what the answer covers", async () => {
    await openHistory("known_as_of=2026-09-01T00%3A00%3A00Z", THEN);
    expect(await screen.findByText("text of then")).toBeInTheDocument();
    expect(screen.getByText("changed since")).toBeInTheDocument();
    expect(screen.getByText(COVERAGE.summary)).toBeInTheDocument();
    expect(screen.getByText("complete")).toBeInTheDocument();
    expect(getMemory).toHaveBeenCalledWith(
      expect.objectContaining({ namespace: "team" }),
      "k",
      expect.objectContaining({ known_as_of: "2026-09-01T00:00:00Z" }),
    );
    // Today's version list is not drawn under a chosen time.
    expect(screen.queryByText("tags +owner:new −owner:old")).toBeNull();
  });

  it("reads then under the user and session the row is filed under", async () => {
    const filedUnder: Identity = { ...identity, agent: "a", user_id: "u-7", session_id: "s-3" };
    await openHistory("known_as_of=2026-09-01T00%3A00%3A00Z", THEN, filedUnder);
    expect(await screen.findByText("text of then")).toBeInTheDocument();
    // The server reads under (agent, user_id, session_id): a read that left the last two
    // out would ask for the caller's own `-` row and find nothing.
    expect(getMemory).toHaveBeenCalledWith(
      filedUnder,
      "k",
      expect.objectContaining({ known_as_of: "2026-09-01T00:00:00Z" }),
    );
  });

  it("shows an error, never today's value, when the answer carries no coverage", async () => {
    const today: MemoryDetail = { ...LIVE, value: "today's text read as then" };
    await openHistory("known_as_of=2026-09-01T00%3A00%3A00Z", today);
    expect(await screen.findByRole("alert")).toHaveTextContent("its answer carries no coverage");
    expect(screen.queryByText("today's text read as then")).toBeNull();
    expect(screen.queryByTestId("past-time-coverage")).toBeNull();
  });

  it("says the verdict in words when nothing is found", async () => {
    const nothing: MemoryDetail = {
      ...LIVE,
      found: false,
      value: null,
      verdict: "no_recorded_assertion",
      coverage: COVERAGE,
    };
    await openHistory("as_of=2026-01-01", nothing);
    expect(await screen.findByText("Nothing was recorded under this key at that time.")).toBeInTheDocument();
    expect(screen.getByText(COVERAGE.summary)).toBeInTheDocument();
  });

  it("a chosen time draws neither the button nor the sentence, and Today brings them back", async () => {
    vi.mocked(memoryHistory).mockImplementation(async () => ({ rows: HISTORY, next_cursor: "c1" }));
    await openHistory("known_as_of=2026-09-01T00%3A00%3A00Z", THEN);
    expect(await screen.findByText("text of then")).toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "Show older versions" })).toBeNull();
    expect(screen.queryByText(/Showing the newest/)).toBeNull();
    await userEvent.click(screen.getByRole("button", { name: "Today" }));
    expect(await screen.findByRole("button", { name: "Show older versions" })).toBeInTheDocument();
    expect(screen.getByText("Showing the newest 3 versions")).toHaveAttribute("role", "status");
  });

  it("is today's version list with no time chosen", async () => {
    await openHistory("memory=k", THEN);
    expect(await screen.findByText("tags +owner:new −owner:old")).toBeInTheDocument();
    expect(screen.queryByTestId("past-time-value")).toBeNull();
    expect(screen.getByLabelText("As recorded at")).toHaveValue("");
  });
});
