import { act, cleanup, render, screen, waitFor, within } from "../../test/rtl";
import userEvent from "@testing-library/user-event";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { ApiError, listCollections, type WhoAmI } from "../../api";
import {
  getLegalHold,
  listLegalHolds,
  releaseLegalHold,
  updateLegalHold,
  type LegalHold,
  type LegalHoldList,
  type WouldRun,
} from "../../api/legalHolds";
import { ToastViewport } from "../../components/Toast";
import { invalidateSharedCollections } from "../../lib/collectionPlaces";
import { forgetPlacements } from "../../lib/legalHolds";
import { useStore } from "../../lib/state";
import { LegalHolds } from "./LegalHolds";

// The Legal holds page: the list of a namespace's holds (or, for an org admin, every
// namespace's), a hold's panel addressed by its namespace and id, and its release after a
// dry run of what the release lets run.

vi.mock("../../api", async (importOriginal) => ({
  ...(await importOriginal<typeof import("../../api")>()),
  listCollections: vi.fn(),
}));

vi.mock("../../api/legalHolds", async (importOriginal) => ({
  ...(await importOriginal<typeof import("../../api/legalHolds")>()),
  listLegalHolds: vi.fn(),
  getLegalHold: vi.fn(),
  releaseLegalHold: vi.fn(),
  updateLegalHold: vi.fn(),
  placeLegalHold: vi.fn(),
}));

const admin = (roles: string[]): WhoAmI => ({
  authenticated: true,
  subject: "ana@acme.com",
  org: "acme",
  roles,
  namespaces: ["eng"],
});

const HOLD: LegalHold = {
  hold_id: "H-7",
  namespace: "eng",
  state: "active",
  reason: "Matter 2026-14",
  targets: [
    { kind: "source", value: "weekly-planning", source_state: "live", title: "" },
    { kind: "document", value: "docs://acme-msa.pdf", title: "Acme MSA" },
  ],
  placed_by: "human:ana@acme.com",
  placed_at: "2026-12-03T09:30:00Z",
  updated_by: "human:ana@acme.com",
  updated_at: "2026-12-03T09:30:00Z",
  released_by: "",
  released_at: null,
  coverage: [
    { target: "source:weekly-planning", documents: 31 },
    { target: "document:docs://acme-msa.pdf", documents: 1 },
  ],
  documents: 32,
};

const NOTHING: WouldRun = {
  deferred_deletions: {},
  decisions_deleted: 0,
  decisions_retired: 0,
  decisions_kept: 0,
  erasures: [],
  still_held: [],
  truncated: false,
  documents_let_go: 31,
  let_go_kept: [{ hold_id: "H-9", documents: 2 }],
  preview_sha256: "",
};

const WAITING: WouldRun = {
  ...NOTHING,
  deferred_deletions: { retention: 3 },
  let_go_kept: [],
  documents_let_go: 32,
  preview_sha256: "c".repeat(64),
};

const list = (holds: LegalHold[], extra: Partial<LegalHoldList> = {}): LegalHoldList => ({
  holds,
  next_cursor: null,
  partial: false,
  placement: "not_in_release",
  ...extra,
});

function seed(roles: string[] = ["USER"]) {
  act(() => {
    useStore.setState({
      authed: true,
      identity: { org: "acme", namespace: "eng", agent: "loom-ui" },
      whoami: admin(roles),
      deniedNamespace: null,
      view: "admin:legal_holds",
    });
  });
}

const page = () =>
  render(
    <>
      <LegalHolds />
      <ToastViewport />
    </>,
  );

beforeEach(() => {
  window.history.replaceState(null, "", "/admin/legal-holds");
  vi.mocked(getLegalHold).mockResolvedValue({ hold: HOLD, documents: [], next_cursor: null });
  vi.mocked(listCollections).mockResolvedValue({ collections: [], next_cursor: null });
});

afterEach(() => {
  cleanup();
  forgetPlacements();
  vi.clearAllMocks();
  // The next case reads the collections afresh.
  invalidateSharedCollections();
});

describe("the list", () => {
  it("says a release that places no hold, with no New legal hold", async () => {
    seed();
    vi.mocked(listLegalHolds).mockResolvedValue(list([]));
    page();
    expect(await screen.findByText("No legal holds")).toBeInTheDocument();
    expect(screen.getByText(/can read and release legal holds but not place them/)).toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "New legal hold…" })).toBeNull();
  });

  it("says when the holds could not be read, with Try again", async () => {
    seed();
    vi.mocked(listLegalHolds).mockRejectedValueOnce(
      new ApiError({ status: 503, code: "HOLDS_UNREADABLE", message: "unread" }),
    );
    vi.mocked(listLegalHolds).mockResolvedValueOnce(list([HOLD]));
    const user = userEvent.setup();
    page();
    expect(
      await screen.findByText("Loom couldn't read this namespace's legal holds. Try again in a minute."),
    ).toBeInTheDocument();
    await user.click(screen.getByRole("button", { name: "Try again" }));
    expect(await screen.findByText("Covers 32 documents")).toBeInTheDocument();
  });

  it("lists every namespace for an org admin, says what it left out, and opens B's hold by its namespace", async () => {
    seed(["ORG_ADMIN"]);
    window.history.replaceState(null, "", "/admin/legal-holds?all=1");
    vi.mocked(listLegalHolds).mockResolvedValue(list([{ ...HOLD, hold_id: "H-1", namespace: "b" }], { partial: true }));
    const user = userEvent.setup();
    page();
    expect(await screen.findByRole("button", { name: "All namespaces" })).toBeInTheDocument();
    expect(
      await screen.findByText("Restricted namespaces and collections you aren't a member of are not listed."),
    ).toBeInTheDocument();
    expect(vi.mocked(listLegalHolds).mock.calls[0][1]).toMatchObject({ namespaces: ["*"] });
    await user.click(await screen.findByRole("button", { name: "Open legal hold H-1 in b" }));
    const query = new URLSearchParams(window.location.search);
    expect([query.get("hold"), query.get("hold_ns"), query.get("all")]).toEqual(["H-1", "b", "1"]);
    await waitFor(() =>
      expect(vi.mocked(getLegalHold)).toHaveBeenCalledWith(
        { org: "acme", namespace: "b" },
        { hold_id: "H-1", documents: true, limit: 100 },
        expect.anything(),
      ),
    );
    // One read per load: the answer with the documents carries the hold too.
    expect(vi.mocked(getLegalHold)).toHaveBeenCalledTimes(1);
  });

  it("names a collection's holds by the collection's title across namespaces", async () => {
    seed(["ORG_ADMIN"]);
    window.history.replaceState(null, "", "/admin/legal-holds?all=1");
    vi.mocked(listCollections).mockResolvedValue({
      collections: [{ namespace: "col-handbook", parent: "", personal: false, role: "admin", title: "Handbook" }],
      next_cursor: null,
    });
    vi.mocked(listLegalHolds).mockResolvedValue(list([{ ...HOLD, hold_id: "H-1", namespace: "col-handbook" }]));
    page();
    expect(await screen.findByRole("button", { name: "Open legal hold H-1 in Handbook" })).toBeInTheDocument();
    expect(screen.getByText("Handbook")).toBeInTheDocument();
    expect(screen.queryByText("col-handbook")).toBeNull();
  });

  it("marks the kept rows busy while a reload reads", async () => {
    seed();
    let answer: (r: LegalHoldList) => void = () => {};
    vi.mocked(listLegalHolds)
      .mockResolvedValueOnce(list([HOLD]))
      .mockImplementationOnce(() => new Promise((resolve) => (answer = resolve)));
    const user = userEvent.setup();
    page();
    const table = (await screen.findByText("Covers 32 documents")).closest("[aria-label='Legal holds']");
    await waitFor(() => expect(table).not.toHaveAttribute("aria-busy"));
    await user.click(screen.getByRole("switch", { name: "Show released" }));
    await waitFor(() => expect(table).toHaveAttribute("aria-busy", "true"));
    expect(screen.getByText("Covers 32 documents")).toBeInTheDocument();
    act(() => answer(list([HOLD])));
    await waitFor(() => expect(table).not.toHaveAttribute("aria-busy"));
  });
});

describe("a hold", () => {
  beforeEach(() => {
    window.history.replaceState(null, "", "/admin/legal-holds?hold=H-7&hold_ns=eng");
  });

  it("names its namespace and matter, and a document target by its title", async () => {
    seed();
    page();
    expect(await screen.findByRole("heading", { level: 1, name: "H-7 · eng · Matter 2026-14" })).toBeInTheDocument();
    expect(screen.getByText("Acme MSA")).toBeInTheDocument();
    expect(screen.getByText("docs://acme-msa.pdf")).toBeInTheDocument();
  });

  it.each([
    ["open", true],
    ["not_in_release", false],
  ] as const)("offers Add targets only where a hold can be placed (%s)", async (placement, shown) => {
    seed();
    vi.mocked(listLegalHolds).mockResolvedValue(list([], { placement }));
    page();
    await screen.findByRole("heading", { level: 1, name: "H-7 · eng · Matter 2026-14" });
    await waitFor(() => expect(listLegalHolds).toHaveBeenCalled());
    if (shown) expect(await screen.findByRole("button", { name: "Add targets…" })).toBeInTheDocument();
    else expect(screen.queryByRole("button", { name: "Add targets…" })).toBeNull();
  });

  it("names a collection's hold by the collection's title", async () => {
    seed();
    window.history.replaceState(null, "", "/admin/legal-holds?hold=H-7&hold_ns=col-handbook");
    vi.mocked(listCollections).mockResolvedValue({
      collections: [{ namespace: "col-handbook", parent: "", personal: false, role: "admin", title: "Handbook" }],
      next_cursor: null,
    });
    vi.mocked(getLegalHold).mockResolvedValue({
      hold: { ...HOLD, namespace: "col-handbook" },
      documents: [],
      next_cursor: null,
    });
    const user = userEvent.setup();
    page();
    expect(
      await screen.findByRole("heading", { level: 1, name: "H-7 · Handbook · Matter 2026-14" }),
    ).toBeInTheDocument();
    vi.mocked(releaseLegalHold).mockResolvedValue({ released: false, would_run: NOTHING, hold: HOLD });
    await user.click(screen.getByRole("button", { name: "Release…" }));
    expect(
      await screen.findByRole("dialog", { name: "Release legal hold H-7 · Handbook · Matter 2026-14?" }),
    ).toBeInTheDocument();
  });

  it("says a hold that is not there", async () => {
    seed();
    vi.mocked(getLegalHold).mockRejectedValue(
      new ApiError({ status: 404, code: "RESOURCE_NOT_FOUND", message: "no legal hold H-7 in eng" }),
    );
    page();
    expect(await screen.findByText("This legal hold doesn't exist in eng.")).toBeInTheDocument();
  });

  it("says a collection's hold that is not there by the collection's title", async () => {
    seed();
    window.history.replaceState(null, "", "/admin/legal-holds?hold=H-7&hold_ns=col-handbook");
    vi.mocked(listCollections).mockResolvedValue({
      collections: [{ namespace: "col-handbook", parent: "", personal: false, role: "admin", title: "Handbook" }],
      next_cursor: null,
    });
    vi.mocked(getLegalHold).mockRejectedValue(
      new ApiError({ status: 404, code: "RESOURCE_NOT_FOUND", message: "no legal hold H-7 in col-handbook" }),
    );
    page();
    expect(await screen.findByText("This legal hold doesn't exist in Handbook.")).toBeInTheDocument();
  });

  it("removes a target that lets nothing run without a confirm or a hash", async () => {
    seed();
    vi.mocked(updateLegalHold).mockResolvedValue({ hold: HOLD, would_run: NOTHING, changed: false });
    const user = userEvent.setup();
    page();
    await user.click(await screen.findByRole("button", { name: "Remove source weekly-planning from H-7" }));
    const dialog = await screen.findByRole("dialog");
    expect(
      await within(dialog).findByText(
        "Its 31 documents are no longer preserved by H-7; H-9 still preserves 2 of them.",
      ),
    ).toBeInTheDocument();
    await user.click(within(dialog).getByRole("button", { name: "Remove target" }));
    await waitFor(() => expect(vi.mocked(updateLegalHold)).toHaveBeenCalledTimes(2));
    const sent = vi.mocked(updateLegalHold).mock.calls[1][1];
    expect(sent).toEqual({
      hold_id: "H-7",
      remove_targets: [{ kind: "source", value: "weekly-planning" }],
    });
  });

  it("releases one that lets something run with the hold id typed and the dry run's hash", async () => {
    seed();
    vi.mocked(releaseLegalHold)
      .mockResolvedValueOnce({ released: false, would_run: WAITING, hold: HOLD })
      .mockResolvedValueOnce({ released: true, would_run: { ...WAITING, preview_sha256: "" }, hold: HOLD });
    const user = userEvent.setup();
    page();
    await user.click(await screen.findByRole("button", { name: "Release…" }));
    const dialog = await screen.findByRole("dialog", { name: "Release legal hold H-7 · eng · Matter 2026-14?" });
    const go = await within(dialog).findByRole("button", { name: "Release and delete" });
    expect(go).toBeDisabled();
    await user.type(within(dialog).getByLabelText("Type H-7 to confirm"), "h-7");
    await user.click(go);
    await waitFor(() => expect(vi.mocked(releaseLegalHold)).toHaveBeenCalledTimes(2));
    expect(vi.mocked(releaseLegalHold).mock.calls[1][1]).toEqual({
      hold_id: "H-7",
      confirm: "H-7",
      preview_sha256: "c".repeat(64),
    });
  });

  it("previews again when what the release lets run changed", async () => {
    seed();
    vi.mocked(releaseLegalHold)
      .mockResolvedValueOnce({ released: false, would_run: WAITING, hold: HOLD })
      .mockRejectedValueOnce(
        new ApiError({
          status: 409,
          code: "PRECONDITION_FAILED",
          message: "stale",
          detail: { reason: "preview_stale", would_run: WAITING },
        }),
      )
      .mockResolvedValueOnce({
        released: false,
        would_run: { ...WAITING, deferred_deletions: { retention: 4 }, preview_sha256: "d".repeat(64) },
        hold: HOLD,
      });
    const user = userEvent.setup();
    page();
    await user.click(await screen.findByRole("button", { name: "Release…" }));
    const dialog = await screen.findByRole("dialog");
    await user.type(await within(dialog).findByLabelText("Type H-7 to confirm"), "H-7");
    await user.click(within(dialog).getByRole("button", { name: "Release and delete" }));
    expect(
      await within(dialog).findByText(
        "What this change lets run changed since the preview. Review the new counts and confirm again.",
      ),
    ).toBeInTheDocument();
    await waitFor(() => expect(vi.mocked(releaseLegalHold)).toHaveBeenCalledTimes(3));
    expect(vi.mocked(releaseLegalHold).mock.calls[2][1]).toEqual({ hold_id: "H-7", dry_run: true });
    expect(await within(dialog).findByLabelText("Type H-7 to confirm")).toHaveValue("");
  });

  it("shows a stale refusal's counts at once and holds Release until the new dry run's hash", async () => {
    seed();
    const five = { ...WAITING, deferred_deletions: { retention: 5 } };
    let answer: (r: Awaited<ReturnType<typeof releaseLegalHold>>) => void = () => {};
    vi.mocked(releaseLegalHold)
      .mockResolvedValueOnce({ released: false, would_run: WAITING, hold: HOLD })
      .mockRejectedValueOnce(
        new ApiError({
          status: 409,
          code: "PRECONDITION_FAILED",
          message: "stale",
          detail: { reason: "preview_stale", would_run: five },
        }),
      )
      .mockImplementationOnce(() => new Promise((resolve) => (answer = resolve)));
    const user = userEvent.setup();
    page();
    await user.click(await screen.findByRole("button", { name: "Release…" }));
    const dialog = await screen.findByRole("dialog");
    await user.type(await within(dialog).findByLabelText("Type H-7 to confirm"), "H-7");
    await user.click(within(dialog).getByRole("button", { name: "Release and delete" }));
    expect(await within(dialog).findByText(/^5 documents wait to be deleted/)).toBeInTheDocument();
    await waitFor(() => expect(vi.mocked(releaseLegalHold)).toHaveBeenCalledTimes(3));
    await user.type(within(dialog).getByLabelText("Type H-7 to confirm"), "H-7");
    const go = within(dialog).getByRole("button", { name: "Release and delete" });
    expect(go).toBeDisabled();
    act(() => answer({ released: false, would_run: { ...five, preview_sha256: "d".repeat(64) }, hold: HOLD }));
    await waitFor(() => expect(go).toBeEnabled());
  });
});

describe("waiting deletions", () => {
  const WAITING_HOLD: LegalHold = { ...HOLD, deferred_deletions: { retention: 2, store_deleted: 1, rule: 0 } };
  const DOCS = [
    {
      source_uri: "kb://eng/plan-0312.md",
      title: "Weekly planning 2026-03-12",
      item_time: "2026-03-12T15:00:00Z",
      target: "source:weekly-planning",
      deferred_cause: "retention",
      also_held_by: [],
    },
    {
      source_uri: "kb://eng/plan-0402.md",
      title: "Weekly planning 2026-04-02",
      item_time: "2026-04-02T15:00:00Z",
      target: "source:weekly-planning",
      deferred_cause: "store_deleted",
      also_held_by: ["H-9"],
    },
  ];

  it("counts a hold's waiting deletions in the list, by cause in the tooltip", async () => {
    seed();
    vi.mocked(listLegalHolds).mockResolvedValue(list([WAITING_HOLD, { ...HOLD, hold_id: "H-8" }]));
    page();
    const count = await screen.findByText("3");
    expect(count).toHaveAttribute("title", "retention passed 2, deleted at the source 1");
    expect(screen.getByRole("columnheader", { name: "Waiting deletions" })).toBeInTheDocument();
  });

  it("lists the hold's waiting documents with their cause and the other holds that keep them", async () => {
    seed();
    window.history.replaceState(null, "", "/admin/legal-holds?hold=H-7&hold_ns=eng");
    vi.mocked(getLegalHold).mockImplementation(async (_scope, body) =>
      body.waiting_only
        ? { hold: WAITING_HOLD, documents: DOCS, next_cursor: null }
        : { hold: WAITING_HOLD, documents: [DOCS[0]], next_cursor: null },
    );
    page();
    expect(
      await screen.findByText("3 documents wait to be deleted (retention passed 2, deleted at the source 1)."),
    ).toBeInTheDocument();
    expect(await screen.findByText(/deleted at the source · Also under H-9/)).toBeInTheDocument();
    expect(screen.getByText(/Waits to be deleted: retention passed/)).toBeInTheDocument();
    expect(vi.mocked(getLegalHold)).toHaveBeenCalledWith(
      { org: "acme", namespace: "eng" },
      { hold_id: "H-7", documents: true, waiting_only: true, limit: 100 },
      expect.anything(),
    );
  });

  it("names the erasures waiting on a hold in the list and its panel, linking to the Erasures tab", async () => {
    seed();
    const held: LegalHold = {
      ...HOLD,
      waiting_erasures: [
        { erasure_id: "6a1f0c3e-0000-4000-8000-000000000001", reference: "PRIV-4411", documents: 1, turns: 3 },
        { erasure_id: "7b2e1d4f-0000-4000-8000-000000000002", reference: "", documents: 2, turns: 0 },
      ],
    };
    vi.mocked(listLegalHolds).mockResolvedValue(list([held]));
    page();
    expect(await screen.findByText("PRIV-4411 (1), 7b2e1d4f (2)")).toBeInTheDocument();
    expect(screen.getByRole("columnheader", { name: "Waiting erasures" })).toBeInTheDocument();
    cleanup();

    window.history.replaceState(null, "", "/admin/legal-holds?hold=H-7&hold_ns=eng");
    vi.mocked(getLegalHold).mockResolvedValue({
      hold: held,
      documents: [
        {
          source_uri: "docs://a",
          title: "A",
          item_time: null,
          target: "source:weekly-planning",
          waiting_erasure: "PRIV-4411",
        },
      ],
      next_cursor: null,
    });
    page();
    expect(await screen.findByRole("heading", { name: "Waiting erasures" })).toBeInTheDocument();
    const link = screen.getByRole("link", { name: "PRIV-4411" });
    expect(link.getAttribute("href")).toContain("tab=erasures");
    expect(screen.getByText(/1 document · 3 turns/)).toBeInTheDocument();
    expect(await screen.findByText(/Waits to be erased: PRIV-4411/)).toBeInTheDocument();
  });

  it("reads no waiting documents for a hold that has none", async () => {
    seed();
    window.history.replaceState(null, "", "/admin/legal-holds?hold=H-7&hold_ns=eng");
    page();
    await screen.findByRole("heading", { level: 1, name: "H-7 · eng · Matter 2026-14" });
    expect(screen.queryByText("Waiting deletions")).toBeNull();
    expect(vi.mocked(getLegalHold)).toHaveBeenCalledTimes(1);
  });

  it("shows a removal's documents with what it lets go, once opened", async () => {
    seed();
    window.history.replaceState(null, "", "/admin/legal-holds?hold=H-7&hold_ns=eng");
    vi.mocked(updateLegalHold).mockResolvedValue({ hold: HOLD, would_run: WAITING, changed: false });
    const user = userEvent.setup();
    page();
    await user.click(await screen.findByRole("button", { name: "Remove source weekly-planning from H-7" }));
    const dialog = await screen.findByRole("dialog");
    const summary = await within(dialog).findByText("Show the documents");
    expect(vi.mocked(getLegalHold)).toHaveBeenCalledTimes(1);
    vi.mocked(getLegalHold).mockResolvedValue({ hold: HOLD, documents: DOCS, next_cursor: null });
    await user.click(summary);
    expect(await within(dialog).findByText(/Stays under H-9/)).toBeInTheDocument();
    expect(vi.mocked(getLegalHold)).toHaveBeenLastCalledWith(
      { org: "acme", namespace: "eng" },
      {
        hold_id: "H-7",
        documents: true,
        waiting_only: true,
        if_removed: [{ kind: "source", value: "weekly-planning" }],
        limit: 100,
      },
      expect.anything(),
    );
  });

  it("offers no documents when nothing waits", async () => {
    seed();
    window.history.replaceState(null, "", "/admin/legal-holds?hold=H-7&hold_ns=eng");
    vi.mocked(releaseLegalHold).mockResolvedValue({ released: false, would_run: NOTHING, hold: HOLD });
    const user = userEvent.setup();
    page();
    await user.click(await screen.findByRole("button", { name: "Release…" }));
    const dialog = await screen.findByRole("dialog");
    await within(dialog).findByRole("button", { name: "Release" });
    expect(within(dialog).queryByText("Show the documents")).toBeNull();
  });
});
