/** The Library's review of an agent's document draft: what it shows (the change note first,
 *  both sides, what publishing does, characters that render as nothing), and each state:
 *  loading, gone, open, outdated, decided, held by a suite, overtaken and changed since read. */
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import userEvent from "@testing-library/user-event";
import { cleanup, render, screen, waitFor } from "../../test/rtl";
import { axeViolations } from "../../test/axe";
import { ApiError } from "../../lib/errors";
import { useStore } from "../../lib/state";
import * as draftsApi from "../../api/documentDrafts";
import type { Draft, DraftRead, DraftReview as Review } from "../../api/documentDrafts";
import { docsText } from "../../lib/docsText";
import { toast } from "../../components/Toast";
import { DraftReview } from "./DraftReview";

vi.mock("../../api/documentDrafts", async (original) => ({
  ...(await original<typeof import("../../api/documentDrafts")>()),
  getDraft: vi.fn(),
  decideDraft: vi.fn(),
}));
vi.mock("../../components/Toast", () => ({ toast: vi.fn(), toastError: vi.fn(), ToastViewport: () => null }));

const URI = "docs/runbook.md";
const ID = "0".repeat(8) + "-0000-0000-0000-" + "0".repeat(12);

const review = (over: Partial<Review> = {}): Review => ({
  clears_marks: [],
  after_draft_marks: [],
  outdates: [],
  synced_from: "",
  live_revision: 4,
  published_author: "human:dana",
  published_author_kind: "person",
  published_at: "2026-12-01T10:00:00Z",
  ...over,
});

const draft = (over: Partial<Draft> = {}): Draft => ({
  draft_id: ID,
  namespace: "team",
  source_uri: URI,
  title: "Runbook",
  author: "process:ci-bot",
  author_kind: "agent",
  session_id: "s1",
  base_revision: 4,
  content_sha256: "d".repeat(64),
  change_note: "Point the deploy step at the new script",
  state: "open",
  created_at: new Date(Date.now() - 2 * 3600 * 1000).toISOString(),
  updated_at: new Date().toISOString(),
  content: "# Runbook\nRun deploy.sh",
  review: review(),
  ...over,
});

const read = (d: Draft | null, published = "# Runbook\nRun old.sh"): DraftRead => ({
  draft: d,
  published,
  found: true,
  revision: 4,
});

const view = () => render(<DraftReview org="o" namespace="team" sourceUri={URI} draftId={ID} />);

beforeEach(() => {
  vi.mocked(draftsApi.getDraft).mockResolvedValue(read(draft()));
});
afterEach(() => {
  cleanup();
  vi.clearAllMocks();
});

describe("DraftReview", () => {
  // Fails if an end user's `human:user:<id>` keeps its `user:` kind in a label.
  it("names an end user without either kind", () => {
    expect(draftsApi.authorLabel("human:user:u-42", "person")).toBe("u-42 (person)");
    expect(draftsApi.authorLabel("process:ci-bot", "agent")).toBe("ci-bot (agent)");
  });

  // Fails if the change note does not come first, a side is missing, or an author is not
  // named with its kind.
  it("shows the change note, both sides and both authors", async () => {
    const { container } = view();
    expect(screen.getByRole("status")).toBeInTheDocument();
    const note = await screen.findByText("Point the deploy step at the new script");
    const draftSide = screen.getByRole("heading", { name: "Draft" });
    expect(note.compareDocumentPosition(draftSide) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
    expect(screen.getByRole("heading", { name: "Published revision 4" })).toBeInTheDocument();
    expect(screen.getByText(/Draft by ci-bot \(agent\), 2 h ago, builds on revision 4/)).toBeInTheDocument();
    expect(screen.getByText(/by dana \(person\)/)).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Publish" })).toBeInTheDocument();
    expect(await axeViolations(container)).toEqual([]);
  });

  // Fails if the marks the draft does not address are listed with those it clears, or the
  // drafts it outdates and the syncing source are not said.
  it("says what publishing does", async () => {
    vi.mocked(draftsApi.getDraft).mockResolvedValue(
      read(
        draft({
          review: review({
            clears_marks: [{ mark_id: "m1", section: "Deploy", cause: "code", parts: [] }],
            after_draft_marks: [{ mark_id: "m2", section: "", cause: "source", parts: [] }],
            outdates: [{ draft_id: "x", author: "process:helper", author_kind: "agent", age_s: 60, clears_marks: [] }],
            synced_from: "wiki",
          }),
        }),
      ),
    );
    view();
    expect(await screen.findByText("Publishing clears")).toBeInTheDocument();
    expect(screen.getByText("Deploy: its code changed")).toBeInTheDocument();
    expect(screen.getByText("Opened after this draft; publishing does not address it")).toBeInTheDocument();
    expect(screen.getByText("The whole document: a source changed")).toBeInTheDocument();
    expect(screen.getByText(/Publishing outdates 1 other open draft \(helper \(agent\)\)/)).toBeInTheDocument();
    expect(screen.getByText(/Synced from wiki; the next sync overwrites a published edit/)).toBeInTheDocument();
  });

  // Fails if a draft of a new document does not say so, or what publishing it creates and
  // marks replaced is not listed, with a document the reader cannot replace, which refuses
  // the publish, named as the draft names it.
  it("says what a new document's draft creates and replaces", async () => {
    vi.mocked(draftsApi.getDraft).mockResolvedValue({
      ...read(
        draft({
          source_uri: "docs/runbook-v2.md",
          base_revision: 0,
          replaces: ["docs/runbook.md", "knowledge:ops/old.md"],
          review: review({
            live_revision: 0,
            published_author: "",
            published_author_kind: "",
            published_at: null,
            replaces: [
              { readable: true, namespace: "team", source_uri: URI, title: "Old runbook" },
              { readable: false, namespace: "hr", source_uri: "pay.md" },
            ],
          }),
        }),
        "",
      ),
      found: false,
      revision: 0,
    });
    const { container } = view();
    expect(await screen.findByText(/Draft by ci-bot \(agent\), 2 h ago, of a new document/)).toBeInTheDocument();
    expect(screen.getByRole("heading", { name: "Not published" })).toBeInTheDocument();
    expect(screen.getByText("Publishing creates docs/runbook-v2.md")).toBeInTheDocument();
    expect(screen.getByRole("heading", { name: "Publishing marks replaced" })).toBeInTheDocument();
    expect(screen.getByText("Old runbook")).toBeInTheDocument();
    expect(screen.getByText("hr/pay.md: you can't replace it, so publishing is refused")).toBeInTheDocument();
    expect(await axeViolations(container)).toEqual([]);
  });

  // Fails if a draft of the live text held for its sources shows nothing it publishes: each
  // source at the revision it names with what changed since, and one the reader cannot
  // read, which refuses the publish.
  it("names the sources publishing records", async () => {
    vi.mocked(draftsApi.getDraft).mockResolvedValue(
      read(
        draft({
          content: "# Runbook\nRun old.sh",
          review: review({
            derived_from: [
              {
                readable: true,
                state: "live",
                namespace: "team",
                source_uri: "docs/spec.md",
                title: "Spec",
                revision: 2,
              },
              {
                readable: true,
                state: "revised",
                namespace: "ops",
                source_uri: "plan.md",
                revision: 1,
                revision_now: 3,
              },
              { readable: false, state: "live" },
            ],
          }),
        }),
      ),
    );
    const { container } = view();
    expect(await screen.findByRole("heading", { name: "Publishing records it built from" })).toBeInTheDocument();
    expect(screen.getByText("Spec · revision 2 · Current")).toBeInTheDocument();
    expect(screen.getByText("ops/plan.md · revision 1 · Revised to 3")).toBeInTheDocument();
    expect(screen.getByText("A source you can't read or record: publishing is refused")).toBeInTheDocument();
    expect(await axeViolations(container)).toEqual([]);
  });

  // Fails if a draft whose replaces or derived_from leaves out links the document holds
  // reads as one that ends none: each document publishing stops marking replaced and each
  // source it stops recording, one the reader can't read without its address.
  it("names the links publishing ends", async () => {
    vi.mocked(draftsApi.getDraft).mockResolvedValue(
      read(
        draft({
          review: review({
            ends_replaces: [
              { readable: true, declared_by: "field", namespace: "team", source_uri: "docs/b.md", title: "Old B" },
              { readable: false, declared_by: "field" },
            ],
            ends_derived_from: [
              { readable: true, state: "live", namespace: "ops", source_uri: "plan.md", revision: 2 },
              { readable: false, state: "live" },
            ],
          }),
        }),
      ),
    );
    const { container } = view();
    expect(await screen.findByRole("heading", { name: "Publishing no longer marks replaced" })).toBeInTheDocument();
    expect(screen.getByText("Old B")).toBeInTheDocument();
    expect(screen.getByRole("heading", { name: "Publishing no longer records it built from" })).toBeInTheDocument();
    expect(screen.getByText("ops/plan.md · revision 2 · Current")).toBeInTheDocument();
    expect(screen.getAllByText("A document you can't read")).toHaveLength(2);
    expect(await axeViolations(container)).toEqual([]);
  });

  // Fails if an edit's draft that also sends replaces is read as a new document.
  it("reads an edit that sends replaces as building on its revision", async () => {
    vi.mocked(draftsApi.getDraft).mockResolvedValue(read(draft({ replaces: ["docs/old.md"] })));
    view();
    expect(await screen.findByText(/builds on revision 4/)).toBeInTheDocument();
    expect(screen.queryByText(/Publishing creates/)).not.toBeInTheDocument();
  });

  // Fails if a character that renders as nothing is drawn raw or as plain text in the draft
  // or its change note, its chip has no accessible name, or the banner is missing.
  it("writes characters that do not display as escapes and counts those the draft adds", async () => {
    vi.mocked(draftsApi.getDraft).mockResolvedValue(
      read(draft({ content: "Run `deploy.sh\u{E0041}`​", change_note: "tidy​" })),
    );
    const { container } = view();
    expect(await screen.findByText("This draft adds 2 characters that do not display")).toBeInTheDocument();
    expect(container.textContent).not.toContain("\u{E0041}");
    expect(container.textContent).not.toContain("​");
    const chips = screen.getAllByRole("img", { name: /^invisible character / });
    expect(chips.map((c) => c.getAttribute("aria-label"))).toEqual([
      "invisible character U+200B",
      "invisible character U+E0041",
      "invisible character U+200B",
    ]);
    expect(container.querySelector("code mark.invisible-char")).toHaveTextContent("⟨U+E0041⟩");
    expect(await axeViolations(container)).toEqual([]);
  });

  it("shows the diff under Source", async () => {
    view();
    await userEvent.click(await screen.findByRole("button", { name: "Source" }));
    expect(screen.getByText("Run old.sh")).toBeInTheDocument();
    expect(screen.getByText("Run deploy.sh")).toBeInTheDocument();
  });

  it("says a draft it cannot find is gone", async () => {
    vi.mocked(draftsApi.getDraft).mockResolvedValue(read(null));
    view();
    expect(await screen.findByText(docsText("ui.review.gone"))).toBeInTheDocument();
  });

  // Fails if an outdated draft offers Publish, or a reject goes without a note.
  it("offers only Reject for an outdated draft, with a required note", async () => {
    vi.mocked(draftsApi.getDraft).mockResolvedValue({
      ...read(draft({ state: "outdated", note: "revision 7 was published", review: review({ live_revision: 7 }) })),
      revision: 7,
    });
    vi.mocked(draftsApi.decideDraft).mockResolvedValue({
      outcome: "rejected",
      revision: 7,
      draft: draft({ state: "rejected" }),
    });
    view();
    expect(await screen.findByText("Revision 7 was published after this draft was made")).toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "Publish" })).toBeNull();
    await userEvent.click(screen.getByRole("button", { name: "Reject" }));
    expect(draftsApi.decideDraft).not.toHaveBeenCalled();
    expect(screen.getByText("Say why the draft is rejected")).toBeInTheDocument();
    await userEvent.type(screen.getByLabelText("Note (required)"), "superseded");
    await userEvent.click(screen.getByRole("button", { name: "Reject" }));
    expect(draftsApi.decideDraft).toHaveBeenCalledWith(
      { org: "o", namespace: "team" },
      expect.objectContaining({ draft_id: ID }),
      "reject",
      "superseded",
    );
  });

  // Fails if a decided draft offers a decision or says what publishing it would do.
  it("shows a decided draft read only with its decision", async () => {
    const clears = [{ mark_id: "m1", section: "Deploy", cause: "code" as const, parts: [] }];
    vi.mocked(draftsApi.getDraft).mockResolvedValue(
      read(
        draft({
          state: "published",
          published_revision: 5,
          decided_by: "human:dana",
          note: "ok",
          review: review({ clears_marks: clears }),
        }),
      ),
    );
    view();
    expect(await screen.findByText("Published as revision 5 by dana: ok")).toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "Publish" })).toBeNull();
    expect(screen.queryByRole("button", { name: "Reject" })).toBeNull();
    expect(screen.queryByText("Publishing clears")).toBeNull();
  });

  // Fails if a published links-only draft reads as published as the revision it linked.
  it("says a published links-only draft linked its base revision", async () => {
    vi.mocked(draftsApi.getDraft).mockResolvedValue(
      read(draft({ state: "published", published_revision: 4, decided_by: "human:dana" })),
    );
    view();
    expect(await screen.findByText("Links published on revision 4 by dana")).toBeInTheDocument();
  });

  // Fails if a time the server sends without a zone is read as local time: east of UTC
  // the draft would read hours older than it is.
  it("reads a draft's zoneless time as UTC", async () => {
    vi.stubEnv("TZ", "Asia/Tokyo");
    vi.useFakeTimers({ toFake: ["Date"] });
    vi.setSystemTime(new Date("2026-12-13T12:00:00Z"));
    vi.mocked(draftsApi.getDraft).mockResolvedValue(read(draft({ created_at: "2026-12-13 09:30:00.123456" })));
    try {
      view();
      expect(await screen.findByText(/Draft by ci-bot \(agent\), 2 h ago/)).toBeInTheDocument();
    } finally {
      vi.useRealTimers();
      vi.unstubAllEnvs();
    }
  });

  // Fails if a publish does not send the hash of the text read, or a decision does not read
  // the draft again.
  it("publishes the text read and reads the draft again", async () => {
    vi.mocked(draftsApi.decideDraft).mockResolvedValue({
      outcome: "published",
      revision: 5,
      draft: draft({ state: "published", published_revision: 5 }),
    });
    view();
    await userEvent.click(await screen.findByRole("button", { name: "Publish" }));
    expect(draftsApi.decideDraft).toHaveBeenCalledWith(
      { org: "o", namespace: "team" },
      expect.objectContaining({ content_sha256: "d".repeat(64) }),
      "publish",
      "",
    );
    expect(toast).toHaveBeenCalledWith("Published as revision 5", "ok");
    await waitFor(() => expect(draftsApi.getDraft).toHaveBeenCalledTimes(2));
  });

  // Fails if a draft of the live text held for its links says, before or after its publish,
  // that it writes a revision: its publish applies the links and keeps the live one.
  it("says a links-only publish keeps the live revision", async () => {
    vi.mocked(draftsApi.getDraft).mockResolvedValue(
      read(
        draft({
          content: "# Runbook\nRun old.sh",
          replaces: ["docs/old.md"],
          review: review({ writes_revision: false }),
        }),
      ),
    );
    vi.mocked(draftsApi.decideDraft).mockResolvedValue({
      outcome: "published",
      revision: 4,
      draft: draft({ state: "published", published_revision: 4 }),
    });
    view();
    expect(await screen.findByText("Publishing applies its links; revision 4 stays live")).toBeInTheDocument();
    await userEvent.click(screen.getByRole("button", { name: "Publish" }));
    expect(toast).toHaveBeenCalledWith("Links published; revision 4 stays live", "ok");
  });

  // Fails if a suite's hold is not shown beside the form, or the draft is not left open.
  it("names the suite that holds a publish", async () => {
    vi.mocked(draftsApi.decideDraft).mockRejectedValue(
      new ApiError({
        status: 409,
        code: "CHECKS_REQUIRED",
        message: "held",
        detail: { held: [{ source_uri: URI, suite: "runbooks", revision: 2, state: "failing" }], held_total: 1 },
      }),
    );
    view();
    await userEvent.click(await screen.findByRole("button", { name: "Publish" }));
    expect(await screen.findByText("Held by a required regression suite")).toBeInTheDocument();
    expect(screen.getByText("runbooks")).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Publish" })).toBeInTheDocument();
  });

  // Fails if an outdated or changed draft is not read again for the person to decide on.
  it.each(["DRAFT_OUTDATED", "PRECONDITION_FAILED"])("reads the draft again after %s", async (code) => {
    vi.mocked(draftsApi.decideDraft).mockRejectedValue(
      new ApiError({ status: 409, code, message: "no", detail: { reason: "approved_sha256" } }),
    );
    view();
    await userEvent.click(await screen.findByRole("button", { name: "Publish" }));
    await waitFor(() => expect(draftsApi.getDraft).toHaveBeenCalledTimes(2));
  });

  // Fails if an agent's token is offered Publish and Reject the server refuses it.
  it("tells an agent's token that only a person decides", async () => {
    useStore.setState({ whoami: { subject: "ci-bot", is_service_account: true } as never });
    view();
    expect(await screen.findByText(docsText("ui.review.decide_person_only"))).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Publish" })).toBeDisabled();
    expect(screen.getByRole("button", { name: "Reject" })).toBeDisabled();
    useStore.setState({ whoami: null });
  });
});
