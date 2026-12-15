// The Library marks each document an agent's draft waits on and lists only those under the
// Has draft filter; a server a release behind ignores the filter, which is then dropped and
// said; a review link (`?doc=&draft=`) and the Review queue open the draft's review over
// its document's preview, and a link to a new document's draft opens its review alone.
import { act, cleanup, fireEvent, render, screen, within } from "../test/rtl";
import { afterEach, expect, it, vi } from "vitest";
import { ageSince, reviewQuery } from "../api/documentDrafts";
import { docsText } from "../lib/docsText";
import { useStore } from "../lib/state";
import { toast } from "../components/Toast";
import { Documents } from "./Documents";

vi.mock("../components/Toast", async (original) => ({
  ...(await original<typeof import("../components/Toast")>()),
  toast: vi.fn(),
}));

const WAITING = { draft_id: "d1", author: "process:ci-bot", author_kind: "agent", age_s: 7200, clears_marks: [] };
// The document's draft as its preview lists it (`knowledge.get` without `draft_id`).
const DRAFT = { ...WAITING, created_at: "2026-12-13 10:00:00", state: "open" };
const ROWS = [
  { namespace: "team", source_uri: "runbooks/deploy.md", title: "Deploy", tags: [], open_drafts: [WAITING] },
  { namespace: "team", source_uri: "notes/b.md", title: "Notes B", tags: [], open_drafts: [] },
];
// The address of a new document held as a draft, which no row lists.
const NEW = "runbooks/deploy-v2.md";

// The bodies knowledge.list and knowledge.get were sent, and the fields the server names as ignored.
let lists: Record<string, unknown>[] = [];
let gets: Record<string, unknown>[] = [];
let ignored: string[] = [];
// The draft a read naming its id is answered (none: the caller may not read it), and
// whether a person published it.
let held: Record<string, unknown> | null = null;
let published = false;

function stubNetwork() {
  vi.stubGlobal(
    "fetch",
    vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = typeof input === "string" ? input : input instanceof URL ? input.toString() : input.url;
      const path = url.replace(/^https?:\/\/[^/]+/, "").split("?")[0];
      const sent = JSON.parse(String(init?.body ?? "{}")) as Record<string, unknown>;
      let body: unknown = { rows: [], entries: [], sources: [], total: 0, next_cursor: null, status: "ok" };
      if (path === "/v1/knowledge.list") {
        lists.push(sent);
        const rows = sent.has_open_draft && !ignored.length ? ROWS.filter((r) => r.open_drafts.length) : ROWS;
        body = { rows, next_cursor: null, ignored_args: ignored };
      } else if (path === "/v1/knowledge.get" && sent.source_uri === NEW) {
        gets.push(sent);
        body = { found: false, draft: sent.draft_id ? held : null };
      } else if (path === "/v1/knowledge.get") {
        gets.push(sent);
        body = {
          found: true,
          source_uri: sent.source_uri,
          revision: published ? 5 : 4,
          content: published ? "Run new.sh" : "Run old.sh",
          draft: sent.draft_id ? held : null,
          drafts: [{ ...DRAFT, state: published ? "published" : "open" }],
        };
      } else if (path === "/v1/knowledge.draft_decide") {
        published = true;
        body = { outcome: "published", revision: 5, draft: { ...held, state: "published" } };
      }
      return new Response(JSON.stringify(body), { status: 200, headers: { "Content-Type": "application/json" } });
    }),
  );
}

async function settle() {
  for (let i = 0; i < 3; i++)
    await act(async () => {
      await new Promise((r) => setTimeout(r, 30));
    });
}

const open = (arrive = () => {}) => {
  stubNetwork();
  useStore.setState({ identity: { org: "acme", namespace: "team", agent: "loom-ui" }, view: "knowledge" });
  arrive();
  render(<Documents />);
};

const URI = "runbooks/deploy.md";
const REVIEW = docsText("ui.review.title", { uri: URI });
// The draft d1 as a read naming it answers it, with its text.
const HELD = {
  ...DRAFT,
  namespace: "team",
  source_uri: URI,
  title: "Deploy",
  session_id: "s1",
  base_revision: 4,
  content_sha256: "d".repeat(64),
  updated_at: DRAFT.created_at,
  content: "Run new.sh",
  review: null,
};
const address = () => new URLSearchParams(window.location.search);

/** The review, after its document's preview opened under it: the preview stays open and
 *  hidden from assistive technology while the review is on top. */
async function reviewOverPreview(): Promise<HTMLElement> {
  const review = await screen.findByRole("dialog", { name: REVIEW });
  const under = screen.getAllByRole("dialog", { hidden: true }).filter((d) => d !== review);
  expect(under).toHaveLength(1);
  expect(under[0]).toHaveAttribute("aria-hidden", "true");
  expect(within(under[0]).getByRole("heading", { name: "Deploy", hidden: true })).toBeInTheDocument();
  return review;
}

afterEach(() => {
  cleanup();
  vi.unstubAllGlobals();
  vi.clearAllMocks();
  lists = [];
  gets = [];
  ignored = [];
  held = null;
  published = false;
  window.history.replaceState(null, "", "/");
  useStore.setState({ identity: null, whoami: null, myNamespaces: null });
});

it("badges the document a draft waits on and lists only those under the filter", async () => {
  open();
  await settle();
  expect(screen.getAllByText(docsText("ui.review.draft_waiting"))).toHaveLength(1);
  const filter = screen.getAllByRole("button", { name: docsText("ui.review.has_draft") })[0];
  expect(filter).toHaveAttribute("aria-pressed", "false");
  fireEvent.click(filter);
  await settle();
  expect(lists.at(-1)).toMatchObject({ has_open_draft: true });
  expect(lists[0]).not.toHaveProperty("has_open_draft");
  expect(screen.queryByText("Notes B")).toBeNull();
});

// Fails if a viewer, whose list the server never gives drafts, is offered the filter, or a
// link's filter still empties their list.
it("offers a viewer of the namespace no Has draft filter, even from a link", async () => {
  window.history.replaceState(null, "", "/library?has_draft=1");
  open(() =>
    useStore.setState({
      whoami: { authenticated: true, subject: "v", org: "acme", roles: ["VIEWER"], namespaces: ["team"] },
      myNamespaces: [{ namespace: "team", role: "viewer", status: "active", kind: "memory" } as never],
    }),
  );
  await settle();
  expect(screen.queryByRole("button", { name: docsText("ui.review.has_draft") })).toBeNull();
  expect(lists.length).toBeGreaterThan(0);
  expect(lists.some((sent) => "has_open_draft" in sent)).toBe(false);
  expect(screen.getByText("Notes B")).toBeInTheDocument();
});

it("drops the filter and says why when the server ignores it", async () => {
  open();
  await settle();
  ignored = ["has_open_draft"];
  fireEvent.click(screen.getAllByRole("button", { name: docsText("ui.review.has_draft") })[0]);
  await settle();
  expect(toast).toHaveBeenCalledWith(docsText("ui.review.has_draft_ignored"), "info");
  expect(screen.getAllByRole("button", { name: docsText("ui.review.has_draft") })[0]).toHaveAttribute(
    "aria-pressed",
    "false",
  );
});

// Fails if the review opens without its document's preview or under it (the preview's
// layer hides it then), or closing it closes the preview or leaves the draft in the address.
it("opens a review link's draft over its document's preview, which closing it leaves open", async () => {
  window.history.replaceState(null, "", `/library?doc=${encodeURIComponent(URI)}&draft=d1`);
  open(() => useStore.getState().bootView("knowledge"));
  await settle();
  const review = await reviewOverPreview();
  // The answer names no draft the caller may read: the review says it is gone.
  expect(await within(review).findByText(docsText("ui.review.gone"))).toBeInTheDocument();
  expect(gets).toContainEqual(expect.objectContaining({ source_uri: URI, draft_id: "d1" }));
  fireEvent.click(within(review).getByRole("button", { name: "Close" }));
  await settle();
  expect(screen.queryByRole("dialog", { name: REVIEW })).toBeNull();
  expect(screen.getByRole("dialog", { name: "Deploy" })).toBeInTheDocument();
  expect([address().get("doc"), address().get("draft")]).toEqual([URI, null]);
});

// Fails if a draft opened from its document's preview does not show over it at once.
it("opens a draft from its document's preview", async () => {
  open();
  await settle();
  fireEvent.click(screen.getByRole("button", { name: "Preview Deploy" }));
  await settle();
  const preview = screen.getByRole("dialog", { name: "Deploy" });
  const named = { author: "ci-bot (agent)", age: ageSince(DRAFT.created_at) };
  fireEvent.click(within(preview).getByRole("button", { name: docsText("ui.review.open_label", named) }));
  await reviewOverPreview();
  expect(address().get("draft")).toBe("d1");
});

// Fails if the preview under the review keeps the text and the drafts list it read before
// a publish.
it("reads the preview under the review again after a publish", async () => {
  held = HELD;
  window.history.replaceState(null, "", `/library?doc=${encodeURIComponent(URI)}&draft=d1`);
  open(() => useStore.getState().bootView("knowledge"));
  await settle();
  const review = await reviewOverPreview();
  fireEvent.click(await within(review).findByRole("button", { name: docsText("ui.review.publish") }));
  await settle();
  const documentReads = gets.filter((g) => !g.draft_id);
  expect(documentReads).toHaveLength(2);
  // Under the review, the preview is hidden from assistive technology: found as the other dialog.
  const [preview] = screen.getAllByRole("dialog", { hidden: true }).filter((d) => d !== review);
  const state = docsText("ui.review.state.published");
  expect(within(preview).getByText(new RegExp(`: ${state}$`))).toBeInTheDocument();
});

it("opens the Review queue's draft over its document's preview", async () => {
  open(() => useStore.getState().navigate("knowledge", { query: reviewQuery("team", URI, "d1") }));
  await settle();
  await reviewOverPreview();
});

// Fails if a link to a new document's draft, at an address no document holds, opens no
// review or opens it over a preview, or if closing it leaves the address in the URL.
it("opens a review link's draft of a new document alone, which closing it leaves", async () => {
  held = { ...HELD, source_uri: NEW, base_revision: 0, replaces: [URI] };
  window.history.replaceState(null, "", `/library?doc=${encodeURIComponent(NEW)}&draft=d1`);
  open(() => useStore.getState().bootView("knowledge"));
  await settle();
  const review = await screen.findByRole("dialog", { name: docsText("ui.review.title", { uri: NEW }) });
  expect(screen.getAllByRole("dialog", { hidden: true })).toEqual([review]);
  const byline = { author: "ci-bot (agent)", age: ageSince(DRAFT.created_at), base: "0" };
  expect(within(review).getByText(docsText("ui.review.byline_new", byline))).toBeInTheDocument();
  expect(within(review).getByText(docsText("ui.review.side_none"))).toBeInTheDocument();
  fireEvent.click(within(review).getByRole("button", { name: "Close" }));
  await settle();
  expect(screen.queryAllByRole("dialog", { hidden: true })).toEqual([]);
  expect([address().get("doc"), address().get("draft")]).toEqual([null, null]);
});
