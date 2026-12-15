/** The Review queue's Document drafts tab: the documents with open drafts grouped by
 *  document, each draft linked to its review in the Library, the collections where drafts
 *  wait, and what the tab shows a role below writer. */
import { act, cleanup, render, screen } from "../../test/rtl";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import type { MyNamespaceEntry, WhoAmI } from "../../api";
import { resetNamespaceRoleCache } from "../../lib/namespaceRole";
import { useStore } from "../../lib/state";
import { axeViolations } from "../../test/axe";
import { DocumentDraftsPanel, sizeChange } from "./DocumentDrafts";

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

const json = (body: object) => new Response(JSON.stringify(body), { status: 200 });

/** Answers knowledge.list with `rows` and `drafts`, and namespace.list_mine with `mine`. */
function stubFetch(rows: object[], mine: object[] = [], drafts: object[] = []) {
  const fetchMock = vi.fn(async (url: string, _init?: RequestInit) =>
    String(url).endsWith("/v1/namespace.list_mine") ? json({ rows: mine }) : json({ rows, drafts, next_cursor: null }),
  );
  vi.stubGlobal("fetch", fetchMock);
  return fetchMock;
}

const bodyOf = (fetchMock: ReturnType<typeof stubFetch>, op: string) => {
  const call = fetchMock.mock.calls.find(([url]) => String(url).endsWith(`/v1/${op}`));
  return call ? (JSON.parse(String(call[1]?.body)) as Record<string, unknown>) : null;
};

describe("The Review queue's Document drafts tab", () => {
  beforeEach(() => {
    window.history.replaceState(null, "", "/admin/review_queue?tab=document_drafts");
    resetNamespaceRoleCache();
  });
  afterEach(() => {
    cleanup();
    vi.unstubAllGlobals();
    useStore.setState({ whoami: null, myNamespaces: null });
  });

  // Fails if the list is not asked with has_open_draft, a draft lacks its author, note or
  // size change, or its link does not open the review in the Library.
  it("lists each document's open drafts with a link to their review", async () => {
    const fetchMock = stubFetch(
      [
        {
          namespace: "team",
          source_uri: "docs/runbook.md",
          title: "Runbook",
          open_drafts: [
            {
              draft_id: "d1",
              author: "process:ci-bot",
              author_kind: "agent",
              age_s: 7200,
              clears_marks: ["m1"],
              change_note: "new deploy step",
              bytes_delta: 120,
            },
          ],
        },
      ],
      [{ namespace: "col-plans", title: "Plans", kind: "collection", open_document_drafts: 3 }],
    );
    seed("writer");
    const { container } = render(<DocumentDraftsPanel />);
    const link = await screen.findByRole("link", { name: "Review the draft by ci-bot (agent)" });
    expect(bodyOf(fetchMock, "knowledge.list")).toMatchObject({ org: "acme", namespace: "team", has_open_draft: true });
    expect(bodyOf(fetchMock, "namespace.list_mine")).toMatchObject({ include_review_counts: true });
    expect(link.getAttribute("href")).toContain("draft=d1");
    expect(link.getAttribute("href")).toContain("doc=docs%2Frunbook.md");
    expect(screen.getByText("Runbook")).toBeInTheDocument();
    expect(screen.getByText("new deploy step")).toBeInTheDocument();
    expect(screen.getByText(/2 h ago · \+120 bytes · clears 1 stale section/)).toBeInTheDocument();
    expect(await screen.findByText("Document drafts in collections (3)")).toBeInTheDocument();
    expect(screen.getByRole("link", { name: "Plans" })).toBeInTheDocument();
    expect(await axeViolations(container)).toEqual([]);
  });

  // Fails if a new document's open draft, which no document row lists, is left out of the
  // queue or does not say what publishing it marks replaced, or an edit's draft, which
  // its document's row lists, is shown a second time.
  it("lists a new document's draft with what it replaces", async () => {
    const at = new Date(Date.now() - 3600 * 1000).toISOString().replace("T", " ").slice(0, 19);
    const row = {
      namespace: "team",
      author: "process:ci-bot",
      author_kind: "agent",
      session_id: "s1",
      content_sha256: "d".repeat(64),
      state: "open",
      created_at: at,
      updated_at: at,
    };
    stubFetch(
      [
        {
          namespace: "team",
          source_uri: "docs/a.md",
          title: "A",
          open_drafts: [
            { draft_id: "d1", author: "process:ci-bot", author_kind: "agent", age_s: 60, clears_marks: [] },
          ],
        },
      ],
      [],
      [
        { ...row, draft_id: "d1", source_uri: "docs/a.md", title: "A", base_revision: 3, replaces: [] },
        {
          ...row,
          draft_id: "d2",
          source_uri: "docs/runbook-v2.md",
          title: "Runbook v2",
          base_revision: 0,
          replaces: ["docs/runbook.md"],
          bytes: 300,
          change_note: "split the runbook",
        },
      ],
    );
    seed("writer");
    render(<DocumentDraftsPanel />);
    const links = await screen.findAllByRole("link", { name: "Review the draft by ci-bot (agent)" });
    expect(links).toHaveLength(2);
    expect(links[0].getAttribute("href")).toContain("draft=d1");
    expect(links[1].getAttribute("href")).toContain("doc=docs%2Frunbook-v2.md");
    expect(links[1].getAttribute("href")).toContain("draft=d2");
    expect(screen.getByText("Runbook v2")).toBeInTheDocument();
    expect(screen.getByText("A new document; publishing marks docs/runbook.md replaced")).toBeInTheDocument();
    expect(screen.getByText(/1 h ago · \+300 bytes/)).toBeInTheDocument();
  });

  it("says none waits", async () => {
    stubFetch([]);
    seed("writer");
    render(<DocumentDraftsPanel />);
    expect(await screen.findByText("No document draft waits in this namespace")).toBeInTheDocument();
  });

  // Fails if a viewer's tab reads the list, or does not say what it needs.
  it("tells a viewer the role it needs and reads no list", async () => {
    const fetchMock = stubFetch([]);
    seed("viewer");
    render(<DocumentDraftsPanel />);
    expect(await screen.findByText(/writer/i)).toBeInTheDocument();
    expect(bodyOf(fetchMock, "knowledge.list")).toBeNull();
  });

  it("says a size change", () => {
    expect(sizeChange(undefined)).toBe("");
    expect(sizeChange(0)).toBe("same size");
    expect(sizeChange(-1200)).toBe("−1,200 bytes");
  });
});
