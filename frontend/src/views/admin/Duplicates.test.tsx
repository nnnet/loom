import { act, cleanup, render, screen, waitFor } from "../../test/rtl";
import userEvent from "@testing-library/user-event";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import * as api from "../../api";
import { confirmAction } from "../../components/ConfirmDialog";
import { toast } from "../../components/Toast";
import { useStore } from "../../lib/state";
import { unlabeledControls } from "../../test/axe";
import { DuplicatesPanel, keptAndCopies } from "./Duplicates";
import { mergeResultWords } from "./NearDuplicateMerges";

vi.mock("../../components/ConfirmDialog", () => ({ confirmAction: vi.fn(async () => true) }));
vi.mock("../../components/Toast", () => ({ toast: vi.fn(), toastError: vi.fn(), ToastViewport: () => null }));
vi.mock("../../api", async (importOriginal) => {
  const actual = await importOriginal<typeof import("../../api")>();
  return {
    ...actual,
    listMemoryDuplicates: vi.fn(async () => ({
      clusters: [
        {
          canonical_id: "c1",
          canonical_key: "home_city",
          canonical_agent: "claude-code",
          dup_count: 1,
          duplicates: [{ memory_id: "d1", memory_key: "user_city", agent: "cursor" }],
        },
      ],
    })),
    listDocumentDuplicates: vi.fn(async () => ({
      doc_clusters: [
        {
          content_sha256: "h",
          doc_count: 2,
          docs: [
            { doc_id: "1", source_uri: "a.md", title: "Runbook", ingested_at: "" },
            { doc_id: "2", source_uri: "b.md", title: "", ingested_at: "" },
          ],
        },
      ],
    })),
    listMemoryAgents: vi.fn(async () => ["claude-code", "-"]),
    resolveMemoryDuplicate: vi.fn(async () => ({})),
    retireDocumentDuplicate: vi.fn(async () => ({})),
    collapseMemoryDuplicates: vi.fn(async (_id: unknown, dry: boolean) => ({
      mirror_stale: 2,
      restamped: dry ? 0 : 2,
      truncated: false,
    })),
    repairOrphanDuplicates: vi.fn(async () => ({ candidates: 0, reactivated: 0 })),
    consolidateMemories: vi.fn(),
    consolidateApply: vi.fn(),
  };
});
// Every key has 6 memories resting on it.
vi.mock("../../api/upstream", async (importOriginal) => ({
  ...(await importOriginal<typeof import("../../api/upstream")>()),
  countDependents: vi.fn(async () => 6),
}));

const scope = { org: "acme", namespace: "team" };
/** Signed in as a writer on team, who reads what rests on a memory. */
const signInAsWriter = () =>
  useStore.setState({
    whoami: { authenticated: true, subject: "w@example.com", org: "acme", roles: ["USER"], namespaces: ["team"] },
    myNamespaces: [
      {
        namespace: "team",
        role: "writer",
        status: "active",
        visibility: "private",
        description: "",
        joined_at: null,
        is_new: false,
      },
    ],
  });

beforeEach(() => useStore.setState({ identity: { ...scope, agent: "loom-ui" } }));
afterEach(() => {
  cleanup();
  vi.clearAllMocks();
  useStore.setState({ whoami: null, myNamespaces: null });
});

describe("DuplicatesPanel", () => {
  it("settles a memory pair with the canonical named again", async () => {
    render(<DuplicatesPanel />);
    await userEvent.click(await screen.findByRole("button", { name: "Keep both: user_city" }));
    await waitFor(() =>
      expect(api.resolveMemoryDuplicate).toHaveBeenCalledWith(
        scope,
        expect.objectContaining({ canonical_key: "home_city" }),
        "d1",
        "keep_both",
      ),
    );
  });

  it("deletes a memory of the pair only after a confirmation that names it", async () => {
    vi.mocked(confirmAction).mockResolvedValueOnce(false);
    render(<DuplicatesPanel />);
    await userEvent.click(await screen.findByRole("button", { name: "Actions for user_city" }));
    await userEvent.click(await screen.findByRole("menuitem", { name: "Keep this one, delete home_city" }));
    expect(confirmAction).toHaveBeenCalledWith(expect.objectContaining({ title: "Delete home_city?" }));
    expect(api.resolveMemoryDuplicate).not.toHaveBeenCalled();
    await userEvent.click(screen.getByRole("button", { name: "Actions for user_city" }));
    await userEvent.click(await screen.findByRole("menuitem", { name: "Keep home_city, delete this one" }));
    expect(confirmAction).toHaveBeenLastCalledWith(expect.objectContaining({ title: "Delete user_city?" }));
    await waitFor(() =>
      expect(api.resolveMemoryDuplicate).toHaveBeenCalledWith(scope, expect.anything(), "d1", "keep_canonical"),
    );
  });

  it("the delete confirm says how many memories rest on the memory it deletes", async () => {
    signInAsWriter();
    vi.mocked(confirmAction).mockResolvedValueOnce(false);
    render(<DuplicatesPanel />);
    await userEvent.click(await screen.findByRole("button", { name: "Actions for user_city" }));
    await userEvent.click(await screen.findByRole("menuitem", { name: "Keep this one, delete home_city" }));
    expect(confirmAction).toHaveBeenCalledWith(
      expect.objectContaining({
        title: "Delete home_city?",
        message: expect.stringContaining("6 memories rest on this and will be flagged."),
      }),
    );
  });

  it("retires a document copy in favour of the first, after a confirmation", async () => {
    render(<DuplicatesPanel />);
    await userEvent.click(await screen.findByRole("button", { name: "Retire copy: b.md" }));
    expect(confirmAction).toHaveBeenCalledWith(expect.objectContaining({ title: "Retire b.md?" }));
    await waitFor(() => expect(api.retireDocumentDuplicate).toHaveBeenCalledWith(scope, "a.md", "b.md"));
  });

  it("marks the stale search rows of duplicates only after a dry run and a confirmation", async () => {
    render(<DuplicatesPanel />);
    await userEvent.click(await screen.findByRole("button", { name: "Hide duplicates from search" }));
    await waitFor(() => expect(api.collapseMemoryDuplicates).toHaveBeenCalledTimes(2));
    expect(vi.mocked(api.collapseMemoryDuplicates).mock.calls.map((c) => c[1])).toEqual([true, false]);
    expect(confirmAction).toHaveBeenCalledWith(
      expect.objectContaining({ title: expect.stringContaining("Mark 2 search rows") }),
    );
    expect(toast).toHaveBeenCalledWith("Marked 2 search rows.", "ok");
  });

  it("asks nothing when search already skips the pairs, and says a cut read covers only the first pairs", async () => {
    vi.mocked(api.collapseMemoryDuplicates).mockResolvedValueOnce({
      mirror_stale: 0,
      restamped: 0,
      truncated: false,
    });
    render(<DuplicatesPanel />);
    await userEvent.click(await screen.findByRole("button", { name: "Hide duplicates from search" }));
    await waitFor(() => expect(toast).toHaveBeenCalledWith("Search already skips every duplicate.", "info"));
    expect(confirmAction).not.toHaveBeenCalled();

    vi.mocked(api.collapseMemoryDuplicates).mockResolvedValueOnce({ mirror_stale: 0, restamped: 0, truncated: true });
    await userEvent.click(screen.getByRole("button", { name: "Hide duplicates from search" }));
    await waitFor(() =>
      expect(toast).toHaveBeenCalledWith("No search row needs marking among the first 5,000 duplicate pairs.", "info"),
    );

    vi.mocked(api.collapseMemoryDuplicates)
      .mockResolvedValueOnce({ mirror_stale: 1, restamped: 0, truncated: true })
      .mockResolvedValueOnce({ mirror_stale: 1, restamped: 1, truncated: true });
    await userEvent.click(screen.getByRole("button", { name: "Hide duplicates from search" }));
    await waitFor(() =>
      expect(confirmAction).toHaveBeenCalledWith(
        expect.objectContaining({ title: expect.stringContaining("among the first 5,000 duplicate pairs") }),
      ),
    );
    await waitFor(() => expect(toast).toHaveBeenCalledWith("Marked 1 search row.", "ok"));
  });

  it("offers no decision on a cluster whose canonical is gone, and warns of the siblings a keep orphans", async () => {
    vi.mocked(api.listMemoryDuplicates).mockResolvedValueOnce({
      clusters: [
        {
          canonical_id: "gone",
          canonical_key: "",
          canonical_agent: "",
          dup_count: 1,
          duplicates: [{ memory_id: "o1", memory_key: "old_city", agent: "a" }],
        },
        {
          canonical_id: "c2",
          canonical_key: "home",
          canonical_agent: "a",
          dup_count: 2,
          duplicates: [
            { memory_id: "x1", memory_key: "home_1", agent: "a" },
            { memory_id: "x2", memory_key: "home_2", agent: "a" },
          ],
        },
      ],
    });
    vi.mocked(confirmAction).mockResolvedValueOnce(false);
    render(<DuplicatesPanel />);
    expect(await screen.findByText(/1 duplicate of a deleted memory/)).toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "Keep both: old_city" })).toBeNull();
    await userEvent.click(screen.getByRole("button", { name: "Actions for home_1" }));
    await userEvent.click(await screen.findByRole("menuitem", { name: "Keep this one, delete home" }));
    expect(confirmAction).toHaveBeenCalledWith(
      expect.objectContaining({ message: expect.stringContaining("The other duplicate of it loses its canonical") }),
    );
  });

  it("keeps the oldest document and lists each other address once", () => {
    const d = (doc_id: string, source_uri: string, ingested_at: string) => ({
      doc_id,
      source_uri,
      title: "",
      ingested_at,
    });
    const { keep, copies } = keptAndCopies([
      d("3", "c.md", "2026-03"),
      d("1", "a.md", "2026-01"),
      d("2", "a.md", "2026-02"),
      d("4", "c.md", "2026-04"),
    ]);
    expect(keep.doc_id).toBe("1");
    expect(copies.map((c) => c.doc_id)).toEqual(["3"]);
  });

  it("says when the agents could not be read", async () => {
    vi.mocked(api.listMemoryAgents).mockRejectedValueOnce(new Error("boom"));
    render(<DuplicatesPanel />);
    expect(await screen.findByText("Couldn't load the agents")).toBeInTheDocument();
  });

  it("holds a decided pair's buttons until the list is read again", async () => {
    render(<DuplicatesPanel />);
    const keep = await screen.findByRole("button", { name: "Keep both: user_city" });
    let answer: (v: { clusters: never[] }) => void = () => {};
    vi.mocked(api.listMemoryDuplicates).mockImplementationOnce(() => new Promise((r) => (answer = r)));
    await userEvent.click(keep);
    await waitFor(() => expect(api.resolveMemoryDuplicate).toHaveBeenCalled());
    expect(screen.getByRole("button", { name: "Keep both: user_city" })).toBeDisabled();
    answer({ clusters: [] });
    expect(await screen.findByText("No pair waits for a decision.")).toBeInTheDocument();
  });

  it("shows the memory pairs when the document read fails", async () => {
    vi.mocked(api.listDocumentDuplicates).mockRejectedValueOnce(new Error("boom"));
    render(<DuplicatesPanel />);
    expect(await screen.findByRole("button", { name: "Keep both: user_city" })).toBeInTheDocument();
    expect(await screen.findByText("Couldn't load duplicate documents")).toBeInTheDocument();
  });

  it("asks nothing when the dry run finds nothing to repair", async () => {
    render(<DuplicatesPanel />);
    await userEvent.click(await screen.findByRole("button", { name: "Repair orphaned duplicates" }));
    await waitFor(() => expect(api.repairOrphanDuplicates).toHaveBeenCalledTimes(1));
    expect(confirmAction).not.toHaveBeenCalled();
  });
});

const hash = (i: number) => i.toString(16).padStart(64, "0");

/** Cluster `i` of a preview: `city/<i>/a` and `city/<i>/b`, the second cut by the server. */
function cluster(i: number): api.ConsolidationCluster {
  return {
    cluster_hash: hash(i),
    canonical_key: `city/${i}`,
    canonical_value: `Lives in city ${i}.`,
    merged_keys: [`city/${i}/a`, `city/${i}/b`],
    cluster_size: 2,
    members: [
      {
        memory_key: `city/${i}/a`,
        memory_id: `id-${i}-a`,
        content_sha256: "a".repeat(64),
        value: `home is city ${i}`,
        value_truncated: false,
      },
      {
        memory_key: `city/${i}/b`,
        memory_id: `id-${i}-b`,
        content_sha256: "b".repeat(64),
        value: `moved to city ${i} in`,
        value_truncated: true,
      },
    ],
  };
}

function previewOf(count: number, counts: Partial<api.ConsolidationPreview> = {}): api.ConsolidationPreview {
  return {
    consolidated: Array.from({ length: count }, (_, i) => cluster(i + 1)),
    examined: 40,
    clusters_found: count,
    clusters_failed: 0,
    clusters_refused_lossy: 0,
    ...counts,
  };
}

function answerOf(c: api.ConsolidationCluster, status = "applied", reason = ""): api.ConsolidationApplyResult {
  const done = status === "applied" || status === "already_applied";
  return {
    cluster_hash: c.cluster_hash ?? "",
    status,
    reason,
    canonical_key: done ? c.canonical_key : "",
    retired_keys: status === "applied" ? c.merged_keys : [],
  };
}

const notReached = (c: api.ConsolidationCluster) => answerOf(c, "skipped", "not_reached");

/** The hashes of each `memory.consolidate_apply` sent, in order. */
const sent = () =>
  vi.mocked(api.consolidateApply).mock.calls.map(([, , clusters]) => clusters.map((c) => c.cluster_hash));

/** The tab with `preview` on screen for the agent `claude-code` and, when `user` is typed, that user. */
async function previewed(preview: api.ConsolidationPreview, user = "") {
  vi.mocked(api.consolidateMemories).mockResolvedValue(preview);
  render(<DuplicatesPanel />);
  const button = await screen.findByRole("button", { name: "Preview merges" });
  expect(button).toBeDisabled();
  await userEvent.click(screen.getByLabelText("Agent"));
  // Click UI's Select items carry no option role.
  const item = await waitFor(() => {
    const el = document.querySelector<HTMLElement>('[cui-select-item][data-value="claude-code"]');
    expect(el).not.toBeNull();
    return el as HTMLElement;
  });
  expect(document.querySelector('[cui-select-item][data-value="-"]')).toBeNull();
  await userEvent.click(item);
  if (user) await userEvent.type(screen.getByLabelText("User"), user);
  await userEvent.click(button);
  await waitFor(() => expect(api.consolidateMemories).toHaveBeenCalledWith(scope, "claude-code", user.trim()));
}

/** The note under the agent and the user, for a preview of no user's memories or of `user`'s. */
const note = (whose: string) =>
  `Previewing reads the newest 200 memories of the agent that belong to ${whose}. Memories written in the last hour are left out. Each cluster found costs one model call. Nothing is written.`;

const box = (key: string) => screen.findByRole("checkbox", { name: `Merge into ${key}` });
const mergeButton = (n: number) => screen.findByRole("button", { name: `Merge selected (${n})` });

describe("Near-duplicates to merge", () => {
  beforeEach(() => {
    vi.mocked(confirmAction).mockReset().mockResolvedValue(true);
    vi.mocked(api.consolidateMemories).mockReset();
    vi.mocked(api.consolidateApply)
      .mockReset()
      .mockImplementation(async (_scope, _agent, clusters) => ({ clusters: clusters.map((c) => answerOf(c)) }));
  });

  it("a preview shows each member's text and the merged text", async () => {
    await previewed(previewOf(2));
    expect(await screen.findByText("Lives in city 1.")).toBeInTheDocument();
    expect(screen.getByText("home is city 1")).toBeInTheDocument();
    // A text the server cut ends with an ellipsis.
    expect(screen.getByText("moved to city 2 in…")).toBeInTheDocument();
    expect(screen.getByText("city/2/b")).toBeInTheDocument();
    expect(screen.getAllByText("Merges 2 memories")).toHaveLength(2);
    // A preview writes nothing.
    expect(api.consolidateApply).not.toHaveBeenCalled();
    expect(confirmAction).not.toHaveBeenCalled();
  });

  it("the merge confirm says how many memories rest on the memories it deletes", async () => {
    signInAsWriter();
    await previewed(previewOf(2));
    // city/2/a and city/2/b, 6 each.
    await userEvent.click(await box("city/2"));
    vi.mocked(confirmAction).mockResolvedValueOnce(false);
    await userEvent.click(await mergeButton(1));
    expect(confirmAction).toHaveBeenCalledWith(
      expect.objectContaining({ message: expect.stringContaining("12 memories rest on the memories this deletes.") }),
    );
  });

  it("nothing is ticked at first and Merge selected is disabled", async () => {
    await previewed(previewOf(2));
    expect(await box("city/1")).not.toBeChecked();
    expect(await box("city/2")).not.toBeChecked();
    expect(screen.getByRole("checkbox", { name: "Select all" })).not.toBeChecked();
    expect(screen.getByText("0 of 2 selected")).toBeInTheDocument();
    expect(await mergeButton(0)).toBeDisabled();
  });

  it("merges only the ticked clusters", async () => {
    await previewed(previewOf(2));
    await userEvent.click(await box("city/2"));
    // A declined confirmation sends nothing.
    vi.mocked(confirmAction).mockResolvedValueOnce(false);
    await userEvent.click(await mergeButton(1));
    // It deletes the merged memories, so it asks as a deletion does.
    expect(confirmAction).toHaveBeenCalledWith(
      expect.objectContaining({ title: "Merge 1 cluster?", danger: true, confirmLabel: "Merge" }),
    );
    expect(api.consolidateApply).not.toHaveBeenCalled();

    const reads = vi.mocked(api.listMemoryDuplicates).mock.calls.length;
    await userEvent.click(await mergeButton(1));
    await waitFor(() => expect(api.consolidateApply).toHaveBeenCalledTimes(1));
    expect(api.consolidateApply).toHaveBeenCalledWith(scope, "claude-code", [cluster(2)], "");
    expect(await screen.findByText("Merged into city/2; 2 memories deleted.")).toBeInTheDocument();
    // A merged cluster has no checkbox; the other keeps its own, still not ticked.
    expect(screen.queryByRole("checkbox", { name: "Merge into city/2" })).toBeNull();
    expect(await box("city/1")).not.toBeChecked();
    expect(toast).toHaveBeenCalledWith("Merged 1 of 1 cluster; 0 skipped, 0 failed.", "ok");
    // The tab's other lists are read again.
    await waitFor(() => expect(vi.mocked(api.listMemoryDuplicates).mock.calls.length).toBeGreaterThan(reads));
  });

  it("shows a changed cluster as skipped and offers a new preview", async () => {
    vi.mocked(api.consolidateApply).mockImplementation(async (_s, _a, clusters) => ({
      clusters: clusters.map((c) => answerOf(c, "skipped", "changed")),
    }));
    await previewed(previewOf(1));
    await userEvent.click(await box("city/1"));
    await userEvent.click(await mergeButton(1));
    expect(
      await screen.findByText("A memory of this cluster changed since the preview. Not merged."),
    ).toBeInTheDocument();
    expect(toast).toHaveBeenCalledWith("Merged 0 of 1 cluster; 1 skipped, 0 failed.", "info");
    await userEvent.click(screen.getByRole("button", { name: "Preview again" }));
    await waitFor(() => expect(api.consolidateMemories).toHaveBeenCalledTimes(2));
    // The new preview starts with nothing ticked and no result.
    expect(await box("city/1")).not.toBeChecked();
    expect(screen.queryByText("A memory of this cluster changed since the preview. Not merged.")).toBeNull();
  });

  it("sends the clusters a call did not reach again until none is left", async () => {
    // Each call reaches its first cluster only.
    vi.mocked(api.consolidateApply).mockImplementation(async (_s, _a, clusters) => ({
      clusters: clusters.map((c, i) => (i === 0 ? answerOf(c) : notReached(c))),
    }));
    await previewed(previewOf(3));
    await userEvent.click(screen.getByRole("checkbox", { name: "Select all" }));
    await userEvent.click(await mergeButton(3));
    await waitFor(() => expect(toast).toHaveBeenCalledWith("Merged 3 of 3 clusters; 0 skipped, 0 failed.", "ok"));
    expect(sent()).toEqual([[hash(1), hash(2), hash(3)], [hash(2), hash(3)], [hash(3)]]);
    expect(screen.queryByText("Not reached in this call.")).toBeNull();
  });

  it("a cluster not reached stays ticked", async () => {
    // The first call reaches one cluster; the next reaches none, which ends the run.
    vi.mocked(api.consolidateApply)
      .mockImplementationOnce(async (_s, _a, clusters) => ({
        clusters: clusters.map((c, i) => (i === 0 ? answerOf(c) : notReached(c))),
      }))
      .mockImplementation(async (_s, _a, clusters) => ({ clusters: clusters.map(notReached) }));
    await previewed(previewOf(2));
    await userEvent.click(screen.getByRole("checkbox", { name: "Select all" }));
    await userEvent.click(await mergeButton(2));
    expect(await screen.findByText("Not reached in this call.")).toBeInTheDocument();
    expect(sent()).toEqual([[hash(1), hash(2)], [hash(2)]]);
    expect(await box("city/2")).toBeChecked();
    expect(await mergeButton(1)).toBeEnabled();
    expect(toast).toHaveBeenCalledWith("Merged 1 of 2 clusters; 1 skipped, 0 failed.", "info");
  });

  it("no near-duplicates says so", async () => {
    await previewed(previewOf(0));
    expect(await screen.findByText("Read 40 of claude-code's memories: no near-duplicates.")).toBeInTheDocument();
    expect(screen.queryByRole("button", { name: /Merge selected/ })).toBeNull();
  });

  it("a call that reaches none of its clusters leaves the later ones unsent, and says so", async () => {
    // Fails when a cluster that was never sent is counted as failed.
    vi.mocked(api.consolidateApply).mockImplementation(async (_s, _a, clusters) => ({
      clusters: clusters.map(notReached),
    }));
    await previewed(previewOf(51));
    await userEvent.click(await screen.findByRole("checkbox", { name: "Select all" }));
    await userEvent.click(await mergeButton(51));
    await waitFor(() =>
      expect(toast).toHaveBeenCalledWith("Merged 0 of 51 clusters; 50 skipped, 0 failed, 1 not sent.", "info"),
    );
    expect(api.consolidateApply).toHaveBeenCalledTimes(1);
    // The cluster that was not sent has no result and stays ticked.
    expect(screen.getAllByText("Not reached in this call.")).toHaveLength(50);
    expect(await box("city/51")).toBeChecked();
  }, 30_000);

  it("the panel is held while the confirmation is asked", async () => {
    // Fails when a preview can start, or another agent be picked, under the confirmation.
    let answer: (ok: boolean) => void = () => {};
    vi.mocked(confirmAction).mockImplementationOnce(() => new Promise<boolean>((r) => (answer = r)));
    await previewed(previewOf(1));
    await userEvent.click(await box("city/1"));
    await userEvent.click(await mergeButton(1));
    await waitFor(() => expect(confirmAction).toHaveBeenCalled());
    expect(screen.getByRole("button", { name: "Preview merges" })).toBeDisabled();
    expect(screen.getByLabelText("Agent")).toBeDisabled();
    expect(await mergeButton(1)).toBeDisabled();
    await act(async () => answer(false));
    expect(await mergeButton(1)).toBeEnabled();
    expect(api.consolidateApply).not.toHaveBeenCalled();
  });

  it("a merge whose preview is gone sends nothing more", async () => {
    // The first call leaves one cluster to send again. Another namespace is opened before
    // it answers: fails when that cluster is sent, or the run is reported, after the switch.
    let answer: (r: { clusters: api.ConsolidationApplyResult[] }) => void = () => {};
    vi.mocked(api.consolidateApply).mockImplementationOnce(() => new Promise((r) => (answer = r)));
    await previewed(previewOf(2));
    await userEvent.click(screen.getByRole("checkbox", { name: "Select all" }));
    await userEvent.click(await mergeButton(2));
    await waitFor(() => expect(api.consolidateApply).toHaveBeenCalledTimes(1));
    act(() => useStore.setState({ identity: { org: "acme", namespace: "other", agent: "loom-ui" } }));
    await waitFor(() => expect(screen.queryByText("Lives in city 1.")).toBeNull());
    await act(async () => answer({ clusters: [answerOf(cluster(1)), notReached(cluster(2))] }));
    await waitFor(() => expect(screen.getByRole("button", { name: "Preview merges" })).toBeInTheDocument());
    expect(api.consolidateApply).toHaveBeenCalledTimes(1);
    expect(toast).not.toHaveBeenCalled();
    expect(screen.queryByRole("alert")).toBeNull();
  });

  it("a preview with no hashes offers no merge", async () => {
    // A replica a release behind answers neither a hash nor the members.
    const older = previewOf(2);
    older.consolidated = older.consolidated.map(({ cluster_hash: _h, members: _m, ...rest }) => rest);
    await previewed(older);
    expect(
      await screen.findByText(
        "This preview carries no merge hashes, so nothing can be merged from it. Preview again in a moment.",
      ),
    ).toBeInTheDocument();
    expect(screen.getByText("Lives in city 2.")).toBeInTheDocument();
    expect(screen.getByText("city/2/b")).toBeInTheDocument();
    expect(screen.queryByRole("checkbox")).toBeNull();
    expect(screen.queryByRole("button", { name: /Merge selected/ })).toBeNull();
  });

  it.each([
    {
      counts: { clusters_found: 4, clusters_failed: 3, clusters_refused_lossy: 1 },
      said: ["3 clusters left as they were: the merge could not be made (1 because it lost a detail)."],
    },
    {
      counts: { clusters_found: 2, clusters_failed: 1 },
      said: ["1 cluster left as it was: the merge could not be made."],
    },
    // One left out before the model was asked, one whose summary a required suite refused
    // (counted as failed too) and one the merge guard refused: each cluster is named once.
    {
      counts: { clusters_found: 4, clusters_failed: 2, clusters_refused_lossy: 1, clusters_checks_required: 2 },
      said: [
        "1 cluster left as it was: the merge could not be made (1 because it lost a detail).",
        "2 clusters left alone because a required regression suite covers a key.",
      ],
    },
  ])("the count of refused merges is shown ($counts.clusters_found found)", async ({ counts, said }) => {
    await previewed(previewOf(1, counts));
    expect(await box("city/1")).toBeInTheDocument();
    for (const line of said) expect(screen.getByText(line)).toBeInTheDocument();
  });

  it("a refused or failed merge keeps the selection and shows the server's reason", async () => {
    vi.mocked(api.consolidateApply).mockRejectedValueOnce(
      new api.ApiError({ status: 403, code: "AUTH_INSUFFICIENT", message: "writer role required on team" }),
    );
    await previewed(previewOf(2));
    await userEvent.click(screen.getByRole("checkbox", { name: "Select all" }));
    await userEvent.click(await mergeButton(2));
    expect(await screen.findByRole("alert")).toHaveTextContent(/The merge stopped: .*writer role required on team/);
    expect(await box("city/1")).toBeChecked();
    expect(await box("city/2")).toBeChecked();
    expect(await mergeButton(2)).toBeEnabled();
    expect(toast).not.toHaveBeenCalled();

    // A declined confirmation sends nothing, so the failure's reason stays.
    vi.mocked(confirmAction).mockResolvedValueOnce(false);
    await userEvent.click(await mergeButton(2));
    await waitFor(() => expect(confirmAction).toHaveBeenCalledTimes(2));
    expect(await mergeButton(2)).toBeEnabled();
    expect(screen.getByRole("alert")).toHaveTextContent(/writer role required on team/);
    expect(api.consolidateApply).toHaveBeenCalledTimes(1);

    // A cluster the server could not write keeps its reason on its card.
    vi.mocked(api.consolidateApply).mockImplementationOnce(async (_s, _a, clusters) => ({
      clusters: [answerOf(clusters[0]), answerOf(clusters[1], "failed", "key_taken")],
    }));
    await userEvent.click(await mergeButton(2));
    expect(await screen.findByText("Not merged: no key was free for the merged memory.")).toBeInTheDocument();
    expect(screen.queryByRole("alert")).toBeNull();
    expect(toast).toHaveBeenCalledWith("Merged 1 of 2 clusters; 0 skipped, 1 failed.", "info");
  });

  it("a 503 from a merge already running says to try again", async () => {
    vi.mocked(api.consolidateApply).mockRejectedValueOnce(
      new api.ApiError({
        status: 503,
        code: "OVERLOADED",
        message: "another merge of these memories is being applied; retry shortly",
      }),
    );
    await previewed(previewOf(1));
    await userEvent.click(await box("city/1"));
    await userEvent.click(await mergeButton(1));
    expect(await screen.findByRole("alert")).toHaveTextContent(
      "Another merge of this agent's memories is running. Try again in a moment.",
    );
    expect(await box("city/1")).toBeChecked();
    expect(api.consolidateApply).toHaveBeenCalledTimes(1);
  });

  it("a preview that fails shows the server's reason and lists nothing", async () => {
    vi.mocked(api.consolidateMemories).mockRejectedValue(
      new api.ApiError({ status: 403, code: "AUTH_INSUFFICIENT", message: "writer role required on team" }),
    );
    render(<DuplicatesPanel />);
    await userEvent.click(await screen.findByLabelText("Agent"));
    await userEvent.click(
      await waitFor(
        () => document.querySelector<HTMLElement>('[cui-select-item][data-value="claude-code"]') as HTMLElement,
      ),
    );
    await userEvent.click(screen.getByRole("button", { name: "Preview merges" }));
    expect(await screen.findByText("Couldn't load the merge preview")).toBeInTheDocument();
    expect(screen.getByText(/writer role required on team/)).toBeInTheDocument();
    expect(screen.queryByRole("checkbox")).toBeNull();
    await userEvent.click(screen.getByRole("button", { name: "Retry" }));
    await waitFor(() => expect(api.consolidateMemories).toHaveBeenCalledTimes(2));
  });

  it("a preview of 120 clusters with Select all sends three requests in order, and a failed second request leaves the third unsent", async () => {
    await previewed(previewOf(120));
    await userEvent.click(await screen.findByRole("checkbox", { name: "Select all" }));
    expect(screen.getByText("120 of 120 selected")).toBeInTheDocument();
    vi.mocked(api.consolidateApply)
      .mockImplementationOnce(async (_s, _a, clusters) => ({ clusters: clusters.map((c) => answerOf(c)) }))
      .mockRejectedValueOnce(new Error("boom"));
    await userEvent.click(await mergeButton(120));
    expect(confirmAction).toHaveBeenCalledWith(expect.objectContaining({ title: "Merge 120 clusters?" }));
    expect(await screen.findByRole("alert")).toBeInTheDocument();
    const range = (from: number, to: number) => Array.from({ length: to - from + 1 }, (_, i) => hash(from + i));
    expect(sent()).toEqual([range(1, 50), range(51, 100)]);
    // The failed request's clusters and the unsent ones stay ticked.
    expect(screen.getByText("70 of 70 selected")).toBeInTheDocument();
    await userEvent.click(await mergeButton(70));
    await waitFor(() => expect(toast).toHaveBeenCalledWith("Merged 70 of 70 clusters; 0 skipped, 0 failed.", "ok"));
    expect(sent()).toEqual([range(1, 50), range(51, 100), range(51, 100), range(101, 120)]);
    expect(screen.queryByRole("checkbox", { name: /Merge into/ })).toBeNull();
  }, 60_000);

  // Fails when the note says "no user" of a preview that reads a user's memories.
  it("the note says whose memories a preview reads", async () => {
    render(<DuplicatesPanel />);
    expect(await screen.findByText(note("no user"))).toBeInTheDocument();
    await userEvent.type(screen.getByLabelText("User"), "u-42");
    expect(screen.getByText(note("u-42"))).toBeInTheDocument();
    expect(screen.queryByText(note("no user"))).toBeNull();
  });

  // Fails when the tab previews or merges the memories of no user while a user is named,
  // or merges under another user than the one previewed.
  it("a preview and its merge carry the user", async () => {
    await previewed(previewOf(1), "u-42");
    await userEvent.click(await box("city/1"));
    await userEvent.click(await mergeButton(1));
    await waitFor(() => expect(api.consolidateApply).toHaveBeenCalledTimes(1));
    expect(api.consolidateApply).toHaveBeenCalledWith(scope, "claude-code", [cluster(1)], "u-42");
    expect(api.consolidateMemories).toHaveBeenCalledTimes(1);
  });

  // Fails when a space typed before or after the id reads another user's memories, or none.
  it("a typed user is sent without its outer spaces", async () => {
    await previewed(previewOf(1), " u-42 ");
    expect(screen.getByText(note("u-42"))).toBeInTheDocument();
    await userEvent.click(await box("city/1"));
    await userEvent.click(await mergeButton(1));
    await waitFor(() => expect(api.consolidateApply).toHaveBeenCalledTimes(1));
    expect(api.consolidateApply).toHaveBeenCalledWith(scope, "claude-code", [cluster(1)], "u-42");
  });

  // Fails when a preview made for one user stays on screen, mergeable, under another's name.
  it("changing the user discards the preview and its selection", async () => {
    await previewed(previewOf(1), "u-42");
    await userEvent.click(await box("city/1"));
    await userEvent.type(screen.getByLabelText("User"), "0");
    await waitFor(() => expect(screen.queryByText("Lives in city 1.")).toBeNull());
    expect(screen.queryByRole("button", { name: /Merge selected/ })).toBeNull();
    expect(screen.getByLabelText("User")).toHaveValue("u-420");
    expect(api.consolidateApply).not.toHaveBeenCalled();
  });

  // Fails when a user typed for one namespace is sent with a preview of the next.
  it("opening another namespace clears the user", async () => {
    render(<DuplicatesPanel />);
    await userEvent.type(await screen.findByLabelText("User"), "u-42");
    expect(screen.getByText(note("u-42"))).toBeInTheDocument();
    act(() => useStore.setState({ identity: { org: "acme", namespace: "other", agent: "loom-ui" } }));
    await waitFor(() => expect(screen.getByLabelText("User")).toHaveValue(""));
    expect(screen.getByText(note("no user"))).toBeInTheDocument();
  });

  it("the User field has a name", async () => {
    const { container } = render(<DuplicatesPanel />);
    const field = await screen.findByLabelText("User");
    expect(field).toHaveAttribute("placeholder", "No user");
    expect(unlabeledControls(container)).toEqual([]);
  });

  it("picking another agent discards the preview and its selection", async () => {
    vi.mocked(api.listMemoryAgents).mockResolvedValueOnce(["claude-code", "cursor"]);
    await previewed(previewOf(1));
    await userEvent.click(await box("city/1"));
    await userEvent.click(screen.getByLabelText("Agent"));
    await userEvent.click(
      await waitFor(() => document.querySelector<HTMLElement>('[cui-select-item][data-value="cursor"]') as HTMLElement),
    );
    await waitFor(() => expect(screen.queryByText("Lives in city 1.")).toBeNull());
    expect(screen.queryByRole("button", { name: /Merge selected/ })).toBeNull();
  });

  it.each([
    [answerOf(cluster(1)), "Merged into city/1; 2 memories deleted."],
    [
      { ...answerOf(cluster(1), "applied", "members_left_live"), retired_keys: ["city/1/a"] },
      "Merged into city/1; 1 memory deleted. One that changed meanwhile was kept.",
    ],
    [answerOf(cluster(1), "already_applied"), "Already merged."],
    [answerOf(cluster(1), "skipped", "unsafe_merge"), "Not merged: the merged text lost a detail."],
    [
      answerOf(cluster(1), "skipped", "checks_required"),
      "Not merged: a required regression suite covers one of its keys.",
    ],
    [answerOf(cluster(1), "failed", "blacklisted"), "Not merged: the merged text matches a blocked pattern."],
    [answerOf(cluster(1), "failed", "embed_failed"), "Not merged: the merged text could not be embedded."],
    [answerOf(cluster(1), "failed", "summary_gone"), "Not merged: summary_gone."],
    [answerOf(cluster(1), "postponed"), "Not merged (postponed)."],
  ])("a card says what its cluster's answer means (%#)", (answer, words) => {
    expect(mergeResultWords(answer)).toBe(words);
  });
});
