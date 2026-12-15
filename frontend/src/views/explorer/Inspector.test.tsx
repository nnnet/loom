import { act, render, screen, waitFor } from "../../test/rtl";
import userEvent from "@testing-library/user-event";
import { describe, expect, it, vi } from "vitest";
import { axeViolations } from "../../test/axe";
import { listFacts, searchMemory } from "../../api";
import { Inspector } from "./Inspector";
import { fromTraverse } from "./model";
import { expandNotice } from "./notices";

// The inspector carries one polite live region for the last expand's result. It is
// present (empty) before there is anything to say, it reads the line under the node it is
// about, it names the node when another is selected, and the pane passes axe with it
// showing.

const facts: { rows: unknown[] } = { rows: [] };
vi.mock("../../api", async (importOriginal) => {
  const actual = await importOriginal<typeof import("../../api")>();
  return {
    ...actual,
    listFacts: vi.fn(async () => facts),
    searchMemory: vi.fn(async () => ({ results: [], embedding_model: "test" })),
  };
});

const identity = { org: "dev", namespace: "bench", agent: "*" };
const model = fromTraverse({
  seed: "logical",
  seed_community_id: null,
  truncated: false,
  nodes: [
    {
      entity: "mergetree",
      hop: 1,
      cumulative_weight: 0,
      via_co_occur: 12,
      via_relation: "",
      via_direction: "",
      community_id: null,
      path: ["logical", "mergetree"],
    },
    {
      entity: "keeper",
      hop: 1,
      cumulative_weight: 0,
      via_co_occur: 4,
      via_relation: "",
      via_direction: "",
      community_id: null,
      path: ["logical", "keeper"],
    },
  ],
});

function inspector(props: Partial<Parameters<typeof Inspector>[0]> = {}) {
  return (
    <Inspector
      identity={identity}
      model={model}
      selection={{ kind: "node", entity: "mergetree" }}
      taxonomy={null}
      hasCommunities={false}
      communityLabel={() => "unclustered"}
      asOf=""
      typed={false}
      hops={2}
      provenance={new Set()}
      memoryTypes={new Set()}
      tags={new Set()}
      pinned={new Set()}
      collapsed={new Set()}
      hasChildren={() => false}
      expanding={null}
      onWalk={() => undefined}
      onPath={() => undefined}
      onSelect={() => undefined}
      onExpand={() => undefined}
      onPin={() => undefined}
      onCollapse={() => undefined}
      onOpenMemory={() => undefined}
      {...props}
    />
  );
}

function mount(props: Partial<Parameters<typeof Inspector>[0]> = {}) {
  return render(inspector(props));
}

/** The notice region: the pane's loaders are status regions too, but not polite live ones. */
function noticeRegion() {
  const region = screen.getAllByRole("status").find((el) => el.getAttribute("aria-live") === "polite");
  if (!region) throw new Error("no notice region");
  return region;
}

describe("Inspector notice region", () => {
  it("exists, empty, before any expand", () => {
    mount();
    const region = noticeRegion();
    expect(region).toHaveAttribute("aria-live", "polite");
    expect(region).toHaveTextContent("");
  });

  it("reads a result that changed nothing under the selected node, and passes axe", async () => {
    const { container } = mount({ notice: expandNotice({ entity: "mergetree", added: 0, known: 3, capped: false }) });
    expect(noticeRegion()).toHaveTextContent("Expanded: 0 new within one hop · 3 already shown");
    expect(noticeRegion().textContent).not.toContain("mergetree");
    expect(screen.getByRole("complementary", { name: "Inspector" })).toBeInTheDocument();
    expect(await axeViolations(container)).toEqual([]);
  });

  it("names the node when the selection is elsewhere or empty", async () => {
    const notice = expandNotice({ entity: "keeper", added: 7, known: 0, capped: false });
    const { container, unmount } = mount({ notice });
    expect(noticeRegion()).toHaveTextContent("keeper — Expanded: +7");
    expect(await axeViolations(container)).toEqual([]);
    unmount();
    const empty = mount({ notice, selection: null });
    expect(noticeRegion()).toHaveTextContent("keeper — Expanded: +7");
    expect(screen.getByRole("heading", { name: "Reading the graph" })).toBeInTheDocument();
    expect(await axeViolations(empty.container)).toEqual([]);
  });

  it("a failed expand is read in the danger tone", () => {
    mount({ notice: { entity: "mergetree", line: "Expand failed: offline", toast: "x", tone: "error" } });
    const region = noticeRegion();
    expect(region).toHaveTextContent("Expand failed: offline");
    expect(region.className).toContain("text-danger");
  });
});

describe("Inspector links", () => {
  it("draws its in-text actions as Click UI links at the pane's 12 px", async () => {
    const onSelect = vi.fn();
    mount({ selection: { kind: "node", entity: "mergetree" }, onSelect });
    const reached = screen.getAllByRole("button", { name: "co-mentioned 12× with logical" });
    for (const b of reached) expect(b.className).toMatch(/\blink_size_sm/);
    reached[0].click();
    expect(onSelect).toHaveBeenCalled();
  });
});

// A list of more than 20 shows the first 20 and "Show all N": an edge reads
// its rows in both directions, up to 24.
describe("Inspector lists", () => {
  it("an edge's rows over 20 show the first 20 and Show all N", async () => {
    // Each direction answers its own rows, as the server does, so no row is drawn twice under
    // one key.
    const error = vi.spyOn(console, "error").mockImplementation(() => {});
    vi.mocked(listFacts).mockImplementation(async (_id, opts = {}) => ({
      rows: Array.from({ length: 12 }, (_, i) => ({
        subject: opts.subject ?? "logical",
        relation: "mentions",
        object: `${opts.object ?? "mergetree"}-${i}`,
        co_occur: 1,
        provenance: "",
        last_seen: "",
        stale: false,
        source_keys: [],
        sources: [],
      })),
      truncated: false,
    }));
    const view = mount({ selection: { kind: "edge", parent: "logical", child: "mergetree" } });
    // Both directions: 24 rows.
    await waitFor(() => expect(screen.getByRole("button", { name: "Show all 24" })).toBeInTheDocument());
    const list = () => screen.getAllByRole("listitem").filter((li) => li.textContent?.includes("mentions"));
    expect(list()).toHaveLength(20);
    await userEvent.click(screen.getByRole("button", { name: "Show all 24" }));
    expect(list()).toHaveLength(24);
    // The button went with the cap: focus is in the first row it hid.
    await waitFor(() => expect(list()[20].contains(document.activeElement)).toBe(true));
    // Another edge starts capped again.
    view.rerender(inspector({ selection: { kind: "edge", parent: "logical", child: "keeper" } }));
    await waitFor(() => expect(screen.getByText(/keeper-0/)).toBeInTheDocument());
    expect(list()).toHaveLength(20);
    expect(screen.getByRole("button", { name: "Show all 24" })).toBeInTheDocument();
    expect(error.mock.calls.filter((c) => String(c[0]).includes("same key"))).toEqual([]);
    error.mockRestore();
    vi.mocked(listFacts).mockImplementation(async () => facts as never);
  });
});

// A source row of a deleted memory is named in words: the struck key alone reads the same
// for a superseded row.
describe("Inspector sources", () => {
  const fact = (sources: { memory_key: string; status: string }[], stale: boolean) => ({
    subject: "mergetree",
    relation: "uses",
    object: "keeper",
    co_occur: 1,
    provenance: "",
    last_seen: "",
    stale,
    source_keys: sources.map((s) => s.memory_key),
    sources,
  });
  const serve = (rows: unknown[]) =>
    vi.mocked(listFacts).mockImplementation(async () => ({ rows, truncated: false }) as never);

  it("labels a deleted source beside its key, and no other source", async () => {
    serve([
      fact(
        [
          { memory_key: "notes/gone", status: "deleted" },
          { memory_key: "notes/kept", status: "active" },
        ],
        false,
      ),
    ]);
    const { container } = mount();
    const gone = await screen.findByRole("button", { name: "Open notes/gone (deleted)" });
    expect(gone.nextElementSibling).toHaveTextContent(/^deleted$/);
    expect(screen.getByRole("button", { name: "Open notes/kept (active)" }).nextElementSibling).toBeNull();
    expect(screen.getAllByText("deleted")).toHaveLength(1);
    expect(await axeViolations(container)).toEqual([]);
    vi.mocked(listFacts).mockImplementation(async () => facts as never);
  });

  it("counts the deleted sources of a stale fact, and says nothing of them when there are none", async () => {
    serve([
      fact(
        [
          { memory_key: "notes/gone", status: "deleted" },
          { memory_key: "notes/old", status: "superseded" },
        ],
        true,
      ),
    ]);
    const view = mount();
    expect(await screen.findByText(/stale — 2 source rows, none active · 1 deleted/)).toBeInTheDocument();
    serve([fact([{ memory_key: "notes/old", status: "superseded" }], true)]);
    view.rerender(inspector({ selection: { kind: "node", entity: "keeper" } }));
    const line = await screen.findByText(/stale — 1 source row, none active/);
    expect(line).not.toHaveTextContent("deleted");
    vi.mocked(listFacts).mockImplementation(async () => facts as never);
  });

  it("marks a fact another name of its entity states newer as not current, with the reason", async () => {
    serve([
      {
        ...fact([{ memory_key: "notes/acme", status: "active" }], false),
        current: false,
        not_current_reason: "globex is newer for works_at",
      },
    ]);
    mount();
    expect(await screen.findByText(/not current — globex is newer for works_at/)).toBeInTheDocument();
    // Its sources stay listed.
    expect(screen.getByRole("button", { name: "Open notes/acme (active)" })).toBeInTheDocument();
    vi.mocked(listFacts).mockImplementation(async () => facts as never);
  });
});

describe("Inspector hints", () => {
  it("says how each typed fact was found, in the words its badge uses", async () => {
    mount();
    const about = await screen.findByRole("button", { name: "About Typed facts" });
    act(() => about.focus());
    expect(await screen.findByRole("tooltip")).toHaveTextContent(
      "with how each was found (extracted, inferred or from a facet), when it was last seen and the source rows behind it.",
    );
  });

  it("says what a bracketed type is on a selected edge's rows, naming the end the edge is stored on", async () => {
    // The walk reached mergetree from another spelling of the seed: the hint names that
    // spelling, as the pane's header does.
    const spelled = fromTraverse({
      seed: "logical",
      seed_community_id: null,
      truncated: false,
      nodes: [
        {
          entity: "mergetree",
          hop: 1,
          cumulative_weight: 0,
          via_co_occur: 12,
          via_relation: "",
          via_direction: "",
          community_id: null,
          path: ["logic", "mergetree"],
        },
      ],
    });
    mount({ model: spelled, selection: { kind: "edge", parent: "logical", child: "mergetree" } });
    const about = await screen.findByRole("button", { name: "About Rows behind this edge" });
    act(() => about.focus());
    expect(await screen.findByRole("tooltip")).toHaveTextContent(
      "The facts between logic and mergetree, in both directions. An entity with an accepted entity type has it after its name, in brackets.",
    );
  });
});

describe("Inspector failed reads", () => {
  it("says the facts and the memories failed to load, never that there are none, and Retry reads again", async () => {
    vi.mocked(listFacts).mockRejectedValueOnce(new Error("down"));
    vi.mocked(searchMemory).mockRejectedValueOnce(new Error("down"));
    mount();
    expect(await screen.findByText("Couldn't load the facts")).toBeInTheDocument();
    expect(screen.getByText("Couldn't load the memories")).toBeInTheDocument();
    expect(screen.queryByText(/No typed fact names this entity/)).toBeNull();
    const before = vi.mocked(listFacts).mock.calls.length;
    screen.getAllByRole("button", { name: "Retry" })[0].click();
    await waitFor(() => expect(vi.mocked(listFacts).mock.calls.length).toBeGreaterThan(before));
    await waitFor(() => expect(screen.queryByText("Couldn't load the facts")).toBeNull());
  });

  it("reads the selection again in another namespace, keeping nothing from the last one", async () => {
    const before = vi.mocked(listFacts).mock.calls.length;
    const view = mount();
    // This mount's own read, settled, before the switch.
    await waitFor(() => expect(vi.mocked(listFacts).mock.calls.length).toBeGreaterThan(before));
    expect(vi.mocked(listFacts).mock.calls.at(-1)?.[0]).toMatchObject({ namespace: "bench" });
    expect(await screen.findByText(/No typed fact names this entity/)).toBeInTheDocument();
    const read = vi.mocked(listFacts).mock.calls.length;
    view.rerender(inspector({ identity: { ...identity, namespace: "other" } }));
    // The last namespace's answer goes; the panel reads the new one.
    await waitFor(() => expect(screen.queryByText(/No typed fact names this entity/)).toBeNull());
    await waitFor(() => expect(vi.mocked(listFacts).mock.calls.length).toBeGreaterThan(read));
    expect(vi.mocked(listFacts).mock.calls.at(-1)?.[0]).toMatchObject({ namespace: "other" });
  });

  it("reads again when a new model lands while the selection's read is out", async () => {
    vi.mocked(listFacts).mockImplementationOnce(
      (_id, opts) =>
        new Promise((_, reject) =>
          opts?.signal?.addEventListener("abort", () => reject(new DOMException("aborted", "AbortError"))),
        ),
    );
    const before = vi.mocked(listFacts).mock.calls.length;
    const view = mount();
    await waitFor(() => expect(vi.mocked(listFacts).mock.calls.length).toBe(before + 1));
    view.rerender(inspector({ model: { ...model, nodes: new Map(model.nodes) } }));
    expect(await screen.findByText(/No typed fact names this entity/)).toBeInTheDocument();
    expect(screen.queryByText("Loading facts")).toBeNull();
  });

  it("keeps a failed read's error when an Expand or a re-walk hands it a new model for the same selection", async () => {
    vi.mocked(listFacts).mockRejectedValueOnce(new Error("down"));
    const view = mount();
    expect(await screen.findByText("Couldn't load the facts")).toBeInTheDocument();
    view.rerender(inspector({ model: { ...model, nodes: new Map(model.nodes) } }));
    // Past the panel's 250 ms beat before a read, so a read it started would have begun.
    await new Promise((r) => setTimeout(r, 300));
    expect(screen.getByText("Couldn't load the facts")).toBeInTheDocument();
    expect(screen.queryByText("Loading facts")).toBeNull();
  });
});

// An entity's accepted type (facts.list's subject_type and object_type) is named after the
// entity in each fact and after the selected entity's name; an untyped end, or a server a
// release behind that sends no type, shows none.
describe("Inspector entity types", () => {
  const typed = (subject_type?: string, object_type?: string) => ({
    subject: "mergetree",
    relation: "uses",
    object: "keeper",
    co_occur: 1,
    provenance: "",
    last_seen: "",
    stale: false,
    source_keys: [],
    sources: [],
    ...(subject_type === undefined ? {} : { subject_type }),
    ...(object_type === undefined ? {} : { object_type }),
  });
  const serve = (rows: unknown[]) =>
    vi.mocked(listFacts).mockImplementation(async () => ({ rows, truncated: false }) as never);
  /** The selected entity's name in the pane's heading. */
  const heading = (entity: string) => screen.getByText(entity, { selector: ".font-semibold" });

  it("names the other end's type in the fact and the selected entity's after its name", async () => {
    serve([typed("table_engine", "service")]);
    const { container } = mount();
    const keeper = await screen.findByRole("button", { name: "keeper" });
    expect(keeper.nextElementSibling).toHaveTextContent(/^\(service\)$/);
    expect(heading("mergetree")).toHaveTextContent(/^mergetree \(table_engine\)$/);
    expect(screen.getByLabelText("Node detail")).not.toHaveTextContent("table_engine");
    expect(await axeViolations(container)).toEqual([]);
    vi.mocked(listFacts).mockImplementation(async () => facts as never);
  });

  it("names both ends' types in a selected edge's rows", async () => {
    vi.mocked(listFacts).mockImplementation(async (_id, opts = {}) =>
      opts.subject === "logical"
        ? ({ rows: [{ ...typed("concept", "table_engine"), subject: "logical", object: "mergetree" }] } as never)
        : ({ rows: [] } as never),
    );
    mount({ selection: { kind: "edge", parent: "logical", child: "mergetree" } });
    const logical = await screen.findByRole("button", { name: "logical" });
    expect(logical.nextElementSibling).toHaveTextContent(/^\(concept\)$/);
    const row = logical.closest("li") as HTMLElement;
    expect(row).toHaveTextContent("(table_engine)");
    vi.mocked(listFacts).mockImplementation(async () => facts as never);
  });

  it("names no type for an untyped end or a server that sends none", async () => {
    serve([typed("", "")]);
    const view = mount();
    const keeper = await screen.findByRole("button", { name: "keeper" });
    expect(keeper.closest("li")).not.toHaveTextContent("(");
    expect(heading("mergetree")).toHaveTextContent(/^mergetree$/);
    serve([typed()]);
    view.rerender(inspector({ selection: { kind: "node", entity: "keeper" } }));
    const mergetree = await screen.findByRole("button", { name: "mergetree" });
    expect(mergetree.closest("li")).not.toHaveTextContent("(");
    expect(heading("keeper")).toHaveTextContent(/^keeper$/);
    vi.mocked(listFacts).mockImplementation(async () => facts as never);
  });
});
