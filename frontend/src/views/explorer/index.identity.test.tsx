import { cleanup, render, screen, waitFor } from "../../test/rtl";
import userEvent from "@testing-library/user-event";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import type { PathResponse, TraverseResponse } from "../../api";
import type { Decided } from "../../components/entityDecisions";
import { useStore } from "../../lib/state";
import type { Selection, WalkModel } from "./model";
import { Explorer } from "./index";

// A decision asks the walk after it for a selection; every later walk keeps the person's own.

const traverseFacts = vi.hoisted(() => vi.fn());
const pathFacts = vi.hoisted(() => vi.fn());
vi.mock("../../api", async (importOriginal) => ({
  ...(await importOriginal<typeof import("../../api")>()),
  getTaxonomy: vi.fn(async () => ({
    tags: [],
    entities: [],
    memory_types: [],
    memory_count: 0,
    communities: [],
    communities_computed_at: "",
  })),
  trackerBinding: vi.fn(async () => ({
    tracker_namespace: "",
    restricted: false,
    kind: "none",
    authorized: false,
    templates: [],
  })),
  relatedFacts: vi.fn(async () => ({ entity: "", related: [] })),
  traverseFacts: (...args: unknown[]) => traverseFacts(...args),
  pathFacts: (...args: unknown[]) => pathFacts(...args),
}));

// The Inspector, cut to what the walk hands it and the calls it makes back.
vi.mock("./Inspector", () => ({
  Inspector: ({
    model,
    selection,
    onSelect,
    onWalk,
    onDecided,
  }: {
    model: WalkModel | null;
    selection: Selection;
    onSelect: (s: Selection) => void;
    onWalk: (entity: string) => void;
    onDecided: (done: Decided[]) => void;
  }) => {
    // Not the same on k8s, made while kubernetes is shown.
    const different: Decided = {
      input: { decision: "different", entity: "k8s", other: "kubernetes" },
      answer: {
        dry_run: false,
        applied: true,
        decision_id: "d1",
        cluster_before: {
          display_name: "kubernetes",
          members: [{ name: "kubernetes" }, { name: "k8s" }],
          members_total: 2,
        },
        cluster_after: { display_name: "k8s", members: [{ name: "k8s" }], members_total: 1 },
      },
    };
    return (
      <div>
        <p data-testid="walk">{model ? `${model.seed}: ${[...model.nodes.keys()].join(" ")}` : ""}</p>
        <p data-testid="selected">{selection?.kind === "node" ? selection.entity : "none"}</p>
        <button type="button" onClick={() => onSelect({ kind: "node", entity: "kubernetes" })}>
          select kubernetes
        </button>
        <button type="button" onClick={() => onSelect({ kind: "node", entity: "docker" })}>
          select docker
        </button>
        <button type="button" onClick={() => onWalk("helm")}>
          walk helm
        </button>
        <button type="button" onClick={() => onDecided([different])}>
          not the same
        </button>
      </div>
    );
  },
}));

let separated = false;

function walkOf(seed: string, typed: boolean): TraverseResponse {
  const names = ["kubernetes", "docker", "helm", ...(separated ? [] : ["k8s"]), ...(typed ? ["containerd"] : [])];
  return {
    seed,
    seed_community_id: null,
    nodes: names
      .filter((n) => n !== seed)
      .map((entity) => ({
        entity,
        hop: 1,
        cumulative_weight: 0,
        via_co_occur: 1,
        via_relation: "",
        via_direction: "",
        community_id: null,
        path: [seed, entity],
      })),
  };
}

// The path from a to b runs through k8s until the decision separates it.
function pathOf(a: string, b: string): PathResponse {
  const path = [a, ...(separated ? [] : ["k8s"]), b];
  return {
    entity_a: a,
    entity_b: b,
    found: true,
    path,
    edges: path.slice(1).map((to, i) => ({
      entity_a: path[i],
      entity_b: to,
      relation: "",
      direction: "",
      co_occur: 1,
      valid_from: null,
      valid_to: null,
    })),
    hops: path.length - 1,
    truncated: false,
  };
}

const walk = () => screen.getByTestId("walk");
const selected = () => screen.getByTestId("selected");

beforeEach(() => {
  separated = false;
  traverseFacts.mockImplementation(async (_scope: unknown, seed: string, opts: { labeled?: boolean }) =>
    walkOf(seed, !!opts.labeled),
  );
  pathFacts.mockImplementation(async (_scope: unknown, a: string, b: string) => pathOf(a, b));
  useStore.setState({ identity: { org: "acme", namespace: "team", agent: "loom-ui" } });
});
afterEach(() => {
  cleanup();
  vi.clearAllMocks();
  useStore.setState({ identity: null });
  window.history.replaceState(null, "", "/");
});

describe("the Graph after an identity decision", () => {
  // Fails if the selection a decision asked for is forced again on a later walk.
  it("selects the node a decision asks for once, then keeps the person's own selection", async () => {
    window.history.replaceState(null, "", "/graph?seed=kubernetes");
    render(<Explorer />);
    await waitFor(() => expect(walk()).toHaveTextContent("kubernetes: docker helm k8s"));
    await userEvent.click(screen.getByRole("button", { name: "select kubernetes" }));

    separated = true;
    await userEvent.click(screen.getByRole("button", { name: "not the same" }));
    await waitFor(() => expect(walk()).toHaveTextContent(/^kubernetes: docker helm$/));
    expect(selected()).toHaveTextContent("kubernetes");

    // A setting walks again and keeps the person's selection.
    await userEvent.click(screen.getByRole("button", { name: "select docker" }));
    await userEvent.click(screen.getByRole("checkbox", { name: "Typed edges only" }));
    await waitFor(() => expect(walk()).toHaveTextContent("containerd"));
    expect(selected()).toHaveTextContent("docker");

    // A new seed drops it.
    await userEvent.click(screen.getByRole("button", { name: "walk helm" }));
    await waitFor(() => expect(walk()).toHaveTextContent(/^helm: /));
    expect(selected()).toHaveTextContent("none");
  });

  // Fails if a decision on a path leaves the path as it was, or forces its selection on the
  // next walk.
  it("reads a path again after a decision, and the next walk keeps its own selection", async () => {
    window.history.replaceState(null, "", "/graph?path=kubernetes->helm");
    render(<Explorer />);
    await waitFor(() => expect(walk()).toHaveTextContent("kubernetes: k8s helm"));
    await userEvent.click(screen.getByRole("button", { name: "select kubernetes" }));

    separated = true;
    await userEvent.click(screen.getByRole("button", { name: "not the same" }));
    await waitFor(() => expect(walk()).toHaveTextContent(/^kubernetes: helm$/));
    expect(selected()).toHaveTextContent("kubernetes");

    // A walk from another node selects nothing, though its result holds kubernetes.
    await userEvent.click(screen.getByRole("button", { name: "walk helm" }));
    await waitFor(() => expect(walk()).toHaveTextContent(/^helm: kubernetes docker$/));
    expect(selected()).toHaveTextContent("none");
  });
});
