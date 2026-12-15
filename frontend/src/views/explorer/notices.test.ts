import { afterEach, describe, expect, it, vi } from "vitest";
import type { ClusterView, DecideAnswer, DecideInput } from "../../api/entity";
import { NODE_CAP } from "./model";
import {
  absoluteUtc,
  afterDecision,
  communitiesCopy,
  COMMUNITIES_SHOWN,
  expandFailure,
  expandNotice,
  GRAPH_DATE_COPY,
  graphDateNotice,
  identityNotices,
  NO_COMMUNITIES_COPY,
} from "./notices";

// The words for a result are a pure function of the result, so the toast, the inspector
// line and the status line cannot drift apart.

describe("expandNotice", () => {
  it("says +N under the node when children were added", () => {
    const n = expandNotice({ entity: "logical", added: 7, known: 0, capped: false });
    expect(n.line).toBe("Expanded: +7");
    expect(n.toast).toBe("Expanded: +7 under logical");
    expect(n.tone).toBe("ok");
    expect(n.entity).toBe("logical");
  });

  it("a result that changed nothing still says so, with what was already shown", () => {
    const n = expandNotice({ entity: "logical", added: 0, known: 3, capped: false });
    expect(n.line).toBe("Expanded: 0 new within one hop · 3 already shown");
    expect(n.toast).toBe("Nothing new under logical within one hop · 3 already shown");
  });

  it("names the cap when it bit, with or without additions", () => {
    expect(expandNotice({ entity: "x", added: 0, known: 0, capped: true }).line).toBe(
      `Expanded: 0 new within one hop · strongest ${NODE_CAP} kept`,
    );
    expect(expandNotice({ entity: "x", added: 0, known: 0, capped: true }).toast).toBe(
      `No room under x · strongest ${NODE_CAP} kept`,
    );
    const some = expandNotice({ entity: "x", added: 4, known: 2, capped: true, cap: 50 });
    expect(some.line).toBe("Expanded: +4 · 2 already shown · strongest 50 kept");
    expect(some.toast).toBe("Expanded: +4 under x · 2 already shown · strongest 50 kept");
  });

  it("shortens a long entity in the toast but never in the line", () => {
    const long = "a-very-long-entity-name-that-goes-on-and-on";
    const n = expandNotice({ entity: long, added: 1, known: 0, capped: false });
    expect(n.toast).toContain("…");
    expect(n.toast.length).toBeLessThan(long.length + 20);
    expect(n.line).toBe("Expanded: +1");
  });

  it("a failure is an error-toned notice naming the node", () => {
    const n = expandFailure("beta", "server unreachable");
    expect(n.tone).toBe("error");
    expect(n.line).toBe("Expand failed: server unreachable");
    expect(n.toast).toBe("Expand of beta failed: server unreachable");
  });
});

describe("graphDateNotice", () => {
  const block = { summary: "World time 2030-01-01 in team: incomplete. Graph is today's.", complete: false };

  // Fails if the line shows with no date chosen: a walk of now is not a filtered one.
  it("shows only with a date", () => {
    expect(graphDateNotice("", block)).toBeNull();
    expect(graphDateNotice("", null)).toBeNull();
    expect(graphDateNotice("2030-01-01", block)).toEqual({
      head: GRAPH_DATE_COPY,
      sentence: block.summary,
      complete: false,
    });
  });

  // Fails if an answer with no block reads as a complete answer for the date.
  it("says today's graph and marks it incomplete while no answer carries a block", () => {
    expect(graphDateNotice("2030-01-01", null)).toEqual({ head: GRAPH_DATE_COPY, sentence: null, complete: false });
    expect(graphDateNotice("2030-01-01", undefined)?.complete).toBe(false);
    expect(GRAPH_DATE_COPY).toBe("Today's graph, filtered by date");
  });
});

describe("communitiesCopy", () => {
  afterEach(() => {
    vi.useRealTimers();
  });

  it("with none, is the full sentence", () => {
    expect(communitiesCopy(null)).toEqual({ kind: "none", line: NO_COMMUNITIES_COPY });
    expect(communitiesCopy({ communities: [], communities_computed_at: "" }).line).toBe(NO_COMMUNITIES_COPY);
    // The same facts as the Facets hint: only when an operator turned them on, every 6 hours,
    // for namespaces explored in the last 14 days.
    expect(NO_COMMUNITIES_COPY).toBe(
      "No communities yet. When an operator of this deployment has turned them on, they are computed every 6 hours for namespaces explored in the last 14 days; exploring this one counts.",
    );
  });

  it("with some, counts them and says when they were computed, relative and absolute", () => {
    vi.useFakeTimers();
    vi.setSystemTime(new Date("2026-09-16T11:33:00Z"));
    const c = communitiesCopy({
      communities: [
        { community_id: 1, label: "a", size: 10, top_entities: [] },
        { community_id: 2, label: "b", size: 5, top_entities: [] },
      ],
      communities_computed_at: "2026-09-16 08:33:00",
    });
    expect(c.kind).toBe("some");
    if (c.kind !== "some") return;
    expect(c.line).toBe("2 communities · computed 3h ago");
    expect(c.absolute).toBe("2026-09-16 08:33 UTC");
  });

  it("at the requested count, says they are the largest, not all", () => {
    const comms = Array.from({ length: COMMUNITIES_SHOWN }, (_, i) => ({
      community_id: i,
      label: `c${i}`,
      size: 1,
      top_entities: [],
    }));
    const c = communitiesCopy({ communities: comms, communities_computed_at: "" });
    expect(c.kind).toBe("some");
    expect(c.line).toBe(`${COMMUNITIES_SHOWN} largest communities`);
    if (c.kind === "some") expect(c.absolute).toBeNull();
  });

  it("one community is singular", () => {
    expect(
      communitiesCopy({
        communities: [{ community_id: 1, label: "a", size: 1, top_entities: [] }],
        communities_computed_at: "",
      }).line,
    ).toBe("1 community");
  });

  it("absoluteUtc reads a CH datetime as UTC and rejects garbage", () => {
    expect(absoluteUtc("2026-09-15 08:33:12")).toBe("2026-09-15 08:33 UTC");
    expect(absoluteUtc("2026-09-15T08:33:12Z")).toBe("2026-09-15 08:33 UTC");
    expect(absoluteUtc("not a date")).toBeNull();
  });
});

describe("identityNotices", () => {
  const entry = { namespace: "ns", display_name: "kubernetes", members_used: ["k8s"], members_total: 1, hidden: false };
  it("says what a seed matched through, and nothing for a name walked alone", () => {
    expect(identityNotices([{ ...entry, asked: "k8s" }])).toEqual([]);
    expect(
      identityNotices([{ ...entry, asked: "k8s", members_used: ["k8s", "kubernetes"], members_total: 2 }]),
    ).toEqual([{ asked: "k8s", line: "Matched through kubernetes", hidden: false, hiddenBy: null }]);
    expect(identityNotices(null)).toEqual([]);
  });

  it("names who hid a seed and the decision a Revoke… undoes", () => {
    const decision = { decision_id: "d1", decision: "not_entity" as const, actor: "<erased>", decided_at: "" };
    const [n] = identityNotices([{ ...entry, asked: "todo", hidden: true, decision }]);
    expect(n.hidden).toBe(true);
    expect(n.hiddenBy).toBe("d1");
    expect(n.line).toMatch(/^'todo' is marked not an entity by a removed account on /);
  });
});

describe("afterDecision", () => {
  const hid = { decision_id: "h", by: "ana@x", at: "2026-03-02 10:00:00" };
  const cluster = (display: string, names: string[], hidden: string[] = []): ClusterView => ({
    display_name: display,
    members: names.map((name) => ({ name, hidden: hidden.includes(name) ? hid : null })),
    members_total: names.length,
  });
  const one = (input: DecideInput, answer: Partial<DecideAnswer>) => [
    { input, answer: { dry_run: false, applied: true, ...answer } },
  ];

  it("after a same, walks from the joined cluster's node when the seed was one of its names, and focuses it", () => {
    const land = afterDecision(
      one(
        { decision: "same", entity: "k8s", other: "kubernetes" },
        { cluster_before: cluster("k8s", ["k8s"]), cluster_after: cluster("kubernetes", ["kubernetes", "k8s"]) },
      ),
      "k8s",
      "k8s",
    );
    expect(land).toEqual({ from: "kubernetes", select: "kubernetes", focus: "node", focusDecision: null });
  });

  it("after Not the same, keeps the node the Inspector showed and focuses the new decision's row", () => {
    // The answer's cluster is the separated name's: the node it was taken from stays selected.
    const answer = {
      decision_id: "d9",
      cluster_before: cluster("kubernetes", ["kube", "kubernetes"]),
      cluster_after: cluster("kube", ["kube"]),
    };
    const input: DecideInput = { decision: "different", entity: "kube", other: "kubernetes" };
    expect(afterDecision(one(input, answer), "kubernetes", "kubernetes")).toEqual({
      from: "kubernetes",
      select: "kubernetes",
      focus: null,
      focusDecision: "d9",
    });
    // Seeded from the separated name, the walk moves to the node the Inspector showed.
    expect(afterDecision(one(input, answer), "kube", "kubernetes").from).toBe("kubernetes");
    // A seed outside the changed cluster stays.
    expect(afterDecision(one(input, answer), "docker", "kubernetes").from).toBe("docker");
  });

  it("after a revoke, keeps the Inspector's node, or takes its cluster's display name when the answer holds it", () => {
    const revoke: DecideInput = { decision: "revoke", decision_id: "s1" };
    const apart = one(revoke, {
      cluster_before: cluster("payments.py", ["payment.py", "payments.py"]),
      cluster_after: cluster("payment.py", ["payment.py"]),
    });
    expect(afterDecision(apart, "payments.py", "payments.py").select).toBe("payments.py");
    const back = one(revoke, {
      cluster_before: cluster("payment.py", ["payment.py"]),
      cluster_after: cluster("payments.py", ["payments.py", "payment.py"]),
    });
    expect(afterDecision(back, "payment.py", "payment.py")).toMatchObject({
      from: "payments.py",
      select: "payments.py",
    });
  });

  it("after a Not an entity that hid every name of the node, selects nothing and focuses the search", () => {
    // The batch's answers ran side by side: the last one still shows a name another hid.
    const done = [
      {
        input: { decision: "not_entity" as const, entity: "todo" },
        answer: {
          dry_run: false,
          applied: true,
          cluster_before: cluster("todo", ["todo", "to-do"]),
          cluster_after: cluster("to-do", ["todo", "to-do"], ["todo"]),
        },
      },
      {
        input: { decision: "not_entity" as const, entity: "to-do" },
        answer: {
          dry_run: false,
          applied: true,
          cluster_before: cluster("todo", ["todo", "to-do"]),
          cluster_after: cluster("todo", ["todo", "to-do"], ["to-do"]),
        },
      },
    ];
    expect(afterDecision(done, "todo", "todo")).toEqual({
      from: "todo",
      select: null,
      focus: "search",
      focusDecision: null,
    });
  });

  it("after a Not an entity on one name, selects what is left of the node", () => {
    const land = afterDecision(
      one(
        { decision: "not_entity", entity: "todo" },
        {
          cluster_before: cluster("todo", ["todo", "to-do"]),
          cluster_after: cluster("to-do", ["to-do", "todo"], ["todo"]),
        },
      ),
      "todo",
      "todo",
    );
    expect(land).toEqual({ from: "to-do", select: "to-do", focus: null, focusDecision: null });
  });
});
