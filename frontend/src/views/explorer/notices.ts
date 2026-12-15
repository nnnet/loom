import type { Coverage, IdentityEntry, TaxonomyResponse } from "../../api";
import type { Decided } from "../../components/entityDecisions";
import { hiddenNotice, matchedThrough } from "../../lib/entityIdentity";
import { relativeTime } from "../../lib/format";
import { parseChTime } from "../../lib/chTime";
import { NODE_CAP, shorten } from "./model";

/**
 * The Explorer's result copy: pure functions from a result to the words shown for it, so
 * the toast, the inspector line and the status line say the same thing and a test can pin
 * the words without a DOM.
 *
 * An expand that changed nothing is still a result. `expandNotice` turns an
 * `expandModel` outcome into the one-line notice under the selected node
 * ("Expanded: 0 new within one hop · 3 already shown · strongest 200 kept",
 * each part only when it applies) and the shorter toast that names the node
 * ("Expanded: +7 under logical").
 *
 * `communitiesCopy` reads `namespace.taxonomy` for the Facets Colour /
 * Communities section: how many communities are shown and when they were
 * computed, or — when none are — what computes them and when, in a sentence that is never clamped.
 *
 * `graphDateNotice` is what the Facets date control shows under a chosen day: the graph
 * keeps no history, so the answer is today's graph filtered by the date, never complete.
 *
 * `identityNotices` reads a walk's `identity` block: the seed matched through other names
 * of its cluster ("Matched through memorycard.tsx"), or a seed a person marked not an
 * entity, with who did it and the decision a Revoke… undoes.
 *
 * `afterDecision` is where the Graph lands after an identity decision: the seed it walks
 * again from, the node it selects and where the focus goes.
 */

export interface ExpandOutcome {
  entity: string;
  /** Entities appended under the node. */
  added: number;
  /** Neighbours the server returned that the tree already held. */
  known: number;
  /** The node cap cut the new children short (or left no room). */
  capped: boolean;
  cap?: number;
}

export interface ExpandNotice {
  entity: string;
  /** The inspector line, under the node it is about. */
  line: string;
  /** The toast: names the node, one clause per fact. */
  toast: string;
  tone: "ok" | "error";
}

export function expandNotice(o: ExpandOutcome): ExpandNotice {
  const cap = o.cap ?? NODE_CAP;
  const parts: string[] = [];
  if (o.known > 0) parts.push(`${o.known} already shown`);
  if (o.capped) parts.push(`strongest ${cap} kept`);
  const tail = parts.length ? ` · ${parts.join(" · ")}` : "";
  const head = o.added > 0 ? `+${o.added}` : "0 new within one hop";
  const name = shorten(o.entity, 24);
  return {
    entity: o.entity,
    line: `Expanded: ${head}${tail}`,
    toast:
      o.added > 0
        ? `Expanded: +${o.added} under ${name}${tail}`
        : o.capped
          ? `No room under ${name} · strongest ${cap} kept`
          : `Nothing new under ${name} within one hop${o.known > 0 ? ` · ${o.known} already shown` : ""}`,
    tone: "ok",
  };
}

export const GRAPH_DATE_COPY = "Today's graph, filtered by date";

export interface GraphDateNotice {
  /** What a date does to the graph, said whether or not the server sent a block. */
  head: string;
  /** The coverage sentence of the answer shown; null while none carries a block. */
  sentence: string | null;
  /** False for every answer of the graph at a date: the graph keeps no history. */
  complete: boolean;
}

/** The line under the date control: null while no date is chosen, so the line shows only
 *  with one. An answer with no block is still today's graph, and is not marked complete. */
export function graphDateNotice(
  asOf: string,
  coverage: Pick<Coverage, "summary" | "complete"> | null | undefined,
): GraphDateNotice | null {
  if (!asOf) return null;
  return { head: GRAPH_DATE_COPY, sentence: coverage?.summary || null, complete: coverage?.complete === true };
}

export function expandFailure(entity: string, message: string): ExpandNotice {
  return {
    entity,
    line: `Expand failed: ${message}`,
    toast: `Expand of ${shorten(entity, 24)} failed: ${message}`,
    tone: "error",
  };
}

/** How many communities `namespace.taxonomy` is asked for; at that count the
 *  list is the largest N, not all of them, and the copy says so. */
export const COMMUNITIES_SHOWN = 12;

export const NO_COMMUNITIES_COPY =
  "No communities yet. When an operator of this deployment has turned them on, they are computed every 6 hours for namespaces explored in the last 14 days; exploring this one counts.";

export type CommunitiesCopy =
  | { kind: "none"; line: string }
  | { kind: "some"; line: string; computed: string | null; absolute: string | null };

/** An absolute UTC stamp for a tooltip: "2026-09-16 08:33 UTC". */
export function absoluteUtc(iso: string): string | null {
  const d = parseChTime(iso);
  if (!d) return null;
  return `${d.toISOString().slice(0, 16).replace("T", " ")} UTC`;
}

export function communitiesCopy(
  t: Pick<TaxonomyResponse, "communities" | "communities_computed_at"> | null,
): CommunitiesCopy {
  const n = t?.communities.length ?? 0;
  if (n === 0) return { kind: "none", line: NO_COMMUNITIES_COPY };
  const at = t?.communities_computed_at || "";
  const rel = at ? relativeTime(at) : "";
  const count = n >= COMMUNITIES_SHOWN ? `${n} largest communities` : `${n} communit${n === 1 ? "y" : "ies"}`;
  return {
    kind: "some",
    line: rel ? `${count} · computed ${rel}` : count,
    computed: rel || null,
    absolute: at ? absoluteUtc(at) : null,
  };
}

export interface IdentityNotice {
  asked: string;
  line: string;
  /** A person marked `asked` not an entity. */
  hidden: boolean;
  /** The `not_entity` that hides `asked`; null for a name matched through others. */
  hiddenBy: string | null;
}

/** The walk's identity notices, from its `identity` block: one per asked name it widened or
 *  hides; none for an answer without the block. */
export function identityNotices(entries: IdentityEntry[] | null | undefined): IdentityNotice[] {
  return (entries ?? []).flatMap<IdentityNotice>((e) => {
    if (e.hidden) {
      const d = e.decision?.decision === "not_entity" ? e.decision : null;
      const line = hiddenNotice(e.asked, d?.actor ?? null, d?.decided_at ?? null);
      return [{ asked: e.asked, line, hidden: true, hiddenBy: d?.decision_id ?? null }];
    }
    const line = matchedThrough(e);
    return line ? [{ asked: e.asked, line, hidden: false, hiddenBy: null }] : [];
  });
}

export interface AfterDecision {
  /** The seed the canvas walks again from. */
  from: string;
  /** The node selected after the walk; null when the decision hid every name of it. */
  select: string | null;
  /** Where the focus goes after the walk: the node after a `same`, the Graph search when
   *  nothing is left to select. */
  focus: "node" | "search" | null;
  /** The decision whose row the Identity section focuses: the one a `different` made. */
  focusDecision: string | null;
}

/**
 * Where the Graph lands after the decisions one dialog applied. Nodes are keyed by name, so
 * the canvas walks again, from the seed, or from the node it keeps when the seed was a name
 * of the changed cluster. A `same` keeps the joined cluster's node. A `different` or a revoke
 * keeps the node the Inspector showed (`shown`), now without the separated name, unless the
 * answer's cluster holds it, whose display name it then takes. A `not_entity` keeps what is
 * left of the cluster, and nothing once every name of it is hidden. The answer's cluster is
 * the one of the decision's first name, which for a `different` is the separated name.
 */
export function afterDecision(done: readonly Decided[], seed: string, shown: string | null): AfterDecision {
  const last = done.at(-1);
  if (!last) return { from: seed, select: shown, focus: null, focusDecision: null };
  const { input, answer } = last;
  const after = answer.cluster_after?.members ?? [];
  // A batch's answers ran side by side: a name another one hid may still read as shown.
  const gone = new Set(done.flatMap((d) => (d.input.decision === "not_entity" ? [d.input.entity ?? ""] : [])));
  const left = after.filter((m) => !m.hidden && !gone.has(m.name)).map((m) => m.name);
  const display = answer.cluster_after?.display_name ?? null;
  const kept = display !== null && left.includes(display) ? display : (left[0] ?? null);
  const keepsShown =
    (input.decision === "different" || input.decision === "revoke") &&
    shown !== null &&
    !after.some((m) => m.name === shown);
  const select = keepsShown ? shown : kept;
  const changed = new Set([...(answer.cluster_before?.members ?? []), ...after].map((m) => m.name));
  return {
    from: changed.has(seed) && select ? select : seed,
    select,
    focus: input.decision === "same" ? "node" : select ? null : "search",
    focusDecision: input.decision === "different" ? (answer.decision_id ?? null) : null,
  };
}
