// The Memories list says why each search hit ranked where it did: every non-zero score
// component by magnitude, signed, in plain words. The base scores (`rank_score`,
// `rank_score_raw`, a reranked row's `rank_score_pre_rerank`) and a rerank's trail of
// positions (`rerank_*`) are not reasons, so they are skipped. Three moves count places, not
// score: a reranker's (`rerank_delta`, shown as `reranked`), a memory whose linked code
// changed (`code_changed_places`, shown as `code changed`) and a memory that rests on one
// that changed (`upstream_changed_places`, shown as `upstream changed`; one move that
// records both shows as `code and upstream changed`). A hit that matched an asked entity
// through another name of its cluster names that name on the entity term ("entity (via x)").

export interface WhyTerm {
  /** Plain-language label for the ranking term. */
  label: string;
  /** Signed contribution; positive lifted the hit, negative pushed it down. */
  value: number;
  /** The value counts places (a move), not a score. */
  places?: boolean;
}

const ENTITY = "entity";

// Server component name -> label on this page. A name not listed here is
// shown under its own spelling so a new term is never hidden.
const LABELS: Record<string, string> = {
  key_match_boost_effective: "key match",
  key_match: "key match",
  identifier_match: "identifier",
  date_proximity_boost: "date proximity",
  entity_ann_boost_effective: ENTITY,
  entity_ann_boost: ENTITY,
  set_expansion: "set expansion",
  foreign: "other namespace",
  semantic: "semantic",
  lexical: "lexical",
  reinforcement: "reinforcement",
  recency: "recency",
  trust: "provenance",
};

// Server move term -> label, in the order the moves lead the note.
const MOVES = new Map([
  ["rerank_delta", "reranked"],
  ["code_changed_places", "code changed"],
  ["upstream_changed_places", "upstream changed"],
]);

const SKIP = new Set(["rank_score_raw", "rank_score", "rank_score_pre_rerank"]);
const MIN_ABS = 0.005;

/** Non-zero score components ranked by magnitude, labelled for humans. `entityVia` is the
 *  hit's `entity_via`, the stored name it matched an asked entity through. */
export function whyTerms(components: Record<string, unknown> | null | undefined, entityVia?: string | null): WhyTerm[] {
  if (!components || typeof components !== "object") return [];
  const out: WhyTerm[] = [];
  const moves = new Map<string, WhyTerm>();
  for (const [name, raw] of Object.entries(components)) {
    const move = MOVES.get(name);
    if (move !== undefined) {
      if (typeof raw === "number" && raw !== 0) moves.set(name, { label: move, value: raw, places: true });
      continue;
    }
    if (SKIP.has(name) || name.startsWith("rerank_")) continue;
    if (typeof raw !== "number" || !Number.isFinite(raw)) continue;
    if (Math.abs(raw) < MIN_ABS) continue;
    const label = LABELS[name] ?? name.replace(/_/g, " ");
    out.push({ label: label === ENTITY && entityVia ? `${ENTITY} (via ${entityVia})` : label, value: raw });
  }
  out.sort((a, b) => Math.abs(b.value) - Math.abs(a.value));
  // One move records both terms with the same places when the linked code and an upstream
  // both changed: it shows once.
  const code = moves.get("code_changed_places");
  if (code && moves.get("upstream_changed_places")?.value === code.value) {
    moves.set("code_changed_places", { ...code, label: "code and upstream changed" });
    moves.delete("upstream_changed_places");
  }
  // A move counts places, not score: the reranker's, then a stale memory's, then one whose
  // upstream changed, lead, as in the MCP why note.
  return [...[...MOVES.keys()].flatMap((name) => moves.get(name) ?? []), ...out];
}

/** A term as shown: a score lift as `+0.12`, a move in places as `+3`. */
export function termText(t: WhyTerm): string {
  return t.places ? `${t.value >= 0 ? "+" : "-"}${Math.abs(Math.round(t.value))}` : signed(t.value);
}

/** Signed two-decimal rendering: `+0.12`, `-0.05`. */
export function signed(v: number): string {
  return `${v >= 0 ? "+" : "-"}${Math.abs(v).toFixed(2)}`;
}
