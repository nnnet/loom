// The API client is split by plane behind the `api.ts` barrel, so a view's client rides
// in that view's chunk and the shell evaluates only the functions it calls. Importers
// still import from `api.ts`.
import { post } from "../api";
import type { Coverage, Identity, RequestOpts, SearchScope } from "../api";

// ===== memory.search =====

/** Another live definition that holds a name of a served definition. Its `version` is
 *  not read here: a number above 2^53 would be rounded. */
export interface OtherClaim {
  memory_key: string;
  memory_id: string;
  content_sha256: string;
  /** The writer of the definition's current text. */
  actor: string;
  /** As the definition writes it. */
  term: string;
  /** What the definition declares it applies to. */
  applies_to?: Record<string, string>;
  /** The definition's text; null when the server did not serve it. */
  body: string | null;
}

/** The other live definitions of a served definition's names, as `memory.search` serves them. */
export interface DefinitionDisputeDetail {
  /** `suspected`, `confirmed`, `alternatives` or `allowed`; a string, so a state a newer
   *  server adds still reads. */
  state: string;
  /** The names both hold, folded. */
  names: string[];
  /** What the served definition declares it applies to. */
  applies_to?: Record<string, string>;
  others: OtherClaim[];
  /** More definitions hold the name than `others` lists, or a text was cut or left out. */
  incomplete?: boolean;
}

/** What makes a served memory out of date: a PR or issue that merged or closed after the
 *  memory called it unfinished, or a branch that merged (the fields of
 *  `server/memory/domain/event_refs.py::EventFlag` the dashboard reads). */
export interface EventFlag {
  /** "#4127", or a branch name. */
  ref: string;
  kind: "pr" | "issue" | "branch";
  state: "merged" | "closed";
  /** "not_planned" for an issue closed as not planned. */
  state_reason?: string;
  /** When the item merged or closed. */
  at: string;
  /** For a branch: the PR that merged it; 0 otherwise. */
  pr?: number;
}

export interface SearchHit {
  use_guidance?: {
    next_step: string;
    reasons: string[];
    /** `unresolved`, `none` or `unknown` (the dispute was not read). */
    dispute?: string;
    definition_dispute?: DefinitionDisputeDetail | null;
  } | null;
  /** The event that makes the served text out of date; absent when none does, and from a
   *  server a release behind. */
  event?: EventFlag | null;
  /** A memory the hit rests on changed after it was written or last confirmed, and the
   *  newest such change; absent otherwise. */
  upstream_changed?: boolean | null;
  upstream_change?: { key: string; change: string; changed_at: string; more?: number } | null;
  memory_key: string;
  memory_type: string;
  content_excerpt: string;
  distance: number;
  /** The hit's similarity as the search scored it; on some planes (records, the key
   *  axis) it is not 1 − distance. */
  similarity: number;
  rank_score: number;
  confidence: number;
  namespace?: string;
  tags?: string[];
  /** Retrieval plane the hit came from ("fact", "chunk", …). */
  source?: string;
  /** Ingest time (ISO); "" when unknown. */
  created_at?: string;
  /** Writer identity; "" when the leg did not read it. */
  agent?: string;
  user_id?: string;
  session_id?: string;
  /** The revision the hit (and its guidance) was made for. */
  version?: number;
  version_text?: string;
  /** Server provenance note for the hit ("fact hit from namespace x;
   *  similarity=0.62; ..."). Rides at k ≤ 15 by default and at any k under
   * `explain: true`. */
  explanation?: string;
  /** Signed ranking terms (key_match, date_proximity_boost, entity, ...)
   *  beside the base `rank_score`; same gating as `explanation`. */
  score_components?: Record<string, number>;
  /** The stored name the hit matched an asked entity through, when it is another name of
   *  that entity's cluster; absent otherwise. */
  entity_via?: string | null;
  // Only a hit of a search at another time carries the fields below.
  /** What matched the hit: its stored vector (a text unchanged since) or its words. */
  matched_on?: "vector" | "words" | null;
  /** When the version served was recorded, and who wrote it. */
  recorded_at?: string | null;
  actor?: string | null;
  /** `current` while the key still holds that text, else `changed`; `deleted` on a shared
   *  copy demoted since. */
  since?: "current" | "changed" | "deleted" | null;
  /** When the next version replaced the one served. */
  superseded_at?: string | null;
  /** `refused` on a hit whose text a later deletion withholds: `content_excerpt` is "". */
  withheld?: "refused" | null;
  /** On a hit of `taken_up_results`: the recorded writer of its row, "" when the row
   *  names none. */
  author?: string | null;
}

/** POST /v1/memory.search. `explain: true` adds each hit's ranking terms. */
export async function searchMemory(
  id: Identity,
  query: string,
  opts: {
    search_mode?: "semantic" | "lexical" | "hybrid" | "graph";
    top_k?: number;
    memory_type?: "semantic" | "procedural" | "preference";
    pinned_only?: boolean;
    observation_date?: string;
    hyde?: boolean;
    entity_filter?: string[];
    tags?: string[];
    // "taken_up" answers this namespace as "this" does and adds `taken_up_results`.
    namespace_scope?: SearchScope | "taken_up";
    agent?: string;
    // How much of each hit's body to carry: "excerpt" is the first ~200
    // chars, a decision or constraint as stored (the Graph panel clamps to two
    // lines); the server default is "full".
    bodies?: "full" | "excerpt" | "none";
    // Pin the per-hit `explanation` / `score_components` on (or off) at any
    // k; unset follows the server's k ≤ 15 default.
    explain?: boolean;
    // The legs the caller can show. Unset = every leg. The Memories page passes
    // ["memory"]: it renders memory cards and never a session digest, and the
    // session-summary legs cost about a third of a keystroke's read.
    legs?: ("memory" | "sessions")[];
    // A search at another time: what was recorded by `known_as_of` (an instant), what
    // held on `as_of` (a date), and with `stated_dates_only` only versions whose writer
    // stated a date. With a time field the answer carries `coverage`.
    known_as_of?: string;
    as_of?: string;
    stated_dates_only?: boolean;
    // Only rows a person other than their writer attested at their current content. Sent
    // only when true; a server that does not know the field answers unfiltered hits and
    // names it in `ignored_args`.
    reviewed_only?: boolean;
    // Hears the answer's `X-Request-Id` ("" without the header), which a report of this
    // search names.
    onRequestId?: (id: string) => void;
  } & RequestOpts = {},
): Promise<{
  results: SearchHit[];
  /** The request fields the server did not know and left out of the search. */
  ignored_args?: string[];
  /** `namespace_scope: "taken_up"` only: up to three hits of the namespaces the caller
   *  took up, each with its `namespace` and `author`. A server one release behind refuses
   *  the scope, so it sends none. */
  taken_up_results?: SearchHit[];
  /** The namespaces read: the addressed one, then each other one whose read completed. */
  namespaces_searched?: string[];
  /** The caller's namespaces the search did not read. */
  namespaces_skipped?: string[];
  /** What the answer left out or fell back on, one note each. */
  degraded?: string[];
  /** Counters of the work done; `taken_up_namespaces` is there when the taken-up read ran. */
  retrieval_work?: Record<string, unknown>;
  /** What the answer covers; present exactly when a time field was read. */
  coverage?: Coverage | null;
  embedding_model: string;
  graph_seeds?: number;
  graph_neighbors_added?: number;
  triples_matched?: number;
  // Low-confidence signal: when set, the top hit is below the abstain
  // threshold — surface it so weak hits aren't shown as confident answers.
  abstain?: boolean;
  abstain_reason?: string;
  /** Why the search abstained, as a code; "" when it did not. */
  abstain_code?: string;
  retrieval_risk?: string;
  /** What the term leg did. */
  term_leg?: string;
}> {
  const body: Record<string, unknown> = {
    // Operator browse: span every agent's memories by default (an explicit
    // agent filters to one). memory.search treats "*" as cross-agent; a
    // concrete agent would scope to that agent's own rows only.
    org: id.org,
    namespace: id.namespace,
    agent: opts.agent ?? "*",
    customer_id: "-",
    scope: "private",
    query,
    top_k: opts.top_k ?? 20,
    // Defer to the server's default ("hybrid": cosine + substring) when
    // the caller doesn't pick a mode.
    ...(opts.search_mode ? { search_mode: opts.search_mode } : {}),
    ...(opts.legs ? { legs: opts.legs } : {}),
  };
  if (opts.memory_type) body["memory_type"] = opts.memory_type;
  if (opts.pinned_only) body["pinned_only"] = true;
  if (opts.observation_date) body["observation_date"] = opts.observation_date;
  if (opts.hyde) body["hyde"] = true;
  if (opts.entity_filter && opts.entity_filter.length > 0) {
    body["entity_filter"] = opts.entity_filter;
  }
  if (opts.tags && opts.tags.length > 0) body["tags"] = opts.tags;
  if (opts.namespace_scope) body["namespace_scope"] = opts.namespace_scope;
  if (opts.bodies) body["bodies"] = opts.bodies;
  if (opts.explain !== undefined) body["explain"] = opts.explain;
  if (opts.known_as_of) body["known_as_of"] = opts.known_as_of;
  if (opts.as_of) body["as_of"] = opts.as_of;
  if (opts.stated_dates_only) body["stated_dates_only"] = true;
  if (opts.reviewed_only) body["reviewed_only"] = true;
  return opts.onRequestId
    ? post("/v1/memory.search", body, opts.signal, { onRequestId: opts.onRequestId })
    : post("/v1/memory.search", body, opts.signal);
}

/** One past search, as recorded in `loom.search_trace_log`. */
export interface SearchTraceLogRow {
  ts: string;
  agent: string;
  /** The search wording. Empty when the namespace has not opted into text
   *  capture — the row is still written, so recall and latency stay visible
   *  without keeping what anyone typed. */
  query: string;
  returned_keys: string[];
  returned_scores: number[];
  top_k: number;
  result_count: number;
  abstain: boolean;
  retrieval_risk: string;
  embedding_model: string;
  latency_ms: number;
  run_id: string;
  /** The wire op that ran the search — memory.search, memory.ask,
   * context.pack or the MCP search tool. Empty on rows written before the column existed.
   *  */
  operation: string;
}

/** Searches that already happened, newest first (`memory.search_trace_log`).
 *
 *  Distinct from `searchMemory`, which runs a query against memory as it is
 *  *now*. Only this can answer "my agent gave a bad answer earlier — what
 *  did it actually retrieve at the time", because the memory may have changed
 *  since. VIEWER role, and the server scopes rows to namespaces the caller can
 *  reach, so this is safe to show a non-operator their own history. */
export async function listSearchTraceLog(
  id: Identity,
  opts: { since_hours?: number; agent?: string; run_id?: string; limit?: number } = {},
): Promise<{
  rows: SearchTraceLogRow[];
  /** Why `rows` is empty: `log_off` (the deployment does not record searches),
   *  `own_rows_only` (the caller is not an admin of the namespace and sees only its own
   *  searches) or "". A server one build behind sends none. */
  empty_reason?: string;
}> {
  const body: Record<string, unknown> = {
    org: id.org,
    namespace: id.namespace,
    since_hours: opts.since_hours ?? 168,
    limit: opts.limit ?? 100,
  };
  // Omitted rather than sent as "*": the op filters on an exact agent, so a
  // wildcard would match nothing instead of everything.
  if (opts.agent) body["agent"] = opts.agent;
  if (opts.run_id) body["run_id"] = opts.run_id;
  return post("/v1/memory.search_trace_log", body);
}
