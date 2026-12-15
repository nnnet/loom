// Identity decisions about entity names: the Graph view's Identity section, the memory
// drawer's entity chip, the decision dialog and Settings → Structure's Entity identity panel.
// The types mirror `server/memory/api/models_entity.py` and the `identity` field of
// `models_admin.py::MemoryHealthOutput`. Kept out of `api.ts`: only those surfaces import it.
import { post } from "../api";
import type { RequestOpts } from "../api";

type Scope = { org: string; namespace: string };

export type DecisionKind = "same" | "different" | "not_entity";
export type GateReason = "digit_runs" | "file_paths" | "urls" | "error_names" | "identifiers";
export type ConfidenceBand = "high" | "medium" | "low";
export type PreviewCount = "facts_by_name" | "facts_no_longer_current" | "rows_not_separated" | "type_conflict";

/** The `not_entity` in force that hides a name. */
export interface HiddenRef {
  decision_id: string;
  by: string;
  at: string;
  reason?: string;
}

/** A person decision a listing names beside what it shapes. */
export interface PersonDecisionRef {
  decision_id: string;
  decision: DecisionKind;
  actor: string;
  decided_at: string;
}

export interface ClusterMember {
  name: string;
  /** `automatic`: the alias map joins it; `person`: a person's `same` joined it; null for
   *  the display name's own head. */
  source?: "automatic" | "person" | null;
  /** An automatic join's strategy in words ("spelling variant"). */
  strategy_label?: string | null;
  confidence_band?: ConfidenceBand | null;
  confidence?: number | null;
  /** The `same` that joined it (`source: person`). */
  decision_id?: string | null;
  hidden?: HiddenRef | null;
  /** Its graph degree: how often it appears beside another name. */
  degree?: number;
}

export interface ClusterView {
  display_name: string;
  /** At most 50. */
  members: ClusterMember[];
  members_total: number;
}

export interface FactCounts {
  triples: number;
  rows: number;
}

export interface NoLongerCurrent {
  subject: string;
  relation: string;
  losing_value: string;
  winning_value: string;
}

/** One person decision, in force or revoked. */
export interface DecisionView {
  decision_id: string;
  decision: DecisionKind;
  /** `entity`, then `other` for `same` and `different`. */
  names: string[];
  display_name?: string | null;
  /** Empty after an erasure of its author. */
  reason?: string;
  /** `<erased>` after an erasure of its author. */
  actor: string;
  decided_at: string;
  revoked_by?: string | null;
  revoked_at?: string | null;
  revoke_reason?: string | null;
}

export interface DecideInput {
  decision: DecisionKind | "revoke";
  entity?: string;
  other?: string;
  keep?: "entity" | "other";
  decision_id?: string;
  reason?: string;
  dry_run?: boolean;
  allow_identifier_mismatch?: boolean;
  allow_unknown?: boolean;
}

export interface DecideAnswer {
  dry_run: boolean;
  decision_id?: string | null;
  applied: boolean;
  next?: string;
  known?: Record<string, boolean>;
  decision?: DecisionView | null;
  cluster_before?: ClusterView | null;
  cluster_after?: ClusterView | null;
  facts_by_name?: Record<string, FactCounts> | null;
  facts_no_longer_current?: NoLongerCurrent[];
  facts_no_longer_current_total?: number | null;
  rows_not_separated?: number | null;
  type_conflict?: Record<string, string[]> | null;
  preview_incomplete?: PreviewCount[];
  warnings?: Array<"identifier_mismatch" | "unknown_name" | "type_conflict" | "identity_capped">;
  did_you_mean?: Record<string, string[]>;
  /** What the answer left out, one note each (`<op>: identity_unavailable (…)`). */
  degraded?: string[];
}

export interface EntityView {
  name: string;
  display_name: string;
  /** Null, with null members, when identity could not be read. */
  known?: boolean | null;
  hidden?: HiddenRef | null;
  entity_type?: string;
  degree?: number;
  members?: ClusterMember[] | null;
  members_total?: number | null;
}

export interface NameMatch {
  name: string;
  display_name: string;
  degree?: number;
  hidden?: boolean;
  /** At most 10; null when the cluster could not be read whole. */
  members?: { name: string; hidden?: boolean }[] | null;
  members_total?: number | null;
}

export interface AutomaticJoin {
  mention: string;
  canonical: string;
  strategy: string;
  strategy_label: string;
  confidence: number;
  confidence_band: ConfidenceBand;
  created_at?: string | null;
  person_decision?: PersonDecisionRef | null;
}

export interface UpgradeSeparated {
  decision_id: string;
  mention: string;
  former_canonical: string;
  gate_reason: GateReason | string;
  separated_at: string;
  joinable: boolean;
  restored?: PersonDecisionRef | null;
}

export type HistoryList = "decisions" | "automatic_joins" | "upgrade_separated" | "matches";

export interface HistoryInput {
  entity?: string;
  prefix?: string;
  decided_by?: "person" | "automatic" | "all";
  gate_reason?: GateReason;
  exclude_restored?: boolean;
  exclude_decided?: boolean;
  include_revoked?: boolean;
  only?: HistoryList;
  limit?: number;
  cursor?: string;
}

export interface HistoryAnswer {
  entity?: EntityView | null;
  matches?: NameMatch[] | null;
  decisions: DecisionView[];
  automatic_joins?: AutomaticJoin[] | null;
  automatic_joins_capped?: boolean;
  upgrade_separated?: UpgradeSeparated[] | null;
  upgrade_separated_counts?: Record<string, number> | null;
  next_cursor?: string | null;
  degraded?: string[];
}

/** Where the upgrade's one-time identity pass stands in the namespace. */
export interface IdentityPass {
  pass_state: "pending" | "swept" | "not_needed";
  healed?: number | null;
  variant_groups?: number | null;
  swept_at?: string | null;
}

/** POST /v1/entity.history: a name's cluster, the names a prefix matches, or one of the
 *  namespace's lists. */
export function entityHistory(scope: Scope, input: HistoryInput, opts: RequestOpts = {}): Promise<HistoryAnswer> {
  return post("/v1/entity.history", { org: scope.org, namespace: scope.namespace, ...input }, opts.signal);
}

/** POST /v1/entity.decide: a dry run unless `dry_run: false` is sent. */
export function entityDecide(scope: Scope, input: DecideInput, opts: RequestOpts = {}): Promise<DecideAnswer> {
  return post("/v1/entity.decide", { org: scope.org, namespace: scope.namespace, ...input }, opts.signal);
}

/** The one-time identity pass of the namespace, from `memory.health` with `events_only`;
 *  null when the server could not read it in time or does not report it. */
export async function readIdentityPass(scope: Scope, opts: RequestOpts = {}): Promise<IdentityPass | null> {
  const r = await post<{ identity?: IdentityPass | null }>(
    "/v1/memory.health",
    { org: scope.org, namespace: scope.namespace, events_only: true },
    opts.signal,
  );
  return r.identity ?? null;
}
