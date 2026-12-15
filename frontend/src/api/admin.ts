// The API client is split by plane behind the `api.ts` barrel, so a view's client rides
// in that view's chunk and the shell evaluates only the functions it calls. Importers
// still import from `api.ts`.
import { post } from "../api";
import type { BudgetStatus, ClaimReleaseResponse, ConnectedAgentRow, Identity, RequestOpts } from "../api";
import type { DocumentReview, DocumentRulesOut } from "./knowledge";

/** One row of the coding agent's own spend (`server/insights/api/models_cost.py`). */
export interface AgentSpendRow {
  model: string | null;
  turns: number;
  sessions: number;
  cost_usd: number;
  unpriced_turns: number;
}

export interface AgentSpendSummary {
  rows: AgentSpendRow[];
  total_cost_usd: number;
  total_turns: number;
  unpriced_turns: number;
}

/** POST /v1/cost.agent_summary: what the coding agents spent themselves, by model, over
 *  the last `days` (cost.summary prices what Loom spends upstream). */
export async function getAgentSpend(
  id: Pick<Identity, "org" | "namespace">,
  days: number,
  opts: RequestOpts = {},
): Promise<AgentSpendSummary> {
  return post(
    "/v1/cost.agent_summary",
    { org: id.org, namespace: id.namespace, ...lastDays(days), group_by: ["model"] },
    opts.signal,
  );
}

/** The last `days` days, today included, as the inclusive UTC dates the cost ops take. */
function lastDays(days: number): { from_date: string; to_date: string } {
  const day = (d: Date) => d.toISOString().slice(0, 10);
  const today = new Date();
  return { from_date: day(new Date(today.getTime() - (days - 1) * 86_400_000)), to_date: day(today) };
}

// ===== Namespace usage audit =====

export type NamespaceAuditSeverity = "info" | "warning" | "critical";

/** Mirrors `server/identity/api/models.py::NamespaceAuditSummary`. */
export interface NamespaceAuditSummary {
  live_rows: number;
  live_bytes: number;
  // Bytes of content_excerpt the embedding rows carry.
  excerpt_bytes: number;
  version_rows: number;
  version_bytes: number;
  // Searchable-type embedding rows the worker gave up on with an error of their own (a row
  // still retrying, or a held or unbilled model call, is the deployment's: index_backlog).
  unembedded_rows: number;
  // Ledger counts over `window_seconds`.
  gets: number;
  searches: number;
  sets: number;
  // (gets - typed_gets) / max(searches, 1): the object-store gauge, procedure reads left out.
  get_search_ratio: number;
  // Dashboard and assistant calls in the window, left out of the counts above.
  inspector_calls: number;
  // Exact-key reads of procedures, counted in `gets` and left out of the ratio.
  // Absent from a server one release older, like the two below.
  typed_gets?: number;
  // Live rows created in the window (not copied in), and the ledger's calls for the
  // namespace in it, leaving out reports on it, inspector calls that change nothing and
  // a worker's own rows.
  written_in_window?: number;
  ledger_calls?: number;
}

/** Mirrors `NamespaceAuditFinding`. `samples` carry keys and counts only —
 *  never a value; a sampled query is its redacted shape. */
export interface NamespaceAuditFinding {
  code: string;
  severity: NamespaceAuditSeverity;
  count: number;
  // 0..1 of the population the check looked at.
  share: number;
  bytes: number;
  samples: Array<Record<string, unknown>>;
  detail: string;
  remedy: string;
  // A broken stored invariant, a pattern that may still be a legitimate design, or the
  // deployment's own state rather than anything the writer did.
  // Absent from a server one release older, like every field below it.
  kind?: "contract_violation" | "usage_heuristic" | "system_state";
  rule_version?: number;
  source_op?: string;
  // Null for a rule that reads current state rather than the ledger window.
  window_seconds?: number | null;
  population?: number | null;
  sample_limit?: number;
  // False when the cap cut the samples or they cannot name every match (hot keys
  // against all gets).
  samples_complete?: boolean;
  // The live revision of each row the samples name: identifiers only, never a value.
  evidence?: Array<{
    memory_key: string;
    memory_id: string;
    version: number;
    content_sha256: string;
    agent: string;
    user_id: string;
    session_id: string;
    memory_type: string;
    source_class: string;
    updated_at: string;
  }>;
  exceptions?: string;
  uncertainty?: string;
}

/** Mirrors `NamespaceAuditOutput`. */
export interface NamespaceAuditResult {
  org: string;
  namespace: string;
  computed_at: string;
  window_seconds: number;
  summary: NamespaceAuditSummary;
  findings: NamespaceAuditFinding[];
  // Rules that could not run (checks, summary reads, the evidence read), as "name: reason".
  skipped: string[];
  // The rules that ran and were skipped; absent from a server one release older.
  coverage?: { rules_run: string[]; rules_skipped: string[]; complete: boolean };
  // No critical finding.
  healthy: boolean;
  criticals: number;
  warnings: number;
  infos: number;
}

/** POST /v1/namespace.audit — read-only; ~14 reads, budget 3 s, so it runs
 * on a click and never on mount. */
export async function auditNamespace(
  scope: { org: string; namespace: string },
  opts: { windowSeconds?: number; sampleLimit?: number } & RequestOpts = {},
): Promise<NamespaceAuditResult> {
  return post<NamespaceAuditResult>(
    "/v1/namespace.audit",
    {
      org: scope.org,
      namespace: scope.namespace,
      ...(opts.windowSeconds ? { window_seconds: opts.windowSeconds } : {}),
      ...(opts.sampleLimit != null ? { sample_limit: opts.sampleLimit } : {}),
    },
    opts.signal,
  );
}

// ===== Mentor =====

export type MentorSeverity = "critical" | "warning" | "info";

export interface MentorHint {
  code: string;
  severity: MentorSeverity;
  text: string;
  ops: string[];
  // The counts the rule fired on — checkable, never a value.
  evidence: Record<string, unknown>;
  // The plane of the first of the hint's ops that has one (a `planes` name); null or absent
  // (a server a release behind) when none does.
  plane?: string | null;
}

export interface MentorPlane {
  plane: string;
  calls: number;
  // The plane exists for this namespace; null when the mentor could not tell.
  available: boolean | null;
  when: string;
  // The mentor has a rule for this plane; others are listed, never "unused".
  mentored: boolean;
}

export interface MentorAdoption {
  code: string;
  shown_sessions: number;
  followed_sessions: number;
}

export interface MentorBriefResult {
  org: string;
  namespace: string;
  agent: string;
  window_seconds: number;
  computed_at: string;
  sessions: number;
  usage: Record<string, number>;
  planes: MentorPlane[];
  hints: MentorHint[];
  adoption: MentorAdoption[];
  // The namespace's writers in the window, most active first; `agent_defaulted`
  // says the brief picked the first because the caller had no agent name.
  agents: string[];
  agent_defaulted: boolean;
  skipped: string[];
  // No warning or critical hint.
  healthy: boolean;
}

/** The store's advice to one agent, with the evidence (`mentor.brief`). An
 *  empty `agent` means the caller's own. */
export async function mentorBrief(
  scope: { org: string; namespace: string },
  opts: { agent?: string; windowSeconds?: number } & RequestOpts = {},
): Promise<MentorBriefResult> {
  return post<MentorBriefResult>(
    "/v1/mentor.brief",
    {
      org: scope.org,
      namespace: scope.namespace,
      ...(opts.agent ? { agent: opts.agent } : {}),
      ...(opts.windowSeconds ? { window_seconds: opts.windowSeconds } : {}),
    },
    opts.signal,
  );
}

// ===== Consolidations =====

export type ConsolidationStatus = "written" | "skipped" | "failed";

export interface ConsolidationRunRow {
  run_id: string;
  memory_type: string;
  /** The memories the run deleted, in no order that matches `source_memory_keys`; empty on
   *  a failed or skipped run. */
  source_memory_ids: string[];
  /** The original memory_keys that were merged. */
  source_memory_keys: string[];
  cluster_size: number;
  cluster_cohesion: number;
  output_memory_key: string;
  /** `00000000-0000-0000-0000-000000000000` when the run wrote no summary. */
  output_memory_id: string;
  llm_provider: string;
  llm_model: string;
  tokens_in: number;
  tokens_out: number;
  duration_ms: number;
  status: ConsolidationStatus;
  failure_reason: string;
  ran_at: string;
}

// ===== Namespace flags =====

/** A namespace's rule for proposals. In either mode the two thresholds mark a proposal
 *  ready to accept and `reject_after_fails` failed graded runs mark it ready to reject,
 *  which is checked first (0 never marks one). Under `auto` that count also rejects the
 *  proposal. No mode accepts one. */
export interface ProposalPolicy {
  mode: "manual" | "auto";
  min_passes: number;
  max_fails: number;
  reject_after_fails: number;
}

/** The curator modes `namespace.register` takes. */
export type CuratorMode = "off" | "findings" | "assist";

export interface NamespaceInfo {
  namespace: string;
  owner_email: string;
  description: string;
  tags: string[];
  active: boolean;
  conversation_logging_enabled?: boolean;
  /** Whether the namespace is the caller's own, where a writer sets its Record
   *  conversations switch. A server that does not answer it sends no field. */
  own?: boolean;
  /** null/undefined = inherit the server default; false = this namespace declined
   *  to have its prompt/completion text captured. */
  capture_generation_io?: boolean | null;
  /** true and false force the extraction coverage sweep on and off; null/undefined leaves
   *  it to each ingest's density. */
  coverage_sweep?: boolean | null;
  /** false: session captures here record no user correction; true or null/undefined: they
   *  do while the server's setting is on. */
  user_corrections?: boolean | null;
  /** The defaults (manual, 2 passed, 0 failed, never rejects) when none is stored. */
  proposal_policy?: ProposalPolicy;
  /** Whether the curator's scheduled pass reads the namespace: `off` when never set, else
   *  the stored word, which can be a mode a newer server stored. */
  curator_mode?: string | null;
  /** Whether new shared memory from a writer who is not a person waits for one: `off` when
   *  never set, else the stored word, which reads as on and can be one a newer server
   *  stored. A server that does not serve the rule sends no field. */
  review_policy?: string | null;
  daily_cost_cap_usd?: number;
  daily_user_cost_cap_usd?: number;
  budget_alert_inbox?: string;
  /** The task inbox the weekly reminder is posted to; "" when none is named. A server that
   *  does not serve the setting sends no field. */
  reminder_inbox?: string;
  consolidation_enabled: boolean;
  conflict_threshold: number | null;
  captured_conflict_policy?: "manual_review" | "resolver_update";
  captured_conflict_confidence?: number;
  visibility?: "private" | "public";
  requires_approval?: boolean;
  /** The stored join word and the resolved one. */
  join_policy?: "inherit" | "open" | "approval" | "closed";
  effective_join_policy?: "open" | "approval" | "closed";
  kind?: "memory" | "code" | "qa" | "bench";
  /** "restricted": only a named-namespace ADMIN token with a direct grant may update it. */
  classification?: "standard" | "restricted" | null;
  /** Its rules for its documents: the repository they describe when they name none,
   *  whether their names written as code become anchors, the protected prefixes and Agent
   *  drafts; absent from a server without them. */
  document_rules?: DocumentRulesOut | null;
  /** What a person's token is told where protection or Agent drafts do not hold its writes. */
  document_rules_note?: string;
  created_at: string;
  updated_at: string;
}

export async function getNamespace(
  id: Pick<Identity, "org" | "namespace">,
  opts: RequestOpts = {},
): Promise<NamespaceInfo | null> {
  const r = await post<{ found: boolean } & NamespaceInfo>(
    "/v1/namespace.get",
    { org: id.org, namespace: id.namespace },
    opts.signal,
  );
  return r.found ? r : null;
}

/** Toggle whether this namespace records conversation transcripts.
 *  When disabled, conversation.append accepts calls but stores nothing. */
export async function setConversationLogging(
  id: Pick<Identity, "org" | "namespace">,
  enabled: boolean,
): Promise<{ namespace: string; enabled: boolean }> {
  return post("/v1/conversation.set_logging", {
    org: id.org,
    namespace: id.namespace,
    enabled,
  });
}

/** The fields namespace.register writes. */
export interface NamespaceRegisterFields {
  owner_email: string;
  description?: string;
  visibility?: "private" | "public";
  tags?: string[];
  active?: boolean;
  daily_cost_cap_usd?: number;
  daily_user_cost_cap_usd?: number;
  budget_alert_inbox?: string;
  /** Omit to keep the stored inbox; "" turns the weekly reminder off. */
  reminder_inbox?: string;
  consolidation_enabled?: boolean;
  conflict_threshold?: number | null;
  captured_conflict_policy?: "manual_review" | "resolver_update";
  captured_conflict_confidence?: number;
  requires_approval?: boolean;
  /** Omit to keep the stored value. */
  join_policy?: "inherit" | "open" | "approval" | "closed";
  capture_generation_io?: boolean | null;
  /** Omit to keep the stored choice; null returns it to each ingest's density. */
  coverage_sweep?: boolean | null;
  /** Omit to keep the stored switch. */
  user_corrections?: boolean;
  /** Omit to keep the stored policy; it is written whole. */
  proposal_policy?: ProposalPolicy;
  /** Omit to keep the stored mode. */
  curator_mode?: CuratorMode;
  /** Omit to keep the stored rule. */
  review_policy?: "off" | "independent";
  /** The repository the namespace's documents describe when they name none; "" clears it.
   *  Omit to keep the stored one. */
  document_repo?: string;
  /** Whether names written as code in its documents become anchors. Omit to keep it. */
  document_auto_anchors?: boolean;
  /** Agent drafts for documents; omit to keep the stored value. */
  document_review?: DocumentReview;
  /** The whole list of protected prefixes; omit to keep the stored list. */
  protected_prefixes?: string[];
}

export type RegisterResult = {
  registered: boolean;
  namespace: string;
  updated_at: string;
  visibility?: string;
  /** The fields the server did not read (a build a release behind names the new ones). */
  ignored_args?: string[];
  /** The document rules as stored, when the call named one. */
  document_rules?: DocumentRulesOut | null;
};

/** Register or update the namespace. Doubles as the flag-flip op: a
 * re-register with a different flag value supersedes the prior row. */
export async function registerNamespace(
  id: Pick<Identity, "org" | "namespace">,
  opts: NamespaceRegisterFields,
): Promise<RegisterResult> {
  const body: Record<string, unknown> = {
    org: id.org,
    namespace: id.namespace,
    owner_email: opts.owner_email,
    description: opts.description ?? "",
    visibility: opts.visibility ?? "private",
    tags: opts.tags ?? [],
    active: opts.active ?? true,
    daily_cost_cap_usd: opts.daily_cost_cap_usd ?? 0.0,
    consolidation_enabled: opts.consolidation_enabled ?? false,
    requires_approval: opts.requires_approval ?? false,
  };
  if (opts.daily_user_cost_cap_usd !== undefined) {
    body["daily_user_cost_cap_usd"] = opts.daily_user_cost_cap_usd;
  }
  if (opts.budget_alert_inbox !== undefined) {
    body["budget_alert_inbox"] = opts.budget_alert_inbox;
  }
  if (opts.reminder_inbox !== undefined) {
    body["reminder_inbox"] = opts.reminder_inbox;
  }
  if (opts.conflict_threshold !== undefined) {
    body["conflict_threshold"] = opts.conflict_threshold;
  }
  if (opts.captured_conflict_policy !== undefined) {
    body["captured_conflict_policy"] = opts.captured_conflict_policy;
  }
  if (opts.captured_conflict_confidence !== undefined) {
    body["captured_conflict_confidence"] = opts.captured_conflict_confidence;
  }
  // Sent only when explicitly set. Omitting it means "unchanged" server-side, so
  // an unrelated settings save cannot silently reset a privacy choice.
  if (opts.capture_generation_io !== undefined) {
    body["capture_generation_io"] = opts.capture_generation_io;
  }
  // The same rule: omitted keeps the stored value, and a null sweep is sent as null.
  if (opts.coverage_sweep !== undefined) {
    body["coverage_sweep"] = opts.coverage_sweep;
  }
  if (opts.user_corrections !== undefined) {
    body["user_corrections"] = opts.user_corrections;
  }
  if (opts.proposal_policy !== undefined) {
    body["proposal_policy"] = opts.proposal_policy;
  }
  if (opts.curator_mode !== undefined) {
    body["curator_mode"] = opts.curator_mode;
  }
  if (opts.review_policy !== undefined) {
    body["review_policy"] = opts.review_policy;
  }
  if (opts.document_repo !== undefined) {
    body["document_repo"] = opts.document_repo;
  }
  if (opts.document_auto_anchors !== undefined) {
    body["document_auto_anchors"] = opts.document_auto_anchors;
  }
  if (opts.document_review !== undefined) {
    body["document_review"] = opts.document_review;
  }
  if (opts.protected_prefixes !== undefined) {
    body["protected_prefixes"] = opts.protected_prefixes;
  }
  return post("/v1/namespace.register", body);
}

/** Rewrite an existing namespace's row with `patch` applied. The fields the settings
 * views show are carried from `ns` (a fresh namespace.get); every setting not sent here
 * keeps its stored value server-side. `tags` are replaced whole, so they are always sent. */
export async function reregisterNamespace(
  id: Pick<Identity, "org" | "namespace">,
  ns: NamespaceInfo,
  patch: Partial<NamespaceRegisterFields>,
): Promise<RegisterResult> {
  return registerNamespace(id, {
    owner_email: ns.owner_email,
    description: ns.description,
    visibility: ns.visibility ?? "private",
    tags: ns.tags,
    active: ns.active,
    daily_cost_cap_usd: ns.daily_cost_cap_usd ?? 0.0,
    consolidation_enabled: ns.consolidation_enabled,
    conflict_threshold: ns.conflict_threshold,
    requires_approval: ns.requires_approval ?? false,
    capture_generation_io: ns.capture_generation_io,
    ...patch,
  });
}

/** Soft-delete a namespace (sets active=false); existing memories +
 * grants stay queryable. Issue an `erasure.request` separately if the
 * data must go too. */
export async function deleteNamespace(
  id: Pick<Identity, "org" | "namespace">,
): Promise<{ deleted: boolean; namespace: string; updated_at: string }> {
  return post("/v1/namespace.delete", { org: id.org, namespace: id.namespace });
}

// ===== Consolidations =====

/** How many runs the Consolidations tab reads, the op's own default: the op has no cursor,
 *  so a read that answers this many may leave older runs out. */
export const CONSOLIDATION_RUNS_LIMIT = 50;

/** POST /v1/consolidations.list: the namespace's newest runs, across its agents and users. */
export async function listConsolidations(
  id: Pick<Identity, "org" | "namespace">,
  opts: { limit?: number } & RequestOpts = {},
): Promise<{ rows: ConsolidationRunRow[] }> {
  return post(
    "/v1/consolidations.list",
    { org: id.org, namespace: id.namespace, limit: opts.limit ?? CONSOLIDATION_RUNS_LIMIT },
    opts.signal,
  );
}

// ===== Admin: ops.health (ORG_ADMIN) =====

export interface OpsHealthCheck {
  name: string;
  status: "ok" | "warn" | "fail";
  detail: string;
  data: Record<string, unknown>;
  repair: string;
}

export interface OpsHealthResponse {
  checks: OpsHealthCheck[];
  overall: "ok" | "warn" | "fail";
}

/** The `op_mix` check's data block — create/read/update/delete counts for the window plus the two ratios that describe the shape. */
export interface OpMixData {
  window_days: number;
  counts: Record<string, number>;
  writes: number;
  reads_per_write: number | null;
  update_share: number | null;
  agents: number;
  top: { operation: string; count: number; class: string }[];
}

export async function getOpsHealth(
  id: Pick<Identity, "org" | "namespace">,
  opts: { namespace?: string | null } & RequestOpts = {},
): Promise<OpsHealthResponse> {
  const body: Record<string, unknown> = { org: id.org };
  if (opts.namespace) body["namespace"] = opts.namespace;
  return post("/v1/ops.health", body, opts.signal);
}

// ===== Admin: users =====

export interface UserNamespaceGrant {
  namespace: string;
  role: string;
  is_owner: boolean;
  granted_at: string | null;
  /** Target role the subject requested but isn't approved for yet.
   *  When non-null, an admin needs to Approve or Deny. */
  pending_role?: string | null;
}

export interface AdminUserRow {
  subject: string;
  contact_email: string;
  grants: UserNamespaceGrant[];
  is_platform_admin: boolean;
  last_active: string | null;
  has_password_auth: boolean;
}

export interface AdminUsersResult {
  users: AdminUserRow[];
  total: number;
  total_pending_elevations: number;
  total_active_last_7d: number;
  platform_admins_configured: string[];
  /** Pass as `cursor` for the next page; null on the last. */
  next_cursor?: string | null;
  /** Inputs this server does not know (a release behind), named rather than refused. */
  ignored_args?: string[];
}

/** Org-wide user list (platform admin only; the op refuses non-admin
 *  callers server-side). Aggregates subjects from namespace_grants +
 *  namespaces.owner_email + last-active on agent_events. */
export async function adminListUsers(
  id: Pick<Identity, "org"> & {
    namespace?: string;
    include_service_accounts?: boolean;
    limit?: number;
    cursor?: string;
  },
  opts: RequestOpts = {},
): Promise<AdminUsersResult> {
  return post(
    "/v1/admin.users",
    {
      org: id.org,
      namespace: id.namespace,
      include_service_accounts: id.include_service_accounts ?? false,
      limit: id.limit ?? 200,
      cursor: id.cursor,
    },
    opts.signal,
  );
}

// ===== Erasure history =====

export interface ErasureListRow extends ErasureHoldFields {
  erasure_id: string;
  scope_type: string;
  scope_value: string;
  requester: string;
  status: "queued" | "in_progress" | "completed" | "failed";
  requested_at: string;
  completed_at: string | null;
  failure_reason: string;
  steps_completed_count: number;
  /** Rows tombstoned by this erasure that were later restored. Non-zero
   *  means "completed" status overstates what's actually erased. */
  reversals_count: number;
}

/** Mirrors `server/erasure/api/erasure.py::WaitingOnHold`: documents of an erasure a
 *  legal hold keeps, not erased yet. */
export interface WaitingOnHold {
  /** "H-7"; null when no active hold keeps the documents any more: their hold was
   *  released, and the release leg erases them on its next pass. */
  hold_id: string | null;
  /** The namespace of the hold and its documents. */
  namespace: string;
  documents: number;
  /** Turns of a speaker erasure the hold keeps. */
  turns: number;
}

/** The hold fields of `erasure.status` and `erasure.list`, answered to an admin of the
 *  namespaces they count only (absent otherwise, and from a server a release behind). */
export interface ErasureHoldFields {
  /** Documents the erasure skipped because a legal hold covered them, finished or not. */
  held_skipped?: number;
  /** Per hold, the documents not erased yet; absent when none waits. */
  waiting_on_holds?: WaitingOnHold[];
  /** The scope reaches namespaces whose holds the caller may not read, so both fields
   *  count only the namespaces it can read. */
  holds_partial?: boolean;
}

/** Audit roll-up of every erasure ever issued in this org. Scoped
 *  by caller: platform/org admin sees all; others see only
 *  namespace-scoped erasures on their accessible namespaces. */
export async function listErasures(
  id: Pick<Identity, "org">,
  opts: { limit?: number; status?: ErasureListRow["status"] } & RequestOpts = {},
): Promise<{ rows: ErasureListRow[] }> {
  const body: Record<string, unknown> = {
    org: id.org,
    limit: opts.limit ?? 50,
  };
  if (opts.status) body["status"] = opts.status;
  return post("/v1/erasure.list", body, opts.signal);
}

/** What an erasure or an export covers: one namespace, or one user across the org. */
export interface ErasureScope {
  scope_type: "namespace" | "user_id";
  scope_value: string;
}

export interface ErasureStepResult {
  step: string;
  rows_affected: number;
  notes: string;
}

/** A saga's state: `server/erasure/api/erasure.py::ErasureStatus`. */
export type ErasureStatusValue = "in_progress" | "completed" | "failed";

/** Mirrors `server/erasure/api/erasure.py::ErasureRequestOutput` (the parts shown). */
export interface ErasureRequestResult {
  erasure_id: string;
  status: ErasureStatusValue;
  steps: ErasureStepResult[];
  residue_count: number;
  failure_reason: string;
}

/** POST /v1/erasure.request: runs the delete saga, which deletes every row of the scope
 *  with no restore window, and answers when it ends, or `in_progress` when another run
 *  of it is still at work. */
export async function requestErasure(
  org: string,
  scope: ErasureScope,
  requester: string,
  signal?: AbortSignal,
): Promise<ErasureRequestResult> {
  return post("/v1/erasure.request", { org, ...scope, requester }, signal);
}

/** Mirrors `server/erasure/api/erasure.py::ErasureStatusOutput` (the parts shown). */
export interface ErasureStatus extends ErasureHoldFields {
  found: boolean;
  erasure_id: string;
  scope_type: string | null;
  scope_value: string | null;
  requester: string | null;
  status: ErasureStatusValue | null;
  current_step: number | null;
  requested_at: string | null;
  completed_at: string | null;
  failure_reason: string | null;
  residue_count: number;
  residue: Record<string, number>;
  verified_at: string | null;
  /** For a user erasure: the organization's sources in collections no one can read now
   *  (its present state, no part of the receipt). `null` could not be read; absent from a
   *  server a release behind. */
  sources_without_reader?: SourceWithoutReader[] | null;
  /** The list above is cut: more sources exist than it names. */
  sources_without_reader_truncated?: boolean;
}

/** Mirrors `server/erasure/api/erasure.py::SourceWithoutReader`. */
export interface SourceWithoutReader {
  /** The collection that holds the source. */
  namespace: string;
  name: string;
  /** As `knowledge.source.list` answers it. */
  kind: string;
}

export async function getErasureStatus(erasureId: string, opts: RequestOpts = {}): Promise<ErasureStatus> {
  return post("/v1/erasure.status", { erasure_id: erasureId }, opts.signal);
}

/** Mirrors `server/memory/api/models_crud.py::MemoryClearOutput`. */
export interface MemoryClearResult {
  /** Rows tombstoned per table; `loom.memory` is the memories. */
  rows_affected: Record<string, number>;
  total: number;
  locked_skipped: number;
}

/** POST /v1/memory.clear: tombstones every memory one agent holds in the namespace
 *  (restorable for 14 days). The agent is sent again as the server's `confirm_subject`. */
export async function clearAgentMemories(
  id: Pick<Identity, "org" | "namespace">,
  agent: string,
  signal?: AbortSignal,
): Promise<MemoryClearResult> {
  return post("/v1/memory.clear", { org: id.org, namespace: id.namespace, agent, confirm_subject: agent }, signal);
}

/** One (token, agent) that read the namespace: `server/memory/api/models_exposure.py`. */
export interface ExposureRow {
  actor: string;
  agent: string;
  distinct_keys: number;
  calls: number;
  /** distinct_keys / the namespace's live memories. */
  fraction: number;
  first_hour: string;
  last_hour: string;
}

/** Mirrors `server/memory/api/models_exposure.py::MemoryOwnerReportOutput` (the parts shown). */
export interface OwnerReport {
  user_id: string;
  live_rows: number;
  reads: { namespace: string; agent: string; actor: string; calls: number; distinct_keys: number; last_read: string }[];
}

/** The readers an owner report lists, the most frequent first. */
export const OWNER_READS = 50;
/** The window an owner report reads, in hours: 30 days. */
export const OWNER_REPORT_HOURS = 720;

/** POST /v1/memory.owner_report: one user's memory in this namespace and who read it. */
export async function getOwnerReport(
  id: Pick<Identity, "org" | "namespace">,
  userId: string,
  opts: RequestOpts = {},
): Promise<OwnerReport> {
  return post(
    "/v1/memory.owner_report",
    { org: id.org, namespace: id.namespace, user_id: userId, since_hours: OWNER_REPORT_HOURS, limit: OWNER_READS },
    opts.signal,
  );
}

/** Mirrors `server/memory/api/models_exposure.py::ExposureSummaryOutput`. */
export interface ExposureSummary {
  /** The namespace's live memories: what `fraction` divides by. */
  namespace_rows: number;
  rows: ExposureRow[];
}

/** POST /v1/memory.exposure_summary: how many distinct memories each reader read, the
 *  `limit` widest first. */
export async function getExposureSummary(
  id: Pick<Identity, "org" | "namespace">,
  sinceHours: number,
  limit: number,
  opts: RequestOpts = {},
): Promise<ExposureSummary> {
  return post(
    "/v1/memory.exposure_summary",
    { org: id.org, namespace: id.namespace, since_hours: sinceHours, limit },
    opts.signal,
  );
}

/** One section of an export: its rows, and whether `section_limit` cut it. */
export interface ErasureExportSection {
  rows: Record<string, unknown>[];
  count: number;
  truncated: boolean;
}

/** Mirrors `server/erasure/api/erasure.py::ErasureExportOutput`. */
export interface ErasureExport {
  exported_at: string;
  counts: Record<string, number>;
  memory: ErasureExportSection;
  knowledge: ErasureExportSection;
  conversations: ErasureExportSection;
  conversation_threads: ErasureExportSection;
  agent_events: ErasureExportSection;
  audit_log: ErasureExportSection;
}

/** POST /v1/erasure.export: what Loom holds for the scope, as one JSON object. */
export async function exportErasureScope(
  org: string,
  scope: ErasureScope,
  requester: string,
  sectionLimit: number,
  signal?: AbortSignal,
): Promise<ErasureExport> {
  return post("/v1/erasure.export", { org, ...scope, requester, section_limit: sectionLimit }, signal);
}

// ===== Extraction Quality =====

export interface ExtractionQualityRow {
  namespace: string;
  pending: number;
  promoted: number;
  rejected: number;
  approve_ratio: number;
}

/** Approve / reject ratio per namespace for the learnings_queue.
 *  Pass namespace='' to get the org-wide rollup. */
export async function getExtractionQuality(
  id: Pick<Identity, "org"> & { namespace?: string; source_kind?: string },
  opts: RequestOpts = {},
): Promise<{ rows: ExtractionQualityRow[] }> {
  const body: Record<string, unknown> = { org: id.org };
  if (id.namespace) body["namespace"] = id.namespace;
  body["source_kind"] = id.source_kind ?? "conversation_seeder";
  return post("/v1/learnings.quality", body, opts.signal);
}

// ===== Blacklist =====

export type PatternType = "substring" | "regex";
export type BlacklistScope = "namespace" | "org" | "global";

export interface BlacklistRow {
  pattern_id: string;
  org: string;
  namespace: string;
  pattern: string;
  pattern_type: PatternType;
  scope: BlacklistScope;
  reason: string;
  created_by: string;
  hit_count: number;
  /** Stamped on every enforcement that matches this pattern; null on
   *  patterns that have never matched. */
  last_hit_at: string | null;
  created_at: string;
}

export async function listBlacklist(
  id: Pick<Identity, "org" | "namespace">,
  opts: { scope?: BlacklistScope; limit?: number } & RequestOpts = {},
): Promise<{ rows: BlacklistRow[] }> {
  const body: Record<string, unknown> = {
    org: id.org,
    namespace: id.namespace,
    limit: opts.limit || 100,
  };
  if (opts.scope) body["scope"] = opts.scope;
  return post("/v1/blacklist.list", body, opts.signal);
}

export async function addBlacklist(
  id: Pick<Identity, "org" | "namespace">,
  pattern: string,
  opts: {
    pattern_type?: PatternType;
    scope?: BlacklistScope;
    reason?: string;
    created_by?: string;
  } = {},
): Promise<{ pattern_id: string; created_at: string }> {
  return post("/v1/blacklist.add", {
    org: id.org,
    namespace: id.namespace,
    pattern,
    pattern_type: opts.pattern_type ?? "substring",
    scope: opts.scope ?? "namespace",
    reason: opts.reason ?? "",
    created_by: opts.created_by ?? "",
  });
}

export async function removeBlacklist(
  id: Pick<Identity, "org">,
  pattern_id: string,
  opts: { removed_by?: string; reason?: string } = {},
): Promise<{ removed: boolean; removed_at: string | null }> {
  return post("/v1/blacklist.remove", {
    org: id.org,
    pattern_id,
    removed_by: opts.removed_by ?? "",
    reason: opts.reason ?? "",
  });
}

// ===== History policy =====
//
// Rules over an agent's own recent history ("forbid memory.delete unless
// the caller ran memory.get on the same key within 1h"). policy.set /
// policy.delete are ADMIN; list / check / decisions are VIEWER. Wire
// shapes mirror server/identity/api/models_policy.py.

export type PolicyMode = "off" | "shadow" | "enforce";
export type PolicyEffect = "forbid" | "require";
export type PolicyDecisionKind = "allow" | "deny";

/** Condition grammar (validated server-side; kept opaque here):
 *  leaves  {op: "formerly"|"count_within"|"not_since", within: "1h",
 *           operation: string|string[], key?: "agent"|"session"|"user",
 *           success?: bool, args_equal?: {field: literal|"$args.<field>"}}
 *          count_within adds cmp: gt|gte|lt|lte|eq + value: int;
 *          not_since adds anchor: string|string[]
 *  nodes   {op: "all"|"any", of: [...]}, {op: "not", of: {...}} */
export type PolicyCondition = Record<string, unknown>;

export interface PolicyRule {
  policy_id: string;
  effect: PolicyEffect;
  actions: string[];
  condition: PolicyCondition;
  description: string;
  enabled: boolean;
  created_by: string;
  created_at: string | null;
  updated_at: string | null;
}

export async function listPolicies(
  id: Pick<Identity, "org" | "namespace">,
  opts: { include_disabled?: boolean } & RequestOpts = {},
): Promise<{ rules: PolicyRule[]; mode: PolicyMode }> {
  return post(
    "/v1/policy.list",
    {
      org: id.org,
      namespace: id.namespace,
      include_disabled: opts.include_disabled ?? true,
    },
    opts.signal,
  );
}

export async function setPolicy(
  id: Pick<Identity, "org" | "namespace">,
  rule: {
    policy_id: string;
    effect: PolicyEffect;
    actions: string[];
    condition: PolicyCondition;
    description?: string;
    enabled?: boolean;
  },
): Promise<{ rule: PolicyRule; leaf_count: number }> {
  return post("/v1/policy.set", {
    org: id.org,
    namespace: id.namespace,
    policy_id: rule.policy_id,
    effect: rule.effect,
    actions: rule.actions,
    condition: rule.condition,
    description: rule.description ?? "",
    enabled: rule.enabled ?? true,
  });
}

export async function deletePolicy(
  id: Pick<Identity, "org" | "namespace">,
  policy_id: string,
): Promise<{ removed: boolean }> {
  return post("/v1/policy.delete", { org: id.org, namespace: id.namespace, policy_id });
}

export interface PolicyLeafResult {
  op: string;
  holds: boolean;
  value: unknown;
  error: string;
  /** Non-empty when the leaf was not evaluated (e.g. "args reference unresolved"). */
  skipped: string;
}

export interface PolicyRuleVerdict {
  policy_id: string;
  effect: string;
  /** null when a leaf errored and the rule could not be decided. */
  holds: boolean | null;
  denies: boolean;
  leaves: PolicyLeafResult[];
}

export interface PolicyCheckResponse {
  decision: PolicyDecisionKind;
  would_enforce: boolean;
  mode: string;
  write_shaped: boolean | null;
  determining_rules: string[];
  errors: string[];
  rules: PolicyRuleVerdict[];
  latency_ms: number;
}

/** Dry run: evaluate the stored rules (or `rules`, to test a candidate
 *  before saving) against a hypothetical call. Never blocks anything. */
export async function checkPolicy(
  id: Pick<Identity, "org" | "namespace">,
  req: {
    operation: string;
    agent?: string;
    user_id?: string;
    session_id?: string;
    args?: Record<string, unknown>;
    at?: string;
    rules?: PolicyCondition[];
  },
): Promise<PolicyCheckResponse> {
  const body: Record<string, unknown> = {
    org: id.org,
    namespace: id.namespace,
    operation: req.operation,
    agent: req.agent || "-",
    user_id: req.user_id || "-",
    session_id: req.session_id || "-",
    args: req.args ?? {},
  };
  if (req.at) body["at"] = req.at;
  if (req.rules) body["rules"] = req.rules;
  return post("/v1/policy.check", body);
}

export interface PolicyDecisionRow {
  ts: string;
  agent: string;
  user_id: string;
  session_id: string;
  operation: string;
  request_id: string;
  mode: string;
  decision: string;
  enforced: boolean;
  determining_rules: string[];
  errors: string[];
  latency_ms: number;
}

export async function listPolicyDecisions(
  id: Pick<Identity, "org" | "namespace">,
  opts: { decision?: PolicyDecisionKind; limit?: number } & RequestOpts = {},
): Promise<{ rows: PolicyDecisionRow[] }> {
  const body: Record<string, unknown> = {
    org: id.org,
    namespace: id.namespace,
    limit: opts.limit ?? 100,
  };
  if (opts.decision) body["decision"] = opts.decision;
  return post("/v1/policy.decisions", body, opts.signal);
}

// ===== cost rollup =====

// Shape backed by /v1/cost.summary — field names mirror the backend
// (loom.agent_cost_rollup MV). Do NOT rename here; the server controls
// these.
export type CostGroupDim = "namespace" | "agent" | "day" | "operation" | "memory_key" | "user_id";

export interface CostRow {
  day: string | null;
  agent: string | null;
  namespace: string | null;
  user_id: string | null;
  operation: string;
  ops: number;
  errors: number;
  tokens: number; // input + output combined per the MV
  embed_tokens: number;
  cost_usd: number;
  latency_p50_ms: number;
  latency_p95_ms: number;
  latency_p99_ms: number;
}

export async function listCostRollup(
  id: Pick<Identity, "org" | "namespace">,
  opts: { days?: number; groupBy?: CostGroupDim[]; orgWide?: boolean; includeCache?: boolean } & RequestOpts = {},
): Promise<{ rows: CostRow[] }> {
  const body: Record<string, unknown> = {
    org: id.org,
    ...lastDays(opts.days ?? 7),
    // Always group by the dimensions we render: without group_by the
    // backend collapses to a single row with day=null / agent=null.
    group_by: opts.groupBy ?? ["day", "agent", "operation"],
    // The Usage page renders no cache savings, so it does not ask for them — the server's
    // cache statement scans the window's `args` map (about a fifth of the answer's
    // bytes).
    include_cache: opts.includeCache ?? false,
  };
  // Omit namespace for the org-wide operator view — the backend then scopes by
  // role (platform/org admin → every namespace; everyone else → their own).
  if (!opts.orgWide) body.namespace = id.namespace;
  return post("/v1/cost.summary", body, opts.signal);
}

// ===== memory.history / lineage / related (inspector wiring) =====

export interface MemoryHistoryEntry {
  // A namespace-wide history interleaves several writers' rows of the key.
  memory_id?: string;
  version: number;
  /** The version exactly, as a decimal string: the number is past 2^53. */
  version_text?: string;
  value: unknown;
  created_at: string;
  // When this version was written; `created_at` is the key's first write on every version.
  written_at?: string | null;
  tombstoned_at: string | null;
  redacted_at: string | null;
  source_trace: string;
  confidence?: number;
  content_sha256?: string;
  pinned?: boolean;
  // State a version can change with the value unchanged.
  status?: string;
  /** The stored reason of a rejected version; null where none is stored or its text is not served. */
  rejection_reason?: string | null;
  conflict_with?: string[];
  tags?: string[];
  verified_at?: string | null;
  verified_by?: string;
  verified_sha256?: string;
  lock_mode?: string;
  lock_reason?: string;
  lock_until?: string | null;
  // Who wrote the version, and its source.
  actor?: string;
  source_class?: string;
  redaction_reason?: string;
  /** `refused`: the text matches a deletion and is not returned. */
  withheld?: string | null;
  /** The record-time period the version stood for; `end` is null for the newest. */
  held_for?: { start: string; end: string | null } | null;
  /** When the retirement the version records took effect. */
  retired_at?: string | null;
  /** When the content starts to hold; null when it held from an unknown time until `valid_to`. */
  valid_from?: string | null;
  /** Where `valid_from` comes from, or would: `stated`, `anchor` or `first_write`. */
  valid_basis?: string | null;
  /** When the content stops holding; null while it still holds. */
  valid_to?: string | null;
  /** The version is a correction of a past period, written by `memory.amend`. */
  amend?: boolean;
}

/** Version-by-version timeline for a single memory key, newest first. `since` and `until`
 *  are record times that keep the versions recorded after the one and by the other, and
 *  `cursor` is the `next_cursor` of the page before, sent with the same period. A server
 *  that does not read one of the three names it in `ignored_args` and answers the newest
 *  versions: that is a failed read, not the period asked. */
export async function memoryHistory(
  id: Identity,
  memoryKey: string,
  limit: number = 10,
  period: { since?: string; until?: string; cursor?: string } = {},
): Promise<{ rows: MemoryHistoryEntry[]; next_cursor?: string | null }> {
  const sent = Object.fromEntries(Object.entries(period).filter(([, value]) => value));
  const out = await post<{ rows: MemoryHistoryEntry[]; next_cursor?: string | null; ignored_args?: string[] }>(
    "/v1/memory.history",
    { ...id, memory_key: memoryKey, limit, ...sent },
  );
  const ignored = (out.ignored_args ?? []).filter((name) => name in sent);
  if (ignored.length) throw new Error(`This server does not read ${ignored.join(", ")} on memory.history.`);
  return out;
}

export interface RelatedMemoryRow {
  memory_key: string;
  shared_entities: string[];
  overlap_count: number;
}

/** Memories that share entities with this one. */
export async function memoryRelated(
  id: Identity,
  memoryKey: string,
  topK: number = 5,
): Promise<{ results: RelatedMemoryRow[] }> {
  return post("/v1/memory.related", { ...id, memory_key: memoryKey, top_k: topK });
}

export interface LineageStep {
  step: string; // e.g. "extraction" | "promotion" | "consolidation"
  actor: string;
  ts: string;
  detail: string;
}

/** Trace back to the original write event + supporting learnings. */
export async function memoryLineage(id: Identity, memoryKey: string): Promise<{ steps: LineageStep[] }> {
  // Lineage is read by key alone (server/memory/app/dedup.py), so no user or session is sent.
  return post("/v1/memory.lineage", {
    org: id.org,
    namespace: id.namespace,
    agent: id.agent,
    memory_key: memoryKey,
  });
}

// ===== Deployment settings (platform admin) =====

export type SettingSource = "override" | "dashboard" | "env" | "env_file" | "settings_file" | "inferred" | "default";

/** Mirrors `server/insights/app/admin_models.py::SettingRow`. A secret's value is its length only. */
export interface SettingRow {
  name: string;
  env: string;
  value: unknown;
  default: unknown;
  source: SettingSource;
  // Takes a deployment-wide override while Loom runs; otherwise read once at startup.
  live: boolean;
  description: string;
}

/** Mirrors `SettingChange`: one recorded change, newest first in a history. */
export interface SettingChange {
  ts: string;
  actor: string;
  name: string;
  value: unknown;
  previous: unknown;
  // `override`: undo by setting `previous` back; another source was the changing
  // process's own value, undone with a reset. Null when the setting is one this build
  // lacks (the reset of a retired setting's override): nothing to undo.
  previous_source: string | null;
  cleared: boolean;
}

/** POST /v1/admin/settings.list — every setting's value in force on the replica that answers. */
export async function adminSettingsList(opts: RequestOpts = {}): Promise<SettingRow[]> {
  const out = await post<{ settings: SettingRow[] }>("/v1/admin/settings.list", {}, opts.signal);
  return out.settings;
}

/** Mirrors `SettingWarningSource`: a source a warning names. */
export interface SettingWarningSource {
  org: string;
  namespace: string;
  name: string;
  /** Seconds between the source's last two turns that ended without an error. */
  gap_seconds: number;
}

/** Mirrors `SettingWarning`: what a stored change means for sources already there. */
export interface SettingWarning {
  /** bound_shorter_than_turns · interval_reaches_bound · advice_unavailable. */
  code: string;
  setting: string;
  previous?: unknown;
  // As on `SettingChange`; absent or null on a warning that carries no value before.
  previous_source?: string | null;
  sources?: SettingWarningSource[];
  /** Sources outside the bound beyond the ones named. */
  more?: number;
}

/** A stored change: the setting's row after it (null after the reset of a setting the
 *  answering replica does not have), and its warnings (none from an older server). */
export interface SettingChanged {
  setting: SettingRow | null;
  warnings: SettingWarning[];
}

type SettingSetAnswer = { setting: SettingRow | null; warnings?: SettingWarning[] };

/** POST /v1/admin/settings.set — override a live setting, refused (409) unless `expected`
 *  is still the value in force. */
export async function adminSettingSet(name: string, value: unknown, expected: unknown): Promise<SettingChanged> {
  const out = await post<SettingSetAnswer>("/v1/admin/settings.set", { name, value, expected });
  return { setting: out.setting, warnings: out.warnings ?? [] };
}

/** POST /v1/admin/settings.set with `clear` — back to the environment's value or the default. */
export async function adminSettingReset(name: string, expected: unknown): Promise<SettingChanged> {
  const out = await post<SettingSetAnswer>("/v1/admin/settings.set", { name, clear: true, expected });
  return { setting: out.setting, warnings: out.warnings ?? [] };
}

/** POST /v1/admin/settings.history — recorded changes, newest first. */
export async function adminSettingsHistory(name = "", limit = 50, opts: RequestOpts = {}): Promise<SettingChange[]> {
  const out = await post<{ changes: SettingChange[] }>("/v1/admin/settings.history", { name, limit }, opts.signal);
  return out.changes;
}

/** Per-agent rollup over agent_events. Filters out sentinels server-side
 *  so the UI only sees real clients. Empty namespace = org-wide. */
export async function listConnectedAgents(
  id: Pick<Identity, "org"> & { namespace?: string; window_hours?: number },
  opts: RequestOpts = {},
): Promise<{ rows: ConnectedAgentRow[]; window_hours: number }> {
  const body: Record<string, unknown> = {
    org: id.org,
    window_hours: id.window_hours ?? 24,
  };
  if (id.namespace) body["namespace"] = id.namespace;
  return post("/v1/agents.connected", body, opts.signal);
}

/** Org-wide 24h LLM spend rollup (all namespaces in the org). For
 *  admin visibility into "what's this tenant burning across the
 *  whole org" without per-namespace summation. */
export async function getOrgBudgetStatus(id: Pick<Identity, "org">, opts: RequestOpts = {}): Promise<BudgetStatus> {
  return post("/v1/cost.budget_status", { org: id.org }, opts.signal);
}

export async function claimRelease(org: string, namespace: string, reason: string = ""): Promise<ClaimReleaseResponse> {
  return post<ClaimReleaseResponse>("/v1/admin/claim_release", { org, namespace, reason });
}
