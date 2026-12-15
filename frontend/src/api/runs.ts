// The API client is split by plane behind the `api.ts` barrel, so a view's client rides
// in that view's chunk and the shell evaluates only the functions it calls. Importers
// still import from `api.ts`.
import { post } from "../api";
import type { Coverage, Identity } from "../api";

// ---------------------------------------------------------------------------
// Run ledger: one row per agent execution — goal → recalled → used → written → cost → outcome. Wire shapes mirror server/tasks/api/models_run.py.
// ---------------------------------------------------------------------------

export type RunStatus = "active" | "completed" | "failed" | "cancelled";

export interface RunRow {
  run_id: string;
  agent: string;
  user_id: string;
  session_id: string;
  goal: string;
  user_request: string;
  expected_outcome: string;
  environment: string;
  model: string;
  consumer: string;
  status: RunStatus;
  started_at: string;
  completed_at: string;
  duration_ms: number;
  final_response: string;
  confidence: number;
  memories_used: string[];
  memories_written: string[];
  metadata: Record<string, unknown>;
  budget_usd: number; // 0 = none
  budget_seconds: number;
  /** `pass`, `fail`, or "" when not graded; the source, reason and time come with it. */
  grade: string;
  grade_source: string;
  grade_reason: string;
  graded_at: string;
}

// A run's live state, checks, code, intents, decisions and questions, as run.get answers
// them (server/tasks/api/models_run.py, models_question.py, server/memory/api/models_decision.py).
// A time the server has not got arrives as "" (some as null): both read as no value.

export type RunStateName = "working" | "waiting_on_person" | "stuck" | "unknown" | "completed" | "failed" | "cancelled";
export type CheckResult = "pass" | "fail" | "error" | "skipped";

/** CheckSummaryView: one check name with its newest result and how many in a row ended so. */
export interface CheckSummary {
  name: string;
  latest: CheckResult;
  streak: number;
  failures?: number;
  last_ran_at?: string | null;
  requirements?: string[];
}

/** CheckRowView: one check the run reported. */
export interface CheckRow {
  check_id: string;
  name: string;
  command: string;
  result: CheckResult;
  summary: string;
  requirement: string;
  source: "hook" | "agent" | "ci" | "";
  subagent: string;
  ran_at: string;
  duration_ms: number;
  actor: string;
}

/** RunStateView: the facts the run reported and the state computed from them. */
export interface RunStateView {
  state: RunStateName;
  reason: string;
  state_since: string | null;
  repo: string;
  repo_id: string;
  branch: string;
  head_sha: string;
  base_commit: string;
  task_id: string;
  turn_open: boolean | null;
  waiting: string;
  waiting_since: string | null;
  live_signal_at: string | null;
  last_activity_at: string | null;
  doing: string;
  last_action: string;
  presence: "on" | "off";
  client: string;
  actor: string;
}

/** VisibleTo: who sees the caller's own run. */
export interface VisibleTo {
  kind: "you" | "namespace_readers" | "repo_maintainers" | "repo_readers";
  name: string;
}

export interface RunSummaryWire {
  done: string;
  dropped: string[];
}

/** RequirementView: a requirement run.begin stored, and whether a passing check covers it. */
export interface RequirementCoverage {
  id: string;
  text?: string;
  covered: boolean;
}

/** How a commit or a pull request is linked to its run; "" while pending. */
export type LinkSource = "explicit" | "trailer" | "branch" | "sha" | "direct" | "";

export interface RunCommit {
  sha: string;
  repo_id: string;
  branch: string;
  subject: string;
  committed_at: string | null;
  pr_number: number;
  state: "pending" | "linked" | "direct";
  source: LinkSource;
  merged: boolean;
  merged_at: string | null;
}

export interface RunPr {
  repo_id: string;
  pr_number: number;
  source: LinkSource;
  merged: boolean;
  merged_at: string | null;
  merge_sha: string;
}

export type PendingCause = "pr_history_off" | "repo_not_indexed" | "not_merged";

export interface RunPending {
  sha: string;
  repo_id: string;
  cause: PendingCause;
}

/** RunCode: the commits and pull requests the run produced. */
export interface RunCode {
  commits: RunCommit[];
  prs: RunPr[];
  pending: RunPending[];
}

/** IntentView: a file or symbol the run reported changing; `radius` rows are other files
 *  that call a symbol it changes. */
export interface RunIntent {
  repo_id: string;
  path: string;
  symbol: string;
  source: "edited" | "declared";
  kind: "path" | "symbol" | "radius";
  first_seen: string;
  last_seen: string;
}

/** DecisionRow: a decision recorded under the run's id. */
export interface RunDecision {
  memory_key: string;
  namespace?: string;
  scenario: string;
  outcome: string;
  reasoning: string;
  alternatives: string[];
  decision_maker: string;
  run_id?: string;
  made_at: string;
  answered_via?: string;
  addressed_to?: string;
}

export type QuestionStatus = "open" | "answered" | "settled_by_precedent" | "dismissed" | "expired";

/** QuestionAnswer: an answer as served, with the decision it is. */
export interface QuestionAnswerWire {
  choice: string;
  label: string;
  text: string;
  note: string;
  answered_by: string;
  answered_via: string;
  answered_at: string | null;
  decision_key: string;
  decision_namespace: string;
  decision_record_id: string;
}

/** QuestionSummary: one question the run asked a person. */
export interface QuestionSummary {
  question_id: string;
  title: string;
  status: QuestionStatus;
  inbox: string;
  inbox_namespace: string;
  addressed_to: string;
  asked_at: string;
  deadline?: string;
  answer: QuestionAnswerWire | null;
}

export interface RunGetResponse {
  found: boolean;
  run: RunRow | null;
  recalled: number; // -1 = recall telemetry off
  recalled_keys: string[];
  memories_written: string[];
  observations: number;
  turns: number;
  cost_usd: number;
  unpriced_turns: number;
  elapsed_seconds: number;
  over_budget: ("cost" | "time")[];
  // Absent from a server a release behind, which knows none of them: a missing field is
  // "no value", never an empty list.
  own?: boolean;
  state?: RunStateView | null;
  summary?: RunSummaryWire | null;
  requirements?: RequirementCoverage[];
  checks?: CheckSummary[];
  check_runs?: CheckRow[];
  code?: RunCode;
  intents?: RunIntent[];
  intents_expired?: boolean;
  decisions?: RunDecision[];
  questions?: QuestionSummary[];
  // Only on the caller's own run.
  visible_to?: VisibleTo[];
  cwd?: string;
  // `run_get: <part>_failed` for each part of the answer that could not be read, which is
  // then answered empty: checks, state, intents, code, decisions or questions.
  degraded?: string[];
}

export type RunOrder =
  | "started_desc"
  | "started_asc"
  | "duration_desc"
  | "duration_asc"
  | "relied_on_desc"
  | "relied_on_asc";

export interface RunListOptions {
  status?: RunStatus | "";
  agent?: string;
  limit?: number;
  // Runs to skip before the page (0 = first page).
  offset?: number;
  // Every order breaks ties on started_at then run_id, so pages never overlap.
  orderBy?: RunOrder;
  // Case-insensitive text in the goal, run id or agent; blank = no filter.
  q?: string;
  fields?: string[];
  memoryActivity?: "" | "with" | "without";
  // A memory key, a document's source URI or a skill's name: the list keeps the runs that
  // were served it.
  servedKey?: string;
  // What `servedKey` names; a memory when absent.
  servedKind?: RevisionRunsKind;
  signal?: AbortSignal;
}

export interface RunListPage {
  runs: RunRow[];
  // Runs matching every filter, whatever limit and offset cut. The server sends it on the
  // first page, the last page and a page past the end; null on a full page after the first.
  total: number | null;
  // False when the server does not page (a replica a release behind): it ignores `offset`
  // and answers its newest runs with no total.
  paged: boolean;
  // What the answer to `servedKey` covers; null when the server sent none. A replica a
  // release behind ignores the key and answers every run, with no coverage.
  coverage?: Coverage | null;
}

/** The agent a curator pass's row is filed under (`PASS_AGENT`, server/tasks/domain/session_runs.py). */
export const PASS_AGENT = "loom-curator";

/** Whether a run row is a curator pass's: the server's record that a scheduled pass ran, no
 *  agent's work. A caller's run can carry the agent's name, so the id's shape decides with it. */
export function isPassRun(r: Pick<RunRow, "agent" | "run_id">): boolean {
  return r.agent === PASS_AGENT && /^cur-[0-9]{10}$/.test(r.run_id);
}

// The largest `offset` run.list serves (its `le`); a larger one is a 422.
export const RUN_LIST_MAX_OFFSET = 100_000;
// The longest search run.list takes (its `q` max_length): a longer one is cut, not a 422.
export const RUN_LIST_MAX_Q = 200;
// The longest request id run.reliance takes (its `request_id` max_length): a longer one is
// cut, and reads as a request that never was, not a 422.
export const REQUEST_ID_MAX = 128;
// The longest key run.list takes (its `served_key` max_length); a longer one is a 422.
export const RUN_LIST_MAX_SERVED_KEY = 2048;
// The most revisions one run.revision_runs read lists (its `limit` le).
export const REVISION_RUNS_MAX_LIMIT = 50;

// A server a release behind ignores offset / order_by / q (named in its ignored_args)
// and answers the newest first page without a total.
export async function listRunsPage(
  id: { org: string; namespace: string },
  opts: RunListOptions = {},
): Promise<RunListPage> {
  // Cut by characters (code points, as the server counts), never inside one.
  const q = opts.q ? Array.from(opts.q.trim()).slice(0, RUN_LIST_MAX_Q).join("") : undefined;
  const out = await post<{
    runs: RunRow[];
    total?: number;
    ignored_args?: string[];
    coverage?: Coverage | null;
  }>(
    "/v1/run.list",
    {
      org: id.org,
      namespace: id.namespace,
      status: opts.status ?? "",
      agent: opts.agent ?? "",
      limit: opts.limit ?? 100,
      // The fold is a server filter so `limit` counts visible runs.
      memory_activity: opts.memoryActivity ?? "",
      ...(opts.offset ? { offset: opts.offset } : {}),
      ...(opts.orderBy ? { order_by: opts.orderBy } : {}),
      ...(q ? { q } : {}),
      ...(opts.servedKey ? { served_key: opts.servedKey } : {}),
      // A memory key is sent alone: the op's default kind, and the request a server that
      // knows no kind reads.
      ...(opts.servedKey && opts.servedKind && opts.servedKind !== "memory" ? { served_kind: opts.servedKind } : {}),
      ...(opts.fields ? { fields: opts.fields } : {}),
    },
    opts.signal,
  );
  const total = typeof out.total === "number" ? out.total : null;
  const paged = opts.offset ? !(out.ignored_args ?? []).includes("offset") : total !== null;
  return { runs: out.runs || [], total, paged, coverage: out.coverage ?? null };
}

// The page's rows alone, for callers that do not page.
export async function listRuns(id: { org: string; namespace: string }, opts: RunListOptions = {}): Promise<RunRow[]> {
  return (await listRunsPage(id, opts)).runs;
}

export async function getRun(id: { org: string; namespace: string }, runId: string): Promise<RunGetResponse> {
  return post<RunGetResponse>("/v1/run.get", { org: id.org, namespace: id.namespace, run_id: runId });
}

/** What the history holds of one revision a run was served. */
export interface RunRelianceServed {
  // A memory's value or a skill's body; null when withheld, redacted, or a document.
  value?: unknown;
  // A document: the passages the run was served.
  passages?: { chunk_idx: number; text: string }[];
  whole_document?: boolean;
  // "" when the value is returned; otherwise why it is not.
  withheld?: string;
  redacted_at?: string | null;
  // `current`, `changed` or `deleted`, against today.
  since?: string | null;
}

/** One revision a run was served. `match` and `served` come only with the text. */
export interface RunRelianceRevision {
  versions: string[];
  // The run read it as recorded at another time. Absent from a server a release behind.
  past_time?: boolean;
  // How the history names the revision; "none" when it holds no text for this read.
  match?: string | null;
  served?: RunRelianceServed | null;
}

/** One item a run was served or its agent reported. `state` is a string the server derives:
 *  the section's label map is the only place the dashboard spells one. */
export interface RunRelianceItem {
  // The namespace that holds the item: the run's, or one the read named. Absent from a
  // server a release behind, where every item is the run's.
  namespace?: string;
  kind: string; // "memory", "document" or "skill"
  key: string;
  state: string;
  // Highest version first; a revision held by its hash alone has no version. Versions are
  // decimal text: a memory's is above 2^53.
  revisions: RunRelianceRevision[];
  last_served_at: string; // "" for a report with no record
  // The version the agent's report named for the item, as decimal text; "" when it named
  // none. Absent from a server a release behind.
  reported_version?: string;
  // With the text: what the item says today.
  now?: { found: boolean; value?: unknown; withheld?: string } | null;
}

export interface RunRelianceResponse {
  found: boolean;
  items: RunRelianceItem[];
  truncated: boolean;
  // Holds `namespaces` when the server read the run's namespace alone.
  ignored_args?: string[];
  // What the answer covers. Absent from a server a release behind.
  coverage?: Coverage | null;
}

/** What a run was served, at which revisions, and what its agent reported relying on, in
 *  the run's namespace and in the other `namespaces` named. The server refuses the read
 *  (403) when the caller may not read one of them. */
export async function getRunReliance(
  id: { org: string; namespace: string },
  runId: string,
  namespaces: readonly string[],
): Promise<RunRelianceResponse> {
  return post<RunRelianceResponse>("/v1/run.reliance", {
    org: id.org,
    namespace: id.namespace,
    run_id: runId,
    ...(namespaces.length > 0 ? { namespaces } : {}),
  });
}

/** The same read with the text each revision held when the run was served it, beside
 *  what each item says today, in the run's namespace alone. */
export async function getRunAsServed(
  id: { org: string; namespace: string },
  runId: string,
): Promise<RunRelianceResponse> {
  return post<RunRelianceResponse>("/v1/run.reliance", {
    org: id.org,
    namespace: id.namespace,
    run_id: runId,
    include_content: true,
  });
}

/** What the one request `requestId` was served in the namespace, at which revisions; with
 *  `text`, the text each revision held then beside what each item says today. The read
 *  names no run and no other namespace: the server refuses `namespaces` with a request. */
export async function getRequestServed(
  id: { org: string; namespace: string },
  requestId: string,
  text: boolean,
): Promise<RunRelianceResponse> {
  return post<RunRelianceResponse>("/v1/run.reliance", {
    org: id.org,
    namespace: id.namespace,
    // Cut by characters (code points, as the server counts), never inside one.
    request_id: Array.from(requestId.trim()).slice(0, REQUEST_ID_MAX).join(""),
    ...(text ? { include_content: true } : {}),
  });
}

/** A proposal an owner's `auto` policy rejected on a grade. No policy accepts one, so `decision` is `reject`. */
export interface RunGradeProposal {
  memory_key: string;
  decision: "accept" | "reject";
  passes: number;
  fails: number;
}

/** POST /v1/run.grade: whether a closed run's result held up, from the person who knows. */
export async function gradeRun(
  id: Pick<Identity, "org" | "namespace">,
  runId: string,
  grade: "pass" | "fail",
  reason: string,
  source: string,
): Promise<{ graded: number; skipped_active: number; unchanged: number; proposals_decided: RunGradeProposal[] }> {
  return post("/v1/run.grade", { org: id.org, namespace: id.namespace, run_id: runId, grade, reason, source });
}

/** What `run.revision_runs` names an item by. */
export type RevisionRunsKind = "memory" | "document" | "skill";

/** One readable run of a revision. Wire shapes mirror server/tasks/api/models_revision.py. */
export interface RevisionRunsListedRun {
  // The namespace that holds the run's row.
  namespace: string;
  run_id: string;
  status: string;
  // "" when the run is not graded, as are the source and the time.
  grade: string;
  grade_source: string;
  graded_at: string;
  duration_ms: number;
  // A memory and a run stored in the item's namespace: whether the run's report names the key.
  reported?: boolean | null;
}

/** One revision of an item that reads were served. Versions are decimal text: a memory's is
 *  above 2^53. Every count and sentence is the server's. */
export interface RevisionRunsRevision {
  versions: string[];
  // A memory revision's write time; null for a document, a skill and a version that holds none.
  written_at?: string | null;
  comparable: boolean;
  // False for the one entry that holds the reads whose revision was not recorded.
  revision_recorded: boolean;
  first_served_at: string;
  last_served_at: string;
  receipts: number;
  unlabelled_receipts: number;
  runs: number;
  runs_readable: number;
  // Under exactly `pass`, `fail` and `ungraded`.
  grades: Record<string, number>;
  // Null for a document and a skill.
  reported?: number | null;
  retrieved_only?: number | null;
  reliance_unknown?: number | null;
  runs_elsewhere: number;
  runs_ambiguous: number;
  // Null unless the caller administers the namespace; absent from a server a release behind.
  reports?: { open: number; closed: number; ids: string[] } | null;
  resolved_reports?: string[] | null;
  flags: { code: string; title: string }[];
  runs_listed: RevisionRunsListedRun[];
  session_runs: number;
  readers: number;
  statement: string;
}

export interface RevisionRunsResponse {
  found: boolean;
  kind: string;
  key: string;
  since: string;
  until: string;
  revisions: RevisionRunsRevision[];
  // Null when the window holds more served revisions than one read counts.
  revisions_total: number | null;
  truncated: boolean;
  statement: string;
  report?: { report_id: string; state: string; target_version: string; resolution_revision: string } | null;
  reason?: string;
  reports_on_other_revisions?: number | null;
  reports_truncated?: boolean;
}

/** The revisions of one item that reads were served from `since` to `until` (now when
 *  absent), at most `limit` of them, with the runs that read each, from the run rows of the
 *  item's namespace and of `runNamespaces`. The item is named by its kind and key, or by
 *  `reportId`, the problem report that is about it: the server refuses a kind or a key
 *  beside a report. It refuses the read (403) when the caller may not read one of the
 *  namespaces. */
export async function getRevisionRuns(
  id: { org: string; namespace: string },
  item: ({ kind: RevisionRunsKind; key: string } | { reportId: string }) & {
    since: string;
    until?: string;
    limit: number;
    runNamespaces: readonly string[];
  },
): Promise<RevisionRunsResponse> {
  return post<RevisionRunsResponse>("/v1/run.revision_runs", {
    org: id.org,
    namespace: id.namespace,
    ...("reportId" in item ? { report_id: item.reportId } : { kind: item.kind, key: item.key }),
    since: item.since,
    ...(item.until ? { until: item.until } : {}),
    limit: item.limit,
    run_namespaces: item.runNamespaces,
  });
}

/** The run-row fields a comparison filters on: each lists exact values, and an empty list
 *  takes any. An empty string in a list takes the runs that recorded none. */
export interface CompareRevisionsTaskSet {
  agent: string[];
  environment: string[];
  model: string[];
  consumer: string[];
}

/** The values of one run field on one side: up to ten with the runs of each, the most
 *  frequent first, and `other`, the runs that hold any other value. */
export interface CompareRevisionsValues {
  top: { value: string; runs: number }[];
  other: number;
}

/** One side of a comparison: the runs that were served its revision and not the other.
 *  Wire shapes mirror server/tasks/api/models_revision.py. Every figure is the server's. */
export interface CompareRevisionsSide {
  versions: string[];
  runs: number;
  // Under exactly `pass`, `fail` and `ungraded`.
  grades: Record<string, number>;
  // Null when no run of the side is graded, as is the interval.
  pass_share: number | null;
  pass_share_interval: { low: number; high: number } | null;
  // Null for a document and a skill.
  reported: number | null;
  retrieved_only: number | null;
  reliance_unknown: number | null;
  // Null when no run of the side holds a duration.
  duration_ms_p50: number | null;
  duration_ms_p90: number | null;
  runs_without_duration: number;
  values: Record<keyof CompareRevisionsTaskSet, CompareRevisionsValues>;
  runs_examined: number;
  runs_elsewhere: number;
  runs_ambiguous: number;
  session_runs: number;
  // `agent_execution_usd` is null when no run of the side has a known cost.
  cost: { agent_execution_usd: number | null; turns: number; runs_with_cost: number; runs_cost_unknown: number };
}

/** The result sets one suite revision holds for one side's content, with the newest set's cases. */
export interface CompareRevisionsSuiteCounts {
  sets: number;
  passed: number;
  failed: number;
  unavailable: number;
}

export interface CompareRevisionsSuite {
  suite: string;
  revision: number;
  // Null when the suite revision holds no set for that side's content.
  baseline: CompareRevisionsSuiteCounts | null;
  compared: CompareRevisionsSuiteCounts | null;
}

export interface CompareRevisionsResponse {
  // False when the record holds no read of one of the two versions: both sides are null.
  found: boolean;
  kind: string;
  key: string;
  since: string;
  until: string;
  baseline: CompareRevisionsSide | null;
  compared: CompareRevisionsSide | null;
  // `baseline`, `compared` or both; empty when found.
  missing: string[];
  truncated: boolean;
  served_both: number;
  outside_task_set: number;
  // The task-set fields whose values differ between the sides.
  differs: string[];
  cost_not_included: string[];
  shared_preparation: string;
  // Null unless the caller administers the namespace and the item is a memory.
  suites: CompareRevisionsSuite[] | null;
  suites_note: string;
  suites_truncated: boolean;
  statement: string;
  note: string;
}

/** Two revisions of one item compared by the runs each was served between `since` and
 *  `until`, from the run rows of the item's namespace and of `runNamespaces`, inside
 *  `taskSet`. `baseline` and `compared` are one version of each revision, as decimal text. */
export async function compareRevisions(
  id: { org: string; namespace: string },
  body: {
    kind: RevisionRunsKind;
    key: string;
    baseline: string;
    compared: string;
    taskSet: CompareRevisionsTaskSet;
    runNamespaces: readonly string[];
    since: string;
    until: string;
  },
): Promise<CompareRevisionsResponse> {
  return post<CompareRevisionsResponse>("/v1/run.compare_revisions", {
    org: id.org,
    namespace: id.namespace,
    kind: body.kind,
    key: body.key,
    baseline: body.baseline,
    compared: body.compared,
    task_set: body.taskSet,
    run_namespaces: body.runNamespaces,
    since: body.since,
    until: body.until,
  });
}
