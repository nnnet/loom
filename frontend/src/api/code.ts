// The API client is split by plane behind the `api.ts` barrel, so a view's client rides
// in that view's chunk and the shell evaluates only the functions it calls. Importers
// still import from `api.ts`.
import { LONG_CALL_MS, post } from "../api";
import type { CheckSummary, CodeId, RequestOpts, RunDecision, RunSummaryWire } from "../api";
import type { TierHealth } from "../lib/tierHealth";

// ---------------------------------------------------------------------------
// Code plane (server/code/api/). Every input extends _CodeIdentity:
// org/namespace default to the deployment's code plane; `consumer` is trace
// attribution only. The UI always names the namespace explicitly because a
// namespace IS one repo@branch entry.
// ---------------------------------------------------------------------------

export interface CodeRepoSummary {
  org: string;
  namespace: string;
  repo: string;
  /** The repository with its host (`github.com/owner/name`); "" on a row the caller may not
   *  read. */
  repo_key?: string;
  branch: string;
  provider?: string;
  profile?: "generic" | "clickhouse";
  compiler_candidates?: string[];
  quality_warnings?: string[];
  git_head: string;
  clone_head: string;
  fetch_overdue?: boolean;
  fast_tier_lag: number;
  /** The ENTRY'S compiler tier (the one `scip_producer` names), not the C++ key by name —
   *  a TypeScript repository's scip_lag is its scip-typescript watermark against the tip.
   *  */
  scip_lag: number;
  scip_py_lag: number;
  scip_producer?: string;
  /** Each tier's last recorded outcome (fetch, ingest, the compiler tiers); a failing one
   *  names its error kind, since when, how far behind and the fix. */
  tier_health?: TierHealth[];
  indexed_at: string;
  last_refresh_at: string;
  counts: Record<string, number>;
  /** Whether the caller may read code; a false row carries permitted request-only or
   *  adoption metadata without populated index counts or watermarks. */
  readable?: boolean;
  /** How the namespace is joined and where the caller stands. `open` joins at once
   *  (read-only); `approval` pends on a maintainer; `closed` is not joinable. `my_status`
   *  is `member` with a live grant, `pending` with a request on file, else `none`. */
  join_policy?: "open" | "approval" | "closed";
  my_status?: "none" | "pending" | "member";
  /** The caller's active role on the entry ("admin" = maintainer; a delegated token's is
   *  the role its gate admits it at, so its own grant alone may leave it ""), where the entry
   *  came from, and a self-service entry's first-index stage (queued → cloning → indexing →
   *  ready | error) with a JSON detail. */
  my_role?: "" | "viewer" | "writer" | "admin";
  source?: "config" | "registry";
  /** `has_maintainer`: an active admin grant
   *  exists on the branch namespace (fail-open true on a grants read failure, so adopt is
   *  never offered by mistake). `unreadable_reason`: why `readable` is false for this
   *  caller; `token_scope` = a restricted namespace where the caller holds a live grant
   *  reaching viewer but the sign-in does not name it. */
  /** The namespace's classification as resolved for this row ("restricted" | "standard");
   *  the card's pill reads it, never the viewer's own standing. */
  classification?: "standard" | "restricted";
  has_maintainer?: boolean;
  unreadable_reason?: "" | "token_scope" | "not_member" | "closed";
  /** `embedding` = the index is built, the vector leg still filling; `ready` is written only at LOOM_CODE_READY_EMBED_COVERAGE. */
  stage?: "" | "queued" | "cloning" | "indexing" | "embedding" | "ready" | "error";
  stage_detail?: string;
  /** Live chunks, those with a vector, and their ratio (0..1). */
  chunks_total?: number;
  chunks_embedded?: number;
  embedding_coverage?: number;
  /** The server's verdict: coverage has reached LOOM_CODE_READY_EMBED_COVERAGE, so the
   *  vector leg answers code.search. */
  searchable?: boolean;
  /** The namespace the repository's documents live in (its trunk branch's). */
  docs_namespace?: string;
  /** The repository's trunk code namespace, the same on every branch row of it. */
  primary_namespace?: string;
  /** The trackers this branch links, primary first ([] = none), on a row the caller
   *  maintains; null/absent for a reader. */
  bound_trackers?: string[] | null;
  /** The repository's Markdown files as documents, the same on every branch row; absent on
   *  a row the caller may not read and from a server without the option. */
  documents?: CodeRepoDocuments | null;
}

/** The option (`code.repo.set_documents`) and what the last ingest pass that brought the
 *  files over left: `count` documents at commit `head` ("" before the first such pass),
 *  `left_out` selected files past the deployment's bound on one source's documents. */
export interface CodeRepoDocuments {
  enabled: boolean;
  paths: string[];
  link_template: string;
  namespace: string;
  count: number;
  head: string;
  left_out: number;
  // Living documents; a server without them sends none, and the form shows only the above.
  /** Whether names written as code in the documents the repository scopes become anchors. */
  auto_anchors?: boolean;
  /** The globs of the documents whose names written as code never become anchors. */
  auto_anchor_exclude?: string[];
  /** How a body-only change of the code marks a section. */
  body_marks?: "demote" | "label";
  /** The id in the documents' addresses; "" when the remote names no host, owner and name,
   *  and then the documents cannot be turned on. */
  repo_id?: string;
  /** Whether `code.repo.set_documents` admits the caller on the trunk: admin there by a grant
   *  or the token's roles, or any caller of a server with auth off. */
  can_enable?: boolean;
  /** What turning the documents on does, worded by the server. */
  enable_effects?: string;
}

export interface CodeRepoAddResult {
  org: string;
  namespace: string;
  repo: string;
  remote: string;
  provider: string;
  branch: string;
  join_policy: string;
  classification: string;
  index_stage: string;
  my_role: string;
  remote_head: string;
  /** Other branches registered in the same call, and per-branch refusals. */
  also?: { branch: string; namespace: string; remote_head: string }[];
  skipped?: { branch: string; reason: string }[];
}

/** Any signed-in person adds a repository index and becomes its first maintainer (through a delegated token,
 *  the account that created it does); the worker clones and builds it. */
export async function addCodeRepo(
  org: string,
  body: {
    repo: string;
    branch: string;
    join_policy: "open" | "approval";
    classification: "standard" | "restricted";
    access_token?: string;
    path_prefixes?: string[];
    exclude?: string[];
    /** Skip generated files (on by default) and the compiler tier ("" = inferred). */
    exclude_generated?: boolean;
    scip_producer?: "" | "go" | "typescript" | "clang" | "python";
    /** More branches chosen at add time, each its own index. */
    branches?: string[];
  },
): Promise<CodeRepoAddResult> {
  return post<CodeRepoAddResult>("/v1/code.repo.add", { org, ...body });
}

/** What a Git remote shows before anything is written — every branch, the
 *  default, the release-shaped ones, the ones indexed here already, and how many more
 *  indexes the org may add. */
export interface CodeRepoRemoteBranches {
  org: string;
  repo: string;
  remote: string;
  provider: string;
  warnings: string[];
  default_branch: string;
  /** The first `limit` matches of `query`, default and indexed always included. */
  branches: { name: string; sha: string }[];
  suggested: string[];
  indexed: { branch: string; namespace: string }[];
  cap: number;
  total: number;
  matched: number;
  truncated: boolean;
  query: string;
}
export async function remoteBranches(
  org: string,
  repo: string,
  access_token = "",
  query = "",
  limit = 60,
): Promise<CodeRepoRemoteBranches> {
  return post<CodeRepoRemoteBranches>("/v1/code.repo.remote_branches", { org, repo, access_token, query, limit });
}

/** A maintainer retires a repository index, however it was added; `confirm` must equal
 *  the namespace. The rows leave through an erasure saga — `erasure_id` follows it under
 *  Audit log → Erasures; the mirror goes when no other branch uses it. An operator-configured
 *  entry stays retired while the deployment's configuration lists it. */
export interface CodeRepoRemoveResult {
  org: string;
  namespace: string;
  repo: string;
  branch: string;
  registry_deactivated: boolean;
  directory_deactivated: boolean;
  purged_tables: number;
  erasure_id: string;
  mirror_removed: boolean;
  /** A legal hold landed on the namespace during the removal: the namespace and its held
   *  documents stay, the rest is erased. Absent from a server a release behind. */
  namespace_under_legal_hold?: boolean;
}

/** The tail of a retirement's notice when a legal hold keeps the namespace. */
export function heldNamespaceNote(out: Pick<CodeRepoRemoveResult, "namespace_under_legal_hold">): string {
  return out.namespace_under_legal_hold
    ? " · its namespace stays because a legal hold was placed on it during the removal; release the hold, then delete the namespace"
    : "";
}
export async function removeCodeRepo(org: string, namespace: string): Promise<CodeRepoRemoveResult> {
  return post<CodeRepoRemoveResult>("/v1/code.repo.remove", { org, namespace, confirm: namespace });
}

/** A branch `code.repo.remove_all` did not retire, or `retired` and did not erase, with the
 *  code a single removal answers. */
export interface CodeRepoRemoveRefused {
  namespace: string;
  branch: string;
  code: string;
  message: string;
  /** Retired and not erased: no longer listed, its rows wait for `erasure.request`. */
  retired: boolean;
}
export interface CodeRepoRemoveAllResult {
  org: string;
  repo: string;
  removed: CodeRepoRemoveResult[];
  refused: CodeRepoRemoveRefused[];
}
/** A maintainer retires the branches of a repository their confirmation named, in one
 *  call; `namespace` is any of its branches, `repo` confirms the repository and
 *  `namespaces` are the branch indexes to retire, nothing else. */
export async function removeCodeRepoAll(
  org: string,
  namespace: string,
  repo: string,
  namespaces: readonly string[],
): Promise<CodeRepoRemoveAllResult> {
  // One retirement per branch, then one erasure: past the 60 s default.
  return post<CodeRepoRemoveAllResult>(
    "/v1/code.repo.remove_all",
    { org, namespace, confirm: repo, namespaces },
    AbortSignal.timeout(LONG_CALL_MS),
  );
}

/** A maintainer sets a repository's access — classification and join policy. Opening a
 *  restricted index needs `confirm` = namespace (the page passes it after the person
 *  types it); this op never sets a restricted index `open`. */
export interface CodeRepoSetAccessResult {
  org: string;
  namespace: string;
  repo: string;
  classification: "standard" | "restricted";
  join_policy: "open" | "approval" | "closed";
  previous_classification: string;
  previous_join_policy: string;
  directory_updated: boolean;
  effective_within_s: number;
}
export async function setCodeRepoAccess(
  org: string,
  namespace: string,
  classification: "standard" | "restricted",
  join_policy: "open" | "approval" | "closed",
  confirm = "",
): Promise<CodeRepoSetAccessResult> {
  return post<CodeRepoSetAccessResult>("/v1/code.repo.set_access", {
    org,
    namespace,
    classification,
    join_policy,
    confirm,
  });
}

/** A maintainer binds the tracker record (issues, PRs, tests, incidents) a repository's
 *  tracker ops answer from; "" clears the binding to the deployment's. */
export interface CodeRepoSetSourceResult {
  org: string;
  namespace: string;
  /** The links as written (primary first) and as they were. */
  tracker_namespaces: string[];
  previous_tracker_namespaces: string[];
  effective_within_s: number;
  /** Linked trackers that do not list the repository (they answer nothing for it), and why. */
  not_covering: string[];
  warning: string;
}
/** The repository's trackers in order, primary first; [] unlinks all. */
export async function setCodeRepoSource(
  org: string,
  namespace: string,
  tracker_namespaces: string[],
): Promise<CodeRepoSetSourceResult> {
  return post<CodeRepoSetSourceResult>("/v1/code.repo.set_source", { org, namespace, tracker_namespaces });
}

/** The option as stored: the server trims the globs, and stores its default glob (every
 *  `.md` file) when none is sent. */
export interface CodeRepoSetDocumentsResult extends CodeRepoAnchorOptions {
  org: string;
  namespace: string;
  enabled: boolean;
  paths: string[];
  link_template: string;
  /** The fields the server did not read: a build a release behind names the anchor options. */
  ignored_args?: string[];
}

/** The repository's anchor options; each is sent only when set, and an unset one keeps the
 *  stored value. A server without them answers none. */
export interface CodeRepoAnchorOptions {
  auto_anchors?: boolean;
  auto_anchor_exclude?: string[];
  body_marks?: "demote" | "label";
}
/** A maintainer turns the repository's Markdown files into documents, or off, on its trunk
 *  code namespace; the ingest pass brings the files over, or retires the documents it wrote. */
export async function setCodeRepoDocuments(
  org: string,
  namespace: string,
  option: { enabled: boolean; paths: string[]; link_template: string } & CodeRepoAnchorOptions,
): Promise<CodeRepoSetDocumentsResult> {
  return post<CodeRepoSetDocumentsResult>("/v1/code.repo.set_documents", { org, namespace, ...option });
}

/** A maintainer indexes another branch of a repository they maintain. */
export async function addCodeBranch(org: string, namespace: string, branch: string): Promise<CodeRepoAddResult> {
  return post<CodeRepoAddResult>("/v1/code.repo.add_branch", { org, namespace, branch });
}

export interface CodeWorkerStatus {
  enabled: boolean;
  interval_seconds: number;
  last_run_at: string;
  last_duration_ms: number;
  consecutive_failures: number;
  total_runs: number;
  last_error: string;
}

/** One compiler tier of a repository — the producer, the code_index_state key it
 *  advances, and where that stands against the tip. `primary` is the tier the entry is
 *  configured for. */
export interface CodeCompilerTier {
  producer: string;
  tool: string;
  label: string;
  watermark_key: string;
  commit: string;
  lag: number;
  updated_at: string;
  primary: boolean;
  workers: string[];
  note: string;
}

export interface CodeIndexStatus extends Omit<CodeRepoSummary, "indexed_at"> {
  scip_commit: string;
  scip_commit_py: string;
  /** Every compiler tier, the primary first; [] renders as "not configured" on the Health tab. */
  compiler_tiers: CodeCompilerTier[];
  pr_cursor: string;
  last_refresh_detail: string;
  /** Deployment-level read rule (LOOM_CODE_ORG_READABLE): when true, every
   *  org principal reads this entry regardless of namespace visibility. */
  org_readable?: boolean;
  path_prefixes: string[];
  state: Record<string, { value: string; detail: string; updated_at: string }>;
  workers: Record<string, CodeWorkerStatus>;
}

export async function codeRefresh(
  id: CodeId,
): Promise<{ triggered: boolean; already_running: boolean; head_before: string; head_after: string }> {
  return post("/v1/code.refresh", { ...id, agent: "loom-ui", wait: false });
}

/** POST /v1/code.reindex (ADMIN): move the index's git watermark to `gitHead`; the ingest
 *  worker indexes the commits after it again. */
export async function codeReindex(id: CodeId, gitHead: string): Promise<{ previous_head: string; new_head: string }> {
  return post("/v1/code.reindex", { ...id, agent: "loom-ui", git_head: gitHead });
}

export interface CodeUnit {
  unit_id: string;
  path: string;
  start_line: number;
  end_line: number;
  symbol: string;
  kind: string;
  signature: string;
  body: string;
  elided: boolean;
  description: string;
  tier: string;
  score: number;
  churn: number;
  amp: number;
  tested: boolean;
}

export interface CodeSearchResult {
  results: CodeUnit[];
  route: string;
  abstain: boolean;
  abstain_reason: string;
  retrieval_risk: "low" | "medium" | "high" | "abstain";
  retrieval_confidence: number;
  tokens_returned: number;
  trace_run_id?: string;
  abstain_code?: "" | "no_match" | "below_threshold" | "low_calibrated_confidence" | "not_covered";
  as_of?: CodeAsOf;
  /** Warning when embedding coverage or unavailable retrieval limits the results. */
  note?: string;
}

export async function codeSearch(
  id: CodeId,
  query: string,
  opts: { top_k?: number; path_prefix?: string } = {},
): Promise<CodeSearchResult> {
  return post<CodeSearchResult>("/v1/code.search", {
    ...id,
    query,
    top_k: opts.top_k ?? 10,
    path_prefix: opts.path_prefix ?? "",
    include_lessons: false,
  });
}

export interface CodeSymbolResult {
  definitions: CodeUnit[];
  ambiguous: boolean;
  candidates: Array<Record<string, unknown>>;
  tokens_returned: number;
}

export async function codeSymbol(id: CodeId, name: string): Promise<CodeSymbolResult> {
  return post<CodeSymbolResult>("/v1/code.symbol", {
    ...id,
    name,
    include_body: true,
    include_history: true,
    include_examples: false,
    include_lessons: false,
    lead: false,
  });
}

export interface CodeEdge {
  edge_kind: string;
  from_symbol: string;
  to_symbol: string;
  from_symbol_id: string;
  to_symbol_id: string;
  path: string;
  line?: number;
}

export interface CodeEdgesResult {
  edges: CodeEdge[];
  seed_symbols: string[];
  truncated: boolean;
}

export async function codeCallers(id: CodeId, name: string, depth = 1): Promise<CodeEdgesResult> {
  return post<CodeEdgesResult>("/v1/code.callers", {
    ...id,
    name,
    depth,
    max_nodes: 100,
    include_lessons: false,
  });
}

export async function codeCallees(id: CodeId, name: string): Promise<CodeEdgesResult> {
  return post<CodeEdgesResult>("/v1/code.callees", {
    ...id,
    name,
    depth: 1,
    max_nodes: 100,
    include_lessons: false,
  });
}

export interface CodeDiagramNode {
  id: string;
  label: string;
  path: string;
  line: number;
  symbol_id: string;
  touched: boolean;
}

export interface CodeDiagram {
  summary: string;
  as_of: string;
  tier: string;
  epistemic: string;
  causes: string[];
  mermaid: string;
  nodes: number;
  edges: number;
  truncated: boolean;
  omitted_nodes: number;
  omitted_edges: number;
  node_index: CodeDiagramNode[];
  // change: "path:line" of each run of changed lines no symbol holds.
  unplaced: string[];
  cached: boolean;
  trace_run_id: string;
}

// A pull request merged inside the indexed commit or open; a definition's unit_id, or its
// path:line when the unit has no id (a code.symbol form).
export type CodeDiagramAsk =
  | { kind: "change"; pr_number: number }
  | { kind: "calls"; symbol_id: string }
  | { kind: "calls"; name: string };

// The dashboard sends no max_nodes, max_edges, depth or direction: the server's defaults are
// the reviewer's view.
export async function codeDiagram(id: CodeId, ask: CodeDiagramAsk, opts: RequestOpts = {}): Promise<CodeDiagram> {
  return post<CodeDiagram>("/v1/code.diagram", { ...id, ...ask }, opts.signal);
}

export async function codeMap(
  id: CodeId,
  opts: { token_budget?: number; module_prefix?: string } = {},
): Promise<{ map: string; tokens_used: number; commit_sha: string }> {
  return post("/v1/code.map", {
    ...id,
    token_budget: opts.token_budget,
    module_prefix: opts.module_prefix ?? "",
  });
}

export interface CodeLanguageCoverage {
  lang: string;
  // compiler | fast | text_search_only; "" for the chunks outside the indexed files. A server a
  // release behind sends none.
  tier?: string;
  files: number;
  files_errored: number;
  files_first_at: string;
  files_last_at: string;
  chunks: number;
  chunks_embedded: number;
  chunks_described: number;
  chunks_last_at: string;
  symbols_treesitter: number;
  symbols_treesitter_last_at: string;
  symbols_scip: number;
  symbols_scip_last_at: string;
}

/**
 * A source language no parser reads: search and grep find it, and no symbol or caller does
 * unless a compiler tier's upload gave it some (`tier` compiler: Scala, through the JVM tier).
 */
export interface CodeTextLanguage {
  // "Dart", or "C# (not re-read yet)" for the rows a language the server now parses still holds as text.
  name: string;
  extensions: string[];
  files: number;
  // text_search_only | compiler
  tier: string;
  // The operator command that re-reads a language not re-read yet; "" otherwise.
  next_step: string;
}

export interface CodeCoverage {
  org: string;
  namespace: string;
  as_of_commit: string;
  languages: CodeLanguageCoverage[];
  // Most files first. A server a release behind sends none.
  text_languages?: CodeTextLanguage[];
  tiers: Array<{ tier: string; edges: number; edges_last_at: string }>;
  gaps?: {
    functions_scanned: number;
    functions_uncalled: number;
    uncalled_share: number;
    source_files: number;
    source_files_untested: number;
    untested_share: number;
    code_files: number;
    code_files_no_symbols: number;
    no_symbols_share: number;
  } | null;
  pr_history_from: string;
  pr_history_to: string;
  pr_history_last_fetch_at: string;
  pr_history_enabled: boolean;
  pr_history_auth?: "token" | "anonymous" | "";
  context_packs_last_at: string;
  summaries_last_at: string;
}

export interface CodeIndexErrorRow {
  path: string;
  lang: string;
  error: string;
  indexed_commit: string;
  at: string;
}
export async function codeIndexErrors(
  id: CodeId,
  limit = 100,
  opts: RequestOpts = {},
): Promise<{ rows: CodeIndexErrorRow[]; total: number }> {
  return post("/v1/code.index_errors", { ...id, limit }, opts.signal);
}

export interface CodeRecentCommitRow {
  commit: string;
  subject: string;
  committed_at: string;
  ingested_at: string;
  files: number;
  pr_number: number;
}
export async function codeRecentCommits(
  id: CodeId,
  limit = 20,
  opts: RequestOpts = {},
): Promise<{ rows: CodeRecentCommitRow[] }> {
  return post("/v1/code.recent_commits", { ...id, limit }, opts.signal);
}

/** Provenance + freshness attached to every search/symbol/grep answer. */
export interface CodeAsOf {
  branch?: string;
  commit?: string;
  indexed_at?: string;
  /** first-parent commits the index trails the fetched tip by; -1 unknown */
  lag_commits?: number;
  /** lag_commits > LOOM_CODE_STALE_AFTER_COMMITS */
  stale?: boolean;
}

export async function codeCoverage(id: CodeId, opts: RequestOpts = {}): Promise<CodeCoverage> {
  return post<CodeCoverage>("/v1/code.coverage", id, opts.signal);
}

export interface CodeContextPackRow {
  pr_number: number;
  merge_commit_sha: string;
  pack_tokens: number;
  created_at: string;
  title: string;
  author: string;
  merged_at: string;
}

export async function listCodeContextPacks(
  id: CodeId,
  opts: { limit?: number; offset?: number; pr_number?: number } & RequestOpts = {},
): Promise<{ rows: CodeContextPackRow[]; total: number }> {
  return post(
    "/v1/code.context_packs",
    {
      ...id,
      limit: opts.limit ?? 50,
      offset: opts.offset ?? 0,
      pr_number: opts.pr_number ?? 0,
    },
    opts.signal,
  );
}

export async function codeContextPack(
  id: CodeId,
  pr_number: number,
  token_budget?: number,
): Promise<{ context: string; tokens_used: number; source: "precomputed" | "orientation"; merge_commit_sha: string }> {
  return post("/v1/code.context_pack", {
    ...id,
    pr_number,
    token_budget,
  });
}

// ---------------------------------------------------------------------------
// Catch up, why a line exists and the review brief, as the Repositories page reads them
// (server/code/api/models_history.py, models_review.py; LinkedRun in
// server/tasks/api/models_run.py). Keys the server leaves out (None) are absent, never
// null; a field a server a release behind does not send is optional and reads as no value.
// ---------------------------------------------------------------------------

/** `code.catch_up`'s largest `limit`: one page of pull requests. */
export const CATCH_UP_MAX_LIMIT = 200;
/** The most lines `code.why` reads from `start_line`; a wider range is cut there. */
export const CODE_WHY_MAX_LINES = 400;

/** CodeDecisionRef: a decision or constraint a code answer cites, linked to a file (`path`)
 *  or recorded by a linked run (`run`). */
export interface CodeDecisionRef {
  memory_key: string;
  namespace: string;
  kind: "decision" | "constraint";
  line: string;
  via: "path" | "run";
  run_id: string;
}

/** LinkedRequirement: a linked run's requirement; `text` only on a run the caller reads. */
export interface LinkedRequirement {
  id: string;
  covered: boolean;
  text?: string;
}

/** LinkedRun: a run linked to a pull request or a direct push. A presence-only run (in a
 *  namespace the caller does not read) carries its person, client, start, outcome, link,
 *  checks and requirement coverage, and never its agent, goal, summary, requirement text or
 *  decisions. */
export interface LinkedRun {
  run_id: string;
  namespace: string;
  pr_number?: number;
  agent?: string;
  client: string;
  started_by: string;
  started_at: string;
  outcome: string;
  presence_only: boolean;
  link_source: string;
  goal?: string;
  summary?: RunSummaryWire;
  requirements?: LinkedRequirement[];
  checks?: CheckSummary[];
  decisions?: RunDecision[];
}

export interface CatchUpPR {
  pr_number: number;
  title: string;
  author: string;
  merged_at: string;
  url: string;
  headline: string;
  brief_stored: boolean;
  callers_changed: { symbol: string; path: string; fan_in: number }[];
  runs: LinkedRun[];
  runs_left_out?: number;
  decisions: CodeDecisionRef[];
  checks: { passed: number; failed: number; names: string[] };
}

export type CatchUpRememberCause =
  | ""
  | "not_requested"
  | "receipts_off"
  | "replicas_behind"
  | "nothing_returned"
  | "already_past"
  | "write_failed";

export interface CatchUpResponse {
  since_resolved: "receipt" | "date" | "commit" | "default";
  since_at: string;
  until_at: string;
  coverage: { pr_history: "on" | "off"; indexed: boolean; pr_history_from: string; receipts?: "on" | "off" };
  groups: { module: string; prs: CatchUpPR[] }[];
  truncated: boolean;
  next_since: string;
  remembered: boolean;
  remember_cause: CatchUpRememberCause;
  causes?: string[];
}

/** What a catch-up reads: a file (`path`), a folder (`prefix`, with its trailing `/`) or the
 *  files that define a symbol. */
export type CatchUpScope = { kind: "path" | "prefix" | "symbol"; value: string };

/** POST /v1/code.catch_up. A read moves no position: only `remember: true` keeps the newest
 *  pull request listed as the caller's position on the scope. */
export async function codeCatchUp(
  id: CodeId,
  q: { scope: CatchUpScope; since: string; until?: string; remember?: boolean; limit?: number },
  signal?: AbortSignal,
): Promise<CatchUpResponse> {
  return post<CatchUpResponse>(
    "/v1/code.catch_up",
    {
      ...id,
      [q.scope.kind]: q.scope.value,
      since: q.since,
      until: q.until ?? "",
      remember: q.remember ?? false,
      limit: q.limit ?? CATCH_UP_MAX_LIMIT,
    },
    signal,
  );
}

export interface CodeWhyPr {
  pr_number: number;
  title: string;
  author: string;
  merged_at: string;
  url: string;
  lines_blamed: number;
  merge_sha: string;
}

export interface CodeWhyResponse {
  verdict: "found" | "no_readable_run" | "unknown";
  causes: string[];
  prs: CodeWhyPr[];
  runs: LinkedRun[];
  related_decisions: CodeDecisionRef[];
  /** Where the lines are at the indexed head when the head moved them; `{}` otherwise. */
  mapped?: { from_commit?: string; to_commit?: string; path?: string; start_line?: number; end_line?: number };
  pr_history_from?: string;
}

/** POST /v1/code.why: the merged pull requests that last changed the lines, the runs that
 *  made them and the decisions linked to the file. A range past `CODE_WHY_MAX_LINES` is cut
 *  here, as the server would cut it. */
export async function codeWhy(
  id: CodeId,
  q: { path: string; startLine: number; endLine: number; atCommit?: string },
  signal?: AbortSignal,
): Promise<CodeWhyResponse> {
  return post<CodeWhyResponse>(
    "/v1/code.why",
    {
      ...id,
      path: q.path,
      start_line: q.startLine,
      end_line: Math.min(Math.max(q.endLine, q.startLine), q.startLine + CODE_WHY_MAX_LINES - 1),
      at_commit: q.atCommit ?? "",
    },
    signal,
  );
}

/** One step of a review brief in reading order (`sections.symbols.steps`). `end_line` 0 is
 *  not known; a test file's step has no name and no line. */
export interface ReadingStep {
  step: number;
  kind: "symbol" | "test";
  qualified_name: string;
  path: string;
  start_line: number;
  end_line: number;
  role: "entry" | "callee" | "test";
  depth: number;
  called_by: string[];
  decisions: CodeDecisionRef[];
  conventions: { rule: string; verdict: string; line: string }[];
}

export interface ReviewBriefSection {
  rows?: Record<string, unknown>[];
  order?: "stored" | "reading";
  steps?: ReadingStep[];
  reading_causes?: string[];
}

export interface ReviewBriefResponse {
  verdict: string;
  verdict_causes: string[];
  pr_number: number;
  merge_sha: string;
  source: "precomputed" | "built" | "built_from_mirror" | "missing";
  overlay?: boolean;
  overlay_note?: string;
  overlay_head_sha?: string;
  order?: "stored" | "reading";
  sections: Record<string, ReviewBriefSection>;
  runs?: LinkedRun[];
  ignored_args?: string[];
  /** `<part>: <cause>` for each part the answer could not read (`code.review_brief:
   *  runs_unread` when the linked runs are not listed). */
  degraded?: string[];
}

/** POST /v1/code.review_brief for a person reading a pull request: its paths and symbols, the
 *  symbols in reading order, and the runs linked to it. The op is gated on the body's code
 *  namespace, so the target is the namespace and never a repository. */
export async function reviewBrief(
  org: string,
  target: { namespace: string },
  q: { prNumber: number; open: boolean },
  signal?: AbortSignal,
): Promise<ReviewBriefResponse> {
  return post<ReviewBriefResponse>(
    "/v1/code.review_brief",
    { org, ...target, pr_number: q.prNumber, open: q.open, order: "reading", tier: "trivial" },
    signal,
  );
}
