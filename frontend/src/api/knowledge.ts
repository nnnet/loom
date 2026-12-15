// The API client is split by plane behind the `api.ts` barrel, so a view's client rides
// in that view's chunk and the shell evaluates only the functions it calls. Importers
// still import from `api.ts`.
import { LONG_CALL_MS, getResponse, post, postFile } from "../api";
import type { Coverage, Identity, KnowledgeInspection, RequestOpts } from "../api";
import type { Draft, OpenDraft } from "./documentDrafts";
import { ApiError } from "../lib/errors";
import type { Locator } from "../lib/locator";

// ===== Knowledge =====

export interface KnowledgeEntry {
  /** Where the document is: the namespace read, or one of the other namespaces a read named.
   *  A server that predates reading several places may leave it out. */
  namespace?: string;
  source_uri: string;
  title: string;
  /** User-supplied summary. Rendered as a 2-line excerpt in the Library
   *  list, and stored in each chunk's context (embedded and lexically scored). */
  description?: string;
  tags: string[];
  ingested_at: string;
  chunk_count: number;
  superseded: boolean;
  /** Whether an active legal hold preserves the document, with the holds that do: answered
   *  to a namespace admin alone. */
  on_hold?: boolean;
  hold_ids?: string[];
  /** True when the original uploaded file was preserved and is
   *  downloadable. False for plain-text uploads. */
  has_blob?: boolean;
  blob_size?: number;
  blob_content_type?: string;
  original_filename?: string;
  /** First ~200 chars of extracted text — UI snippet. */
  content_preview?: string;
  /** The https link to where the document came from, and when its source last changed
   *  (ISO 8601, UTC). One the document has comes with its row, named in `fields` or not;
   *  absent or null for a document without one, and from a server that serves neither. */
  source_link?: string | null;
  source_modified_at?: string | null;
  // Living documents: each rides when set, named in `fields` or not; a server that predates
  // them sends none.
  /** Where the document's text is changed. */
  text_owner?: TextOwner | null;
  /** The open marks, the document level first, then by section order. */
  marks?: MarkOut[];
  /** The repositories (ids) whose code the document's sections track. */
  tracks_code_in?: string[];
  /** With `stale` or `mine`: the steward and the account that should act; "" for nobody. */
  steward?: string | null;
  responsible?: string | null;
  /** How many anchor warnings the document's latest parse record holds. */
  anchor_warnings?: number;
  /** Hidden text: whether the extraction checked the file (null for text no extraction
   *  checks), whether it holds a passage its original hid, who chose which passages agents
   *  read, and whether a passage arrived since. Absent from a server that serves none. */
  hidden_checked?: boolean | null;
  holds_hidden_text?: boolean;
  hidden_reviewed_by?: string;
  hidden_new_since_review?: boolean;
  /** The live document that replaces this one, as the caller may know of it. */
  replaced_by?: ReplacedByOut | null;
  /** The frontmatter properties; null while this revision is not parsed yet. */
  properties?: Record<string, string> | null;
  /** On a protected document only, named in `fields` or not: who protected it one by one
   *  and when, and the prefix of its place that covers it (null for none, "" for every
   *  document there). */
  protected?: boolean | null;
  protected_by?: string | null;
  protected_at?: string | null;
  protected_prefix?: string | null;
  /** For a writer of its namespace, the agents' drafts of the document that wait for
   *  review, without their text; absent when none waits or the caller does not write there. */
  open_drafts?: OpenDraft[] | null;
  // A row of `deletedOnly`: never named in `fields` (a server a release behind refuses
  // a name it does not know). Absent from a live document's row.
  /** When it was deleted (UTC). */
  deleted_at?: string | null;
  /** Why: "" when nothing recorded says. */
  deleted_reason?: DeletedReason;
  /** The source the reason names, for `excluded`, `source_retired`, `store_retired` and
   *  `copy_expired`. */
  deleted_source?: string;
  /** Who deleted, moved or excluded it, answered to the namespace's writers. */
  deleted_by?: string;
  /** Decisions the cascade retired for it, and those a restore now brings back (by
   *  `decisions_restorable_until`, their memory ids in `decisions_restorable_ids`). */
  decisions_retired?: number;
  decisions_restorable?: number;
  decisions_restorable_until?: string | null;
  decisions_restorable_ids?: string[];
}

/** Why a deleted document was deleted (`knowledge.list` `deleted_only`). */
export type DeletedReason = "" | "person" | "moved" | "excluded" | "source_retired" | "store_retired" | "copy_expired";

export interface KnowledgeListResponse {
  rows: KnowledgeEntry[];
  next_cursor: string | null;
  /** The request fields the server did not know (a build a release behind names `namespaces`). */
  ignored_args?: string[];
  /** The check state of each repository the rows name and, with `stale`, of each one the
   *  places' documents describe: answered with no rows too. */
  checked?: CheckStateOut[];
  /** With `mine`, when nothing listed is the caller's to act on: why. */
  mine_note?: string;
  /** With `has_open_draft` or `my_drafts`: the drafts of the listed places, a new
   *  document's too, which no row lists. */
  drafts?: Draft[] | null;
}

// ===== Living documents (server/knowledge/api/models_anchors.py) =====

/** How a list counts a mark (`MarkOut.trust`): `back` is counted nowhere. */
export type TrustClass = "possibly_stale" | "code_changed_body" | "code_moved" | "back";

/** Where the document's text is changed. */
export interface TextOwner {
  kind: "loom" | "repository" | "source" | "file";
  repo?: string;
  /** The repository's display name (its trunk code namespace), the file's path and link. */
  repo_name?: string;
  repo_path?: string;
  link?: string;
  source_name?: string;
  source_link?: string;
}

/** One document a page was built from. An unreadable one names nothing: no namespace,
 *  address, title or revision. */
export interface DerivedFromOut {
  readable: boolean;
  state: "live" | "revised" | "deleted" | "gone" | "returned";
  namespace?: string;
  source_uri?: string;
  title?: string;
  /** The revision the page was built from. */
  revision?: number;
  /** The source's revision now (revised, returned), or its last one (deleted). */
  revision_now?: number;
}

/** One live document built from this one, which the caller reads. */
export interface DerivedIntoOut {
  namespace: string;
  source_uri: string;
  title: string;
  /** The revision of this document it was built from. */
  revision: number;
  state: "live" | "revised" | "deleted";
}

/** The live document that replaces this one; an unreadable one names nothing. */
export interface ReplacedByOut {
  readable: boolean;
  namespace?: string;
  source_uri?: string;
  title?: string;
}

/** One document this one replaces, declared by a write's `replaces` field or the
 *  frontmatter; an unreadable one names nothing. */
export interface ReplacesOut {
  readable: boolean;
  declared_by: "field" | "frontmatter";
  namespace?: string;
  source_uri?: string;
  title?: string;
  /** False once the replaced document was deleted (a rename). */
  live?: boolean;
}

/** Opens a linked document (a source, a page built from this one, a replacement) in the
 *  Library, by its address and namespace. */
export type OpenDocument = (sourceUri: string, namespace: string) => void;

/** A frontmatter `replaces` or `supersedes` entry stored but not linked. */
export interface LinkWarningOut {
  code: "replaces_unknown" | "bad_syntax" | "limit_exceeded";
  key: "replaces" | "supersedes";
  declared: string;
  detail?: string;
  /** The sentence to show, worded by the server. */
  message: string;
}

/** Where the code is, or was. */
export interface PlaceOut {
  path: string;
  name?: string;
  start_line?: number;
  end_line?: number;
}

/** How a mark or one of its parts closed. */
export interface CloseOut {
  at: string;
  how: string;
  by: string;
  by_kind: "person" | "agent" | "worker" | "";
  by_channel?: string;
  note?: string;
  revision?: number;
  commit?: string;
  commit_author?: string;
}

/** One anchor of a mark. */
export interface PartOut {
  key: string;
  kind: "symbol" | "file" | "glob" | "derived_from" | "decision";
  channel?: "frontmatter" | "inline" | "automatic" | "";
  declared?: string;
  /** The frontmatter key that declared it; "" otherwise. */
  declared_in?: string;
  state: string;
  repo?: string;
  change_readable?: boolean;
  change_kind?: "" | "signature" | "body";
  latest_commit?: string;
  latest_author?: string;
  place?: PlaceOut | null;
  /** Where the code was when the part opened. */
  was?: PlaceOut | null;
  opened_at: string;
  returned_at?: string | null;
  closed?: CloseOut | null;
  /** A built-from part's source; null for a code part. */
  source?: DerivedFromOut | null;
  /** A decision part's decision; null for another part. */
  decision?: DecisionPartOut | null;
}

/** The decision of a decision part, as the caller may know of it: with `readable` false
 *  every other field is empty. A confirm sends `version_now` as `seen_decision.version`. */
export interface DecisionPartOut {
  readable: boolean;
  namespace?: string;
  key?: string;
  version_now?: number;
}

/** One stale episode of one section for one cause. */
export interface MarkOut {
  mark_id: string;
  cause: "code" | "source" | "decision";
  /** The section's address; "" for the document level. */
  section: string;
  section_path?: string[];
  state: string;
  demotes: boolean;
  sorts_last: boolean;
  repos?: string[];
  change_readable: boolean;
  first_commit?: string;
  latest_commit?: string;
  latest_commit_author?: string;
  since: string;
  changed_at: string;
  parts?: PartOut[];
  /** What changed and where to fix the text, worded by the server. */
  note?: string;
  trust?: TrustClass;
  /** Who can check a change the caller cannot read, worded by the server. */
  cannot_check_note?: string;
  /** knowledge.get only: the first line of the section's heading; 0 for the document level. */
  line?: number;
  /** In a history: how the mark closed; null while open. */
  closed?: CloseOut | null;
}

/** One repository's check: whether the marks follow its code, and why not. */
export interface CheckStateOut {
  repo: string;
  state: "checked" | "behind" | "failing" | "backfilling" | "not_checked";
  reason?: string;
  reason_text?: string;
  name?: string;
  code_namespace?: string;
  checked_commit?: string;
  documents_off?: boolean;
  /** The state in one line, worded by the server. */
  note?: string;
}

/** What one confirm entry did. */
export interface ConfirmResultOut {
  index: number;
  section: string;
  mark_id?: string;
  /** `skipped`: another entry conflicted, so nothing of the call was written. */
  result: "cleared" | "conflict" | "not_open" | "skipped";
  latest_commit?: string;
}

/** One confirm entry: a section at the commit read, or a built-from page's changed source at
 *  the revision read, or a decision the document rests on at the version read, or the mark
 *  whose sources are no longer available (after its `seen_source` entries). */
export interface ConfirmIn {
  section: string;
  seen_commit?: string;
  seen_source?: { namespace: string; source_uri: string; revision: number; deleted: boolean };
  seen_decision?: { namespace: string; key: string; version: number };
  mark_id?: string;
}

/** What `knowledge.update_metadata` answers the living-documents views. */
export interface MetadataAnswer extends DocumentWriteAnswer {
  ignored_args?: string[];
}

export interface ConfirmAnswer extends MetadataAnswer {
  /** An entry's `conflict`: its section's code changed again since the commit it named,
   *  which `note` words; nothing of the call was written. */
  confirm_results?: ConfirmResultOut[];
}

/** One anchor of a document (`knowledge.outline`). The code details are blank for a caller
 *  who cannot read the repository (`code_details` false). */
export interface AnchorOut {
  anchor_key: string;
  section: string;
  channel: "frontmatter" | "inline" | "automatic";
  kind: "symbol" | "file" | "glob";
  declared: string;
  state: string;
  tracks: boolean;
  coverage_only?: "" | "glob" | "file_no_names" | "auto_off";
  code_details?: boolean;
  path?: string;
  name?: string;
  start_line?: number;
  end_line?: number;
  anchored_commit?: string;
}

export interface AnchorWarningOut {
  code: string;
  declared?: string;
  section?: string;
  /** What is wrong, in one sentence. */
  text?: string;
}

/** The anchors of one document, as `knowledge.outline` serves them. */
export interface DocumentAnchors {
  found: boolean;
  sections?: { anchors?: AnchorOut[] }[];
  document_anchors?: AnchorOut[];
  anchor_warnings?: AnchorWarningOut[];
  anchors_current?: boolean;
  automatic?: { allowed: boolean; off_by?: string; excluded_by?: string } | null;
}

/** A prefix under which only a person changes a document; "" covers every document. */
export interface ProtectedPrefix {
  prefix: string;
  set_by: string;
  set_at: string | null;
}

export type DocumentReview = "off" | "agent_drafts";

/** A place's rules for its documents (`namespace.get`'s `document_rules`); mirrors
 *  `server/knowledge/api/models_anchors.py::DocumentRulesOut`. */
export interface DocumentRulesOut {
  namespace: string;
  /** The repository id its documents describe when they name none; "" for none. */
  document_repo: string;
  /** That repository's owner/name, for a caller who reads it. */
  document_repo_name?: string;
  /** The repository as the administrator wrote it (a URL as host/owner/name). */
  document_repo_ref?: string;
  document_auto_anchors: boolean;
  protected_prefixes: ProtectedPrefix[];
  /** Whether agents' text writes to published documents are held as drafts for a person. */
  document_review: DocumentReview;
  review_set_by?: string;
  review_set_at?: string | null;
  updated_by?: string;
  updated_at?: string | null;
}

/** One UTC day of a repository's open code marks. */
export interface MarkTrendDay {
  day: string;
  open: number;
  raised: number;
  cleared: number;
}

/** One repository the namespace's documents describe that the caller reads. */
export interface RepoAnchorTotals {
  repo: string;
  checked: CheckStateOut;
  open_marks?: number | null;
  trend?: MarkTrendDay[];
}

export async function listKnowledge(
  id: Pick<Identity, "org" | "namespace">,
  opts: {
    tags?: string[];
    include_superseded?: boolean;
    limit?: number;
    cursor?: string;
    fields?: string[];
    /** Only documents whose source_uri starts with one of these. */
    uriPrefix?: string[];
    /** Also the documents of these namespaces, each read-checked. */
    namespaces?: string[];
    /** Newest first by upload (`ingested`, the default) or by the document's date at its
     *  source (`recent`); a cursor continues only in the order it was made in. */
    order?: "ingested" | "recent" | "stale_since";
    /** Only documents dated at or after `since` and at or before `until` (ISO 8601 with an
     *  offset), by the date at the source, else the upload time. */
    since?: string;
    until?: string;
    /** Leave out the documents carrying any one of these tags, as written. */
    tagsNone?: string[];
    /** Only documents with an open mark; with `repo`, the stale sections of that repository;
     *  with `cause`, only the marks of that cause. */
    stale?: boolean;
    repo?: string;
    cause?: MarkOut["cause"];
    /** Only documents that rest on this decision: `decision:<hex>` (the list's namespace),
     *  `<namespace>/decision:<hex>` or `memory:<namespace>/decision:<hex>`. */
    rests_on?: string;
    /** Only documents the caller is responsible for. */
    mine?: boolean;
    /** Only the documents holding a passage their original hid. */
    holdsHiddenText?: boolean;
    /** Only documents whose frontmatter property equals the value, for every pair. */
    propertyEquals?: Record<string, string>;
    /** Leave out the documents a live document replaces. */
    excludeReplaced?: boolean;
    /** Only protected documents: one by one, or under a protected prefix. */
    protected?: boolean;
    /** Only documents with a draft waiting for review (writers of their place). */
    has_open_draft?: boolean;
    /** The place's deleted documents a restore can still bring back, newest deletion
     *  first; with `uriPrefix`, `limit` and `cursor` only. */
    deletedOnly?: boolean;
  } & RequestOpts = {},
): Promise<KnowledgeListResponse> {
  const body: Record<string, unknown> = {
    org: id.org,
    namespace: id.namespace,
    ...(opts.namespaces?.length ? { namespaces: opts.namespaces } : {}),
    tags: opts.tags || [],
    // Two or more must all match (a build that predates `tags_every` matches any one).
    ...((opts.tags?.length ?? 0) > 1 ? { tags_every: true } : {}),
    // A build that predates `tags_none` lists those documents too and names the field in
    // `ignored_args`.
    ...(opts.tagsNone?.length ? { tags_none: opts.tagsNone } : {}),
    include_superseded: opts.include_superseded || false,
    limit: opts.limit || 100,
    ...(opts.uriPrefix?.length ? { uri_prefix: opts.uriPrefix } : {}),
    // The default order is sent as no key: the request a build without `order` reads.
    ...(opts.order && opts.order !== "ingested" ? { order: opts.order } : {}),
    ...(opts.since ? { since: opts.since } : {}),
    ...(opts.until ? { until: opts.until } : {}),
    // The fields the caller reads; unset, every field.
    ...(opts.fields ? { fields: opts.fields } : {}),
    // Each is sent only when set: a build that predates it names it in `ignored_args`.
    ...(opts.stale ? { stale: true } : {}),
    ...(opts.repo ? { repo: opts.repo } : {}),
    ...(opts.cause ? { cause: opts.cause } : {}),
    ...(opts.rests_on ? { rests_on: opts.rests_on } : {}),
    ...(opts.mine ? { mine: true } : {}),
    // A build that predates it lists every document and names it in `ignored_args`.
    ...(opts.holdsHiddenText ? { holds_hidden_text: true } : {}),
    ...(opts.propertyEquals && Object.keys(opts.propertyEquals).length ? { property_equals: opts.propertyEquals } : {}),
    ...(opts.excludeReplaced ? { exclude_replaced: true } : {}),
    ...(opts.protected ? { protected: true } : {}),
    ...(opts.has_open_draft ? { has_open_draft: true } : {}),
  };
  if (opts.cursor) body["cursor"] = opts.cursor;
  // The deleted documents take none of the live list's filters: the body names only what
  // combines with `deleted_only`.
  if (opts.deletedOnly) {
    const { org, namespace, limit, uri_prefix, cursor } = body;
    return post<KnowledgeListResponse>(
      "/v1/knowledge.list",
      {
        org,
        namespace,
        limit,
        deleted_only: true,
        ...(uri_prefix ? { uri_prefix } : {}),
        ...(cursor ? { cursor } : {}),
      },
      opts.signal,
    );
  }
  return post<KnowledgeListResponse>("/v1/knowledge.list", body, opts.signal);
}

/** The live document a guarded write found in place of the revision it named. */
export interface DocumentCurrent {
  /** 0 when no document is live at the address. */
  revision: number;
  content_sha256: string;
  /** Who wrote that revision: `human:…` a person, `process:…` an agent, `worker:…` Loom
   *  itself; "" when the row records no writer. */
  actor: string;
  /** When that revision's text was written; null when no document is live. */
  written_at: string | null;
}

/** What a document write says it did. A server a release behind sends none of it. */
export interface DocumentWriteAnswer {
  outcome?: "published" | "unchanged" | "conflict" | "deleted" | "updated" | null;
  /** The live revision after the call. */
  revision?: number | null;
  /** With `conflict`: the live document, which the write left as it was. */
  current?: DocumentCurrent | null;
  /** A text write's sentence on why it stored nothing; "" otherwise. */
  note?: string;
}

/** Store only over this live revision: 0 only when no document is live, unset over any. */
export interface RevisionGuard {
  expected_revision?: number;
}

/** The guard as the request carries it: no key when unset, the request an unguarded
 *  write sends. */
export function guardOf(guard: RevisionGuard): RevisionGuard {
  return guard.expected_revision === undefined ? {} : { expected_revision: guard.expected_revision };
}

/** A live document's revision, when its text was written, and its title and tags: a write
 *  of its text renews `ingested_at`, an edit of its details keeps it. */
export interface LiveRevision {
  revision: number;
  ingested_at: string;
  title: string;
  tags: string[];
}

/** What a read of the live document, `d`, says of its revision. */
export function liveOf(d: KnowledgeDocument): LiveRevision {
  return { revision: d.revision ?? 0, ingested_at: d.ingested_at ?? "", title: d.title ?? "", tags: d.tags ?? [] };
}

/** The live revision of the document at `sourceUri`, or null when none is live: a
 *  `knowledge.get` of its first line, so only that line of its text is sent. */
export async function liveRevision(
  id: Pick<Identity, "org" | "namespace">,
  sourceUri: string,
  signal?: AbortSignal,
): Promise<LiveRevision | null> {
  const d = await post<KnowledgeDocument>(
    "/v1/knowledge.get",
    { org: id.org, namespace: id.namespace, source_uri: sourceUri, lines: { start: 1, end: 1 } },
    signal,
  );
  return d.found ? liveOf(d) : null;
}

/** Edit doc-level metadata (title / description / tags) without
 *  re-chunking or re-embedding the body unless `reindex` is set. Without
 *  it, cheap (single doc-row insert). Returns the post-update state so the
 *  caller doesn't need to refetch. */
export async function updateKnowledgeMetadata(
  id: Pick<Identity, "org" | "namespace">,
  source_uri: string,
  patch: {
    title?: string;
    description?: string;
    tags?: string[];
    /** When true, rewrite every chunk with the new title + description in
     *  its context (re-embedded and re-scored by the lexical leg), as a full
     *  content re-upload would, without re-uploading the file. */
    reindex?: boolean;
    /** The hidden passages agents read, by hash; `"all_current"` for every one the
     *  document holds now, `[]` for none. A person's call only. */
    hidden_visible?: string[] | "all_current";
    /** The documents this one replaces (its field-declared list), each an address in its
     *  namespace or `knowledge:<namespace>/<address>`. */
    replaces?: string[];
    /** False keeps the document out of the content checks across later writes; true puts it back. */
    check?: boolean;
  } & RevisionGuard,
): Promise<
  {
    updated: boolean;
    title: string;
    description: string;
    tags: string[];
    chunks_reindexed: number;
    /** The hidden passages agents read after the call, when it sent `hidden_visible`. */
    hidden_visible?: string[] | null;
    /** The request fields the server did not know (a build a release behind). */
    ignored_args?: string[];
  } & DocumentWriteAnswer
> {
  return post("/v1/knowledge.update_metadata", {
    org: id.org,
    namespace: id.namespace,
    source_uri,
    ...(patch.title !== undefined ? { title: patch.title } : {}),
    ...(patch.description !== undefined ? { description: patch.description } : {}),
    ...(patch.tags !== undefined ? { tags: patch.tags } : {}),
    ...(patch.reindex ? { reindex: true } : {}),
    ...(patch.replaces !== undefined ? { replaces: patch.replaces } : {}),
    ...(patch.check !== undefined ? { check: patch.check } : {}),
    ...guardOf(patch),
    ...(patch.hidden_visible !== undefined ? { hidden_visible: patch.hidden_visible } : {}),
  });
}

export async function deleteKnowledge(
  id: Pick<Identity, "org" | "namespace">,
  sourceUri: string,
  guard: RevisionGuard = {},
): Promise<DocumentWriteAnswer> {
  return post<DocumentWriteAnswer>("/v1/knowledge.delete", {
    org: id.org,
    namespace: id.namespace,
    source_uri: sourceUri,
    ...guardOf(guard),
  });
}

export type RestoreRefusal = "not_found" | "live" | "revision_mismatch" | "not_restorable" | "expired" | "purged";

/** What deleted a document for good for privacy (`knowledge.restore`'s `purge_cause`). */
export type PurgeCause = "retention" | "store_deleted" | "rule" | "channel_change" | "optout" | "erasure";

export type KnowledgeRestoreResult = {
  doc_id: string;
  revision: number | null;
  chunks_restored: number;
  original: "kept" | "gone" | "none";
  /** The decisions the cascade retired for the document that came back with it, and those
   *  that did not: replaced since, or retired more than 14 days ago. Absent from a server a
   *  release behind. */
  decisions_restored?: number;
  decisions_not_restored?: { replaced: number; expired: number };
  /** With reason `purged`: what removed it. */
  purge_cause?: PurgeCause | "";
  /** With reason `purged`: when it was purged, or when it was removed while its purge is
   *  still to run (UTC). */
  purged_at?: string | null;
} & ({ restored: true; reason: "" } | { restored: false; reason: RestoreRefusal });

/** Undo a delete: the deleted revision and its chunks are live again, never what an
 *  erasure reached. Taking back a restore that a purging erasure overlapped waits out its
 *  publishers inside the call, so it gets the long-call bound. */
export async function restoreKnowledge(
  id: Pick<Identity, "org" | "namespace">,
  sourceUri: string,
): Promise<KnowledgeRestoreResult> {
  return post(
    "/v1/knowledge.restore",
    { org: id.org, namespace: id.namespace, source_uri: sourceUri },
    AbortSignal.timeout(LONG_CALL_MS),
  );
}

/** Why a document did not move (`knowledge.move`'s `reason`). */
export type MoveRefusal = "not_found" | "exists" | "synced" | "busy" | "erased";

export interface KnowledgeMoveResult {
  source_uri: string;
  moved: boolean;
  reason: "" | MoveRefusal;
}

export interface KnowledgeMoved {
  /** False when the caller cannot add to the place: nothing moved. */
  found: boolean;
  results: KnowledgeMoveResult[];
  /** The failure of a call, after the answers of the calls before it. */
  error?: unknown;
}

// The sources one knowledge.move call takes (its `source_uris` max_length).
export const MOVE_MAX = 50;

/** POST /v1/knowledge.move: the documents go to `to` whole, and are deleted where they were;
 *  sent in calls of at most `MOVE_MAX`, their answers merged. A call that finds the place no
 *  longer writable, or that fails, stops the rest: `found` is false, or `error` is set, with
 *  the answers before it. An aborted `signal` sends no further call. `onCall` runs after
 *  each call with its answers (none for one that failed, which may still have moved some).
 *  It never throws. */
export async function moveKnowledge(
  id: Pick<Identity, "org" | "namespace">,
  to: string,
  sourceUris: string[],
  signal?: AbortSignal,
  onCall?: (results: KnowledgeMoveResult[]) => void,
): Promise<KnowledgeMoved> {
  const results: KnowledgeMoveResult[] = [];
  for (let i = 0; i < sourceUris.length && !signal?.aborted; i += MOVE_MAX) {
    let r: KnowledgeMoved;
    try {
      // Taking back a copy a write or an erasure overtook, or a failed one, waits out its publishers in the call.
      r = await post<KnowledgeMoved>(
        "/v1/knowledge.move",
        { org: id.org, namespace: id.namespace, to_namespace: to, source_uris: sourceUris.slice(i, i + MOVE_MAX) },
        AbortSignal.timeout(LONG_CALL_MS),
      );
    } catch (error) {
      onCall?.([]);
      return { found: true, results, error };
    }
    onCall?.(r.results ?? []);
    if (!r.found) return { found: false, results };
    results.push(...(r.results ?? []));
  }
  return { found: true, results };
}

export interface KnowledgeBulkDeleteResult {
  source_uri: string;
  tombstoned: boolean;
  chunks_tombstoned: number;
  reason: string;
}

export async function bulkDeleteKnowledge(
  id: Pick<Identity, "org" | "namespace">,
  sourceUris: string[],
): Promise<{ results: KnowledgeBulkDeleteResult[]; total_tombstoned: number }> {
  return post("/v1/knowledge.bulk_delete", {
    org: id.org,
    namespace: id.namespace,
    source_uris: sourceUris,
  });
}

export interface KnowledgeDocument {
  found: boolean;
  source_uri: string;
  title?: string | null;
  content?: string | null;
  tags?: string[] | null;
  ingested_at?: string | null;
  superseded?: boolean | null;
  doc_id?: string | null;
  /** The document's revision: 0 for one that has no revision number. */
  revision?: number | null;
  /** For a file Loom extracted: how much of it the text holds. */
  coverage?: KnowledgeCoverage | null;
  /** The hash the server stores for the title and the text; a review sends it back. Absent
   *  from a server that serves none, and null for a document stored without one. */
  content_sha256?: string | null;
  // Only on a read at a record time or of one revision.
  /** `exact`: the document as it is now, unchanged since. `identified`: the passages of
   *  then under `passages`, with today's title and tags. */
  as_recorded?: "" | "exact" | "identified";
  passages?: DocumentPassage[] | null;
  /** When the ingestion answered was recorded, and when it was retired. */
  recorded_at?: string | null;
  superseded_at?: string | null;
  since?: "current" | "changed" | "deleted" | null;
  /** Restored after the time asked with no recorded delete time: it may have been
   *  deleted then. */
  restored_since?: boolean;
  history_coverage?: Coverage | null;
  // Living documents: null on a read at a record time or of one revision.
  text_owner?: TextOwner | null;
  /** How to change this document, worded by the server. */
  write_note?: string | null;
  /** Every open mark, the document level first, then by section order. */
  stale_sections?: MarkOut[] | null;
  /** The documents it was built from, each with its state now; null when not read. */
  derived_from?: DerivedFromOut[] | null;
  /** The live document that replaces it; also on `found: false` for a renamed address. */
  replaced_by?: ReplacedByOut | null;
  /** The documents it replaces; null when not read. */
  replaces?: ReplacesOut[] | null;
  /** The frontmatter properties of the revision read; null for a copy of a source and on
   *  a read of the past that returns no text. */
  properties?: Record<string, string> | null;
  /** With `include_hidden`: each passage the original hid, with its offsets in `content`. */
  hidden_passages?: HiddenPassage[];
  /** To a writer of its namespace, every author's drafts of the document from the last 30
   *  days, open first, without their text; null to another reader. */
  drafts?: Draft[] | null;
  /** Where the document lives in its store (an http(s) link), or null. */
  source_link?: string | null;
  /** A meeting's or chat's fields: absent from a server that serves none, null for any other
   *  document. */
  discussion?: DiscussionDocument | null;
  /** The request's fields this server did not apply. */
  ignored_args?: string[];
}

/** A passage of a document's text that its original file hid. */
export interface HiddenPassage {
  passage_sha256: string;
  /** `low_contrast`, `vanish`, `hidden_slide`, ... */
  reason: string;
  /** What a read prints beside it: "[hidden in the original: white text]". */
  label: string;
  /** Where a person finds it in the original: "paragraph 12". */
  place: string;
  start: number;
  end: number;
  /** True when agents do not read it: a hidden slide or sheet is served, and a person can
   *  show a passage to agents. */
  excluded: boolean;
}

/** One turn of a meeting or chat. Char ranges count Unicode code points of the document's text,
 *  so slice it with `codePointSlice` (`lib/discussion.ts`), never `String.prototype.slice`. */
export interface DiscussionTurn {
  turn_id: number;
  speaker: string;
  /** From the start of the turn's own recording file; null for chat and section precision. */
  offset_start_ms: number | null;
  offset_end_ms: number | null;
  /** 1 for a single recording; more when recording was stopped and started; 0 for chat and Meet
   *  exports. */
  recording_file: number;
  said_at: string | null;
  permalink: string;
  char_start: number;
  char_end: number;
  /** The vendor's confidence for the turn, 0 to 1; null when the format has none (absent from
   *  an older server). */
  asr_confidence?: number | null;
}

export interface DiscussionParticipant {
  name: string;
  /** Served to namespace admins only. */
  email: string | null;
}

/** `discussion` of a `knowledge.get` answer. */
export interface DiscussionDocument {
  kind: "meeting" | "chat";
  title: string;
  topic: string;
  item_time: string | null;
  recording_link: string | null;
  recording_files: number;
  time_precision: "turn" | "marker" | "section";
  confidence_available: boolean;
  low_confidence_spans: { char_start: number; char_end: number; asr_confidence: number; offset_ms: number }[];
  participants: DiscussionParticipant[];
  turns: DiscussionTurn[];
  next_turns_cursor: string | null;
}

/** `discussion` of a search hit of a meeting or chat: who said the cited text and when. A
 *  turn's char range counts code points of the hit's `content`. */
export interface DiscussionHit extends Omit<DiscussionDocument, "participants" | "turns" | "next_turns_cursor"> {
  /** Where the first cited turn starts, as a person reads it; "" without an offset. */
  offset_text: string;
  /** The first and last cited turns; every cited turn, up to 20, with include_turns. */
  turns: DiscussionTurn[];
  turn_count: number;
  /** Each speaker of the cited turns in the order they first speak, at most 20. */
  speakers: string[];
  turns_truncated: boolean;
}

/** One passage of a document as an earlier ingestion wrote it. */
export interface DocumentPassage {
  chunk_idx: number;
  /** The stamp of the ingestion that wrote the passage. */
  doc_version: number;
  /** The document revision the passage was written as; 0 or absent when it records none. */
  revision?: number;
  content: string;
  section_path?: string[];
}

/** What an extraction read of a file: `extracted` of `total` units, the units that failed
 *  and what the text cannot serve. */
export interface KnowledgeCoverage {
  unit?: string;
  total?: number;
  extracted?: number;
  failed?: unknown[];
  lost?: string[];
}

/** The document at `sourceUri`: as it is now, as recorded at `knownAsOf`, or one
 *  `revision` of it (`knowledge.get`). */
export async function getKnowledge(
  id: Pick<Identity, "org" | "namespace">,
  sourceUri: string,
  opts: RequestOpts & {
    knownAsOf?: string;
    revision?: number;
    /** Also the passages the original hid, listed in `hidden_passages`: a person's read. */
    includeHidden?: boolean;
    includeTurns?: boolean;
    turnsCursor?: string;
  } = {},
): Promise<KnowledgeDocument> {
  return post<KnowledgeDocument>(
    "/v1/knowledge.get",
    {
      org: id.org,
      namespace: id.namespace,
      source_uri: sourceUri,
      ...(opts.knownAsOf ? { known_as_of: opts.knownAsOf } : {}),
      ...(opts.revision ? { revision: opts.revision } : {}),
      ...(opts.includeHidden ? { include_hidden: true } : {}),
      // Sent only when set: a server that predates them names them in `ignored_args`.
      ...(opts.includeTurns ? { include_turns: true } : {}),
      ...(opts.turnsCursor ? { turns_cursor: opts.turnsCursor } : {}),
    },
    opts.signal,
  );
}

/** One ingestion of a document (`revisions` of `knowledge.inspect`). */
export interface DocumentRevision {
  doc_version: number;
  /** 0 for chunks written before they recorded a revision. */
  revision: number;
  recorded_at: string;
  /** Null while the ingestion is live. */
  retired_at: string | null;
  passages: number;
}

/** The ingestions of the document at `sourceUri`, newest first (`knowledge.inspect` of
 *  the one document); null when the namespace holds none there or the read failed. */
export async function documentRevisions(
  id: Pick<Identity, "org" | "namespace">,
  sourceUri: string,
  opts: RequestOpts = {},
): Promise<DocumentRevision[] | null> {
  const r = await post<{ listed: { revisions?: DocumentRevision[] | null }[] }>(
    "/v1/knowledge.inspect",
    { org: id.org, namespace: id.namespace, source_uri: sourceUri },
    opts.signal,
  );
  return r.listed[0]?.revisions ?? null;
}

// The characters of a quote one knowledge.citations.check citation takes (its `quote`
// bounds; the least is counted after runs of whitespace become one space).
export const QUOTE_MIN = 12;
export const QUOTE_MAX = 2000;

export interface QuoteAnswer {
  verdict: "found" | "not_in_cited_revision" | "unchecked";
  /** Why nothing was compared, when the verdict is `unchecked`; `partial_word` on
   *  `not_in_cited_revision` when the quote's characters stand only inside longer words. */
  reason: string;
}

/** POST /v1/knowledge.citations.check for one quote of one document: whether the words are
 *  in the document's live text, which must still be at `revision`. */
export async function checkQuote(
  id: Pick<Identity, "org" | "namespace">,
  sourceUri: string,
  revision: number,
  quote: string,
  signal?: AbortSignal,
): Promise<QuoteAnswer> {
  const out = await post<{ citations: QuoteAnswer[] }>(
    "/v1/knowledge.citations.check",
    {
      org: id.org,
      namespace: id.namespace,
      citations: [{ ref: { key: sourceUri, version: revision }, quote }],
    },
    signal,
  );
  return out.citations[0];
}

/** How often agents opened each document over `days` (`knowledge.get` reads; the dashboard's own previews left out). */
export interface KnowledgeReadRow {
  source_uri: string;
  reads: number;
  agents: number;
  last_read_at: string;
}
export async function knowledgeReads(
  id: Pick<Identity, "org" | "namespace">,
  opts: { days?: number; source_uris?: string[] } & RequestOpts = {},
): Promise<{ window_days: number; reads: KnowledgeReadRow[] }> {
  return post(
    "/v1/knowledge.reads",
    {
      org: id.org,
      namespace: id.namespace,
      days: opts.days ?? 7,
      source_uris: opts.source_uris ?? [],
    },
    opts.signal,
  );
}

export interface KnowledgeAddResponse extends DocumentWriteAnswer {
  doc_id: string;
  chunks_created: number;
  embedding_model: string;
  embedding_dim: number;
  /** Surfaced by knowledge.upsert: the source_uri of an existing
   *  document with the same content hash, so the UI can warn about
   *  cross-URI duplication. Empty string when the upload is fresh. */
  duplicate_of_uri?: string;
  duplicate_chunk_count?: number;
  chunks_superseded?: number;
  /** What is wrong with the anchors of the text stored; the document is stored either way. */
  anchor_warnings?: AnchorWarningOut[];
  /** The fields of the request a server a release behind did not read. */
  ignored_args?: string[];
  /** Frontmatter `replaces` entries stored but not linked. */
  link_warnings?: LinkWarningOut[];
  /** Frontmatter values not served as properties, each `key: why`. */
  properties_skipped?: string[];
}

export async function addKnowledge(
  id: Pick<Identity, "org" | "namespace">,
  opts: {
    source_uri: string;
    content: string;
    title?: string;
    description?: string;
    tags?: string[];
    upsert?: boolean;
    /** The document's source link and source date. A write that leaves one out stores
     *  the document without it, so a replace sends back what it read. */
    source_link?: string;
    source_modified_at?: string;
  } & RevisionGuard,
): Promise<KnowledgeAddResponse> {
  const body: Record<string, unknown> = {
    org: id.org,
    namespace: id.namespace,
    source_uri: opts.source_uri,
    content: opts.content,
    title: opts.title || "",
    description: opts.description || "",
    tags: opts.tags || [],
    ...(opts.source_link ? { source_link: opts.source_link } : {}),
    ...(opts.source_modified_at ? { source_modified_at: opts.source_modified_at } : {}),
    ...guardOf(opts),
  };
  // knowledge.upsert replaces existing chunks for the same source_uri;
  // knowledge.add is add-only and 409s on duplicates. Default to upsert.
  const path = opts.upsert === false ? "/v1/knowledge.add" : "/v1/knowledge.upsert";
  return post<KnowledgeAddResponse>(path, body);
}

/** Where the copy a passage reads came from: an assigned source's upload or an MCP worker copy. */
export interface SyncedFrom {
  /** The source's name in the passage's namespace. */
  name: string;
  document_id: string;
  /**
   * How old the copy's text is at most, ISO UTC: an assigned source's last verified turn,
   * an MCP worker copy's last read that matched its text; "" when unknown.
   */
  synced_at: string;
  uploaded_by: string;
}

/** A passage `knowledge.search` found: its document, where it sits (`locator`, read for
 *  its `format`), the revision it was read from, and the text. */
export interface KnowledgeHit {
  source_uri: string;
  chunk_idx: number;
  content: string;
  section: string;
  score: number;
  // A server older than revisions and locators sends none of the fields below.
  revision?: number;
  format?: string;
  block_type?: string;
  locator?: Locator | null;
  keys_matched?: string[];
  /** The namespace the passage is in, on a search of several. */
  namespace?: string;
  /** Set for a passage of an imported copy; a server older than the field sends none. */
  synced_from?: SyncedFrom | null;
  /** How the passage may be used. `freshness.source` is `not_syncing` for a copy whose
   *  source needs a person, failed its last turn or was verified by nobody for over a
   *  day; a server older than the field sends none. */
  use_guidance?: { next_step: string; reasons: string[]; freshness?: { source?: string } } | null;
  // The passage's document; a server older than these fields sends none.
  /** Its title; "" when it has none. */
  title?: string;
  /** The https link to it at its source; shown only through `displayLink`. */
  source_link?: string | null;
  /** When its source last changed, ISO 8601 in UTC. */
  source_modified_at?: string | null;
  // Only on a search at a record time.
  /** When the passage's ingestion was recorded. */
  recorded_at?: string | null;
  since?: "current" | "changed" | null;
  /** Its document was restored after the time asked with no recorded delete time. */
  restored_since?: boolean;
  /** Who said the passage and when, for a meeting or chat; a server older than the field
   *  sends none. */
  discussion?: DiscussionHit | null;
}

/** A searched namespace whose method is `hnsw` that a search ranked by brute force. */
export interface VectorIndexSkip {
  namespace: string;
  /** Why, in the server's word: `building`, `merging`, `filtered`, `page_size`,
   *  `requested`, `unverified` or `failed`. */
  reason: string;
}

/** What `knowledge.search` answers: the passages, best first, and how their vector and
 *  lexical legs were ranked. */
export interface KnowledgeSearchResult {
  results: KnowledgeHit[];
  // A server older than the two fields sends neither.
  /** The methods that ranked the vector leg: `brute_force`, `hnsw` or both; empty when no
   *  vector leg ran. */
  vector_methods?: string[];
  vector_index_skipped?: VectorIndexSkip[];
  // A server older than the two fields sends neither.
  /** What ranked the lexical leg: `postings` (a namespace's stored term counts), `text`
   *  (its chunks' text) or both; empty when no lexical leg ranked. */
  lexical_methods?: string[];
  /** The legs (`lexical`, `keys`) whose chunks of one score at the end of the page were
   *  chosen through the vector read's short list; empty when none was. */
  tie_shortlisted_legs?: string[];
  /** What the answer covers, on a search at a record time; an answer to one without it
   *  is from a server that did not read the time. */
  coverage?: Coverage | null;
  /** On a search ordered by date: the cursor of the next page, null when none follows. */
  next_cursor?: string | null;
  /** The request fields the server did not know (a build a release behind). */
  ignored_args?: string[];
  /** What the answer left out or fell back on, one note each; absent when nothing was
   *  noted. */
  degraded?: string[];
}

/** What narrows or orders a passage search; each is sent only when set. */
export interface PassageFilters {
  /** Only passages of documents dated at or after `since` and at or before `until` (ISO
   *  8601 with an offset), by the date at the source, else the upload time. */
  since?: string;
  until?: string;
  /** Only passages of documents that carry every one of these tags. */
  tagsEvery?: string[];
  /** Match words only (`search_mode: "lexical"`), not meaning. */
  words?: boolean;
  /** Newest first by the document's date, one hit per document; it needs `words`. */
  recent?: boolean;
  /** Every word of the query must be in the passage. */
  allWords?: boolean;
  /** The passage holds this exact text, in any case. */
  contains?: string;
  /** Only passages of documents whose address starts with it. */
  folder?: string;
  /** The `next_cursor` of the page before, with the same query and filters. */
  cursor?: string;
}

/** The request fields `filters` sends, by name: what an answer's `ignored_args` is read for. */
export function passageFilterFields(filters: PassageFilters): Record<string, unknown> {
  return {
    ...(filters.since ? { since: filters.since } : {}),
    ...(filters.until ? { until: filters.until } : {}),
    ...(filters.tagsEvery?.length ? { tags: filters.tagsEvery, tags_every: true } : {}),
    ...(filters.words ? { search_mode: "lexical" } : {}),
    ...(filters.recent ? { order: "recent" } : {}),
    ...(filters.allWords ? { match: "all" } : {}),
    ...(filters.contains ? { contains: filters.contains } : {}),
    // One prefix of the eight the op takes.
    ...(filters.folder ? { uri_prefix: [filters.folder] } : {}),
    ...(filters.cursor ? { cursor: filters.cursor } : {}),
  };
}

type SearchOpts = RequestOpts & {
  namespaces?: string[];
  knownAsOf?: string;
  filters?: PassageFilters;
  /** Hears the `X-Request-Id` of the search's response, "" without the header: a report of
   *  the search names it. */
  onRequestId?: (id: string) => void;
};

/** What a search posts: the namespace shown alone, or with exactly `namespaces`. */
function searchBody(id: Pick<Identity, "org" | "namespace">, query: string, topK: number, opts: SearchOpts) {
  return {
    org: id.org,
    namespace: id.namespace,
    query,
    top_k: topK,
    namespace_scope: "this",
    // Exactly these besides `namespace`, in place of the scope.
    ...(opts.namespaces?.length ? { namespaces: opts.namespaces } : {}),
    ...(opts.knownAsOf ? { known_as_of: opts.knownAsOf } : {}),
    ...passageFilterFields(opts.filters ?? {}),
  };
}

/** The namespace's best `topK` passages that answer `query` (`knowledge.search`), as they
 *  are now or, with `knownAsOf`, among the passages recorded by that time. */
export async function searchKnowledge(
  id: Pick<Identity, "org" | "namespace">,
  query: string,
  topK: number,
  opts: SearchOpts = {},
): Promise<KnowledgeSearchResult> {
  return post<KnowledgeSearchResult>("/v1/knowledge.search", searchBody(id, query, topK, opts), opts.signal, {
    onRequestId: opts.onRequestId,
  });
}

/** A connected source a search names: the namespace that holds it and its name there. */
export interface LiveSourceRef {
  namespace: string;
  name: string;
}

/** What happened to one named source, in the server's words: `status` is `searched`,
 *  `skipped`, `unavailable`, `cut_off` or `not_found`, and `reason` says why it was
 *  skipped or cut off. A later server may send another word. */
export interface LiveSourceOutcome extends LiveSourceRef {
  status: string;
  /** How many of the section's `results` came from this source. */
  hits: number;
  reason: string;
}

/** One result a named source returned for this search; nothing of it is stored. */
export interface KnowledgeLiveHit {
  id: string;
  title: string;
  /** The link to it at its source; shown only through `displayLink`. */
  url: string;
  provider: string;
  /** An excerpt; "" when the source gave none. */
  content: string;
  source: LiveSourceRef;
}

/** The answer to a search's `live_sources`: the hits, one outcome per source in the
 *  order named, and why no source was searched (`not_declared`, `not_served`, else ""). */
export interface KnowledgeLive {
  results: KnowledgeLiveHit[];
  sources: LiveSourceOutcome[];
  reason: string;
}

/** `searchKnowledge`, and in the same call a search of the connected sources
 *  `liveSources` names, in that order. `live` is null when the answer holds no live
 *  section: a server that does not know the selection ignores it. */
export async function searchKnowledgeLive(
  id: Pick<Identity, "org" | "namespace">,
  query: string,
  topK: number,
  opts: RequestOpts & {
    namespaces?: string[];
    liveSources: LiveSourceRef[];
    filters?: PassageFilters;
    onRequestId?: (id: string) => void;
  },
): Promise<KnowledgeSearchResult & { live: KnowledgeLive | null }> {
  const found = await post<KnowledgeSearchResult & { live?: KnowledgeLive | null }>(
    "/v1/knowledge.search",
    { ...searchBody(id, query, topK, opts), live_sources: opts.liveSources },
    opts.signal,
    { onRequestId: opts.onRequestId },
  );
  return { ...found, live: found.live ?? null };
}

/** A namespace's document vector search method. */
export type VectorSearchMethod = "brute_force" | "hnsw";

/** What `knowledge.vector_search_status` answers: the method chosen, the state of the
 *  index, and what an index of the namespace costs. */
export interface VectorSearchStatus {
  /** What was chosen; `brute_force` for a namespace that never set it. */
  method: VectorSearchMethod;
  /** `off` (no index), `building`, `ready` or `failed`. */
  state: string;
  /** Whether a search that sets only its query uses the index now. */
  serving: boolean;
  /** The word for why such a search does not use the index (`building`, `merging`,
   *  `page_size`, `filtered`, `unverified`, `erasure`, `fleet_upgrading`,
   *  `recall_check_failed`, `cache_too_small`, `disabled`); "" when it does. The control
   *  shows `detail`, the sentence for it. */
  reason?: string;
  /** One sentence on why such a search does not use the index; "" when it does. */
  detail?: string;
  /** The embedding model and the vector width, in dimensions, the build is of, or would be. */
  embedding_model?: string;
  embedding_dim?: number;
  /** The namespace's live chunks, and the rows the index holds. */
  chunks_live: number;
  chunks_indexed?: number;
  /** The share, 0 to 1, of the index's rows whose chunk is no longer live. */
  dead_share?: number;
  /** The parts the index is stored in. */
  parts?: number;
  /** recall@10 of the index against the exact scan on 30 of the namespace's own chunks;
   *  null before a build checked it. */
  checked_recall?: number | null;
  /** When the build was first ready; null before that. */
  built_at?: string | null;
  /** When the index build last verified the index; null unless the state is `ready`. */
  verified_at?: string | null;
  /** The index's bytes on disk, and the bytes of its graphs in ClickHouse's memory. */
  index_bytes?: number;
  memory_bytes?: number;
  /** What an index of the namespace's live chunks would take. */
  estimate: { storage_bytes: number; memory_bytes: number; build_seconds: number };
  /** The benchmark row nearest the namespace's size at the deployment's vector width, for
   *  the default search on synthetic vectors; null when the benchmark has none. */
  reference?: {
    chunks: number;
    recall_hnsw: number;
    recall_brute_force: number;
    p95_hnsw_ms: number;
    p95_brute_force_ms: number;
  } | null;
  /** Whether `hnsw` may be set now, and the sentence a set to it is refused with. */
  eligible: boolean;
  refusal?: string;
}

/** A namespace's document vector search method and the status of its index
 *  (`knowledge.vector_search_status`). */
export async function vectorSearchStatus(
  id: Pick<Identity, "org" | "namespace">,
  opts: RequestOpts = {},
): Promise<VectorSearchStatus> {
  return post<VectorSearchStatus>(
    "/v1/knowledge.vector_search_status",
    { org: id.org, namespace: id.namespace },
    opts.signal,
  );
}

/** Set a namespace's document vector search method (`knowledge.vector_search_set`); the
 *  answer is the status after the call. A dry run changes nothing. */
export async function vectorSearchSet(
  id: Pick<Identity, "org" | "namespace">,
  method: VectorSearchMethod,
  dryRun = false,
): Promise<VectorSearchStatus> {
  return post<VectorSearchStatus>("/v1/knowledge.vector_search_set", {
    org: id.org,
    namespace: id.namespace,
    method,
    dry_run: dryRun,
  });
}

/** One format `knowledge.formats` lists: the names that select it, and whether a
 *  configured extractor reads it (null while the server could not ask it). */
export interface KnowledgeFormat {
  format: string;
  extensions: string[];
  media_types: string[];
  available: boolean | null;
}

export interface KnowledgeFormats {
  formats: KnowledgeFormat[];
  max_upload_bytes: number;
  refused_extensions: string[];
  /** The format of a file whose name and type select none. */
  default_format: string;
}

/** The formats this deployment's extractors read; null from a server that predates the
 *  op (a 404), whose answer the page then does not guess. */
export async function knowledgeFormats(
  id: Pick<Identity, "org" | "namespace">,
  opts: RequestOpts = {},
): Promise<KnowledgeFormats | null> {
  try {
    return await post<KnowledgeFormats>("/v1/knowledge.formats", { org: id.org, namespace: id.namespace }, opts.signal);
  } catch (e) {
    if (e instanceof ApiError && e.status === 404) return null;
    throw e;
  }
}

export interface KnowledgeUpload {
  upload_id: string;
  sha256: string;
  size: number;
  filename: string;
  format: string;
  expires_at: string;
}

/** Store a file's bytes for `knowledge.ingest`; the server parses nothing here. */
export async function uploadKnowledgeFile(
  id: Pick<Identity, "org" | "namespace">,
  file: File,
  signal?: AbortSignal,
): Promise<KnowledgeUpload> {
  const q = new URLSearchParams({
    org: id.org,
    namespace: id.namespace,
    filename: file.name,
    content_type: file.type,
  });
  return postFile<KnowledgeUpload>(`/v1/knowledge.upload?${q}`, file, signal);
}

export interface KnowledgeIngestJob {
  ingestion_id: string;
  state: string;
  source_uri: string;
  /** The fields of the request a server a release behind did not read. */
  ignored_args?: string[];
}

/** What `knowledge.ingest` publishes an upload as. A job whose guard does not hold when it
 *  publishes fails `revision_conflict`. */
export interface KnowledgeIngestFields extends RevisionGuard {
  source_uri: string;
  title?: string;
  description?: string;
  tags?: string[];
  allow_partial?: boolean;
  /** The document's source link and source date, as `addKnowledge` takes them. */
  source_link?: string;
  source_modified_at?: string;
}

/** Have the server's extractor parse an upload and publish it as `source_uri`'s next revision. */
export async function ingestKnowledge(
  id: Pick<Identity, "org" | "namespace">,
  opts: KnowledgeIngestFields & { upload_id: string },
): Promise<KnowledgeIngestJob> {
  return post<KnowledgeIngestJob>("/v1/knowledge.ingest", {
    org: id.org,
    namespace: id.namespace,
    upload_id: opts.upload_id,
    source_uri: opts.source_uri,
    title: opts.title || "",
    description: opts.description || "",
    tags: opts.tags || [],
    allow_partial: !!opts.allow_partial,
    ...(opts.source_link ? { source_link: opts.source_link } : {}),
    ...(opts.source_modified_at ? { source_modified_at: opts.source_modified_at } : {}),
    ...guardOf(opts),
  });
}

export interface KnowledgeIngestStatus {
  found: boolean;
  ingestion_id: string;
  source_uri: string;
  /** pending, processing, ready, partial, failed or cancelled. */
  state: string;
  /** parse, embed or publish while processing. */
  stage: string;
  error_code: string;
  error_message: string;
  format: string;
  /** How much of the file made it into the document (`lost`: capabilities it could not serve). */
  coverage: KnowledgeCoverage | null;
  warnings: string[];
  chunks: number;
  revision: number;
}

export async function knowledgeIngestStatus(
  id: Pick<Identity, "org" | "namespace">,
  ingestionId: string,
  opts: RequestOpts = {},
): Promise<KnowledgeIngestStatus> {
  return post<KnowledgeIngestStatus>(
    "/v1/knowledge.ingest_status",
    { org: id.org, namespace: id.namespace, ingestion_id: ingestionId },
    opts.signal,
  );
}

export const DATASET_TYPES = ["string", "number", "bool", "date", "datetime", "time", "duration"] as const;
export type DatasetType = (typeof DATASET_TYPES)[number];

/** Mirrors `server/knowledge/api/models_knowledge.py::DatasetOut` (the fields shown). */
export interface Dataset {
  dataset_id: string;
  name: string;
  sheet: string;
  snapshot_id: string;
  /** `inferred`, `needs_clarification` or `approved`. */
  schema_state: string;
  columns: { name: string; type: DatasetType; inferred: string }[];
  /** What the typing could not settle and asks a person. */
  clarifications: { code: string; column: string; detail: string }[];
  row_count: number;
  rejected_rows: number;
  approved_by: string;
}

/** POST /v1/knowledge.dataset_get: the typed tables an ingested file became. */
export async function getDatasets(
  id: Pick<Identity, "org" | "namespace">,
  sourceUri: string,
  opts: RequestOpts = {},
): Promise<{ found: boolean; datasets: Dataset[] }> {
  return post(
    "/v1/knowledge.dataset_get",
    { org: id.org, namespace: id.namespace, source_uri: sourceUri },
    opts.signal,
  );
}

/** POST /v1/knowledge.dataset_approve: approve the schema, retyping the columns named. */
export async function approveDataset(
  id: Pick<Identity, "org" | "namespace">,
  sourceUri: string,
  dataset: Pick<Dataset, "dataset_id" | "snapshot_id">,
  columns: Record<string, DatasetType>,
): Promise<{ found: boolean; retyped: boolean }> {
  return post("/v1/knowledge.dataset_approve", {
    org: id.org,
    namespace: id.namespace,
    source_uri: sourceUri,
    dataset_id: dataset.dataset_id,
    snapshot_id: dataset.snapshot_id,
    columns,
  });
}

export interface IngestCancelResult {
  found: boolean;
  state: string;
  cancelled: boolean;
}

/** POST /v1/knowledge.ingest_cancel: a pending job stops at once, a running one before
 *  it publishes; one that already ended answers `cancelled: false` with its state, and a
 *  published transcript whose job waits to write its turns answers `pending`. */
export async function cancelIngestion(
  id: Pick<Identity, "org" | "namespace">,
  ingestionId: string,
): Promise<IngestCancelResult> {
  return post("/v1/knowledge.ingest_cancel", { org: id.org, namespace: id.namespace, ingestion_id: ingestionId });
}

/** How the Library shows an original file. An uploaded file is
 *  attacker-chosen bytes under an attacker-chosen type, and a `blob:` URL
 *  ignores the server's Content-Disposition, so only passive types are
 *  previewed: text (read as UTF-8 and drawn as a text node, never parsed) and
 *  raster images (an `<img>`). Everything else downloads: HTML, SVG, XML, PDF,
 *  unknown. Mirrors the server's allowlist in `download_routes.preview_type`. */
export type PreviewKind = "text" | "image" | "download";

const PREVIEW_TEXT_TYPES = new Set(["text/plain", "text/markdown", "text/csv", "application/json"]);
const PREVIEW_IMAGE_TYPES = new Set(["image/png", "image/jpeg", "image/gif", "image/webp"]);

export function previewKind(contentType: string): PreviewKind {
  const base = contentType.split(";")[0].trim().toLowerCase();
  if (PREVIEW_TEXT_TYPES.has(base)) return "text";
  if (PREVIEW_IMAGE_TYPES.has(base)) return "image";
  return "download";
}

export interface InlinePreview {
  kind: PreviewKind;
  /** A `blob:` URL of an image's bytes re-typed to its allowlisted type; null for
   *  `text` and `download`, which never get a URL. */
  url: string | null;
  /** A `text` file's first PREVIEW_TEXT_BYTES decoded as UTF-8; null for the other kinds. */
  text: string | null;
  contentType: string;
  size: number;
}

/** The most of a text file the preview decodes and shows: the rest is the Download's. */
export const PREVIEW_TEXT_BYTES = 1 << 20;

/** Fetch the original uploaded bytes for the preview pane. An img tag can't
 *  carry custom headers, so the auth'd fetch happens here; the caller revokes
 *  `url` when done. The kind comes from `previewKind`, and an image's blob
 *  type from its allowlist, never from the response. A text file's first
 *  PREVIEW_TEXT_BYTES are decoded. Returns null when the document has no
 *  preserved blob; throws on auth / 403 / unexpected errors. */
export async function fetchKnowledgePreview(
  id: Pick<Identity, "org" | "namespace">,
  sourceUri: string,
): Promise<InlinePreview | null> {
  const qs = new URLSearchParams({
    org: id.org,
    namespace: id.namespace,
    source_uri: sourceUri,
    inline: "true",
  });
  let r: Response;
  try {
    r = await getResponse(`/v1/knowledge.download?${qs}`);
  } catch (e) {
    if (e instanceof ApiError && e.status === 404) return null;
    throw e;
  }
  const blob = await r.blob();
  const contentType = r.headers.get("Content-Type") || "application/octet-stream";
  const kind = previewKind(contentType);
  // `stream` holds back a character the cap cut in two instead of decoding it as U+FFFD.
  const text =
    kind === "text"
      ? new TextDecoder().decode(await blob.slice(0, PREVIEW_TEXT_BYTES).arrayBuffer(), { stream: true })
      : null;
  const url =
    kind === "image" ? URL.createObjectURL(new Blob([blob], { type: contentType.split(";")[0].trim() })) : null;
  return { kind, url, text, contentType, size: blob.size };
}

/** The file name a text-only document downloads under when the server
 * sends none: the last `source_uri` segment with `.md`. Mirrors the server's
 *  `text_download_filename`. */
export function textDownloadName(sourceUri: string): string {
  const segment = sourceUri.replace(/\/+$/, "").split("/").pop() || "";
  const slug = segment
    .replace(/[^A-Za-z0-9._-]+/g, "-")
    .replace(/^[-._]+|[-._]+$/g, "")
    .slice(0, 80);
  if (!slug) return "document.md";
  return slug.toLowerCase().endsWith(".md") ? slug : `${slug}.md`;
}

/** Trigger a download of a document: the original uploaded file when one
 *  was preserved, otherwise its stored text as Markdown (the server says
 * which in `X-Loom-Download-Source: blob|text`). GET-shaped so the browser's normal
 *  download flow handles the response; we kick it via a fetch + blob URL so the bearer
 *  token can be sent in a header. */
export async function downloadKnowledge(
  id: Pick<Identity, "org" | "namespace">,
  sourceUri: string,
  fallbackFilename: string,
): Promise<void> {
  const qs = new URLSearchParams({
    org: id.org,
    namespace: id.namespace,
    source_uri: sourceUri,
  });
  const r = await getResponse(`/v1/knowledge.download?${qs}`);
  // Prefer the server's filename, fall back to the caller's (the original
  // filename, or `<last URI segment>.md` for a text-only document).
  const disposition = r.headers.get("Content-Disposition") || "";
  const match = /filename="([^"]+)"/.exec(disposition);
  const filename = match ? match[1] : fallbackFilename;
  // Re-typed so the blob: URL can never render as a page, even opened on its own.
  const blob = new Blob([await r.blob()], { type: "application/octet-stream" });
  const url = URL.createObjectURL(blob);
  const a = document.createElement("a");
  a.href = url;
  a.download = filename;
  document.body.appendChild(a);
  a.click();
  document.body.removeChild(a);
  // Defer revoke so the browser has time to dispatch the download.
  setTimeout(() => URL.revokeObjectURL(url), 1000);
}

// ===== Curated-doc import =====

export interface ImportCuratedRow {
  memory_key: string;
  section_heading: string;
  bytes_written: number;
  /** `rejected_checks_required`: a required regression suite holds the section's text. */
  verdict: "written" | "merged" | "duplicate" | "rejected_pinned" | "rejected_checks_required" | "skipped";
  rejection_reason: string;
  pinned_blocker_id: string | null;
}

export interface ImportCuratedResult {
  rows: ImportCuratedRow[];
  written: number;
  merged: number;
  rejected: number;
  skipped: number;
}

/** Split a curated markdown doc into per-section memories. Each section
 *  becomes one memory_key=value pair, written via the same path as
 *  memory.set so pinned-conflict rejects fire per-row. */
export async function importCuratedDoc(
  id: Pick<Identity, "org" | "namespace">,
  opts: {
    content: string;
    source_uri?: string;
    heading_level?: number;
    extra_tags?: string[];
  },
): Promise<ImportCuratedResult> {
  return post("/v1/memory.import_curated", {
    org: id.org,
    namespace: id.namespace,
    content: opts.content,
    source_uri: opts.source_uri || "",
    heading_level: opts.heading_level ?? 2,
    extra_tags: opts.extra_tags || [],
  });
}

// ===== Document checks =====

/** The document check's codes, in report order (server/knowledge/domain/check_rules.py CODES;
 *  tests/unit/test_dashboard_check_codes.py keeps the two equal). */
export const DOCUMENT_CHECK_CODES = [
  "anchor_broken",
  "anchor_invalid",
  "document_link_broken",
  "derived_from_gone",
  "anchor_precision_low",
  "near_duplicate_sections",
  "document_over_budget",
  "section_over_budget",
] as const;

export type DocumentCheckCode = (typeof DOCUMENT_CHECK_CODES)[number];

/** What removing one document would do to the decisions mined from it. */
export interface RemovalEffect {
  source_uri: string;
  /** Retired (or deleted for good, for a privacy removal): no person stood behind them. */
  decisions_unfrozen: number;
  /** Kept, read as "source gone": a person stood behind them. */
  decisions_frozen: number;
}

// The addresses one knowledge.inspect `decisions_of` takes (its max_length).
export const EFFECTS_MAX = 50;

/** POST /v1/knowledge.inspect with `decisions_of`: what removing each of `uris` would do
 *  to the decisions mined from it, in calls of `EFFECTS_MAX`, summed. Null when a call
 *  failed or the server does not know `decisions_of` (a removal never waits on it). */
export async function inspectRemovalEffects(
  id: Pick<Identity, "org" | "namespace">,
  uris: string[],
  signal?: AbortSignal,
): Promise<{ unfrozen: number; frozen: number } | null> {
  let unfrozen = 0;
  let frozen = 0;
  try {
    for (let i = 0; i < uris.length; i += EFFECTS_MAX) {
      const r = await post<{ removal_effects?: RemovalEffect[]; ignored_args?: string[] }>(
        "/v1/knowledge.inspect",
        {
          org: id.org,
          namespace: id.namespace,
          decisions_of: uris.slice(i, i + EFFECTS_MAX),
          sample_limit: 0,
        },
        signal,
      );
      if (r.ignored_args?.includes("decisions_of")) return null;
      for (const e of r.removal_effects ?? []) {
        unfrozen += e.decisions_unfrozen;
        frozen += e.decisions_frozen;
      }
    }
  } catch {
    return null;
  }
  return { unfrozen, frozen };
}

/** POST /v1/knowledge.inspect: the namespace's report, each finding with at most
 *  `sample_limit` places. */
export async function inspectChecks(
  args: { org: string; namespace: string; sample_limit: number },
  signal?: AbortSignal,
): Promise<KnowledgeInspection> {
  return post<KnowledgeInspection>("/v1/knowledge.inspect", args, signal);
}

/** POST /v1/knowledge.inspect of one finding: its next places from `sample_cursor` (a
 *  finding's `next_sample_cursor`). */
export async function inspectFinding(
  args: { org: string; namespace: string; finding: DocumentCheckCode; sample_cursor: string },
  signal?: AbortSignal,
): Promise<KnowledgeInspection> {
  return post<KnowledgeInspection>("/v1/knowledge.inspect", args, signal);
}
