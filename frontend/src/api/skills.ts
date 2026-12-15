// The skills client, behind the `api.ts` barrel: the catalog of the skills a server holds,
// the check of a folder against its package rules, and the four writes of a namespace's
// skill: a save of a draft, a fork of another namespace's skill, a delete and a decision.
import { post } from "../api";
import type { Coverage, Identity, RequestOpts } from "../api";

// ===== Skills =====

export type SkillKind = "team" | "builtin";

/** A skill's state: a revision is served, none is, or the skill was archived. */
export type SkillState = "published" | "unpublished" | "archived";

/** The latest revision of a skill while no decision names it. */
export interface SkillOpenDraft {
  revision: number;
  content_sha256: string;
  /** Who saved it, as `human:<subject>` or, for a service account's token,
   *  `process:<subject>`; empty when sign-in is off. */
  author: string;
  /** The class the save recorded: `asserted`, or the downgrade its writer declared. */
  source_class?: string;
  saved_at: string | null;
}

export interface SkillRow {
  /** The namespace that holds the skill; empty for one built into the server. */
  namespace: string;
  name: string;
  kind: SkillKind;
  description: string;
  /** Absent from a server that lists built-in skills only. */
  state?: SkillState;
  /** The served revision's number; 0 when none is served, and for a built-in. */
  published_revision?: number;
  /** The highest revision the skill holds; 0 for a built-in. For a caller who may not write to
   *  the namespace, the served revision's number. */
  latest_revision?: number;
  /** False when the skill's frontmatter keeps it out of a session's listing. */
  listed?: boolean;
  /** Answered only where the caller may read the draft. */
  open_draft?: SkillOpenDraft | null;
  /** When the last act on the skill was recorded. For a caller who may not write to the
   *  namespace, when the served revision was published. */
  updated_at?: string | null;
}

export interface SkillListResponse {
  skills: SkillRow[];
  /** How many skills match the kind, the state and the search, over every page. */
  total: number;
  next_cursor: string;
  /** The caller's namespaces the read left out. */
  namespaces_skipped?: string[];
  /** The namespaces read whose skills no session of the caller is listed: the caller may
   *  read them and has not taken them up. */
  namespaces_not_listed?: string[];
}

export interface SkillListOpts {
  kind?: SkillKind | "all";
  query?: string;
  /** `this` reads the addressed namespace alone; `all_mine` also the caller's others. */
  scope?: "this" | "all_mine";
  state?: SkillState | "all";
  /** Keep only the skills whose latest revision is a draft. */
  openDraftOnly?: boolean;
  /** Skills a page; the server's default without one. */
  limit?: number;
  /** The `next_cursor` of the page before; without one, the first page. */
  cursor?: string;
}

/** POST /v1/skill.list: one page of the skills the server holds, the addressed namespace's
 *  first. */
export async function listSkills(
  id: Pick<Identity, "org" | "namespace">,
  opts: SkillListOpts & RequestOpts = {},
): Promise<SkillListResponse> {
  return post<SkillListResponse>(
    "/v1/skill.list",
    {
      org: id.org,
      namespace: id.namespace,
      namespace_scope: opts.scope ?? "all_mine",
      kind: opts.kind ?? "all",
      // Every state: the op's default keeps published skills only, so a draft's author
      // would not find it.
      state: opts.state ?? "all",
      open_draft_only: opts.openDraftOnly ?? false,
      query: opts.query ?? "",
      ...(opts.limit ? { limit: opts.limit } : {}),
      ...(opts.cursor ? { cursor: opts.cursor } : {}),
    },
    opts.signal,
  );
}

const WAITING_DRAFTS = {
  namespace_scope: "this",
  kind: "team",
  state: "all",
  open_draft_only: true,
} as const;

/** List the namespace's skill drafts that wait for review.
 *  `cursor` is the previous page's `next_cursor`. */
export async function listSkillDrafts(
  id: Pick<Identity, "org" | "namespace">,
  opts: { cursor?: string } & RequestOpts = {},
): Promise<SkillListResponse> {
  return post<SkillListResponse>(
    "/v1/skill.list",
    { org: id.org, namespace: id.namespace, ...WAITING_DRAFTS, ...(opts.cursor ? { cursor: opts.cursor } : {}) },
    opts.signal,
  );
}

/** How many published skills of `id.namespace` a session's listing can hold. A namespace
 *  holds no more skills than one page of the read. */
export async function countListedSkills(
  id: Pick<Identity, "org" | "namespace">,
  opts: RequestOpts = {},
): Promise<number> {
  const answer = await listSkills(id, { ...opts, kind: "team", scope: "this", state: "published", limit: 200 });
  return (answer.skills ?? []).filter((row) => row.listed !== false).length;
}

export interface SkillFileEntry {
  path: string;
  /** The file's size in UTF-8 bytes. */
  bytes: number;
  sha256: string;
  /** The file's text; empty unless the read asked for this file. */
  text: string;
}

/** One act recorded on a namespace's skill. */
export interface SkillHistoryEntry {
  /** `save`, `publish`, `reject`, `archive`, `delete`, or an act a later build writes. */
  act: string;
  revision: number;
  actor: string;
  at: string;
  /** The note its writer left. */
  note?: string;
}

/** Where a revision's files come from, as its saver declared it: Loom fetched none of it. */
export interface SkillSource {
  repo: string;
  path: string;
  commit: string;
}

/** The skill a fork copied: the original's namespace, name, revision and hash. */
export interface SkillForkedFrom {
  namespace: string;
  name: string;
  revision: number;
  content_sha256: string;
}

/** A run or a memory a revision names as what it was built from, as a save names it: the
 *  row's id, never its text. */
export interface SkillEvidence {
  /** `run` or `memory`. */
  kind: string;
  /** The namespace that holds the row. */
  namespace: string;
  /** The run's `run_id` or the memory's `memory_id`. */
  id: string;
}

/** One entry of a revision's evidence, as a read answers it to a caller who may read the
 *  entry's namespace. */
export interface SkillEvidenceEntry extends SkillEvidence {
  /** The entry's place in the revision's stored list, counted from 1: the number a refused
   *  publish names. */
  position: number;
  /** Whether the row still exists, as a publish reads it. */
  available: boolean;
}

export interface SkillDetail {
  /** False when there is no such skill, or the caller may not read it: every other field
   *  is then empty. */
  found: boolean;
  namespace: string;
  name: string;
  kind: SkillKind | "";
  description: string;
  /** The line a session's context lists the answered revision by, as the server cuts it;
   *  empty for a skill that is not listed, and for a built-in. */
  listing_line?: string;
  /** What to know before reading the text: how this server serves the skill, or whether
   *  the revision was reviewed. */
  notice: string;
  /** `SKILL.md` of a published revision, as stored. */
  content: string;
  /** Every other file of a published revision; with a `path`, that file alone, with its
   *  text. */
  files: SkillFileEntry[];
  /** The revision answered; 0 for a built-in, and when none was asked and none is
   *  published. */
  revision?: number;
  /** The server's hash of the answered revision's files: what a publish approves. The
   *  page sends back the one it drew and computes none. */
  content_sha256?: string;
  origin?: { source?: SkillSource };
  state?: SkillState | "";
  /** The answered revision's state; `published` for the served one. */
  revision_state?: string;
  /** `SKILL.md` of a revision that is not published: to read, never to follow. */
  unserved_content?: string;
  /** The other files of a revision that is not published. */
  unserved_files?: SkillFileEntry[];
  /** Who saved the answered revision; empty when sign-in is off. */
  author?: string;
  contributors?: string[];
  /** Why the answered draft may have nobody to publish it: `sign_in_off` or
   *  `no_other_admin`. Empty when someone may, for a revision that is no draft, and from a
   *  server that answers no such field; a later server may answer another code. */
  no_publisher?: string;
  open_draft?: SkillOpenDraft | null;
  /** The operations and tools the answered revision named when it was saved, against the
   *  serving build. A stored name has no place in the text. */
  operations?: SkillOperation[];
  /** Whether the answered revision's text was copied from another namespace's skill, or
   *  saved over such a copy. */
  forked?: boolean;
  /** The original of a forked revision; null for a caller who may not read the original's
   *  namespace, and for a revision that is no fork. */
  forked_from?: SkillForkedFrom | null;
  /** Of a read that asked for evidence: the entries of the answered revision in namespaces
   *  the caller may read, in the stored order. */
  evidence?: SkillEvidenceEntry[];
  /** Of a read that asked for evidence: how many entries the answered revision names. */
  evidence_count?: number;
  /** Of a read that asked for evidence: an entry was left out of `evidence` because the
   *  caller may not read its namespace. */
  evidence_withheld?: boolean;
  /** With `history`, every act recorded on the skill, oldest first. */
  history?: SkillHistoryEntry[];
  /** Of a read at a record time: when the answered revision became the published one. */
  recorded_at?: string | null;
  /** Of a read at a record time: `current` when the revision published then is the
   *  published one now, `changed` when it is not, `deleted` (with `found` false) when it
   *  was deleted since. */
  since?: string;
  /** Of a read at a record time: when the revision stopped being served. */
  superseded_at?: string | null;
  /** Of a read at a record time: what the answer covers. A read with a time whose answer
   *  has none is today's skill from a server that did not read the time. */
  coverage?: Coverage | null;
}

export interface SkillGetOpts {
  /** The record time to read at: the revision that was published then. */
  knownAsOf?: string;
  /** Answer this file alone, with its text. */
  path?: string;
  /** The revision of a namespace's skill to read; without one, the published revision. */
  revision?: number;
  /** Answer every act recorded on the skill. */
  history?: boolean;
  /** Answer every file's text: what a save that carries the files needs. */
  includeFiles?: boolean;
  /** Answer the runs and memories the answered revision names as what it was built from. */
  includeEvidence?: boolean;
}

/** POST /v1/skill.get: one skill with its files listed, or with `path` that one file's
 *  text. `id.namespace` is the namespace that holds a namespace's skill. */
export async function getSkill(
  id: Pick<Identity, "org" | "namespace">,
  skill: { name: string; kind: SkillKind },
  opts: SkillGetOpts & RequestOpts = {},
): Promise<SkillDetail> {
  return post<SkillDetail>(
    "/v1/skill.get",
    {
      org: id.org,
      namespace: id.namespace,
      name: skill.name,
      kind: skill.kind,
      ...(opts.path ? { path: opts.path } : {}),
      ...(opts.revision ? { revision: opts.revision } : {}),
      ...(opts.history ? { history: true } : {}),
      ...(opts.includeFiles ? { include_files: true } : {}),
      ...(opts.includeEvidence ? { include_evidence: true } : {}),
      ...(opts.knownAsOf ? { known_as_of: opts.knownAsOf } : {}),
    },
    opts.signal,
  );
}

/** The revisions a skill holds, lowest first, from a read with its history: the history
 *  holds a `save` act for each revision that was not deleted. */
export function heldRevisions(detail: SkillDetail): number[] {
  const saved = (detail.history ?? []).filter((h) => h.act === "save").map((h) => h.revision);
  return [...new Set(saved)].sort((a, b) => a - b);
}

/** When a revision was saved, from a read with its history; null when the history does
 *  not hold its save. */
export function savedAt(detail: SkillDetail, revision: number): string | null {
  return (detail.history ?? []).find((h) => h.act === "save" && h.revision === revision)?.at ?? null;
}

/** `SKILL.md` and the other files of the revision a read answered: a published
 *  revision's, else the text of one that is not published. */
export function revisionText(detail: SkillDetail): { content: string; files: SkillFileEntry[]; unserved: boolean } {
  const unserved = !detail.content && !!detail.unserved_content;
  return unserved
    ? { content: detail.unserved_content ?? "", files: detail.unserved_files ?? [], unserved }
    : { content: detail.content, files: detail.files ?? [], unserved };
}

/** A namespace's skill at its latest revision, with its history: the read a writer's page
 *  and a save start from. The first read answers the published revision and the history,
 *  which names the latest; a latest revision that is not the published one is read next.
 *  `found` is false for a skill that is not there or that the caller may not read. */
export async function getLatestSkill(
  id: Pick<Identity, "org" | "namespace">,
  name: string,
  opts: Pick<SkillGetOpts, "includeFiles" | "includeEvidence"> & RequestOpts = {},
): Promise<SkillDetail> {
  const skill = { name, kind: "team" as const };
  const first = await getSkill(id, skill, { ...opts, history: true });
  const latest = heldRevisions(first).at(-1) ?? 0;
  if (!first.found || latest === 0 || first.revision === latest) return first;
  return getSkill(id, skill, { ...opts, history: true, revision: latest });
}

/** One file of a folder to check or save: its place in the folder and its text. */
export interface SkillFile {
  path: string;
  text: string;
}

/** A rule the folder breaks, or something a reviewer may want to read. */
export interface SkillNote {
  code: string;
  path: string;
  line: number;
  /** The file, the line and the rule in words. */
  message: string;
}

/** The longest note a save, a fork and a decision take, in characters. */
export const SKILL_NOTE_MAX = 500;
/** The most entries a save's `evidence` holds. */
export const SKILL_EVIDENCE_MAX = 50;
/** The longest id of an evidence entry. */
export const SKILL_EVIDENCE_ID_MAX = 128;

/** How a save's refusal of one evidence entry starts: the number is the entry's place in
 *  the list as sent, counted from 1. The refusal carries the place in no field. */
export const EVIDENCE_REFUSAL_AT = /^evidence entry (\d+) /;

/** The place, counted from 1 in the `evidence` list as sent, of the entry a save's refusal
 *  names; 0 for a note that is no such refusal, or whose sentence names no place. */
export function evidencePosition(note: SkillNote): number {
  if (note.code !== "evidence_unreadable") return 0;
  const at = EVIDENCE_REFUSAL_AT.exec(note.message);
  return at ? Number(at[1]) : 0;
}

/** An operation or MCP tool the folder's text names, at its first mention. */
export interface SkillOperation {
  name: string;
  kind: "op" | "tool";
  /** Whether the serving build holds it. */
  known: boolean;
  path: string;
  line: number;
  /** The least role a call needs, as the server names it (`VIEWER`, `WRITER`, `ADMIN`,
   *  `ORG_ADMIN`, `PLATFORM_ADMIN`); empty for a name the build does not hold and for a tool
   *  no operation owns. */
  required_role?: string;
  /** How MCP serves it: `tool`, `loom_op` or `none`; empty for a name the build does not
   *  hold. A later build may answer another. */
  mcp?: string;
  /** The MCP toolsets whose listing carries it. */
  toolsets?: string[];
}

export interface SkillCheckResponse {
  /** Whether the package rules pass, never whether the text is safe to follow. */
  ok: boolean;
  refusals: SkillNote[];
  findings: SkillNote[];
  name: string;
  description: string;
  /** The line a session's context would list the folder by; empty when its frontmatter
   *  keeps it out of the listing, and when it has no name or no description. */
  listing_line?: string;
  content_sha256: string;
  bytes: number;
  file_count: number;
  operations: SkillOperation[];
}

/** POST /v1/skill.check: the package rules a folder breaks and the operations it names.
 *  The server stores nothing. */
export async function checkSkill(
  id: Pick<Identity, "org" | "namespace">,
  files: SkillFile[],
  opts: RequestOpts = {},
): Promise<SkillCheckResponse> {
  return post<SkillCheckResponse>("/v1/skill.check", { org: id.org, namespace: id.namespace, files }, opts.signal);
}

/** One memory a draft is built from, named by its namespace and key. */
export interface SkillMemoryRef {
  namespace: string;
  key: string;
}

/** The check of a `SKILL.md` the server built from memories, with that text. */
export interface SkillDraftResponse extends SkillCheckResponse {
  /** The text built from the named memories; empty when a memory was refused (`refusals`
   *  says which) and when the text is over the size of one file. */
  draft?: string;
  /** One entry a memory of `draft`, in the order named, for a save's `evidence`. */
  evidence?: SkillEvidence[];
  /** The fields of the request this server did not read: `from_memories` from a server one
   *  release behind, which checked an empty folder and built nothing. */
  ignored_args?: string[];
}

/** POST /v1/skill.check with `from_memories`: the server reads each named memory as the
 *  caller reads it and builds a `SKILL.md` with one section a memory, under an empty name
 *  and description. One refused memory builds no text. The server stores nothing. */
export async function draftSkillFromMemories(
  id: Pick<Identity, "org" | "namespace">,
  memories: SkillMemoryRef[],
  opts: RequestOpts = {},
): Promise<SkillDraftResponse> {
  return post<SkillDraftResponse>(
    "/v1/skill.check",
    { org: id.org, namespace: id.namespace, files: [], from_memories: memories },
    opts.signal,
  );
}

/** The skill's latest revision, as a save that found another one answers it. */
export interface SkillCurrent {
  revision: number;
  content_sha256: string;
}

export interface SkillSaveResponse {
  /** Whether this call stored a new revision. */
  written: boolean;
  /** The skill moved past the expected revision: nothing was stored, and `current` names
   *  its latest revision. */
  conflict: boolean;
  namespace: string;
  name: string;
  /** The revision stored, or the skill's latest when nothing was stored. */
  revision: number;
  /** Every rule that refused the save: a package rule, or a bound of the namespace. */
  refusals: SkillNote[];
  current: SkillCurrent | null;
  /** The fields of the request this server did not read: `evidence` from a server one
   *  release behind, which stored the revision without it. */
  ignored_args?: string[];
}

/** POST /v1/skill.save: the files as the next draft revision of the namespace's skill
 *  named in their frontmatter. `expectedRevision` is the latest revision the writer saw,
 *  0 for a skill the namespace does not hold. The body names no source. `evidence` is the
 *  whole list the new revision names; a save without it names none. `note` is what the
 *  writer says of the revision, stored with it and shown in the skill's history. */
export async function saveSkill(
  id: Pick<Identity, "org" | "namespace">,
  files: SkillFile[],
  expectedRevision: number,
  opts: { evidence?: SkillEvidence[]; note?: string } & RequestOpts = {},
): Promise<SkillSaveResponse> {
  return post<SkillSaveResponse>(
    "/v1/skill.save",
    {
      org: id.org,
      namespace: id.namespace,
      files,
      expected_revision: expectedRevision,
      ...(opts.evidence ? { evidence: opts.evidence } : {}),
      ...(opts.note ? { note: opts.note } : {}),
    },
    opts.signal,
  );
}

export interface SkillForkResponse extends SkillSaveResponse {
  /** The original's revision the call read, whether or not it stored a revision. */
  forked_from: SkillForkedFrom | null;
}

/** POST /v1/skill.fork: the published revision of the skill `name` of `fromNamespace` as
 *  the next draft revision of the skill of that name in `id.namespace`. The server reads
 *  the files: the body sends none. `expectedRevision` is the latest revision of the target's
 *  skill the caller saw, 0 when the namespace holds none. `note` is what the writer says of
 *  the fork, stored with its revision. An original the caller cannot fork answers one 404,
 *  whatever the reason. */
export async function forkSkill(
  id: Pick<Identity, "org" | "namespace">,
  fromNamespace: string,
  name: string,
  expectedRevision: number,
  opts: { note?: string } & RequestOpts = {},
): Promise<SkillForkResponse> {
  return post<SkillForkResponse>(
    "/v1/skill.fork",
    {
      org: id.org,
      namespace: id.namespace,
      from_namespace: fromNamespace,
      name,
      expected_revision: expectedRevision,
      ...(opts.note ? { note: opts.note } : {}),
    },
    opts.signal,
  );
}

export interface SkillDeleteResponse {
  /** How many revisions this call deleted; 0 when an earlier call deleted them. */
  deleted_revisions: number;
  /** Whether this call stopped the skill being served. */
  archived: boolean;
  /** Whether the deleted text has left the server's table; a repeat of the call checks. */
  text_removed: boolean;
}

/** POST /v1/skill.delete: one revision of a namespace's skill, or with `revision` 0 the
 *  whole skill. A repeat deletes nothing more and answers whether the text is gone. */
export async function deleteSkill(
  id: Pick<Identity, "org" | "namespace">,
  name: string,
  revision: number,
  opts: RequestOpts = {},
): Promise<SkillDeleteResponse> {
  return post<SkillDeleteResponse>(
    "/v1/skill.delete",
    { org: id.org, namespace: id.namespace, name, revision },
    opts.signal,
  );
}

/** A decision on a namespace's skill: publish the revision whose files hash to
 *  `approvedSha256`, reject the open draft with a note, or archive the skill. */
export type SkillDecision =
  | { decision: "publish"; revision: number; approvedSha256: string }
  | { decision: "reject"; revision: number; note: string }
  | { decision: "archive"; note?: string };

export interface SkillDecideResponse {
  /** The revision decided; 0 for an archive of a skill that was archived before. */
  revision: number;
  /** The skill's state after the call. */
  state: SkillState;
  /** The state of `revision` after the call. */
  revision_state: string;
  /** The served revision's number after the call; 0 when none is served. */
  published_revision: number;
  /** The operations and tools the published revision named when it was saved, against
   *  the serving build; empty for a reject and an archive, absent from a server one
   *  release behind. */
  operations?: SkillOperation[];
}

/** POST /v1/skill.decide: one decision on a namespace's skill. Each decision sends its own
 *  fields and no other: the server refuses a field the decision does not take. */
export async function decideSkill(
  id: Pick<Identity, "org" | "namespace">,
  name: string,
  decision: SkillDecision,
  opts: RequestOpts = {},
): Promise<SkillDecideResponse> {
  const fields =
    decision.decision === "publish"
      ? { revision: decision.revision, approved_sha256: decision.approvedSha256 }
      : decision.decision === "reject"
        ? { revision: decision.revision, note: decision.note }
        : decision.note
          ? { note: decision.note }
          : {};
  return post<SkillDecideResponse>(
    "/v1/skill.decide",
    { org: id.org, namespace: id.namespace, name, decision: decision.decision, ...fields },
    opts.signal,
  );
}

/** The fetches of one revision that is or was published. Each count is a lower bound. */
export interface SkillFetches {
  revision: number;
  content_sha256: string;
  sessions: number;
  /** How many principals fetched it. */
  subjects: number;
  /** Null when only inspectors read the revision. */
  last_at: string | null;
  /** Reads by the dashboard, the assistant and the command line's inspection: looks,
   *  counted in neither `sessions` nor `subjects`. */
  inspector_fetches: number;
}

/** One principal's reads of one revision over one transport, under one consumer. */
export interface SkillFetchSubject {
  subject: string;
  revision: number;
  /** `mcp` or `http`. */
  transport: string;
  consumer: string;
  first_at: string;
  last_at: string;
}

export interface SkillUsage {
  namespace: string;
  name: string;
  published_revision: number;
  published_at: string | null;
  /** One entry for each revision fetched in the window, highest revision first. */
  fetches: SkillFetches[];
  /** What needs attention: `draft_waiting`, `draft_evidence_gone`, `unknown_operation`, for a
   *  fork `fork_original_changed` or `fork_original_gone`, or a code a later build answers. */
  stale: string[];
  /** The counts in the server's words. */
  statement: string;
  /** Who read each revision; answered only to a read that asked `bySubject`. */
  subjects?: SkillFetchSubject[];
}

export interface SkillUsageResponse {
  window_days: number;
  /** What every count means and what the report cannot see, in the server's words. */
  statement: string;
  skills: SkillUsage[];
}

/** The windows the Fetches tab offers, in days. */
export const SKILL_USAGE_WINDOWS = [7, 30, 90] as const;
/** The window a skill's page opens on: the server's default. */
export const SKILL_USAGE_DEFAULT_DAYS = 30;

export interface SkillUsageOpts {
  /** Report this skill alone. */
  name?: string;
  /** How many days back fetches are counted; the server's default without one. */
  days?: number;
  /** Also answer who fetched each revision: an administrator's read. */
  bySubject?: boolean;
}

/** POST /v1/skill.usage: which revisions of the skills of `id.namespace` were fetched, and
 *  which skills are stale. */
export async function skillUsage(
  id: Pick<Identity, "org" | "namespace">,
  opts: SkillUsageOpts & RequestOpts = {},
): Promise<SkillUsageResponse> {
  return post<SkillUsageResponse>(
    "/v1/skill.usage",
    {
      org: id.org,
      namespace: id.namespace,
      ...(opts.name ? { name: opts.name } : {}),
      ...(opts.days ? { days: opts.days } : {}),
      ...(opts.bySubject ? { by_subject: true } : {}),
    },
    opts.signal,
  );
}
