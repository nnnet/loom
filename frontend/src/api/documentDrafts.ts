// Agents' drafts of documents held for a person under Agent drafts: reading one with what
// publishing it does, and deciding it (`knowledge.draft_decide`, a person's act). Not
// re-exported by `api.ts`: only the Library and the Review queue read it.
import { post } from "../api";
import type { Identity } from "../api";
import type { DerivedFromOut, ReplacedByOut, ReplacesOut } from "./knowledge";
import { parseChTime } from "../lib/chTime";
import { isCollectionName } from "../lib/namespace";

export type DraftState = "open" | "outdated" | "published" | "rejected";
export type AuthorKind = "person" | "agent";
/** Mirrors `drafts.DraftedFrom`: "code" for a draft Loom wrote from code at its author's request. */
export type DraftedFrom = "" | "code";

/** Mirrors `server/knowledge/api/models_anchors.py::MarkRef`. */
export interface MarkRef {
  mark_id: string;
  /** The section's address; "" for the document level. */
  section: string;
  cause: "code" | "source" | "decision";
  parts: string[];
}

/** Mirrors `OpenDraftOut`: an open draft of a document, without its text. */
export interface OpenDraft {
  draft_id: string;
  author: string;
  author_kind: AuthorKind;
  age_s: number;
  /** The sections publishing it clears. */
  clears_marks: string[];
  change_note?: string;
  base_revision?: number;
  /** Its size in bytes minus the live revision's. */
  bytes_delta?: number;
  /** "code" when Loom drafted it from code at its author's request. */
  drafted_from?: DraftedFrom;
}

/** Mirrors `DraftReviewOut`: what publishing a draft does. */
export interface DraftReview {
  clears_marks: MarkRef[];
  after_draft_marks: MarkRef[];
  /** The documents publishing marks replaced; absent from an older server. */
  replaces?: ReplacedByOut[];
  /** The sources publishing records the text as built from; absent from an older server. */
  derived_from?: DerivedFromOut[];
  /** The documents publishing stops marking replaced; absent from an older server. */
  ends_replaces?: ReplacesOut[];
  /** The sources publishing stops recording; absent from an older server. */
  ends_derived_from?: DerivedFromOut[];
  outdates: OpenDraft[];
  /** False for a draft of the live text whose links alone publishing applies, keeping the
   *  live revision; absent from an older server. */
  writes_revision?: boolean;
  synced_from: string;
  live_revision: number;
  published_author: string;
  published_author_kind: "person" | "agent" | "worker" | "";
  published_at: string | null;
}

/** Mirrors `DraftOut`. */
export interface Draft {
  draft_id: string;
  namespace: string;
  source_uri: string;
  title: string;
  author: string;
  author_kind: AuthorKind;
  session_id: string;
  base_revision: number;
  /** Sent back as `approved_sha256` to publish exactly the text read. */
  content_sha256: string;
  change_note?: string;
  state: DraftState;
  note?: string;
  decided_by?: string;
  decided_channel?: string;
  decided_at?: string | null;
  published_revision?: number;
  /** The documents its write named to replace. */
  replaces?: string[];
  /** Whether publishing it creates its document: a new document's draft (`drafts.creates`). */
  creates?: boolean;
  /** "code" when Loom drafted it from code at its author's request. */
  drafted_from?: DraftedFrom;
  bytes?: number;
  created_at: string;
  updated_at: string;
  content?: string | null;
  review?: DraftReview | null;
}

/** A draft as the review reads it: the published text beside it. */
export interface DraftRead {
  draft: Draft | null;
  /** The live revision's text; "" when no document is live at the address. */
  published: string;
  found: boolean;
  revision: number;
}

/** The draft `draftId` of the document at `sourceUri`, with its text and, for a writer,
 *  what publishing it does; `draft` null for an unknown id or one the caller may not read. */
export async function getDraft(
  id: Pick<Identity, "org" | "namespace">,
  sourceUri: string,
  draftId: string,
  signal?: AbortSignal,
): Promise<DraftRead> {
  const r = await post<{ found: boolean; revision?: number; content?: string; draft?: Draft | null }>(
    "/v1/knowledge.get",
    { org: id.org, namespace: id.namespace, source_uri: sourceUri, draft_id: draftId },
    signal,
  );
  return {
    draft: r.draft ?? null,
    published: r.found ? (r.content ?? "") : "",
    found: r.found,
    revision: r.revision ?? 0,
  };
}

export interface DecideResult {
  outcome: "published" | "rejected";
  revision: number;
  draft: Draft;
  marks_cleared?: MarkRef[];
  outdated_drafts?: string[];
  ignored_args?: string[];
}

/** Publish the draft whose text was read (its content_sha256), or reject it with a note. */
export async function decideDraft(
  id: Pick<Identity, "org" | "namespace">,
  draft: Pick<Draft, "source_uri" | "draft_id" | "content_sha256">,
  decision: "publish" | "reject",
  note: string,
): Promise<DecideResult> {
  return post<DecideResult>("/v1/knowledge.draft_decide", {
    org: id.org,
    namespace: id.namespace,
    source_uri: draft.source_uri,
    draft_id: draft.draft_id,
    decision,
    approved_sha256: decision === "publish" ? draft.content_sha256 : "",
    note,
    client_channel: "dashboard",
  });
}

/** A document with the open drafts that wait for review. */
export interface DocumentWithDrafts {
  namespace: string;
  source_uri: string;
  title: string;
  open_drafts: OpenDraft[];
  /** A new document held as drafts, which no document row lists yet. */
  creates?: boolean;
  /** For a new document: the documents publishing it marks replaced. */
  replaces?: string[];
}

const docKey = (d: { namespace: string; source_uri: string }) => `${d.namespace}\n${d.source_uri}`;

/** The documents of `id`'s namespace with an open draft (writers of it only), with their
 *  open drafts, at most 200 documents; then the new documents held as drafts, which only
 *  the answer's `drafts` names (`newDocuments`). */
export async function listDocumentDrafts(
  id: Pick<Identity, "org" | "namespace">,
  signal?: AbortSignal,
): Promise<DocumentWithDrafts[]> {
  const r = await post<{
    rows?: { namespace?: string; source_uri: string; title?: string; open_drafts?: OpenDraft[] | null }[];
    drafts?: Draft[] | null;
  }>(
    "/v1/knowledge.list",
    { org: id.org, namespace: id.namespace, has_open_draft: true, limit: 200, fields: ["source_uri", "title"] },
    signal,
  );
  const docs: DocumentWithDrafts[] = (r.rows ?? []).map((row) => ({
    namespace: row.namespace || id.namespace,
    source_uri: row.source_uri,
    title: row.title ?? "",
    open_drafts: row.open_drafts ?? [],
  }));
  return [...docs, ...newDocuments(r.drafts ?? [])];
}

/** The new documents among a `knowledge.list` answer's `drafts`, each with its open drafts:
 *  a draft that creates its document is open while no document is at its address, so no
 *  document row lists it. */
export function newDocuments(drafts: readonly Draft[]): DocumentWithDrafts[] {
  const created = new Map<string, DocumentWithDrafts>();
  for (const d of drafts) {
    if (d.state !== "open" || !d.creates) continue;
    const doc = created.get(docKey(d)) ?? {
      namespace: d.namespace,
      source_uri: d.source_uri,
      title: d.title,
      open_drafts: [],
      creates: true,
      replaces: d.replaces ?? [],
    };
    doc.open_drafts.push({
      draft_id: d.draft_id,
      author: d.author,
      author_kind: d.author_kind,
      age_s: ageSeconds(d.created_at),
      clears_marks: [],
      change_note: d.change_note,
      base_revision: 0,
      bytes_delta: d.bytes,
      drafted_from: d.drafted_from,
    });
    created.set(docKey(d), doc);
  }
  return [...created.values()];
}

/** An author as a person reads it: the account without its kind prefixes (an end user's
 *  `human:user:<id>` has two), and its kind. */
export function authorLabel(actor: string, kind: string): string {
  const name = actor.replace(/^(?:(?:process|human|user|agent):)+/, "");
  return kind ? `${name} (${kind})` : name;
}

/** How long ago, in its largest unit. */
export function ageLabel(seconds: number): string {
  for (const [unit, size] of [
    ["d", 86_400],
    ["h", 3_600],
    ["min", 60],
  ] as const) {
    if (seconds >= size) return `${Math.floor(seconds / size)} ${unit}`;
  }
  return `${Math.max(0, Math.floor(seconds))} s`;
}

/** How many seconds ago `at` was (a ClickHouse time, UTC though it names no zone); 0 for
 *  one that does not parse. */
function ageSeconds(at: string, now = Date.now()): number {
  return (now - (parseChTime(at)?.getTime() ?? now)) / 1000;
}

/** How long ago `at` was, in its largest unit. */
export function ageSince(at: string, now = Date.now()): string {
  return ageLabel(ageSeconds(at, now));
}

/** A collection or namespace the caller publishes in, with the open document drafts that
 *  wait there. */
export interface DraftsWaiting {
  namespace: string;
  title: string;
  open_document_drafts: number;
}

/** The places the caller publishes in where document drafts wait (`namespace.list_mine`
 *  with its review counts), most first. */
export async function draftsWaiting(org: string, signal?: AbortSignal): Promise<DraftsWaiting[]> {
  const r = await post<{
    rows: { namespace: string; title?: string; open_document_drafts?: number | null }[];
  }>("/v1/namespace.list_mine", { org, include_review_counts: true }, signal);
  return r.rows
    .filter((row) => (row.open_document_drafts ?? 0) > 0)
    .map((row) => ({
      namespace: row.namespace,
      title: row.title ?? "",
      open_document_drafts: row.open_document_drafts ?? 0,
    }))
    .sort((a, b) => b.open_document_drafts - a.open_document_drafts);
}

/** The Library address that opens the review of a draft: the server's `review_path`
 *  keys, its document (`doc`) and, for a collection's, the collection. */
export function reviewQuery(namespace: string, sourceUri: string, draftId: string): Record<string, string> {
  return { ...(isCollectionName(namespace) ? { collection: namespace } : {}), doc: sourceUri, draft: draftId };
}
