// The legal holds client: a namespace's holds over sources and documents, a hold with
// what it covers, and the place, change and release writes. Imported by path, so it loads
// with the pages that read holds and not at boot. Types mirror
// `server/knowledge/api/models_legal_holds.py`.
import { post } from "../api";
import type { Identity, RequestOpts } from "../api";

type Scope = Pick<Identity, "org" | "namespace">;

export type HoldTargetKind = "source" | "document";

/** What a hold preserves: a source's documents by its name, or one document by address. */
export interface HoldTargetInput {
  kind: HoldTargetKind;
  value: string;
}

export interface HoldTarget extends HoldTargetInput {
  /** `live` while a served source of that name exists, `retired` after; null for a
   *  document target. */
  source_state?: "live" | "retired" | null;
  /** A document target's title ('' when untitled, null when no row has the address);
   *  '' for a source target. */
  title?: string | null;
}

export interface TargetCoverage {
  /** `source:<name>` or `document:<address>`. */
  target: string;
  documents: number;
}

export interface LegalHold {
  /** "H-7"; '' on a dry run of a placement. */
  hold_id: string;
  namespace: string;
  state: "active" | "released";
  /** The matter. */
  reason: string;
  targets: HoldTarget[];
  placed_by: string;
  placed_at: string | null;
  updated_by: string;
  updated_at: string | null;
  released_by: string;
  released_at: string | null;
  coverage: TargetCoverage[];
  /** Distinct documents the hold covers. */
  documents: number;
  /** cause -> documents whose deletion waits on this hold; null when unread, or on a
   *  placement's dry run. */
  deferred_deletions?: Record<string, number> | null;
  /** The erasures waiting on documents the hold keeps; null when unread, or on a
   *  placement's dry run. */
  waiting_erasures?: WaitingErasure[] | null;
}

/** An erasure waiting on documents a hold keeps: it finishes for them when the hold is
 *  released. */
export interface WaitingErasure {
  erasure_id: string;
  /** The reference its requester gave, '' for none. */
  reference: string;
  documents: number;
  /** Turns of a speaker erasure the hold keeps. */
  turns: number;
}

export interface StillHeld {
  hold_id: string;
  documents: number;
}

export interface WouldRunErasure {
  erasure_id: string;
  reference: string;
  documents: number;
}

/** What a release or a target removal lets run. */
export interface WouldRun {
  /** cause -> documents whose deletion waited on the hold. */
  deferred_deletions: Record<string, number>;
  decisions_deleted: number;
  decisions_retired: number;
  decisions_kept: number;
  erasures: WouldRunErasure[];
  still_held: StillHeld[];
  truncated: boolean;
  /** Documents the change stops the hold preserving, whether or not anything waits. */
  documents_let_go: number;
  /** Of those, per other active hold, the documents it still preserves. */
  let_go_kept: StillHeld[];
  /** A dry run's hash, '' when nothing would run: sent with `confirm` to apply. */
  preview_sha256: string;
}

export interface HeldDocument {
  source_uri: string;
  title: string;
  item_time: string | null;
  /** "source:<name>" or "document:<address>". */
  target: string;
  /** Why its deletion waits on the hold; null when nothing waits. */
  deferred_cause?: string | null;
  /** The erasure waiting on it (its reference, else its id); null when none. */
  waiting_erasure?: string | null;
  /** Other active holds that preserve it, lowest first: empty when releasing this hold
   *  lets it go. */
  also_held_by?: string[];
}

/** Whether a hold can be placed now. */
export type Placement = "open" | "not_in_release" | "rolling_out";

export interface LegalHoldList {
  holds: LegalHold[];
  next_cursor: string | null;
  /** True when `namespaces: ["*"]` left out restricted namespaces or collections. */
  partial: boolean;
  placement: Placement;
}

export interface LegalHoldDetail {
  hold: LegalHold;
  documents: HeldDocument[];
  next_cursor: string | null;
}

export function placeLegalHold(
  scope: Scope,
  body: { reason: string; targets: HoldTargetInput[]; dry_run?: boolean },
  opts: RequestOpts = {},
): Promise<{ hold: LegalHold; placed: boolean }> {
  return post("/v1/knowledge.legal_hold.place", { ...scope, ...body }, opts.signal);
}

export interface HoldChange {
  hold_id: string;
  add_targets?: HoldTargetInput[];
  remove_targets?: HoldTargetInput[];
  reason?: string;
  dry_run?: boolean;
  confirm?: string;
  preview_sha256?: string;
}

export function updateLegalHold(
  scope: Scope,
  body: HoldChange,
  opts: RequestOpts = {},
): Promise<{ hold: LegalHold; would_run: WouldRun; changed: boolean }> {
  return post("/v1/knowledge.legal_hold.update", { ...scope, ...body }, opts.signal);
}

export function releaseLegalHold(
  scope: Scope,
  body: { hold_id: string; dry_run?: boolean; confirm?: string; preview_sha256?: string },
  opts: RequestOpts = {},
): Promise<{ released: boolean; would_run: WouldRun; hold: LegalHold }> {
  return post("/v1/knowledge.legal_hold.release", { ...scope, ...body }, opts.signal);
}

export function listLegalHolds(
  scope: Scope,
  body: { namespaces?: string[]; include_released?: boolean; limit?: number; cursor?: string | null } = {},
  opts: RequestOpts = {},
): Promise<LegalHoldList> {
  const { cursor, ...rest } = body;
  return post("/v1/knowledge.legal_hold.list", { ...scope, ...rest, ...(cursor ? { cursor } : {}) }, opts.signal);
}

export function getLegalHold(
  scope: Scope,
  body: {
    hold_id: string;
    documents?: boolean;
    /** Only documents whose deletion waits on a legal hold. */
    waiting_only?: boolean;
    /** The documents removing these targets lets go, in place of the hold's. */
    if_removed?: HoldTargetInput[];
    limit?: number;
    cursor?: string | null;
  },
  opts: RequestOpts = {},
): Promise<LegalHoldDetail> {
  const { cursor, ...rest } = body;
  return post("/v1/knowledge.legal_hold.get", { ...scope, ...rest, ...(cursor ? { cursor } : {}) }, opts.signal);
}
