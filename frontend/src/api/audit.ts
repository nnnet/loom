import { post } from "../api";
import type { Identity, RequestOpts } from "../api";

// ===== audit log =====

export interface AuditEntry {
  ts: string;
  event_type: string;
  actor: string;
  /** JSON text of the operation's input (`AuditListRow.subject`); parse before reading. */
  subject: string;
  request_id: string;
  /** The namespace the row was written in; an org-wide read spans several. */
  namespace?: string;
  row_hash?: string;
}

export async function listAuditLog(
  id: Pick<Identity, "org"> & { namespace?: string },
  opts: {
    limit?: number;
    event_type?: string;
    /** Only rows whose actor is exactly one of these, at most 20, sent as given. */
    actor?: string[];
    since?: string;
    fields?: string[];
    cursor?: string;
  } & RequestOpts = {},
  // `ignored_args`: the inputs the server did not know and so did not apply.
): Promise<{ rows: AuditEntry[]; next_cursor?: string | null; ignored_args?: string[] }> {
  const body: Record<string, unknown> = {
    org: id.org,
    limit: opts.limit ?? 100,
    // The fields the caller reads; unset, every field.
    ...(opts.fields ? { fields: opts.fields } : {}),
  };
  // A time bound. The table is sorted by event type before time, so an unbounded "newest
  // 100" reads the scope's whole recent history (~9 MB for a 27 kB page).
  if (opts.since) body["since"] = opts.since;
  // namespace omitted = org-wide (handler scopes platform admins to
  // all, regular users to their accessible namespaces).
  if (id.namespace) body["namespace"] = id.namespace;
  if (opts.event_type) body["event_type"] = opts.event_type;
  // The op refuses an empty list: no actor filter is no field.
  if (opts.actor && opts.actor.length > 0) body["actor"] = opts.actor;
  // The previous page's `next_cursor`: the next, older page.
  if (opts.cursor) body["cursor"] = opts.cursor;
  return post("/v1/audit.list", body, opts.signal);
}

// ===== automatic retirements =====

/** Why Loom retired a memory (`server/memory/app/auto_resolution.py`): on its own, or because
 *  a person kept a session memory in review that replaces it (`kept_in_review`). */
export type AutoResolveReason =
  | "conflict_resolver"
  | "same_key_newest_wins"
  | "newest_wins_contradiction"
  | "value_update"
  | "kept_in_review";

/** One retired row of a `memory.auto_supersede` audit row: ids, keys and identity, no value. */
export interface AutoResolvedRow {
  memory_id: string;
  memory_key: string;
  agent: string;
  user_id: string;
  session_id: string;
  superseded_by: string;
  superseded_by_key?: string;
  /** The conflict resolver's verdict on the pair (`update`). */
  label?: string;
  /** The re-read after the write could not confirm the retirement took effect. */
  unconfirmed?: boolean;
  reason: AutoResolveReason | string;
  /** When the retirement was recorded (the audit row's `ts`). */
  ts: string;
  /** The retired row's status now, and the memory it is retired behind now
   *  (`memory.statuses`); absent when that read failed or did not return the id. */
  current?: { status: string; superseded_by: string };
}

/** memory_id -> its current status and the memory it is retired behind
 *  (`memory.statuses`), for ids in the namespace. */
export async function memoryStatuses(
  id: Pick<Identity, "org" | "namespace">,
  memoryIds: string[],
  opts: RequestOpts = {},
): Promise<Map<string, { status: string; superseded_by: string }>> {
  const out = new Map<string, { status: string; superseded_by: string }>();
  if (memoryIds.length === 0) return out;
  const res: { rows?: { memory_id: string; status: string; superseded_by?: string }[] } = await post(
    "/v1/memory.statuses",
    { org: id.org, namespace: id.namespace, memory_ids: memoryIds },
    opts.signal,
  );
  for (const r of res.rows || []) out.set(r.memory_id, { status: r.status, superseded_by: r.superseded_by ?? "" });
  return out;
}

/** How far back the Auto-resolved tab looks by default. */
export const AUTO_RESOLVED_WINDOW_MS = 30 * 24 * 60 * 60 * 1000;

/** An audit row's `subject` JSON as an object; {} when it is not one. */
export function parseAuditSubject(raw: string): Record<string, unknown> {
  try {
    const v: unknown = JSON.parse(raw);
    return v && typeof v === "object" && !Array.isArray(v) ? (v as Record<string, unknown>) : {};
  } catch {
    return {};
  }
}

/** One page of the memories Loom retired on its own in a namespace, newest record first
 *  (`memory.auto_retirements`, which keeps only the entries inside the caller's read
 *  scope). A page is about `limit` retired memories (default 50): a record is never split
 *  across pages. `since` defaults to 30 days back; pass the returned `next_cursor` as
 *  `cursor` for the next, older page. `current`: each row's state now, unless
 *  `withCurrent` is false. */
export async function listAutoResolved(
  id: Pick<Identity, "org" | "namespace">,
  opts: { limit?: number; since?: string; cursor?: string; withCurrent?: boolean } & RequestOpts = {},
): Promise<{ rows: AutoResolvedRow[]; next_cursor: string | null }> {
  const body: Record<string, unknown> = {
    org: id.org,
    namespace: id.namespace,
    limit: opts.limit ?? 50,
    since: opts.since ?? new Date(Date.now() - AUTO_RESOLVED_WINDOW_MS).toISOString(),
  };
  if (opts.cursor) body["cursor"] = opts.cursor;
  const page: { rows?: AutoResolvedRow[]; next_cursor?: string | null } = await post(
    "/v1/memory.auto_retirements",
    body,
    opts.signal,
  );
  const out = (page.rows || []).map((r) => ({
    ...r,
    // Absent when empty: the tab shows them only when set.
    superseded_by_key: r.superseded_by_key || undefined,
    label: r.label || undefined,
    unconfirmed: r.unconfirmed || undefined,
  }));
  if (opts.withCurrent !== false && out.length > 0) {
    try {
      const now = await memoryStatuses(id, [...new Set(out.map((r) => r.memory_id))], { signal: opts.signal });
      for (const r of out) r.current = now.get(r.memory_id);
    } catch (e) {
      if (opts.signal?.aborted) throw e;
      // Unknown: the tab offers Undo, and a repeat Undo of a restored row answers restored.
    }
  }
  return { rows: out, next_cursor: page.next_cursor ?? null };
}

/** The tab appears if the caller can read any of the 50 newest retirement records.
 *  Checking for a row needs no status lookup. */
export async function hasAutoResolved(
  id: Pick<Identity, "org" | "namespace">,
  opts: RequestOpts = {},
): Promise<boolean> {
  const page = await listAutoResolved(id, { limit: 50, withCurrent: false, signal: opts.signal });
  return page.rows.length > 0;
}
