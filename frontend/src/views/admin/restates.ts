// The restatements of a replaced value, for the Review queue. A write that replaces a
// value flags the live rows of other keys that still state it, against the row that
// replaced it, and records them in one `memory.restates_flagged` audit row
// (server/memory/app/restates.py). The flag is one-sided: the replacing row never names
// the restater, so a resolve of the restater decides it alone.
import { useState } from "react";
import { REQUEST_TIMEOUT_MS, listAuditLog, parseAuditSubject, type AuditEntry, type ConflictRow } from "../../api";
import { useAbortableEffect } from "../../lib/hooks";

export const RESTATES_EVENT = "memory.restates_flagged";

/** A restater's newest flag: the row that replaced the value it states, and the row as
 *  the flag wrote it. */
export interface RestateEntry {
  successorId: string;
  successorKey: string;
  /** The restater's content hash when it was flagged (`conflicts.list`'s `content_sha256`). */
  restaterSha: string;
  /** The restater's `conflict_with` as the flag wrote it. */
  conflictWith: string[];
  /** The restater awaited another decision when it was flagged. */
  wasConflicted: boolean;
}

/** Restater id -> its newest flag. */
export type Restates = Map<string, RestateEntry>;

export const NO_RESTATES: Restates = new Map();

/** Each restater's newest flag, from audit rows newest first. Only `flagged` items are
 *  read: an `already` item was flagged before, by an ordinary conflict or an earlier
 *  replacement. An item without its `conflict_with` or prior state is skipped. */
export function restatesFrom(events: AuditEntry[]): Restates {
  const out: Restates = new Map();
  for (const event of events) {
    const subject = parseAuditSubject(event.subject);
    const successorId = subject["memory_id"];
    const successorKey = subject["memory_key"];
    const flagged = subject["flagged"];
    if (typeof successorId !== "string" || typeof successorKey !== "string" || !Array.isArray(flagged)) continue;
    for (const item of flagged as unknown[]) {
      if (!item || typeof item !== "object") continue;
      const { memory_id, value_sha256, conflict_with, was_conflicted } = item as Record<string, unknown>;
      if (
        typeof memory_id !== "string" ||
        typeof value_sha256 !== "string" ||
        !Array.isArray(conflict_with) ||
        !conflict_with.every((id) => typeof id === "string") ||
        typeof was_conflicted !== "boolean" ||
        out.has(memory_id)
      ) {
        continue;
      }
      out.set(memory_id, {
        successorId,
        successorKey,
        restaterSha: value_sha256,
        conflictWith: conflict_with,
        wasConflicted: was_conflicted,
      });
    }
  }
  return out;
}

/** The flag of a row that still holds the text it was flagged for and still names the
 *  row that replaced that text; null otherwise. Decides only whether the line is shown. */
export function restateNoteOf(row: ConflictRow, restates: Restates): RestateEntry | null {
  const entry = restates.get(row.memory_id);
  if (!entry) return null;
  if (row.content_sha256 !== entry.restaterSha) return null;
  return row.conflict_with.includes(entry.successorId) ? entry : null;
}

/** The flag of a row whose one open conflict, as far as the page shows, is that it
 *  restates a replaced value: it awaited no other decision when flagged, its
 *  `conflict_with` is still the one the flag wrote (a later flag adds an id, a resolver
 *  unlink removes one) and lists every peer (a read scope that leaves one out may hide a
 *  later flag), and no loaded row it names names it back (a resolve would write that row
 *  too). Null otherwise. A later flag against a row it already names leaves
 *  `conflict_with` as it was and shows only when that row is loaded. The version cannot
 *  tell: read as a JSON number, an epoch-nanosecond version loses the + 1 of a later write. */
export function restateOf(row: ConflictRow, restates: Restates, rows: ConflictRow[]): RestateEntry | null {
  const entry = restateNoteOf(row, restates);
  if (!entry || entry.wasConflicted || row.conflict_with_hidden || !sameIds(row.conflict_with, entry.conflictWith)) {
    return null;
  }
  const namedBack = rows.some(
    (p) =>
      p.memory_id !== row.memory_id &&
      row.conflict_with.includes(p.memory_id) &&
      p.conflict_with.includes(row.memory_id),
  );
  return namedBack ? null : entry;
}

function sameIds(a: string[], b: string[]): boolean {
  return a.length === b.length && a.every((id, i) => id === b[i]);
}

/** An empty queue passes a null reload. Return null while the first read is pending
 *  so the queue cannot offer a generic decision on a restatement. A refresh keeps
 *  the namespace's flags on screen. A failed read leaves the generic decisions. */
export function useRestates(org: string, namespace: string, reload: number | null): Restates | null {
  const [restates, setRestates] = useState<{ scope: string; restates: Restates } | null>(null);
  const scope = `${org}/${namespace}`;
  useAbortableEffect(
    (signal, live) => {
      if (!live()) return;
      if (reload === null) {
        setRestates(null);
        return;
      }
      // The first page waits for these flags. Give the read the usual deadline as well as cancellation.
      const request = new AbortController();
      const cancel = () => request.abort();
      signal.addEventListener("abort", cancel, { once: true });
      const timer = setTimeout(cancel, REQUEST_TIMEOUT_MS);
      listAuditLog(
        { org, namespace },
        {
          limit: 500,
          event_type: RESTATES_EVENT,
          fields: ["ts", "subject"],
          signal: request.signal,
        },
      )
        .then((page) => {
          if (live()) setRestates({ scope, restates: restatesFrom(page.rows) });
        })
        .catch(() => {
          if (live()) setRestates({ scope, restates: NO_RESTATES });
        })
        .finally(() => {
          clearTimeout(timer);
          signal.removeEventListener("abort", cancel);
        });
    },
    [scope, reload],
  );
  if (reload === null) return NO_RESTATES;
  return restates?.scope === scope ? restates.restates : null;
}
