// The Memories page's "Out of date" chip and the list it shows in place of the browse: the
// memories that name a PR or issue as unfinished when it has since merged or closed.
import { useEffect, useState } from "react";
import type { Identity } from "../api";
import { getOutOfDateMemories, type MemoryHealth } from "../api/maintenance";
import { Chip, ListRow } from "../components/ui";
import { ListState } from "../components/ui/ListState";
import { type OutOfDateChipView, outOfDateChip } from "../lib/outOfDate";
import { actorName } from "../lib/grantSubject";
import { useRowNav } from "../lib/useRowNav";

/**
 * The chip for the namespace's out-of-date memories (`memory.health` with `events_only`),
 * read when `readable` (the caller's role may read the report) and again after each memory
 * write (`version`); null before the first answer for this namespace. A read for a namespace
 * the page has left is dropped.
 */
export function useOutOfDate(
  identity: Pick<Identity, "org" | "namespace">,
  readable: boolean,
  version: number,
): { view: OutOfDateChipView; health: MemoryHealth | null } | null {
  const { org, namespace } = identity;
  const scope = `${org}/${namespace}`;
  const [read, setRead] = useState<{ scope: string; health: MemoryHealth | null } | null>(null);
  useEffect(() => {
    if (!readable) return;
    const abort = new AbortController();
    const land = (health: MemoryHealth | null) => setRead({ scope: `${org}/${namespace}`, health });
    getOutOfDateMemories({ org, namespace }, { signal: abort.signal })
      .then(land)
      .catch(() => {
        if (!abort.signal.aborted) land(null);
      });
    return () => abort.abort();
  }, [org, namespace, readable, version]);
  if (!readable || read?.scope !== scope) return null;
  return { view: outOfDateChip(read.health), health: read.health };
}

/** The tooltip's lines, one per line. */
function TipLines({ lines }: { lines: string[] }) {
  return (
    <>
      {lines.map((line) => (
        <span key={line} className="block">
          {line}
        </span>
      ))}
    </>
  );
}

/** The chip: a toggle that swaps the list for the out-of-date memories, unavailable with its
 *  reason when there is no count to show. */
export function OutOfDateChip({ view, on, onToggle }: { view: OutOfDateChipView; on: boolean; onToggle: () => void }) {
  return (
    <Chip
      label={view.label}
      selected={on}
      disabled={view.disabled}
      onClick={onToggle}
      tip={view.tip.length > 0 ? <TipLines lines={view.tip} /> : undefined}
    />
  );
}

/** The out-of-date memories, newest event first: each row's key, what happened and who
 *  wrote the memory, opening the memory on a click. With more than the rows served, the
 *  list ends with how many it shows. */
export function OutOfDateList({
  staleness,
  activeKey,
  onOpen,
}: {
  staleness: MemoryHealth["staleness"];
  /** The key of the memory open in the drawer; keys and arrows go to the drawer then. */
  activeKey: string | null;
  onOpen: (memoryKey: string) => void;
}) {
  const rows = staleness.event_flagged_rows ?? [];
  const total = staleness.event_flagged ?? 0;
  const listNav = useRowNav({ enabled: !activeKey && rows.length > 0 });
  if (rows.length === 0) return <ListState kind="empty" icon="check-in-circle" title="No memory here is out of date" />;
  return (
    <section aria-label="Out-of-date memories">
      <div ref={listNav} className="space-y-2">
        {rows.map((row) => (
          <ListRow key={row.memory_id} active={activeKey === row.memory_key}>
            <button
              type="button"
              data-row-open=""
              onClick={() => onOpen(row.memory_key)}
              className="list-row-open flex w-full min-w-0 flex-wrap items-baseline gap-x-2"
            >
              <span className="min-w-0 truncate font-mono text-xs text-text">{row.memory_key}</span>
              <span className="text-sm text-text">— {row.phrase}</span>
              <span className="text-xs text-text-muted">— {actorName(row.by)}</span>
            </button>
          </ListRow>
        ))}
      </div>
      {total > rows.length && (
        <p className="mt-3 text-xs text-text-muted">
          {`Showing ${rows.length} of ${total.toLocaleString()}${staleness.event_flagged_lower_bound ? "+" : ""}`}
        </p>
      )}
    </section>
  );
}
