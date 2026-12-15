import { useState } from "react";
import { Badge } from "@clickhouse/click-ui/Badge";
import type { CloseOut, MarkOut } from "../../api/knowledge";
import { staleHistory } from "../../api/livingDocs";
import { docsText, type DocsTextKey, linkedName, shortCommit } from "../../lib/docsText";
import { errorLine } from "../../lib/errorWords";
import { useAbortableEffect } from "../../lib/hooks";
import { markTone, trustLabel } from "../../lib/trust";
import { Loading } from "../ui";
import { ListTime } from "../ui/ListTime";
import { ActorLabel } from "./ActorLabel";
import { FoldedPanel } from "./FoldedPanel";
import { commitLine, sectionName } from "./MarkCallout";

const HOW: Record<string, DocsTextKey> = {
  text_changed: "ui.history.text_changed",
  anchor_changed: "ui.history.anchor_changed",
  auto_anchors_off: "ui.history.auto_anchors_off",
  confirmed: "ui.history.confirmed",
  replaced: "ui.history.replaced",
  section_removed: "ui.history.section_removed",
  document_deleted: "ui.history.document_deleted",
  source_dropped: "ui.history.source_dropped",
  decision_dropped: "ui.history.decision_dropped",
  decision_returned: "ui.history.decision_returned",
  decision_gone: "ui.history.decision_gone",
  rebuilt: "ui.history.rebuilt",
  moved: "ui.history.moved",
  scope_changed: "ui.history.scope_changed",
  interrupted: "ui.history.interrupted",
};

/** How an episode closed: the way, the revision of a text change, and the commit that
 *  closed it with its author. */
export function howLine(closed: CloseOut): string {
  const how = HOW[closed.how] ? docsText(HOW[closed.how], { revision: String(closed.revision ?? 0) }) : closed.how;
  const commit = closed.commit ? docsText("ui.callout.commit", { c: shortCommit(closed.commit) }) : "";
  const author = closed.commit_author ? docsText("ui.callout.by", { author: closed.commit_author }) : "";
  return [how, [commit, author].filter(Boolean).join(" ")].filter(Boolean).join(" · ");
}

/** What an episode names: a code part's declaration, or the title or address of a source
 *  part's source the caller reads (a source part declares nothing). */
function partNames(mark: MarkOut, pageNs: string): { key: string; name: string }[] {
  const parts = mark.parts ?? [];
  if (mark.cause === "code") return parts.map((p) => ({ key: p.key, name: p.declared || p.key }));
  return parts.flatMap((p) => (p.source?.readable ? [{ key: p.key, name: linkedName(p.source, pageNs) }] : []));
}

function Episode({ mark, pageNs }: { mark: MarkOut; pageNs: string }) {
  const names = partNames(mark, pageNs);
  const Name = mark.cause === "code" ? "code" : "span";
  const commits = commitLine(mark);
  return (
    <li className="space-y-1 border-b border-border py-2 last:border-b-0">
      <div className="flex flex-wrap items-center gap-2">
        {/* A closed episode has no class: the server serves it as `back`. */}
        {!mark.closed && <Badge text={trustLabel(mark)} state={markTone(mark)} size="sm" />}
        <span className="font-semibold text-text">{sectionName(mark)}</span>
      </div>
      {names.length > 0 && (
        <p className="m-0 text-text-muted">
          {names.map((n) => (
            <Name key={n.key} className="mr-2">
              {n.name}
            </Name>
          ))}
        </p>
      )}
      {commits && <p className="m-0 text-text-muted tabular">{commits}</p>}
      <p className="m-0 text-text-muted">
        {docsText("ui.history.opened")} <ListTime time={mark.since} />
        {" · "}
        {mark.closed ? (
          <>
            {docsText("ui.history.closed")} <ListTime time={mark.closed.at} />
          </>
        ) : (
          docsText("ui.history.open")
        )}
      </p>
      {mark.closed && (
        <p className="m-0">
          {howLine(mark.closed)} <ActorLabel close={mark.closed} />
        </p>
      )}
      {mark.closed?.note && <p className="m-0 italic">{mark.closed.note}</p>}
    </li>
  );
}

/** `unread`: the server served no history (an older build, or its read failed), which is
 *  not an empty one. */
type Read = { marks: MarkOut[]; more: boolean } | { error: unknown } | "unread" | null;

function HistoryList({ place, sourceUri }: StaleHistoryProps) {
  const [read, setRead] = useState<Read>(null);
  useAbortableEffect(
    async (_signal, live) => {
      try {
        const answer = await staleHistory(place, sourceUri);
        if (live()) setRead(answer ?? "unread");
      } catch (error) {
        if (live()) setRead({ error });
      }
    },
    [place.org, place.namespace, sourceUri],
  );
  if (read === null) return <Loading label={docsText("ui.history.title")} className="h-12" />;
  if (read === "unread") return <p className="m-0 text-xs text-text-muted">{docsText("ui.history.unread")}</p>;
  if ("error" in read) return <p className="m-0 text-xs text-danger">{errorLine(read.error)}</p>;
  if (read.marks.length === 0) return <p className="m-0 text-xs text-text-muted">{docsText("ui.history.empty")}</p>;
  return (
    <>
      <ul className="m-0 list-none p-0 text-xs">
        {read.marks.map((m) => (
          <Episode key={`${m.mark_id}:${m.since}`} mark={m} pageNs={place.namespace} />
        ))}
      </ul>
      {read.more && <p className="m-0 text-xs text-text-muted">{docsText("ui.history.more")}</p>}
    </>
  );
}

export interface StaleHistoryProps {
  place: { org: string; namespace: string };
  sourceUri: string;
}

/** Every stale episode of the document, newest first: its section, anchors or sources and
 *  commits, an open one's class, when it opened and closed, how and by whom, with the
 *  person's note. Read on first open. */
export function StaleHistory(props: StaleHistoryProps) {
  return (
    <FoldedPanel name="stale_history" label={docsText("ui.history.title")}>
      {() => <HistoryList {...props} />}
    </FoldedPanel>
  );
}
