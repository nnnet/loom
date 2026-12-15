import { useState, type MouseEvent } from "react";
import { Link } from "@clickhouse/click-ui/Link";
import {
  ageLabel,
  authorLabel,
  draftsWaiting,
  listDocumentDrafts,
  reviewQuery,
  type DocumentWithDrafts,
  type DraftsWaiting,
  type OpenDraft,
} from "../../api/documentDrafts";
import { RevealedText } from "../../components/docs/RevealedText";
import { TableSkeleton } from "../../components/Skeleton";
import { ListState } from "../../components/ui/ListState";
import { docsCount, docsText } from "../../lib/docsText";
import { fmtInt } from "../../lib/format";
import { isModifiedClick } from "../../lib/graphLink";
import { useAbortableEffect } from "../../lib/hooks";
import { isCollectionName } from "../../lib/namespace";
import { isOpAbsent } from "../../lib/opAbsent";
import { navigationHref, useIdentity, useStore } from "../../lib/state";
import { useOpReason } from "../../lib/useOpReason";

/** A draft's size against the live revision, in bytes. */
export function sizeChange(delta: number | undefined): string {
  if (delta === undefined) return "";
  if (delta === 0) return docsText("ui.review.size.same");
  return docsText(delta > 0 ? "ui.review.size.more" : "ui.review.size.less", { n: fmtInt(Math.abs(delta)) });
}

function DraftLine({ doc, draft }: { doc: DocumentWithDrafts; draft: OpenDraft }) {
  const navigate = useStore((s) => s.navigate);
  const query = reviewQuery(doc.namespace, doc.source_uri, draft.draft_id);
  const size = sizeChange(draft.bytes_delta);
  return (
    <li className="flex flex-col gap-0.5 py-1.5">
      <span className="flex flex-wrap items-center gap-x-2 text-sm">
        <Link
          href={navigationHref("knowledge", query)}
          size="sm"
          onClick={(e: MouseEvent) => {
            if (isModifiedClick(e)) return;
            e.preventDefault();
            navigate("knowledge", { query, back: "Review queue" });
          }}
        >
          {docsText("ui.review.queue_line", { author: authorLabel(draft.author, draft.author_kind) })}
        </Link>
        <span className="text-xs text-text-muted tabular">
          {[
            docsText("ui.review.queue_age", { age: ageLabel(draft.age_s) }),
            size,
            draft.clears_marks.length > 0 ? docsCount("ui.review.queue_clears", draft.clears_marks.length) : "",
          ]
            .filter(Boolean)
            .join(" · ")}
        </span>
      </span>
      {draft.change_note && (
        <span className="text-xs text-text-muted break-words">
          <RevealedText text={draft.change_note} />
        </span>
      )}
    </li>
  );
}

/** The collections and namespaces the person publishes in, other than the one open, where
 *  document drafts wait: each opens the Library there on its Has draft filter. A
 *  collection opens in the Library; another namespace becomes the one in use. */
function Elsewhere({ places }: { places: DraftsWaiting[] }) {
  const navigate = useStore((s) => s.navigate);
  if (places.length === 0) return null;
  const total = places.reduce((n, p) => n + p.open_document_drafts, 0);
  const open = (p: DraftsWaiting) => {
    const { identity, setIdentity } = useStore.getState();
    if (!isCollectionName(p.namespace) && identity) setIdentity({ ...identity, namespace: p.namespace });
    navigate("knowledge", { query: placeQuery(p), back: "Review queue" });
  };
  return (
    <section className="mt-6">
      <h3 className="m-0 mb-2 text-sm font-semibold">{docsText("ui.review.in_collections", { n: fmtInt(total) })}</h3>
      <ul className="m-0 pl-5 text-sm">
        {places.map((p) => (
          <li key={p.namespace}>
            <Link
              href={navigationHref("knowledge", placeQuery(p), isCollectionName(p.namespace) ? undefined : p.namespace)}
              size="sm"
              onClick={(e: MouseEvent) => {
                if (isModifiedClick(e)) return;
                e.preventDefault();
                open(p);
              }}
            >
              {p.title || p.namespace}
            </Link>{" "}
            <span className="text-text-muted tabular">{fmtInt(p.open_document_drafts)}</span>
          </li>
        ))}
      </ul>
    </section>
  );
}

/** The Library's address for a place's waiting drafts. */
const placeQuery = (p: DraftsWaiting): Record<string, string> => ({
  ...(isCollectionName(p.namespace) ? { collection: p.namespace } : {}),
  has_draft: "1",
});

/**
 * Document drafts: agents' edits of the namespace's documents held for a person under
 * Agent drafts, grouped by document, each with its author, change note, age and size
 * change, and opened in the Library, where it is published or rejected. A new document
 * held as drafts says what publishing it marks replaced. Below them, the
 * collections where drafts wait, whatever namespace is open.
 *
 * It reads when the tab opens, for a writer; any other role sees the role it needs.
 */
export function DocumentDraftsPanel() {
  const identity = useIdentity();
  const reason = useOpReason("knowledge.draft_decide", identity.namespace);
  const [docs, setDocs] = useState<DocumentWithDrafts[] | null>(null);
  const [places, setPlaces] = useState<DraftsWaiting[]>([]);
  const [error, setError] = useState<unknown>(null);
  const [reload, setReload] = useState(0);

  useAbortableEffect(
    (signal, live) => {
      setDocs(null);
      setError(null);
      setPlaces([]);
      // The collections are counted whatever this namespace's role: a failed count hides them.
      draftsWaiting(identity.org, signal)
        .then((rows) => live() && setPlaces(rows.filter((p) => p.namespace !== identity.namespace)))
        .catch(() => undefined);
      if (reason) return;
      listDocumentDrafts(identity, signal)
        .then((rows) => live() && setDocs(rows.filter((d) => d.open_drafts.length > 0)))
        .catch((e: unknown) => live() && setError(e));
    },
    [identity.org, identity.namespace, reload, reason],
  );

  let body;
  if (reason) body = <p className="m-0 text-sm text-text-muted">{reason}</p>;
  else if (error)
    body = isOpAbsent(error) ? (
      <p className="m-0 text-sm text-text-muted">{docsText("ui.review.queue_not_served")}</p>
    ) : (
      <ListState kind="error" things="document drafts" error={error} onRetry={() => setReload((n) => n + 1)} />
    );
  else if (docs === null) body = <TableSkeleton label="Loading document drafts" />;
  else if (docs.length === 0)
    body = (
      <ListState
        kind="empty"
        icon="document"
        title={docsText("ui.review.queue_empty_title")}
        description={docsText("ui.review.queue_empty")}
      />
    );
  else
    body = (
      <ul className="m-0 flex list-none flex-col gap-3 p-0" aria-label="Documents with drafts">
        {docs.map((doc) => (
          <li key={`${doc.namespace}\n${doc.source_uri}`} className="rounded-lg border border-border p-3">
            <span className="block text-sm font-semibold">{doc.title || doc.source_uri}</span>
            {doc.title && <code className="block text-xs text-text-muted break-all">{doc.source_uri}</code>}
            {doc.replaces && (
              <span className="block text-xs text-text-muted break-words">
                {docsText("ui.review.queue_new", { uris: doc.replaces.join(", ") })}
              </span>
            )}
            <ul className="m-0 list-none p-0">
              {doc.open_drafts.map((d) => (
                <DraftLine key={d.draft_id} doc={doc} draft={d} />
              ))}
            </ul>
          </li>
        ))}
      </ul>
    );
  return (
    <div>
      <p className="mb-3 max-w-2xl text-sm text-text-muted">{docsText("ui.review.queue_intro")}</p>
      {body}
      <Elsewhere places={places} />
    </div>
  );
}
