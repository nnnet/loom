import { useState } from "react";
import { Badge } from "@clickhouse/click-ui/Badge";
import { Link } from "@clickhouse/click-ui/Link";
import type { DerivedFromOut, DerivedIntoOut, OpenDocument } from "../../api/knowledge";
import { documentDerivedInto } from "../../api/livingDocs";
import { docsText, linkedName } from "../../lib/docsText";
import { errorLine } from "../../lib/errorWords";
import { useAbortableEffect } from "../../lib/hooks";
import { Loading } from "../ui";
import { FoldedPanel } from "./FoldedPanel";

type Chip = { text: string; tone: "warning" | "neutral" };

/** A source's state as its chip says it; an unreadable source says only that, and a source
 *  no longer available names nothing either. */
export function sourceChip(s: DerivedFromOut): Chip {
  if (s.state === "gone") return { text: docsText("ui.links.state.gone"), tone: "warning" };
  if (!s.readable) return { text: docsText("ui.links.state.unreadable"), tone: "neutral" };
  if (s.state === "revised")
    return { text: docsText("ui.links.state.revised", { n: String(s.revision_now ?? 0) }), tone: "warning" };
  if (s.state === "deleted") return { text: docsText("ui.links.state.deleted"), tone: "warning" };
  return { text: docsText(`ui.links.state.${s.state}`), tone: "neutral" };
}

/** A readable source as Built from names it: "<title or address> · revision 3", the
 *  revision the page was built from. */
export const sourceName = (s: DerivedFromOut, pageNs: string) =>
  docsText("ui.links.row", { name: linkedName(s, pageNs), revision: String(s.revision ?? 0) });

const INTO_CHIP: Record<DerivedIntoOut["state"], Chip> = {
  live: { text: docsText("ui.links.state.live"), tone: "neutral" },
  revised: { text: docsText("ui.links.into_revised"), tone: "warning" },
  deleted: { text: docsText("ui.links.state.deleted"), tone: "warning" },
};

/** One linked document by `name` (none for a source that names nothing), which opens it
 *  when it is live, and its state's chip. */
function LinkRow({
  doc,
  name,
  chip,
  pageNs,
  onOpen,
}: {
  doc: { namespace?: string; source_uri?: string } | null;
  name: string;
  chip: Chip;
  pageNs: string;
  onOpen?: OpenDocument;
}) {
  const uri = doc?.source_uri;
  return (
    <li className="flex flex-wrap items-center gap-2 py-1">
      {uri && onOpen ? (
        <Link component="button" type="button" size="sm" onClick={() => onOpen(uri, doc.namespace || pageNs)}>
          {name}
        </Link>
      ) : (
        name && <span className="text-text">{name}</span>
      )}
      <Badge text={chip.text} state={chip.tone} size="sm" />
    </li>
  );
}

export interface BuiltFromPanelProps {
  place: { org: string; namespace: string };
  sourceUri: string;
  /** `knowledge.get`'s `derived_from`: null when it was not read, absent from a server that
   *  serves none. */
  derivedFrom: DerivedFromOut[] | null | undefined;
  /** Opens a linked document in the Library; without it the rows only name them. */
  onOpen?: OpenDocument;
}

type IntoRead = { pages: DerivedIntoOut[]; more: boolean } | { error: unknown } | null | undefined;

function BuiltInto({ place, sourceUri, onOpen }: Omit<BuiltFromPanelProps, "derivedFrom">) {
  const [read, setRead] = useState<IntoRead>(undefined);
  useAbortableEffect(
    async (_signal, live) => {
      try {
        const answer = await documentDerivedInto(place, sourceUri);
        if (live()) setRead(answer);
      } catch (error) {
        if (live()) setRead({ error });
      }
    },
    [place.org, place.namespace, sourceUri],
  );
  if (read === undefined) return <Loading label={docsText("ui.links.built_into")} className="h-12" />;
  // Not served: the inspect's links read failed, or it did not list the document.
  if (read === null) return <p className="m-0 text-xs text-text-muted">{docsText("ui.links.into_unread")}</p>;
  if ("error" in read) return <p className="m-0 text-xs text-danger">{errorLine(read.error)}</p>;
  if (read.pages.length === 0) return <p className="m-0 text-xs text-text-muted">{docsText("ui.links.into_empty")}</p>;
  return (
    <ul className="m-0 list-none p-0 text-xs">
      {read.pages.map((d) => (
        <LinkRow
          key={`${d.namespace}/${d.source_uri}`}
          doc={d}
          // No revision: `revision` is this document's that it was built from, which the chip words.
          name={linkedName(d, place.namespace)}
          chip={INTO_CHIP[d.state]}
          pageNs={place.namespace}
          onOpen={onOpen}
        />
      ))}
      {read.more && <li className="py-1 text-text-muted">{docsText("ui.links.into_more")}</li>}
    </ul>
  );
}

/**
 * The documents this page was built from, each at the revision used with its state now,
 * and those built from it (read on first open). A source the caller cannot read, or one no
 * longer available, is a chip with no name; a live source opens in the Library. Shown only
 * by a server that serves `derived_from`.
 */
export function BuiltFromPanel(props: BuiltFromPanelProps) {
  const { derivedFrom, place, onOpen } = props;
  if (!derivedFrom) return null;
  return (
    <>
      <FoldedPanel name="built_from" label={docsText("ui.links.built_from")}>
        {() =>
          derivedFrom.length === 0 ? (
            <p className="m-0 text-xs text-text-muted">{docsText("ui.links.from_empty")}</p>
          ) : (
            <ul className="m-0 list-none p-0 text-xs">
              {derivedFrom.map((s, i) => (
                <LinkRow
                  // An unreadable source has no address: its place in the list is its key.
                  key={s.readable ? `${s.namespace}/${s.source_uri}` : `unread:${i}`}
                  doc={s.readable ? s : null}
                  name={s.readable ? sourceName(s, place.namespace) : ""}
                  chip={sourceChip(s)}
                  pageNs={place.namespace}
                  onOpen={s.state === "deleted" ? undefined : onOpen}
                />
              ))}
            </ul>
          )
        }
      </FoldedPanel>
      <FoldedPanel name="built_into" label={docsText("ui.links.built_into")}>
        {() => <BuiltInto {...props} />}
      </FoldedPanel>
    </>
  );
}
