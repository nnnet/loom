/**
 * Finding a passage inside the Library's documents (`knowledge.search`), each hit cited
 * as an agent would cite it: its document, the revision it was read from and where it
 * sits (lines, a key, pages or slides, a sheet's rows). A hit opens its document, and
 * one whose document names a link at its source has that link beside it. Each hit offers
 * "Report a problem…", which files a report of the revision cited in the place that holds
 * the document. Beside the count, an answer whose response carried a request id offers
 * "Report missing knowledge…", with passages or with none: the report names that response
 * and the documents it served, in the one place searched. An answer that left something
 * out lists the server's notes under the count and never reads as matching nothing. With
 * connected sources picked ("Live sources"), the same call searches them now: their hits
 * and one line per source show under the passages, and nothing of them is stored, on the
 * server or in the browser. One filter row narrows and orders the search
 * (LibraryPassageFilters.tsx); a change to it searches again from the first page.
 */
import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { Badge } from "@clickhouse/click-ui/Badge";
import { Button } from "@clickhouse/click-ui/Button";
import { SearchField } from "@clickhouse/click-ui/SearchField";
import {
  type Coverage,
  type Identity,
  type KnowledgeHit,
  type KnowledgeLive,
  type KnowledgeSearchResult,
  type LiveSourceRef,
  type SyncedFrom,
  passageFilterFields,
  searchKnowledge,
  searchKnowledgeLive,
} from "../api";
import { type NewReportSearch, searchReference } from "../api/reports";
import { NOT_ANSWERED, SINCE } from "../lib/pastTimeWords";
import { Alert } from "../components/ui/Alert";
import { BusyButton } from "../components/ui/BusyButton";
import { DegradedNotes } from "../components/ui/DegradedNotes";
import { DiscussionCitation, DiscussionCitationLink, discussionLabel } from "../components/DiscussionCitation";
import { ExternalLink } from "../components/ui/ExternalLink";
import { ListRow } from "../components/ui/ListRow";
import { ListTime } from "../components/ui/ListTime";
import { ReportMissingButton, ReportProblemButton } from "../flows/ReportProblemButton";
import { citedLink } from "../lib/discussion";
import { displayLink } from "../lib/displayLink";
import { andList, relativeTime, truncate } from "../lib/format";
import { parseChTime } from "../lib/chTime";
import {
  type RefusedSearchControl,
  cursorFiltersChanged,
  errorLine,
  humanizeError,
  refusedSearchControl,
} from "../lib/errorWords";
import { citation } from "../lib/locator";
import { NO_MATCH, SEVERAL_PLACES, TIE_LINE } from "../lib/passageWords";
import { useLastPageFocus } from "../lib/useLastPageFocus";
import { useRowNav } from "../lib/useRowNav";
import { MAYBE_DELETED } from "./DocumentAtTime";
import { PassageFilterRow, passageFiltersSent, usePassageFilters } from "./LibraryPassageFilters";
import { LiveSourcePicker, LiveSourceResults } from "./LiveSourcePicker";

// The passages a search lists first, and how many more each "Show more" adds.
const TOP_K = 10;
// The most knowledge.search lists (`MAX_SEARCH_TOP_K`, server/knowledge/domain/documents.py).
const MAX_TOP_K = 100;

// A change to the filter row is sent this long after the last one, so typing an exact text
// sends one search.
const FILTER_DEBOUNCE_MS = 250;
// Said in place of the hits when filters are on and none matched, with "Clear filters".
const NO_MATCH_FILTERED = "No passage matches these filters.";
// Said of an answer from a server that did not read a filter sent.
const NOT_ALL_APPLIED = "Not every filter was applied. Search again.";

// What a hit shows of its passage; the document holds the rest.
const EXCERPT_CHARS = 280;

function excerpt(text: string): string {
  return truncate(text.replace(/\s+/g, " ").trim(), EXCERPT_CHARS);
}

/** What the hits on screen answer: the query, how many were asked for, whether asking for
 *  more found none, and what the filter row sent with it. */
interface Asked {
  query: string;
  topK: number;
  done: boolean;
  /** A filter was sent: no hit is then "No passage matches these filters." */
  filtered: boolean;
  /** Ordered by date: paged by the answer's cursor, not by asking for more. */
  recent: boolean;
  /** The server named a filter sent among the fields it ignored. */
  stale: boolean;
}

/** The status line: what the hits on screen are. While more may be behind them (a read
 *  that asked for more has not come back with none new), they are the best so far. An
 *  answer that left something out (`partial`) and lists nothing is a count of none, never
 *  a claim that nothing matches. */
function countText(hits: KnowledgeHit[] | null, asked: Asked, partial: boolean): string {
  if (hits === null) return "";
  const passages = `${hits.length} passage${hits.length === 1 ? "" : "s"}`;
  if (hits.length === 0) return partial ? passages : asked.filtered ? NO_MATCH_FILTERED : NO_MATCH;
  if (asked.recent) return `${passages}, newest first`;
  if (!asked.done) return hits.length === 1 ? "The best passage" : `The best ${hits.length} passages`;
  return passages;
}

// The methods that rank a search's vector leg, by the settings dialog's names without
// the gloss on brute force, the approximate one first.
const METHOD_LABELS = [
  ["hnsw", "HNSW index"],
  ["brute_force", "Brute force"],
] as const;

// Why a search ranked an indexed namespace by brute force, for each word the server sends.
// A word a later server sends has none and is not shown.
const SKIP_WORDS = new Map([
  ["building", "index building"],
  ["merging", "index merging"],
  ["filtered", "filtered search"],
  ["page_size", "large page"],
  ["requested", "brute force requested"],
  ["unverified", "index not verified"],
  ["failed", "index failed"],
]);

// What ranks a search's lexical leg: a namespace's stored term counts, or its chunks'
// text. A word a later server sends has no label and is not shown.
const LEXICAL_LABELS = [
  ["postings", "Postings"],
  ["text", "Text"],
] as const;

/** What ranked the vector leg of the search on screen, and why any indexed namespace was
 *  scanned (in a search of several places, with the place), then what ranked its lexical
 *  leg, then that the lexical leg's last score was a tie cut by meaning; "" for a search
 *  with neither leg and for a server that does not say. A leg a later server names as tied
 *  adds no sentence. */
function methodText(found: KnowledgeSearchResult, placeLabel?: (namespace: string) => string): string {
  const ranked = found.vector_methods ?? [];
  const methods = METHOD_LABELS.filter(([method]) => ranked.includes(method)).map(([, label]) => label);
  const why = (found.vector_index_skipped ?? []).flatMap((skip) => {
    const words = SKIP_WORDS.get(skip.reason);
    return words ? [placeLabel ? `${words} in ${placeLabel(skip.namespace)}` : words] : [];
  });
  const lexical = LEXICAL_LABELS.filter(([method]) => found.lexical_methods?.includes(method)).map(
    ([, label]) => label,
  );
  return [
    methods.length ? `Vector search method: ${andList(methods)}${why.length ? ` (${why.join(", ")})` : ""}.` : "",
    lexical.length ? `Lexical search method: ${andList(lexical)}.` : "",
    found.tie_shortlisted_legs?.includes("lexical") ? TIE_LINE : "",
  ]
    .filter(Boolean)
    .join(" ");
}

/** A hit's name among the others: its document and its chunk. */
function hitKey(h: KnowledgeHit): string {
  // Two places can hold the same address.
  return `${h.namespace ?? ""}/${h.source_uri}#${h.chunk_idx}`;
}

/** The last path segment of a source URI, its document's short name. */
function shortName(uri: string): string {
  return (
    uri
      .replace(/[?#].*$/, "")
      .replace(/\/+$/, "")
      .split("/")
      .pop() || uri
  );
}

/** Where an imported copy is from and how old its text is at most: its source, and
 *  `synced_at` (an assigned source's last verified turn, an MCP worker copy's last read
 *  that matched its text), never later than now, whatever the two clocks say. A copy
 *  whose source is not syncing says so: its text may be behind the source's. */
function fromText(synced: SyncedFrom, notSyncing: boolean): string {
  const at = parseChTime(synced.synced_at);
  const checked = at ? relativeTime(new Date(Math.min(at.getTime(), Date.now())).toISOString()) : "";
  return [
    synced.name && `from ${synced.name}`,
    checked ? `checked ${checked}` : "last check unknown",
    notSyncing && "source not syncing",
  ]
    .filter(Boolean)
    .join(", ");
}

/** What a search reads: this library, or every place (how many once the places are known,
 *  and how many it leaves out). */
function hint(everywhere: boolean, waiting: boolean, places: number, notSearched: number, tagged: boolean): string {
  const known = everywhere && !waiting;
  const where = !everywhere
    ? "this library"
    : waiting
      ? "every place you read"
      : `${places} place${places === 1 ? "" : "s"}`;
  const left =
    known && notSearched > 0 ? `; ${notSearched} other place${notSearched === 1 ? " is" : "s are"} not searched` : "";
  // With "All of these tags" on, the list's tags narrow the search too.
  return tagged
    ? `Searches the documents in ${where} that carry every tag chosen${left}.`
    : `Searches every document in ${where}, whatever the tag filter${left}.`;
}

const NO_TAGS: string[] = [];

/** The panel's id, for the toggle in the Library's toolbar that opens it (`aria-controls`). */
export const PASSAGES_PANEL_ID = "library-passages";

/** The open panel below the Library's toolbar; its toggle is the toolbar's. */
export function LibraryPassages({
  identity,
  namespaces = [],
  waiting = false,
  everywhere = false,
  unavailable = null,
  notSearched = 0,
  placeLabel,
  navEnabled,
  knownAsOf = null,
  tags = NO_TAGS,
  onCoverage,
  onHitsShown,
  onOpen,
}: {
  identity: Pick<Identity, "org" | "namespace">;
  /** The other places searched beside `identity`'s, in a search everywhere. */
  namespaces?: string[];
  /** The places to search are still being read: a search waits for them. */
  waiting?: boolean;
  /** A search of every place the person reads, whatever is known of them yet. */
  everywhere?: boolean;
  /** Why the places to search are not known (the list's read failed): a search says it. */
  unavailable?: string | null;
  /** Places a search everywhere leaves out (refused, past the most one read takes). */
  notSearched?: number;
  /** A place's name, for the hits of a search of several: each says where it is. */
  placeLabel?: (namespace: string) => string;
  /** The arrows move through the hits (off while a dialog is open). */
  navEnabled: boolean;
  /** The record time the search reads at; null searches the documents as they are now. */
  knownAsOf?: string | null;
  /** The tags chosen in the Library's list, as its documents store them: "All of these
   *  tags" searches the documents that carry every one. */
  tags?: string[];
  /** Told the coverage of the answer on screen; null when it has none. */
  onCoverage?: (coverage: Coverage | null) => void;
  /** Told whether hits show, so the list below hands its row keys over to them. */
  onHitsShown: (shown: boolean) => void;
  /** Open the document a hit is from, in the place it is in. */
  onOpen: (sourceUri: string, namespace?: string) => void;
}) {
  const { org, namespace: home } = identity;
  const [query, setQuery] = useState("");
  // The answer on screen: its hits, how their legs were ranked, and what the live
  // sources it named answered (null: it named some and holds no live section).
  const [answer, setAnswer] = useState<(KnowledgeSearchResult & { live?: KnowledgeLive | null }) | null>(null);
  const hits = answer?.results ?? null;
  // What a report of missing knowledge says of the last response; null when that response
  // cannot be reported (none yet, it failed, it carried no request id, a record time).
  const [unfound, setUnfound] = useState<NewReportSearch | null>(null);
  // What the hits on screen answer: the query searched, how many were asked for, and
  // whether asking for more found none (the op keeps one hit per section, so a short
  // answer is no sign that nothing is left).
  const [asked, setAsked] = useState<Asked>({
    query: "",
    topK: TOP_K,
    done: false,
    filtered: false,
    recent: false,
    stale: false,
  });
  // The filter row, and what a search sends for it.
  const filters = usePassageFilters();
  const sent = passageFiltersSent(filters.state, tags, !!knownAsOf);
  const sentKey = JSON.stringify(passageFilterFields(sent));
  // The server's words for a refused search, and the control its code names.
  const [refused, setRefused] = useState<{ control: RefusedSearchControl; text: string } | null>(null);
  const [busy, setBusy] = useState(false);
  // The search running names live sources.
  const [liveBusy, setLiveBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);
  // The live sources picked, in the order picked, and the org they were picked in; kept
  // in no browser store.
  const [picked, setPicked] = useState<{ org: string; sources: LiveSourceRef[] }>({ org, sources: [] });
  // The picks of another org are none of this one's.
  const here = picked.org === org ? picked.sources : [];
  const selection = here.filter((s) => s.namespace === home || namespaces.includes(s.namespace));
  // A picked source whose place is no longer searched is dropped. A search at a record
  // time reads one place and takes no live source: the picks wait for the time to clear.
  // While the places are not known none is named, and the picks wait for them.
  const kept = knownAsOf || waiting || unavailable ? here : selection;
  if (picked.org !== org || kept.length !== picked.sources.length) setPicked({ org, sources: kept });
  const live = knownAsOf ? [] : selection;
  const searching = useRef<AbortController | null>(null);
  // The places the hits on screen were searched in.
  const searchedFor = useRef("");
  // A search still running when the panel goes (another place) is dropped, and the
  // coverage reported for its hits goes with them.
  const reportCoverage = useRef(onCoverage);
  reportCoverage.current = onCoverage;
  useEffect(
    () => () => {
      searching.current?.abort();
      reportCoverage.current?.(null);
    },
    [],
  );
  const shown = !!hits?.length;
  const rowNav = useRowNav({ enabled: navEnabled && shown });
  const listEl = useRef<HTMLOListElement | null>(null);
  const fieldEl = useRef<HTMLInputElement | null>(null);
  const entryEl = useRef<HTMLSpanElement | null>(null);
  // Opened from the toolbar, which stays at the top as the list scrolls: the field takes
  // the focus, which brings the panel into view wherever the list was.
  useEffect(() => {
    fieldEl.current?.focus();
  }, []);
  const nav = useCallback(
    (el: HTMLOListElement | null) => {
      rowNav(el);
      listEl.current = el;
    },
    [rowNav],
  );
  useEffect(() => {
    onHitsShown(shown);
    return () => onHitsShown(false);
  }, [shown, onHitsShown]);

  // The search last asked for: run again on the new places when they change, or once they
  // are known, so the hits always answer the places named.
  const want = useRef<string | null>(null);
  // A search asked for while the places were still being read.
  const parked = useRef(false);
  const placesKey = [
    identity.org,
    everywhere ? "everywhere" : "here",
    knownAsOf ?? "",
    identity.namespace,
    ...namespaces,
  ].join("\n");
  // The entry leaves with its reference: a focus on it goes to the query.
  const dropUnfound = () => {
    if (entryEl.current?.contains(document.activeElement)) fieldEl.current?.focus();
    setUnfound(null);
  };
  // `cursor` reads the page after the hits on screen, for the same query and filters.
  const search = async (q: string, topK: number, cursor?: string) => {
    if (!q) return;
    want.current = q;
    searching.current?.abort();
    // Parked until the places are known; said, not spun, when they could not be read. Hits of
    // other places would read as these places' answer, so they go.
    parked.current = waiting || !!unavailable;
    setBusy(!unavailable);
    // A parked search sends nothing yet.
    setLiveBusy(!parked.current && live.length > 0);
    setError(unavailable ?? null);
    setRefused(null);
    if (parked.current) {
      setAnswer(null);
      dropUnfound();
      onCoverage?.(null);
      return;
    }
    // Hits of other places do not stand for these: a failure here keeps only these places'.
    // Their coverage goes with them: it describes the answer that left the screen. So does
    // the reference to their search, which a report would file in the place now shown.
    if (searchedFor.current !== placesKey) {
      setAnswer(null);
      dropUnfound();
      onCoverage?.(null);
    }
    searchedFor.current = placesKey;
    const ctrl = new AbortController();
    searching.current = ctrl;
    const sending = cursor ? { ...sent, cursor } : sent;
    // The `X-Request-Id` of this search's response, which a report of it names.
    let requestId = "";
    const onRequestId = (id: string) => {
      requestId = id;
    };
    try {
      const found = live.length
        ? await searchKnowledgeLive(identity, q, topK, {
            signal: ctrl.signal,
            // Every picked source is in a place the request reads: `selection` holds no other.
            namespaces,
            liveSources: live,
            filters: sending,
            onRequestId,
          })
        : await searchKnowledge(identity, q, topK, {
            signal: ctrl.signal,
            namespaces,
            filters: sending,
            onRequestId,
            ...(knownAsOf ? { knownAsOf } : {}),
          });
      // No block: today's passages from a server that did not read the time.
      if (knownAsOf && !found.coverage) throw new Error(NOT_ANSWERED);
      if (!ctrl.signal.aborted) {
        onCoverage?.(found.coverage ?? null);
        // A server a release behind names the filters it did not read: its hits are not the
        // filtered ones, and a page it answered is no next page.
        const fields = passageFilterFields(sending);
        const stale = (found.ignored_args ?? []).some((name) => name in fields);
        const before = new Set(q === asked.query ? (hits ?? []).map(hitKey) : []);
        const added = found.results.some((h) => !before.has(hitKey(h)));
        // A page added by cursor keeps the notes of the pages before it: the list on screen
        // is theirs too.
        setAnswer(
          cursor && !stale
            ? {
                ...found,
                results: [...(hits ?? []), ...found.results],
                degraded: [...(answer?.degraded ?? []), ...(found.degraded ?? [])],
              }
            : found,
        );
        // The last response alone: after a page by cursor, that page's id, notes and hits.
        if (requestId && !knownAsOf) setUnfound(searchReference(requestId, "knowledge.search", found));
        else dropUnfound();
        setAsked({
          query: q,
          topK,
          done: topK > TOP_K && !added,
          filtered: Object.keys(fields).length > 0,
          recent: !!sent.recent,
          stale,
        });
      }
    } catch (e) {
      if (ctrl.signal.aborted) return;
      // The cursor was made for other filters: the list starts again from its first page.
      if (cursor && cursorFiltersChanged(e)) {
        void search(q, TOP_K);
        return;
      }
      // A report names a response, and the last one failed.
      dropUnfound();
      // The hits it would have replaced stay (a failed Show more, say).
      const control = refusedSearchControl(e);
      if (control) setRefused({ control, text: errorLine(e, { read: true }) });
      else setError(humanizeError(e, { read: true }));
    } finally {
      if (!ctrl.signal.aborted) setBusy(false);
    }
  };

  // The search of the latest render: one that starts after a wait reads the places, the
  // picks and the filters on screen then, not those of the render that asked for it.
  const latestSearch = useRef(search);
  latestSearch.current = search;

  // Runs when the places change or arrive (the search reads the latest render's).
  useEffect(() => {
    if (!want.current) return;
    if (searchedFor.current === placesKey && !parked.current && !waiting && !unavailable) return;
    void search(want.current, TOP_K);
  }, [placesKey, waiting, unavailable]);

  // A change to the filter row drops the answer on its way, which is for the filters before,
  // and searches the query on screen again from its first page.
  const filtersSeen = useRef(sentKey);
  useEffect(() => {
    if (filtersSeen.current === sentKey) return;
    filtersSeen.current = sentKey;
    if (!want.current) return;
    searching.current?.abort();
    setBusy(true);
    const timer = setTimeout(() => void latestSearch.current(want.current ?? "", TOP_K), FILTER_DEBOUNCE_MS);
    return () => clearTimeout(timer);
  }, [sentKey]);

  // A search by date is paged by its cursor. More may be behind any other answer until
  // asking for more adds none, up to the most the op lists. An answer that left a filter
  // out offers no more of itself.
  const nextCursor = asked.recent ? (answer?.next_cursor ?? null) : null;
  const more = !asked.stale && (asked.recent ? !!nextCursor : !!hits?.length && !asked.done && asked.topK < MAX_TOP_K);
  // The last Show more removes the button that held the focus: it goes to the first hit
  // that read added, else the last hit, else the field.
  const markShown = useLastPageFocus({
    loading: busy,
    more,
    rows: () =>
      Array.from(listEl.current?.querySelectorAll<HTMLElement>("[data-hit-key]") ?? [], (el) => [
        el.dataset.hitKey ?? "",
        el,
      ]),
    fallback: () => fieldEl.current,
  });
  // The answer carries a note: part of it is missing.
  const partial = (answer?.degraded ?? []).length > 0;
  const count = countText(hits, asked, partial);
  // A partial answer with no hit blames no filter.
  const noMatchFiltered = hits?.length === 0 && asked.filtered && !partial;
  // Beside the count of the hits it ranked; a search that found none says only that.
  const method = shown && answer ? methodText(answer, placeLabel) : "";

  // Built once per answer, not per keystroke in the field above it.
  const list = useMemo(
    () =>
      hits && (
        <ol
          ref={nav}
          // Dimmed while the next answer is read.
          className={`space-y-2 ${busy ? "opacity-60" : ""}`}
          aria-label="Passages found"
          aria-busy={busy || undefined}
        >
          {hits.map((h, i) => {
            const cited = citation(h);
            const synced = h.synced_from;
            // A passage is headed by its document's title, else its address's last part.
            const name = h.title || shortName(h.source_uri);
            // The whole address too, so two documents of one name tell apart; an imported
            // copy's address is a hash, which tells a reader nothing.
            const address = !synced && name !== h.source_uri ? h.source_uri : "";
            const from = synced ? fromText(synced, h.use_guidance?.freshness?.source === "not_syncing") : "";
            // Only a link that passed the check becomes an `href`.
            const said = h.discussion ?? null;
            // A meeting's or chat's passage opens where it was said; the row's link is not
            // shown again when it is that one (a recording a search gave the hit as its link).
            const turnHref = said ? citedLink(said, h.source_link)?.href : undefined;
            const link = displayLink(h.source_link);
            const sourceShown = link && link !== turnHref ? link : null;
            const dated = parseChTime(h.source_modified_at) ? h.source_modified_at : null;
            // A key the citation already names is not named again.
            const matched = (h.keys_matched ?? []).filter((k) => k !== h.locator?.key_path);
            const excerptId = `${PASSAGES_PANEL_ID}-excerpt-${i}`;
            return (
              <li key={hitKey(h)}>
                <ListRow>
                  <button
                    type="button"
                    data-row-open=""
                    data-hit-key={hitKey(h)}
                    // Named by what the row shows but the excerpt, which is its description.
                    aria-label={[
                      `Open ${h.title || h.source_uri}`,
                      h.title && address,
                      from,
                      h.section,
                      said ? discussionLabel(said) : "",
                      cited,
                      matched.length ? `matched ${matched.join(", ")}` : "",
                      h.since === "changed" ? SINCE.changed.text : "",
                      h.restored_since ? MAYBE_DELETED : "",
                    ]
                      .filter(Boolean)
                      .join(", ")}
                    aria-describedby={excerptId}
                    onClick={() => onOpen(h.source_uri, h.namespace || undefined)}
                    className="list-row-open block w-full"
                  >
                    <span className="flex flex-wrap items-center gap-2 text-sm">
                      <span className="font-medium break-all">{name}</span>
                      {address && <span className="min-w-0 truncate font-mono text-xs text-text-muted">{address}</span>}
                      {from && <span className="text-text-muted">{from}</span>}
                      {h.section && <span className="text-text-muted">{h.section}</span>}
                      {said && <DiscussionCitation discussion={said} />}
                      {placeLabel && h.namespace && (
                        <span className="text-text-muted">in {placeLabel(h.namespace)}</span>
                      )}
                      {cited && <Badge size="sm" state="neutral" text={cited} />}
                      {h.since === "changed" && (
                        <Badge size="sm" state={SINCE.changed.state} text={SINCE.changed.text} />
                      )}
                      {h.restored_since && <Badge size="sm" state="warning" text={MAYBE_DELETED} />}
                      {matched.map((k) => (
                        <Badge key={k} size="sm" state="neutral" text={k} />
                      ))}
                    </span>
                    <span id={excerptId} className="mt-1 line-clamp-2 text-sm text-text-muted">
                      {excerpt(h.content)}
                    </span>
                  </button>
                  {/* Beside the open button, never inside it: the row opens the document in
                      Loom, the link opens it at its source. */}
                  <div className="mt-1 flex flex-wrap items-center gap-x-3 gap-y-1 text-xs text-text-muted">
                    {dated && (
                      <span>
                        Source date <ListTime time={dated} quiet />
                      </span>
                    )}
                    {said && (
                      <DiscussionCitationLink
                        discussion={said}
                        sourceLink={h.source_link}
                        name={name}
                        id={`${PASSAGES_PANEL_ID}-turn-${i}`}
                      />
                    )}
                    {sourceShown && (
                      <ExternalLink href={sourceShown} size="sm" className="list-row-control">
                        Source link<span className="sr-only">{`: ${name}`}</span>
                      </ExternalLink>
                    )}
                    {/* A hit carries the revision it was read from and no `doc_id`: the
                        dialog reads that from the document, in the place the hit is in. */}
                    <span className="list-row-control">
                      <ReportProblemButton
                        place={{ org, namespace: h.namespace || home }}
                        target={{ kind: "document", uri: h.source_uri }}
                        name={name}
                        read={{ write: { kind: "document", docId: "", revision: h.revision ?? 0 } }}
                      />
                    </span>
                  </div>
                </ListRow>
              </li>
            );
          })}
        </ol>
      ),
    [hits, busy, nav, onOpen, placeLabel, org, home],
  );

  return (
    <section id={PASSAGES_PANEL_ID} aria-label="Find a passage" className="mb-4 rounded-sm border border-border p-3">
      <div className="space-y-3">
        <p id={`${PASSAGES_PANEL_ID}-hint`} className="text-xs text-text-muted">
          {/* No claim of what it searches while the places could not be read. */}
          {!unavailable &&
            (knownAsOf
              ? "Searches the passages this library held at the time set. "
              : `${hint(everywhere, waiting, namespaces.length + 1, notSearched, !!sent.tagsEvery?.length)} `)}
          Each passage is cited by the revision it was read from and its place.
        </p>
        <form
          className="flex gap-2"
          onSubmit={(e) => {
            e.preventDefault();
            void search(query.trim(), TOP_K);
          }}
        >
          <div className="min-w-0 flex-1">
            <SearchField
              ref={fieldEl}
              value={query}
              onChange={setQuery}
              placeholder="What the passage says or names, e.g. retention period"
              aria-label="Passage to find"
              aria-describedby={
                refused?.control === "query"
                  ? `${PASSAGES_PANEL_ID}-hint ${PASSAGES_PANEL_ID}-refused`
                  : `${PASSAGES_PANEL_ID}-hint`
              }
            />
            {refused?.control === "query" && (
              <p id={`${PASSAGES_PANEL_ID}-refused`} role="alert" className="mt-1 text-xs text-danger">
                {refused.text}
              </p>
            )}
          </div>
          <BusyButton type="secondary" htmlType="submit" disabled={!query.trim()} busy={busy}>
            Find
          </BusyButton>
        </form>
        <PassageFilterRow
          state={filters.state}
          set={filters.set}
          tags={tags}
          pastTime={!!knownAsOf}
          refused={refused}
        />
        {!knownAsOf && (
          <LiveSourcePicker
            org={org}
            places={[home, ...namespaces]}
            placeLabel={placeLabel}
            // The picks held count toward the most, and a change keeps them.
            picked={kept}
            onChange={(sources) => setPicked({ org, sources })}
          />
        )}
        {error && <Alert role="alert" state="danger" text={error} />}
        {asked.stale && hits && <Alert role="alert" state="warning" text={NOT_ALL_APPLIED} />}
        <div className="flex flex-wrap items-center gap-x-3 gap-y-1">
          {/* In the page from the start, so a screen reader announces each new count. */}
          <p role="status" className="text-xs text-text-muted">
            {busy && liveBusy ? "Searching live sources" : method ? `${count}. ${method}` : count}
          </p>
          {noMatchFiltered && (
            <Button
              type="empty"
              htmlType="button"
              onClick={() => {
                // The button leaves with the filters: focus goes to the query.
                fieldEl.current?.focus();
                filters.clear();
              }}
            >
              Clear filters
            </Button>
          )}
          {/* One entry for an answer with hits and for one with none: this row is the
              panel's empty state. A report belongs to one place, so under a search of
              several the entry is unavailable and says why. */}
          {unfound && (
            <span ref={entryEl} className="ml-auto">
              <ReportMissingButton
                place={{ org, namespace: home }}
                search={unfound}
                unavailable={namespaces.length > 0 ? SEVERAL_PLACES : null}
              />
            </span>
          )}
        </div>
        <DegradedNotes notes={answer?.degraded ?? []} />
        {shown && list}
        {more && hits && (
          <BusyButton
            type="secondary"
            htmlType="button"
            busy={busy}
            onClick={() => {
              markShown(hits.map(hitKey));
              if (nextCursor) void search(asked.query, TOP_K, nextCursor);
              else void search(asked.query, Math.min(asked.topK + TOP_K, MAX_TOP_K));
            }}
          >
            Show more
          </BusyButton>
        )}
        {answer?.live !== undefined && <LiveSourceResults live={answer.live} placeLabel={placeLabel} />}
      </div>
    </section>
  );
}
