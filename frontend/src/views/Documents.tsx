import {
  type DragEvent,
  lazy,
  memo,
  type ReactNode,
  startTransition,
  Suspense,
  useCallback,
  useDeferredValue,
  useEffect,
  useLayoutEffect,
  useMemo,
  useRef,
  useState,
} from "react";
import { flushSync } from "react-dom";
import { Badge } from "@clickhouse/click-ui/Badge";
import { Button } from "@clickhouse/click-ui/Button";
import { ButtonGroup } from "@clickhouse/click-ui/ButtonGroup";
import { Checkbox } from "@clickhouse/click-ui/Checkbox";
import { Icon } from "@clickhouse/click-ui/Icon";
import { Link } from "@clickhouse/click-ui/Link";
import { SearchField } from "@clickhouse/click-ui/SearchField";
import { Select } from "@clickhouse/click-ui/Select";
import {
  ApiError,
  type Coverage,
  listKnowledge,
  deleteKnowledge,
  restoreKnowledge,
  type RestoreRefusal,
  bulkDeleteKnowledge,
  downloadKnowledge,
  getKnowledge,
  liveOf,
  liveRevision,
  updateKnowledgeMetadata,
  fetchKnowledgePreview,
  PREVIEW_TEXT_BYTES,
  RUN_LIST_MAX_SERVED_KEY,
  textDownloadName,
  type KnowledgeEntry,
  type KnowledgeDocument,
  type LiveRevision,
  type InlinePreview,
  type CollectionEntry,
  type CheckStateOut,
  type OpenDocument,
} from "../api";
import { HiddenTextBanner } from "../components/docs/HiddenTextBanner";
import { setViewParam, urlParam, useStore, useIdentity } from "../lib/state";
import { RUNS_SERVED_THIS } from "../lib/runsWords";
import { PageLink } from "../components/PageLink";
import { invalidateSharedCollections } from "../lib/collectionPlaces";
import { InYourSessions } from "../components/InYourSessions";
import { docsCount, docsText } from "../lib/docsText";
import { takeUpNamespace } from "../lib/takeUpNamespace";
import { useCollectionTakeUp } from "../lib/useCollectionTakeUp";
import { isCollectionName, isMemoryNamespace, kindOf } from "../lib/namespace";
import { canCallOwnConnections } from "../lib/ownConnections";
import { canCall } from "../lib/canCall";
import { AskAboutThis, exact, quoted } from "../components/AskAboutThis";
import { RowSkeleton } from "../components/Skeleton";
import { SkillsLink } from "../components/SkillsLink";
import { toast, toastError, toastWithId } from "../components/Toast";
import { committedAnyway, errorLine, refusedSearchControl, toastCommitted } from "../lib/errorWords";
import { isPublicationPending } from "../lib/errors";
import { EXCLUDE_FROM_SOURCE, excludeConfirm, sourceOfTags } from "../lib/knowledgeSources";
import { sendExclusion } from "../lib/sourceExclusion";
import { confirmAction } from "../components/ConfirmDialog";
import { WriteConflictDialog } from "../components/WriteConflictNotice";
import { CREATE_ONLY, type WriteConflict, changedSinceListed, conflictOf, overRevision } from "../lib/guardedWrite";
import { IconButton } from "../components/IconButton";
import { LeaveOutOfChecks } from "../components/LeaveOutOfChecks";
import { ListRow, Loading, LoadingSkeleton, PageHeader, TagList, Tip, Unavailable } from "../components/ui";
import { canWrite, needsRole, useNamespaceRoleRead } from "../lib/namespaceRole";
import { ROLE_LOADING, callReason, needsLine } from "../lib/callReason";
import { BusyButton } from "../components/ui/BusyButton";
import { ListState } from "../components/ui/ListState";
import { DropZone } from "../components/ui/DropZone";
import { captureFileDrop } from "../lib/folderUpload";
import { ListTime } from "../components/ui/ListTime";
import { ExternalLink } from "../components/ui/ExternalLink";
import { DiscussionTurns } from "../components/DiscussionTurns";
import { displayLink } from "../lib/displayLink";
import { ListToolbar, ListToolbarSearch } from "../components/ui/ListToolbar";
import { RowMenu, type RowMenuItem } from "../components/ui/RowMenu";
import { DatasetsDialog } from "../flows/DatasetsDialog";
import { isRepositoryDocument, LockBadge } from "../components/docs/LockBadge";
import { DraftList } from "./library/DraftList";
import { setDocumentProtection } from "../api/documentRules";
import { Modal } from "../components/ui/Modal";
import {
  collectionsListState,
  collectionTitle,
  distinctTitle,
  namespaceLabel,
  repeatedTitles,
} from "../lib/collections";
import { fmtInt, formatBytesShort } from "../lib/format";
import { useAbortableEffect, useMounted } from "../lib/hooks";
import { ALL_DOCUMENTS, linkedAll, placeQuery } from "../lib/libraryPlace";
import { isRefusal, listAcross, MAX_PLACES_READ, type PlaceFailure } from "../lib/libraryAcross";
import { AddDocumentDialog } from "../flows/AddDocumentDialog";
import { LibraryCollections, treeOrder, useReadableCollections } from "./LibraryCollections";
import { useCollectionSharing } from "./CollectionSharing";
import { MoveDocumentsDialog, type MovePlace } from "../flows/MoveDocumentsDialog";
import { PlaceTitleLink, TopLevelPlaces } from "./LibraryHierarchy";
import { type DocumentDrop, expandedKey, LibraryTree } from "./LibraryTree";
import type { ClaimCreateVersion } from "../flows/CreateCollectionDialog";
import { useTreeHeight } from "../lib/useTreeHeight";
import { DocumentAtTime, DocumentRevisions, PAST_READ_ONLY } from "./DocumentAtTime";
import { LibraryPassages, PASSAGES_PANEL_ID } from "./LibraryPassages";
import { CheckQuote } from "./CheckQuote";
import { ReportProblemButton } from "../flows/ReportProblemButton";
import { SchemaCheckSection } from "../flows/SchemaCheckSection";
import { EditDocumentMetadataDialog } from "../flows/EditDocumentMetadataDialog";
import { PageContainer } from "../layout/PageContainer";
import { EmptyState } from "../components/EmptyState";
import { KnowledgeGaps } from "./KnowledgeGaps";
import { QueryHistorySources } from "./QueryHistorySources";
import { useAcrossRead } from "./useAcrossRead";
import { PastTimeControl, usePastTime } from "../components/PastTimeControl";
import { DateRange, type DayRange, dayBound, dayOf } from "../components/DateRange";
import { useUrlParam } from "../lib/useUrlParam";
import { NOT_ANSWERED } from "../lib/pastTimeWords";
import { ScopeBadge } from "../components/ScopeBadge";
import { oneOf } from "../lib/oneOf";
import { parseSearchQuery, toggleQueryToken } from "../lib/memoriesSearch";
import { useMedia, PHONE_QUERY } from "../lib/useMedia";
import { useDragHold } from "../lib/useDragHold";
import { useRowNav } from "../lib/useRowNav";
import { useLastPageFocus } from "../lib/useLastPageFocus";
import { useRowSelection } from "../lib/useRowSelection";
import { useTreeFocusHandoff } from "../lib/useTreeFocusHandoff";
import { focusViewHeading } from "../lib/place";
import { calloutId, JumpList, jumpToCallout, MarkedText } from "../components/docs/DocumentText";
import { useLinkTemplates } from "../components/docs/MarkCallout";
import { ReplacedByBadge } from "../components/docs/ReplacedByBadge";
import { TrustLine } from "../components/docs/TrustLine";
import { LegalHoldBadge, orderedHolds } from "../components/LegalHoldBadge";
import {
  canPlace,
  holdErrorCopy,
  holdLink,
  openHoldAction,
  openHoldItems,
  useHoldFacts,
  usePlacement,
} from "../lib/legalHolds";
import type { LegalHold } from "../api/legalHolds";
import { useWriterReason } from "../lib/namespaceRole";
import { notApplied, refusedField } from "../lib/notApplied";
import { mergeChecks, type TrustPart, trustWord } from "../lib/trust";
import {
  type LivingFilter,
  LivingEmpty,
  LivingFilters,
  livingOptions,
  livingSent,
  NO_FILTER,
  StaleHeader,
  useStewardshipStates,
} from "./LibraryLiving";
import { LibraryPropertyFilters, propertyFiltered, propertyValues } from "./LibraryPropertyFilters";

// The Dates button's row: the record time and the list's date range.
const DATES_PANEL_ID = "library-dates";
// The Checks button's panel: the namespace's document check.
const CHECKS_PANEL_ID = "library-checks";

// Loaded with the Library's place view; SourcesList decides whether its button shows.
const SourcesList = lazy(() => import("./SourcesList").then((m) => ({ default: m.SourcesList })));
// Loaded when My files' Add a source is pressed.
const AddSourceToDestination = lazy(() =>
  import("./SourceDestination").then((m) => ({ default: m.AddSourceToDestination })),
);
// Loaded when Protect… is pressed with documents selected.
const ProtectDialog = lazy(() =>
  import("../components/docs/ProtectDialog").then((m) => ({ default: m.ProtectDialog })),
);
// The item dialog opens on a click: its chunk loads on the first open, as in the memory
// drawer and on the Review queue's Stewardship tab.
const PlaceLegalHoldDialog = lazy(() =>
  import("../flows/PlaceLegalHoldDialog").then((m) => ({ default: m.PlaceLegalHoldDialog })),
);
const StewardshipDialog = lazy(() =>
  import("../flows/StewardshipDialog").then((m) => ({ default: m.StewardshipDialog })),
);
// Loaded when the Checks button opens the namespace's document check.
const LibraryChecks = lazy(() => import("./LibraryChecks").then((m) => ({ default: m.LibraryChecks })));
// Loaded when an address names a draft to review (`?draft=`).
const DraftReview = lazy(() => import("./library/DraftReview").then((m) => ({ default: m.DraftReview })));
// Loaded when a document's preview opens: the section reads only once it is unfolded.
const ServedRevisionsSection = lazy(() =>
  import("../flows/ServedRevisions").then((m) => ({ default: m.ServedRevisionsSection })),
);
// Loaded when a document's preview opens: its reports, the code it covers, what it was built
// from and into, its stale history and its properties.
const DocumentPanels = lazy(() =>
  import("../components/docs/DocumentPanels").then((m) => ({ default: m.DocumentPanels })),
);
// Loaded when the preview's Replaces… is pressed.
const ReplacesDialog = lazy(() => import("../flows/ReplacesDialog").then((m) => ({ default: m.ReplacesDialog })));
// A row with no trust word: one array, so a memoised row sees no change.
const NO_TRUST: readonly TrustPart[] = [];

const FIRST_SCREEN_ROWS = 12;
type SortBy = "recency" | "source" | "title" | "chunks" | "size";
const SORTS: ReadonlyArray<{ value: SortBy; label: string }> = [
  { value: "recency", label: "Latest upload" },
  { value: "source", label: "Newest at the source" },
  { value: "title", label: "Title (A–Z)" },
  { value: "chunks", label: "Most chunks" },
  { value: "size", label: "Largest first" },
];
const SOURCE_ORDER_IGNORED = "Newest at the source is not available on this deployment yet.";
const RANGE_IGNORED = "The date range is not available on this deployment yet.";
const HIDDEN_FILTER_IGNORED = "Holds hidden text is not available on this deployment yet.";
const HIDDEN_CHOICE_IGNORED = "Choosing the hidden passages agents read is not available on this deployment yet.";
// The eleven fields a Library row and its dialogs read. Unprojected, a page of a hundred
// is 72 kB, a third of it the content_preview no row renders (the row shows the
// description). A document's source link, source date and hidden-text fields come with
// its row when set and are not named: a server that predates them refuses a name it
// does not know.
const LIBRARY_LIST_FIELDS = [
  "source_uri",
  "title",
  "description",
  "tags",
  "ingested_at",
  "chunk_count",
  "superseded",
  "has_blob",
  "blob_size",
  "blob_content_type",
  "original_filename",
];

// Documents per read; "Load more" asks for the next 50 (knowledge.list has a cursor, no total).
const LIBRARY_PAGE = 50;

/** The document at exactly `uri`, read through its prefix page by page (newer documents
 *  under the same prefix come first), or null when the namespace does not hold it. */
async function findDocument(
  id: { org: string; namespace: string },
  uri: string,
  signal?: AbortSignal,
): Promise<KnowledgeEntry | null> {
  let cursor: string | undefined;
  do {
    const r = await listKnowledge(id, { uriPrefix: [uri], fields: LIBRARY_LIST_FIELDS, limit: 500, cursor, signal });
    const found = (r.rows || []).find((d) => d.source_uri === uri);
    if (found) return found;
    cursor = r.next_cursor ?? undefined;
  } while (cursor && !signal?.aborted);
  return null;
}

/** What an open of a document no longer in the namespace says. */
function sayGone(uri: string): void {
  toast(`${uri} is no longer in this library`, "info");
}

/** What the browser tab names: the collection shown, else the namespace shown (`shelf`), else
 *  nothing (a linked collection still read). My files without its address, even when another
 *  collection is titled so, as the tree's row shows it. */
function placeTitle(shown: CollectionEntry | null, repeated: Set<string>, shelf: string | null): string | undefined {
  if (shown) return shown.personal ? collectionTitle(shown) : distinctTitle(shown, repeated);
  if (shelf !== null) return namespaceLabel(shelf);
  return undefined;
}

/** The collection a Library link names (`?collection=`), or null for the header's namespace. */
function linkedCollection(): string | null {
  const name = new URLSearchParams(window.location.search).get("collection");
  // The page never prints text a link made up: only a collection's name counts.
  return isCollectionName(name) ? name : null;
}

/** A move is a new history entry, so Back steps through the places picked. `arriveFocus` and
 *  `note` are the arrival's focus and words (a tree pick keeps the person on its row). */
function moveTo(c: string | null, arriveFocus?: string, note?: string): void {
  useStore.getState().clearPendingDoc();
  useStore.getState().navigate("knowledge", { query: placeQuery(c), arriveFocus, note });
}

/** A row's key: its address, and in a list of several places its place too, since two
 *  places can hold the same address. */
function rowKeyOf(r: KnowledgeEntry, across: boolean): string {
  return across ? `${r.namespace ?? ""}\n${r.source_uri}` : r.source_uri;
}

/** A search reads the place shown, or every place the person reads. */
type SearchScope = "here" | "everywhere";

/** Why All documents' Add is unavailable when no place it adds to is known. */
const NO_PLACE_TO_ADD = "Open a collection or a memory namespace to add documents there.";
const NO_LIST_TO_ADD =
  "The collections could not be loaded, so My files is not known yet; load them again to add here.";
const ADD_WAITS = "My files is not known until the collections are loaded.";

// Why a restore left the document deleted (`knowledge.restore`'s `reason`).
const RESTORE_REFUSED: Record<RestoreRefusal, string> = {
  not_found: "the namespace no longer holds it",
  live: "a live version is already there",
  revision_mismatch: "it changed since it was deleted",
  not_restorable: "an erasure reached it, or no delete retired it",
  expired: "the delete is too old to undo",
};

export function Documents() {
  const picked = useIdentity();
  // The Library reads the header's namespace, or a collection picked here, as the URL names
  // it (`?collection=`): read on every render, so a navigation (a document opened from the
  // search), Back and Forward, and a namespace switch (which drops the key) all show at
  // once. A collection never becomes the header's namespace: that one is also where the
  // person's agents write.
  const [, setPicks] = useState(0);
  useStore((s) => s.navSeq); // a navigation renders the page again
  useEffect(() => {
    const onPop = () => setPicks((n) => n + 1);
    window.addEventListener("popstate", onPop);
    return () => window.removeEventListener("popstate", onPop);
  }, []);
  // All documents (`?place=all`) lists the documents of every place the person reads.
  const all = linkedAll();
  const collection = all ? null : linkedCollection();
  const pickCollection = useCallback((c: string | null) => {
    setViewParam("collection", c);
    setViewParam("place", null);
    // A document open in one place, or a link's still to open, is not in another.
    setViewParam("doc", null);
    useStore.getState().clearPendingDoc();
    setPicks((n) => n + 1);
  }, []);
  // A collection is read only once collection.list names it, so the page never shows or
  // writes one under the namespace's name, nor one the caller cannot open.
  const collections = useReadableCollections(picked.org, collection);
  const { error: listFailed, retry: retryList, reload: reloadCollections } = collections;
  const goTo = useCallback(
    (c: string | null, arriveFocus?: string, note?: string) => {
      // A collection is opened only once the list names it: a list that failed reads again.
      if (c && c !== ALL_DOCUMENTS && listFailed) retryList();
      if (c !== (linkedAll() ? ALL_DOCUMENTS : linkedCollection())) moveTo(c, arriveFocus, note);
    },
    [listFailed, retryList],
  );
  const mounted = useMounted();
  // Bumped whenever the place shown changes (a pick, Back, a correction, another namespace or
  // org), and by each create sent (tree or dialog), so only the latest opens what it made; a
  // failed read leaves it.
  const placeVersion = useRef(0);
  useLayoutEffect(() => {
    placeVersion.current += 1;
  }, [picked.org, picked.namespace, collection, all]);
  const claimCreateVersion = useCallback<ClaimCreateVersion>(() => {
    placeVersion.current += 1;
    return placeVersion.current;
  }, []);
  const openCreated = useCallback(
    (name: string, version: number, arriveFocus?: string) => {
      if (!mounted.current || version !== placeVersion.current) return;
      // The answer named the collection already shown: the create's refresh is enough.
      if (name === linkedCollection()) return;
      // The read starts before the move so the old list never says it is missing.
      flushSync(() => reloadCollections(name));
      moveTo(name, arriveFocus);
    },
    [reloadCollections],
  );
  const shown = collections.rows?.find((c) => c.namespace === collection) ?? null;
  // Read once for every list of places on the page, over the last answer (kept while it is
  // read again): titles two collections share show their address too.
  const repeated = useMemo(() => repeatedTitles(collections.kept?.rows ?? []), [collections.kept]);
  const byName = useMemo(
    () => new Map((collections.kept?.rows ?? []).map((c) => [c.namespace, c])),
    [collections.kept],
  );
  const resolving = !!collection && collections.rows === null && !listFailed;
  // Taken from the kept list, so the header holds steady while the list is read again.
  const headerCollection = collection ? (byName.get(collection) ?? null) : null;
  const treeCurrent = all ? ALL_DOCUMENTS : (shown?.namespace ?? (resolving ? collection : null));
  // A code or tracker namespace, or none, holds no documents: the Library then reads only a
  // collection picked here.
  const mine = useStore((s) => s.myNamespaces);
  const ownShelf = isMemoryNamespace(picked.namespace, mine);
  const { takenUp, takeUp: takeUpCollection } = useCollectionTakeUp(picked.org, collections.kept);
  const noPlace = !all && !shown && !resolving && !ownShelf;
  // With no namespace in the header, the Library opens the person's own files; a token that
  // is not a person's has none, so it stays on the top level, which lists the collections.
  const opensFirst = picked.namespace ? null : (collections.rows?.find((c) => c.personal) ?? null);
  const fallback = ownShelf
    ? `showing ${picked.namespace}`
    : opensFirst
      ? `showing ${collectionTitle(opensFirst)}`
      : "pick another";
  const createdTold = useRef("");
  // A list that names the linked collection no more leaves it for good; one that failed
  // shows the namespace for now and keeps the link, for "Load collections again".
  useEffect(() => {
    if (!collection || !collections.rows || shown) return;
    // Said, not done silently: a link to one, a revoke while shown, or one just created that
    // a replica does not list yet.
    // "Just created" is said once; a later visit to it is any other link's.
    const created = collections.expected === collection && createdTold.current !== collection;
    createdTold.current = created ? collection : createdTold.current;
    toast(
      created
        ? `${collection} was created but is not listed yet; ${fallback}.`
        : collections.truncated
          ? `${collection} is past the first collections listed here; ${fallback}.`
          : `${collection} is not among the collections you can read now; ${fallback}.`,
      "info",
    );
    pickCollection(null);
  }, [collection, collections.rows, collections.truncated, collections.expected, shown, pickCollection, fallback]);
  // A correction, not a pick: the entry is replaced, so Back leaves the Library.
  useEffect(() => {
    if (!collection && !all && opensFirst) pickCollection(opensFirst.namespace);
  }, [collection, all, opensFirst, pickCollection]);
  // In All documents what is added goes to the header's namespace, else to My files.
  const own = collections.kept?.rows.find((c) => c.personal) ?? null;
  const addsTo = all ? (ownShelf ? null : own) : shown;
  const identity = useMemo(() => (addsTo ? { ...picked, namespace: addsTo.namespace } : picked), [picked, addsTo]);
  // The place a preview or a dialog opened in: another one closes it.
  const place = `${identity.org}/${identity.namespace}${all ? "/all" : ""}`;
  // Each write stays in view for a role known to be below writer, with what it needs: a viewer
  // of the collection shown, or a role on the namespace that falls short of knowledge.add and
  // knowledge.delete (WRITER). While the role loads the writes say so and the selection waits,
  // so nothing flips from available to locked; a role the dashboard cannot know once read
  // (unread, a `*` claim over a lower grant, a scoped token with no row) keeps the writes and
  // the server decides.
  const roleRead = useNamespaceRoleRead(picked.namespace);
  const whoami = useStore((s) => s.whoami);
  // Who the tree remembers folds for. App draws no page before whoami answers (with auth off
  // it is the server's single user), so it is "" only for a token that names no subject.
  const subject = whoami?.subject ?? "";
  const viewerOfShown = shown && shown.role === "viewer" ? needsRole("writer", collectionTitle(shown)) : null;
  const roleLoading = !shown && (roleRead.loading || !whoami);
  const viewerHere = roleLoading ? ROLE_LOADING : needsLine("knowledge.delete", roleRead, whoami, picked.namespace);
  // The writes to `identity` (Add, the empty state): the collection shown, My files or the
  // header's namespace; each row's own are `reasonFor`'s.
  // `waits`: not known yet (a role or the collections still loading), rather than refused.
  const addReason = (): { reason: string; waits: boolean } | null => {
    if (addsTo) return addsTo === shown && viewerOfShown ? { reason: viewerOfShown, waits: false } : null;
    if (!all || ownShelf) return viewerHere ? { reason: viewerHere, waits: roleLoading } : null;
    // All documents without the header's namespace adds to My files, once the list names it.
    if (collections.kept) return { reason: NO_PLACE_TO_ADD, waits: false };
    return collections.error ? { reason: NO_LIST_TO_ADD, waits: false } : { reason: ADD_WAITS, waits: true };
  };
  const add = addReason();
  // The record time the search and the document panel read at (`?known_as_of=`). While
  // one is set the page changes nothing: every write is unavailable.
  const [time, setTime] = usePastTime();
  const then = time.knownAsOf;
  const [passagesCoverage, setPassagesCoverage] = useState<Coverage | null>(null);
  const writeReason = then ? PAST_READ_ONLY : (add?.reason ?? null);
  // Known to be unable to add, rather than not known yet: the empty state's words.
  const knownReadOnly = !!add && !add.waits;
  // Shared sources require the same admin standing as credential rotation. An admin claim
  // reaches no collection, so only the collection's own role decides.
  const sourcesAdmin = shown ? shown.role === "admin" : canCall("knowledge.source.rotate", roleRead.role, whoami);
  const sourcesConnected =
    canCallOwnConnections(whoami) &&
    whoami?.org === identity.org &&
    (shown
      ? shown.role === "writer" || shown.role === "admin"
      : canCall("knowledge.source.add", roleRead.role, whoami));
  const [sourcesPanel, setSourcesPanel] = useState<HTMLDivElement | null>(null);
  // The gaps tile lists other people's questions: an admin of the place shown sees it.
  const seesGaps = shown ? shown.role === "admin" : canCall("knowledge.gaps.list", roleRead.role, whoami);
  // The document check reads one namespace: no collection, and not All documents.
  const seesChecks = !shown && callReason("knowledge.inspect", roleRead, whoami, identity.namespace) === null;
  const checksOpen = useUrlParam("checks") === "1";
  // The documents the preview left out of the content checks, as "<namespace>/<source_uri>".
  const [leftOutOfChecks, setLeftOutOfChecks] = useState<ReadonlySet<string>>(new Set());
  const [, setChecksMoves] = useState(0);
  const toggleChecks = () => {
    setViewParam("checks", checksOpen ? null : "1");
    // The address moved without a navigation: the page reads it again.
    setChecksMoves((n) => n + 1);
  };
  const phone = useMedia(PHONE_QUERY);
  // The places are a tree beside the documents where <main> has room for both; narrower, or
  // not measured yet, the select stands in.
  const treeHeight = useTreeHeight();
  const besideTree = treeHeight !== null;
  useTreeFocusHandoff(besideTree);
  const pendingDocSourceUri = useStore((s) => s.pendingDocSourceUri);
  const clearPendingDoc = useStore((s) => s.clearPendingDoc);
  const [rows, setRows] = useState<KnowledgeEntry[] | null>(null);
  const [addOpen, setAddOpen] = useState(false);
  const [initialDrop, setInitialDrop] = useState<ReturnType<typeof captureFileDrop> | undefined>();
  useEffect(() => {
    if (!addOpen) setInitialDrop(undefined);
  }, [addOpen]);
  // New collection: the picker's dialog, which the empty Library opens too.
  const [creatingCollection, setCreatingCollection] = useState(false);
  // My files' Add a source: its dialog picks, or makes, the collection the source goes to.
  const [addingSource, setAddingSource] = useState(false);
  // An upload of many files has started: the dialog stays open when the place shown changes.
  const batchStarted = useRef(false);
  // The header's New › Document adds to the header's namespace: it steps aside while a
  // collection is shown (the header never holds one), so a document meant for it is added
  // from this page (All documents adds to it only when it holds documents).
  const elsewhere = resolving || noPlace || !!shown || (all && !ownShelf);
  useEffect(() => {
    useStore.getState().setLibraryElsewhere(elsewhere);
  }, [elsewhere]);
  useEffect(() => () => useStore.getState().setLibraryElsewhere(false), []);
  const [query, setQuery] = useState("");
  const searchRef = useRef<HTMLInputElement | null>(null);
  const focusSearchOnRead = useRef(false);
  const [sortBy, setSortBy] = useState<SortBy>("recency");
  // The Possibly stale, Mine to act on and property filters and Hide replaced, which the
  // server reads over every page.
  const [living, setLiving] = useState<LivingFilter>(NO_FILTER);
  const livingOn = living.stale || living.mine || propertyFiltered(living);
  // What the last read says was checked of the repositories, and a filter it did not apply.
  const [checked, setChecked] = useState<CheckStateOut[]>([]);
  const [notSupported, setNotSupported] = useState("");
  // The order the server lists and pages in: by the source's date for that sort, else by
  // upload, which every other sort arranges in the browser over the rows loaded.
  const serverOrder = sortBy === "source" ? "recent" : "ingested";
  // Only the documents holding text their original hid (`holds_hidden_text`).
  const [hiddenOnly, setHiddenOnly] = useState(false);
  // The list's date range, two local days kept in the address (`?from=`, `?to=`): the server
  // lists the documents dated inside it, so it covers the pages not loaded yet.
  const from = dayOf(useUrlParam("from"));
  const to = dayOf(useUrlParam("to"));
  const [, setRangeMoves] = useState(0);
  const setRange = (next: DayRange) => {
    setViewParam("from", next.from || null);
    setViewParam("to", next.to || null);
    // The address moved without a navigation: the page reads it again.
    setRangeMoves((n) => n + 1);
  };
  const rangeKey = `${from}/${to}`;
  const ranged = rangeKey !== "/";
  // The range the list reads: the one in the fields once it has held still, so a year typed a
  // digit at a time is one read, and no read sends a year half typed.
  const [readRange, setReadRange] = useState(rangeKey);
  useEffect(() => {
    const t = setTimeout(() => setReadRange(rangeKey), 250);
    return () => clearTimeout(t);
  }, [rangeKey]);
  const [readFrom, readTo] = readRange.split("/");
  const readIsRanged = readRange !== "/";
  const rangeSent = {
    ...(readFrom ? { since: dayBound(readFrom) } : {}),
    ...(readTo ? { until: dayBound(readTo, true) } : {}),
  };
  // A server a release behind read a page without the range: the range is dropped, the list
  // is read without it at once, and the page says why.
  const dropIgnoredRange = () => {
    setRange({ from: "", to: "" });
    setReadRange("/");
    toast(RANGE_IGNORED, "info");
  };
  // The Protected filter: only documents an agent cannot change. A server a release behind
  // lists every document and names the field among those it ignored; the filter is then
  // dropped and the page says why.
  const [protectedOnly, setProtectedOnly] = useState(false);
  const protectedSent = protectedOnly ? { protected: true } : {};
  const dropIgnoredProtected = () => {
    setProtectedOnly(false);
    toast(docsText("ui.review.protected_ignored"), "info");
  };
  // The Has draft filter: only documents with an agent's draft waiting for review (a writer's
  // list). A link may set it (`?has_draft=1`); a server a release behind ignores it as it
  // does Protected. A known viewer of the place shown has no draft listed, so neither the
  // filter nor its button applies; All documents spans places the person may write.
  const [draftAsked, setDraftAsked] = useState(() => urlParam("has_draft") === "1");
  const listsDrafts = shown ? shown.role !== "viewer" : all || canWrite(roleRead.role);
  const draftOnly = draftAsked && listsDrafts;
  const draftSent = draftOnly ? { has_open_draft: true } : {};
  const dropIgnoredDraft = () => {
    setDraftAsked(false);
    toast(docsText("ui.review.has_draft_ignored"), "info");
  };
  const draftButton = (className: string) =>
    listsDrafts && (
      <span className={className}>
        <IconButton
          icon="pencil"
          type={draftOnly ? "secondary" : "ghost"}
          label={docsText("ui.review.has_draft")}
          tooltip={docsText("ui.review.has_draft_hint")}
          aria-pressed={draftOnly}
          onClick={() => {
            setDraftAsked((v) => !v);
            setViewParam("has_draft", null);
          }}
        />
      </span>
    );
  const protectedButton = (className: string) => (
    <span className={className}>
      <IconButton
        icon="lock"
        type={protectedOnly ? "secondary" : "ghost"}
        label={docsText("ui.review.protected_only")}
        tooltip={docsText("ui.review.protected_only_hint")}
        aria-pressed={protectedOnly}
        onClick={() => setProtectedOnly((v) => !v)}
      />
    </span>
  );
  // The record time and the date range wait behind the Dates button, so the first document
  // keeps its place. Either one coming into force (a link, Back) opens them; the person
  // folds them, the button then filled while one is in force, as a filter in force is.
  const datesInForce = !!then || ranged;
  const [datesOpen, setDatesOpen] = useState(datesInForce);
  const [datesSeen, setDatesSeen] = useState({ then: !!then, ranged });
  if (datesSeen.then !== !!then || datesSeen.ranged !== ranged) {
    setDatesSeen({ then: !!then, ranged });
    if ((!!then && !datesSeen.then) || (ranged && !datesSeen.ranged)) setDatesOpen(true);
  }
  const datesButton = (className: string) => (
    <span className={className}>
      <IconButton
        icon="calendar-with-time"
        type={datesInForce ? "secondary" : "ghost"}
        label={datesInForce ? "Dates, some in force" : "Dates"}
        tooltip="Document dates, and the library as recorded at another time"
        aria-expanded={datesOpen}
        aria-controls={datesOpen ? DATES_PANEL_ID : undefined}
        onClick={() => setDatesOpen((v) => !v)}
      />
    </span>
  );
  const [passageHitsShown, setPassageHitsShown] = useState(false);
  const [passagesOpen, setPassagesOpen] = useState(false);
  // The arrows move through the list focus was last in: the passages or the documents.
  const [keysIn, setKeysIn] = useState<"documents" | "passages">("documents");
  const [bulkBusy, setBulkBusy] = useState(false);
  const [previewEntry, setPreviewEntry] = useState<KnowledgeEntry | null>(null);
  const [previewDoc, setPreviewDoc] = useState<KnowledgeDocument | null>(null);
  const [previewLoading, setPreviewLoading] = useState(false);
  const [previewFile, setPreviewFile] = useState<InlinePreview | null>(null);
  // The preview's Tables dialog: the typed datasets its file became.
  const [tablesFor, setTablesFor] = useState<KnowledgeEntry | null>(null);
  const [showText, setShowText] = useState(false);
  // The document a Replace writes over, with the revision the preview loaded (unset: the
  // dialog reads it as it opens) and the text a callout's Replace… opens with.
  const [replacing, setReplacing] = useState<{ entry: KnowledgeEntry; live?: LiveRevision; text?: string } | null>(
    null,
  );
  // The preview's Replaces… dialog.
  const [linkingReplaced, setLinkingReplaced] = useState(false);
  // A delete the document's revision refused: what is live now, over the page.
  const [deleteConflict, setDeleteConflict] = useState<{ entry: KnowledgeEntry; conflict: WriteConflict } | null>(null);
  // The documents being moved, their source and an optional destination picked by a drop.
  // Showing another place closes the dialog.
  const [moving, setMoving] = useState<{
    from: string;
    uris: string[];
    to?: string;
    action?: "add-to-collection";
  } | null>(null);
  // Whether the open Move to… dialog moved any document: prefer the search when it is mounted.
  const movedSome = useRef(false);
  const moveOpener = useRef<HTMLElement | null>(null);
  const openMove = useCallback(
    (from: string, uris: string[], options?: { to?: string; action?: "add-to-collection" }) => {
      movedSome.current = false;
      const active = document.activeElement;
      moveOpener.current = active instanceof HTMLElement && active !== document.body ? active : null;
      setMoving({ from, uris, ...options });
    },
    [],
  );
  useEffect(() => setMoving(null), [place]);
  const [editEntry, setEditEntry] = useState<KnowledgeEntry | null>(null);
  // The selected documents the Protect dialog covers, and a removal of protection in flight.
  const [protecting, setProtecting] = useState<KnowledgeEntry[] | null>(null);
  const [unprotecting, setUnprotecting] = useState(false);
  useEffect(() => setProtecting(null), [place]);
  // The document whose steward is shown: every reader of the row opens it, and the dialog
  // says the role a change needs.
  const [stewardOf, setStewardOf] = useState<KnowledgeEntry | null>(null);
  // The document a namespace admin places a legal hold on from its menu.
  const [holding, setHolding] = useState<KnowledgeEntry | null>(null);

  // `nextCursor` is the server's continuation, null once the namespace is fully loaded.
  // `scopeRef` stamps each first-page load so a "Load more" that resolves after the scope
  // moved on is dropped instead of appended under the wrong header.
  const [nextCursor, setNextCursor] = useState<string | null>(null);
  const [loadingMore, setLoadingMore] = useState(false);
  const scopeRef = useRef(0);

  // A tag filter is asked of the server, which returns the documents carrying every tag
  // (a server a release behind matches any one, and the list then requires every tag
  // itself), so it covers documents past the pages loaded so far. Debounced, so typing
  // `tag:…` sends one read.
  // The list filters by the text a render behind the box, so a keystroke paints the box
  // first; the memoised rows render again only when what they show changes.
  const listQuery = useDeferredValue(query);
  const parsedQuery = useMemo(() => parseSearchQuery(listQuery), [listQuery]);
  const filtering = listQuery.trim() !== "";
  // Where a search looks: the place shown, or every place. All documents reads every place
  // whatever is typed; each visit to another place starts here, from its first render.
  const [scopeOf, setScopeOf] = useState<{ at: string; scope: SearchScope }>({ at: place, scope: "here" });
  if (scopeOf.at !== place) setScopeOf({ at: place, scope: "here" });
  const scope = scopeOf.scope;
  const across = all || (scope === "everywhere" && filtering);
  // Every reload (Retry, a delete, an add, an edit) goes through the load effect below, so an
  // answer for a namespace the page has left is aborted and dropped.
  const [reloads, setReloads] = useState(0);
  const reload = () => setReloads((n) => n + 1);
  // The draft reviewed over the open preview (`?draft=`; the server's review link and the
  // Review queue name it beside `?doc=`). It shows once the preview of its document has
  // read it, a render after the preview opened, so it stacks over it: two dialogs opened
  // in one render each hide the other from assistive technology. Closing it leaves the
  // preview open. A draft of a new document, at an address no document holds yet, opens
  // alone (`newDraftAt`), and closing it leaves the address.
  const draftId = useUrlParam("draft");
  const docParam = useUrlParam("doc");
  const [newDraftAt, setNewDraftAt] = useState<{ namespace: string; uri: string } | null>(null);
  let reviewed: { namespace: string; uri: string } | null = null;
  if (draftId && previewEntry) {
    if (!previewLoading && (docParam === null || docParam === previewEntry.source_uri))
      reviewed = { namespace: previewEntry.namespace || identity.namespace, uri: previewEntry.source_uri };
  } else if (draftId && newDraftAt && docParam === newDraftAt.uri) reviewed = newDraftAt;
  const [, setDraftMoves] = useState(0);
  const setDraft = (id: string | null) => {
    setViewParam("draft", id);
    // The address moved without a navigation: the page reads it again.
    setDraftMoves((n) => n + 1);
  };
  // A preview closed, or a document a link named that did not open, takes its draft with it.
  useEffect(() => {
    if (draftId && !docParam && !previewEntry) setViewParam("draft", null);
  }, [draftId, docParam, previewEntry]);
  const reloadAfterWrite = () => {
    reload();
    invalidateSharedCollections();
  };
  const placesWaiting = !collections.kept && !collections.error;
  // The places (`readKey`) the rows on screen were read for.
  const [rowsScope, setRowsScope] = useState("");
  const {
    everyPlace,
    everyRead,
    placesCut,
    readPlaces,
    readKey,
    setReadOf,
    refusals,
    report,
    leftOut,
    placesKnown,
    wholeRead,
    partPlaces,
    passagesIn,
  } = useAcrossRead({
    org: identity.org,
    namespace: identity.namespace,
    shelf: ownShelf ? picked.namespace : null,
    collections,
    across,
    rowsScope,
    reload,
  });
  // A place's name on a row and in the notes: the header's namespace, My files or a
  // collection's title, told apart from another of the same title.
  const placeLabel = useCallback(
    (ns: string) => {
      const c = byName.get(ns);
      if (c) return c.personal ? collectionTitle(c) : distinctTitle(c, repeated);
      return ns === picked.namespace ? namespaceLabel(ns) : ns;
    },
    [byName, repeated, picked.namespace],
  );
  const queryTags = parsedQuery.tags;
  // Built from the tags' text (a tag holds no space), so a keystroke that leaves the tags as
  // they were hands every row the same set.
  const activeTagsText = queryTags.map((t) => t.toLowerCase()).join(" ");
  const activeTags = useMemo(() => new Set(activeTagsText.split(" ").filter(Boolean)), [activeTagsText]);
  // Each tag once: the first page and Load more send the same list.
  const tagKey = JSON.stringify([...new Set(queryTags)]);
  const [serverTags, setServerTags] = useState(tagKey);
  useEffect(() => {
    const t = setTimeout(() => setServerTags(tagKey), 250);
    return () => clearTimeout(t);
  }, [tagKey]);
  const shownScope = useRef("");
  // The tags, the date range and the filters the rows on screen were read for, and why the
  // last read failed.
  const readStamp = `${serverTags}\n${readRange}\n${living.stale}/${living.mine}/${hiddenOnly}/${protectedOnly}/${draftOnly}`;
  const [rowsFor, setRowsFor] = useState("");
  const [loadError, setLoadError] = useState<unknown>(null);
  // The namespace the failed read was for: an error belongs to the place it came from.
  const [loadErrorFor, setLoadErrorFor] = useState("");
  // A Load more in flight: a new read stops it.
  const moreRead = useRef<AbortController | null>(null);
  // The place (`place`) whose list returned a document on this visit, or was read inside a
  // date range: a later filtered, failed or rescoped read there keeps the passages (an
  // unfiltered empty one is an empty library).
  const [listedScope, setListedScope] = useState("");
  const listedFor = useRef("");
  const load = (signal: AbortSignal, live: () => boolean) => {
    scopeRef.current += 1;
    moreRead.current?.abort();
    if (resolving || noPlace || (across && placesWaiting)) {
      shownScope.current = "";
      setRows(null);
      setChecked([]);
      setLoadError(null);
      return;
    }
    // Blank only for new places; a new filter keeps the rows until the next land.
    const scope = readKey;
    const places = readPlaces;
    const at = place;
    const under = collections.kept;
    if (shownScope.current !== scope) {
      shownScope.current = scope;
      setRows(null);
      setChecked([]);
      // The last place's failure is not this one's, nor its earlier load on another visit.
      setLoadError(null);
    }
    // Another place starts its passages over; another search scope in this one keeps them.
    if (listedFor.current !== at) {
      listedFor.current = at;
      setListedScope("");
    }
    setNextCursor(null);
    const tags = JSON.parse(serverTags) as string[];
    const order = serverOrder;
    const stamp = readStamp;
    const filter = living;
    // No place to read: nothing is asked, and the page says why.
    if (places.length === 0) {
      setRows([]);
      setRowsScope(scope);
      setRowsFor(stamp);
      setReadOf({ key: scope, read: [], failed: [], oneAtATime: false });
      return;
    }
    listAcross(
      identity.org,
      places,
      {
        fields: LIBRARY_LIST_FIELDS,
        limit: LIBRARY_PAGE,
        order,
        holdsHiddenText: hiddenOnly,
        ...rangeSent,
        ...protectedSent,
        ...draftSent,
        ...(tags.length ? { tags } : {}),
        ...livingOptions(filter),
      },
      signal,
      // One place is read whatever was refused: a refusal there is the page's own error.
      across ? refusals.skip : [],
    )
      .then((r) => {
        if (live()) {
          // A server a release behind names the order among the inputs it ignored and lists
          // by upload: the sort goes back to that order, which these rows are in.
          if (order === "recent" && r.orderIgnored) {
            setSortBy("recency");
            toast(SOURCE_ORDER_IGNORED, "info");
          }
          // One that names a bound of the range lists documents of any date: the range is
          // dropped, which these rows match.
          if (readIsRanged && r.rangeIgnored) dropIgnoredRange();
          // A filter the server ignored lists more than it says: no row is shown for it.
          const ignored = notApplied({ ignored_args: r.ignored }, livingSent(filter));
          setNotSupported(ignored[0] ?? "");
          setChecked(r.checked);
          // One that names the hidden-text filter lists every document: the filter is
          // dropped, which these rows match.
          if (hiddenOnly && r.hiddenIgnored) {
            setHiddenOnly(false);
            toast(HIDDEN_FILTER_IGNORED, "info");
          }
          if (protectedOnly && r.protectedIgnored) dropIgnoredProtected();
          if (draftOnly && r.draftIgnored) dropIgnoredDraft();
          setLoadError(null);
          setRows(ignored.length ? [] : r.rows);
          setRowsScope(scope);
          setReadOf({ key: scope, read: r.read, failed: r.failed, oneAtATime: r.oneAtATime });
          // A read of one place says nothing of the others' refusals.
          if (across) refusals.record(under, r);
          // A read that returned a document: the library holds one, whatever filter
          // narrows a later read. An unfiltered read that returned none: it holds none. A
          // range comes with the address, so the first read of a place can be inside one:
          // one that returned none says nothing of the library, and its passages are offered.
          if (r.rows?.length || readIsRanged) setListedScope(at);
          else if (!tags.length && !filter.stale && !filter.mine && !hiddenOnly && !protectedOnly && !draftOnly)
            setListedScope("");
          // A collection that answers again earns a fresh re-read if it is refused later.
          reReadFor.current = "";
          setRowsFor(stamp);
          setNextCursor(ignored.length ? null : (r.next_cursor ?? null));
        }
      })
      .catch((e) => {
        if (!live()) return;
        // An older server refuses the stale list's order: the filter is not supported there.
        const refused = filter.stale ? refusedField(e, ["order"]) : null;
        setNotSupported(refused ?? "");
        // A failed read is said as a failure, never as an empty library.
        setLoadError(refused ? null : e);
        setLoadErrorFor(places.length === 1 ? places[0] : "");
        setRows([]);
        setChecked([]);
        setRowsScope(scope);
        setRowsFor(stamp);
        setReadOf(null);
      });
  };

  // A memory write cannot change the document list.
  useAbortableEffect(load, [
    readKey,
    serverTags,
    readRange,
    protectedOnly,
    draftOnly,
    serverOrder,
    living,
    hiddenOnly,
    reloads,
    resolving,
    noPlace,
    across && placesWaiting,
  ]);
  // A collection refused or gone while shown (deleted, or the grant revoked): reading the
  // collections again leaves it, and the page shows the namespace.
  const refusedShown =
    !!shown &&
    loadErrorFor === shown.namespace &&
    loadError instanceof ApiError &&
    [403, 404].includes(loadError.status);
  // Once per collection: replicas can disagree for a moment (one has the revoke, another
  // not yet), so when the list still names it after a re-read the page leaves it.
  const reReadFor = useRef("");
  useEffect(() => {
    if (!refusedShown || !shown) return;
    if (reReadFor.current === shown.namespace) {
      // The header's own namespace stays, with its error, until the header picks another.
      if (collection) {
        toast(`${shown.namespace} is not among the collections you can read now; ${fallback}.`, "info");
        pickCollection(null);
      }
      return;
    }
    reReadFor.current = shown.namespace;
    reloadCollections();
  }, [refusedShown, shown, collection, reloadCollections, pickCollection, fallback]);

  // The library is empty only when the rows shown are of the read asked for, nothing
  // narrowed it and it worked.
  const emptyLibrary =
    rows !== null &&
    rows.length === 0 &&
    rowsFor === readStamp &&
    !loadError &&
    serverTags === "[]" &&
    tagKey === serverTags &&
    !protectedOnly &&
    !draftOnly &&
    !ranged &&
    readRange === rangeKey &&
    !livingOn &&
    !hiddenOnly;
  // Where the page is, as the URL names it: a collection, All documents, else the namespace.
  const urlPlace = all ? ALL_DOCUMENTS : (collection ?? picked.namespace);
  const share = useCollectionSharing({
    org: picked.org,
    collection: headerCollection,
    byName,
    repeated,
    truncated: collections.kept?.truncated ?? false,
    // Of the collection's own read: one of every place says nothing of what it holds.
    empty: emptyLibrary && !across,
    place: urlPlace,
    onOpenPlace: goTo,
  });
  const readTags = JSON.parse(serverTags) as string[];
  // The tags chosen, each as a document loaded stores it: the list matches a tag in any
  // case and a passage search exactly.
  const passageTags = useMemo(() => {
    const stored = new Map<string, string>();
    for (const r of rows ?? [])
      for (const t of r.tags ?? []) if (!stored.has(t.toLowerCase())) stored.set(t.toLowerCase(), t);
    return (JSON.parse(tagKey) as string[]).map((t) => stored.get(t.toLowerCase()) ?? t);
  }, [rows, tagKey]);
  const loadMore = async () => {
    // The cursor holds for the places its first page read, which the report names.
    if (!nextCursor || loadingMore || !report) return;
    const read = report;
    const scope = scopeRef.current;
    markShown(shownRows?.map((r) => rowKeyOf(r, across)) ?? []);
    setLoadingMore(true);
    const ac = new AbortController();
    moreRead.current = ac;
    try {
      const r = await listAcross(
        identity.org,
        read.read,
        {
          cursor: nextCursor,
          fields: LIBRARY_LIST_FIELDS,
          limit: LIBRARY_PAGE,
          // The order, the range and the tags the list was read with, so the cursor and they agree.
          order: serverOrder,
          holdsHiddenText: hiddenOnly,
          ...rangeSent,
          ...protectedSent,
          ...draftSent,
          ...(readTags.length ? { tags: readTags } : {}),
          ...livingOptions(living),
        },
        ac.signal,
      );
      if (scopeRef.current !== scope) return;
      // A server a release behind read this page without the range: its documents are of
      // any date, so none is added and the list starts again without the range.
      if (readIsRanged && r.rangeIgnored) {
        dropIgnoredRange();
        return;
      }
      // One that ignored a filter lists more than it says: no row is shown for it, as on
      // the first page.
      const ignored = notApplied({ ignored_args: r.ignored }, livingSent(living));
      if (ignored.length) {
        setNotSupported(ignored[0]);
        setRows([]);
        setNextCursor(null);
        return;
      }
      // Likewise without the hidden-text filter: none is added and the list starts again.
      if (hiddenOnly && r.hiddenIgnored) {
        setHiddenOnly(false);
        toast(HIDDEN_FILTER_IGNORED, "info");
        return;
      }
      // Nor are its unprotected documents added under the Protected filter.
      if (protectedOnly && r.protectedIgnored) {
        dropIgnoredProtected();
        return;
      }
      setRows((prev) => [...(prev || []), ...r.rows]);
      setChecked((prev) => mergeChecks(prev, r.checked));
      setNextCursor(r.next_cursor ?? null);
    } catch (e) {
      if (scopeRef.current !== scope || ac.signal.aborted) return;
      // A replica of the other build refuses the cursor this one wrote for a list of several
      // places or by the source's date (a rolling upgrade): the list starts again from its
      // first page, and says so.
      const otherBuilds = read.read.length > 1 || read.oneAtATime || serverOrder === "recent";
      if (e instanceof ApiError && e.code === "VALIDATION_FAILED" && otherBuilds) {
        toastWithId(
          "The list was read again from the top: the server that answered could not go on from there",
          "info",
          e,
        );
        reload();
        return;
      }
      toastError("Load more failed", e, { read: true });
    } finally {
      // Always: a load for a scope the list has left must not leave the button spinning.
      setLoadingMore(false);
    }
  };

  // The last page removes Load more, which held the focus: it goes to the first document
  // in the list's order that the page added, else the last one shown, else the search.
  const listBox = useRef<HTMLDivElement | null>(null);
  const markShown = useLastPageFocus({
    loading: loadingMore,
    more: !!nextCursor,
    rows: () =>
      [...(listBox.current?.querySelectorAll<HTMLElement>("[data-doc-row]") ?? [])].flatMap((el) => {
        const open = el.querySelector<HTMLElement>("[data-row-open]");
        return open ? [[el.dataset.docRow ?? "", open] as [string, HTMLElement]] : [];
      }),
    fallback: () => searchRef.current,
  });

  // The read behind a `?doc=` link's or a passage's open past the loaded rows. It ends
  // with the page, with its namespace, and when the reader opens or closes a document
  // themselves: its answer then opens nothing.
  const linkRead = useRef<AbortController | null>(null);
  useEffect(() => () => linkRead.current?.abort(), [place]);
  // The open mark a link names (`?mark=`, the worklist's section): its callout takes the
  // focus once the linked document shows it.
  const linkedMark = useRef<string | null>(null);
  // Where a row's document is: the place it was read from, else the place shown.
  const placeOf = (r: KnowledgeEntry) => ({ org: identity.org, namespace: r.namespace || identity.namespace });

  useEffect(() => {
    // Only rows read for the place shown: a navigation renders the new place before its
    // rows land.
    // Nor while the URL names a collection the list has not confirmed (it may yet).
    if (!pendingDocSourceUri || !rows || rowsScope !== readKey) return;
    if (collection && !shown) return;
    const uri = pendingDocSourceUri;
    linkedMark.current = urlParam("mark");
    clearPendingDoc();
    // A link to a document the namespace does not hold opens nothing, and the URL stops
    // naming it, unless it names a draft there: a new document's review opens alone. A
    // failed read says so and keeps the link.
    const draft = urlParam("draft");
    handlers.current.openByUri(uri, () =>
      draft ? setNewDraftAt({ namespace: collection ?? identity.namespace, uri }) : setViewParam("doc", null),
    );
  }, [pendingDocSourceUri, rows, rowsScope, collection, shown, clearPendingDoc, readKey, identity.namespace]);
  // After a row's delete, the read that drops the row hands focus to the search field (a
  // move's dialog hands it there itself as it closes).
  useEffect(() => {
    if (!focusSearchOnRead.current) return;
    focusSearchOnRead.current = false;
    searchRef.current?.focus();
  }, [rows]);
  const onDelete = async (r: KnowledgeEntry) => {
    const source_uri = r.source_uri;
    const place = placeOf(r);
    // The revision the delete is guarded by, read while the person confirms.
    const reading = liveRevision(place, source_uri).then(
      (live) => ({ live }),
      (error: unknown) => ({ error }),
    );
    if (
      !(await confirmAction({
        title: "Delete this document?",
        message:
          "Its chunks leave search at once. Undo on the notice that follows brings it back; its uploaded file may not come back.",
        confirmLabel: "Delete",
        danger: true,
      }))
    )
      return;
    const read = await reading;
    if ("error" in read) {
      toastError("Delete failed", read.error, { read: true });
      return;
    }
    const { live } = read;
    // Changed since the list was read: the person chose to delete a document they never saw.
    const changed = live && changedSinceListed(r, live);
    if (changed) {
      setDeleteConflict({ entry: r, conflict: changed });
      return;
    }
    try {
      // With nothing live the delete retires what is left at the address, as an unguarded one
      // does, and a document added since stays.
      const answer = await deleteKnowledge(place, source_uri, live ? overRevision(live.revision) : CREATE_ONLY);
      const conflict = conflictOf(source_uri, answer);
      if (conflict) {
        setDeleteConflict({ entry: r, conflict });
        return;
      }
      toast(`Deleted ${source_uri}`, "ok", undoNotice(place, source_uri));
    } catch (e) {
      const held = holdErrorCopy(e, "delete");
      if (held) {
        toast(held.text, "error", { action: openHoldAction(held, place.namespace) });
        return;
      }
      if (!isPublicationPending(e)) {
        toastError("Delete failed", e);
        return;
      }
      // Deleted, with only lists and search behind: still a delete, with its Undo.
      toastCommitted(
        e,
        `Deleted ${source_uri}; the list may show it for a moment, and Undo may need a moment too`,
        undoNotice(place, source_uri),
      );
    }
    // The row and its menu leave with the next read: focus then goes to the search.
    focusSearchOnRead.current = true;
    reloadAfterWrite();
  };
  // Excludes a source's copy from its source: the copy is retired and later syncs skip
  // the document, where a delete would see it imported again. The row does not say who
  // manages its source, so the server's refusal is worded for a caller who does not.
  const onExclude = async (r: KnowledgeEntry) => {
    const source = sourceOfTags(r.tags);
    const title = r.title || r.original_filename || r.source_uri;
    if (!source || !(await confirmAction(excludeConfirm(source, title)))) return;
    if (!(await sendExclusion(placeOf(r), source, { source_uri: r.source_uri, title }, "exclude"))) return;
    // The row and its menu leave with the next read: focus then goes to the search.
    focusSearchOnRead.current = true;
    reloadAfterWrite();
  };
  // An assigned source's details send their reader here: the search is replaced by the
  // source's tag, which the list reads as it does a typed one, and takes the focus.
  const showSourceDocuments = (source: string) => {
    setQuery(`tag:source:${source}`);
    (searchRef.current ?? document.getElementById("main"))?.focus();
  };

  // The delete's Undo: the place it was deleted from, whatever the page shows now.
  const onRestore = async (place: { org: string; namespace: string }, source_uri: string) => {
    // The Undo button leaves with its notice: focus goes to the search, or to the page
    // when the notice outlived the Library.
    (searchRef.current ?? document.getElementById("main"))?.focus();
    try {
      const r = await restoreKnowledge(place, source_uri);
      if (r.restored) {
        toast(
          r.original === "gone"
            ? `Restored ${source_uri}; its uploaded original was already removed`
            : `Restored ${source_uri}`,
          "ok",
        );
        reloadAfterWrite();
      } else {
        toast(`${source_uri} was not restored: ${RESTORE_REFUSED[r.reason]}`, "info");
      }
    } catch (e) {
      // Refused for now (another write holds the source, or a delivery may still land, which
      // can wait on an operator): the notice comes back with its Undo, which left when pressed.
      if (e instanceof ApiError && e.code === "BACKEND_UNAVAILABLE") {
        toastWithId(
          `${source_uri} is not restored yet; try Undo again later`,
          "info",
          e,
          undoNotice(place, source_uri),
        );
        return;
      }
      toastError("Restore failed", e);
    }
  };
  // A delete's notice options: its key (a later delete of the document replaces it) and Undo.
  const undoNotice = (place: { org: string; namespace: string }, source_uri: string) => ({
    key: `delete:${place.org}/${place.namespace}/${source_uri}`,
    action: { label: "Undo", run: () => void onRestore(place, source_uri) },
  });

  const onDownload = async (r: KnowledgeEntry) => {
    try {
      await downloadKnowledge(placeOf(r), r.source_uri, r.original_filename || textDownloadName(r.source_uri));
    } catch (e) {
      toastError("Download failed", e, { read: true });
    }
  };

  // Bumped by each open and by leaving the place: what an older open reads arrives too late.
  const openSeq = useRef(0);
  // The previewed document as read for open `opened`: at a record time, the passages of
  // then; else with the passages its original hid, which a person reads to review them;
  // null, said, when the read fails.
  const readPreview = (r: KnowledgeEntry, opened: number) =>
    getKnowledge(
      placeOf(r),
      r.source_uri,
      then ? { knownAsOf: then } : r.holds_hidden_text ? { includeHidden: true } : {},
    )
      .then((d) => {
        // No block: today's document from a server that did not read the time.
        if (then && !d.history_coverage) throw new Error(NOT_ANSWERED);
        return d;
      })
      .catch((e) => {
        if (opened === openSeq.current) toastError("Open failed", e, { read: true });
        return null;
      });
  const onOpen = async (r: KnowledgeEntry) => {
    linkRead.current?.abort();
    // The open document is the page's URL (`?doc=`): a reload or Back reopens it. One of
    // another place has no address here: the link would open it in the place shown.
    const at = placeOf(r);
    setViewParam("doc", !all && at.namespace === identity.namespace ? r.source_uri : null);
    setViewParam("mark", null);
    setPreviewEntry(r);
    setPreviewDoc(null);
    setShowText(false);
    setLinkingReplaced(false);
    if (previewFile?.url) {
      try {
        URL.revokeObjectURL(previewFile.url);
      } catch {
        /* */
      }
    }
    setPreviewFile(null);
    setPreviewLoading(true);
    // An answer for an open the page has since left (another place shown) is dropped.
    const opened = ++openSeq.current;
    try {
      // At a record time the passages of then are read, and never the original file.
      const docPromise = readPreview(r, opened);
      const blobPromise =
        r.has_blob && !then ? fetchKnowledgePreview(at, r.source_uri).catch(() => null) : Promise.resolve(null);
      const [d, blob] = await Promise.all([docPromise, blobPromise]);
      if (opened !== openSeq.current) {
        if (blob?.url) URL.revokeObjectURL(blob.url);
        return;
      }
      setPreviewDoc(d);
      // A document with a marked section opens on its text, where the callouts are.
      setShowText(!!d?.stale_sections?.length);
      setPreviewFile(blob);
    } finally {
      if (opened === openSeq.current) setPreviewLoading(false);
    }
  };
  // A person's choice of the hidden passages agents read, then the document and its row
  // read again, so the banner and the row badge say who reviewed it. An answer for a
  // document the preview has since left is dropped.
  const [choosingHidden, setChoosingHidden] = useState(false);
  const chooseHidden = async (visible: string[] | "all_current") => {
    const r = previewEntry;
    if (!r) return;
    const at = placeOf(r);
    const opened = openSeq.current;
    const still = () => opened === openSeq.current;
    setChoosingHidden(true);
    try {
      const out = await updateKnowledgeMetadata(at, r.source_uri, { hidden_visible: visible });
      if (!still()) return;
      if (out.ignored_args?.includes("hidden_visible")) {
        toast(HIDDEN_CHOICE_IGNORED, "info");
        return;
      }
      const [doc, row] = await Promise.all([
        getKnowledge(at, r.source_uri, { includeHidden: true }),
        findDocument(at, r.source_uri),
      ]);
      if (!still()) return;
      setPreviewDoc(doc);
      if (row) {
        const read = { ...row, namespace: row.namespace || at.namespace };
        const key = rowKeyOf(read, across);
        setPreviewEntry(read);
        setRows((prev) => prev?.map((x) => (rowKeyOf(x, across) === key ? read : x)) ?? prev);
      }
    } catch (e) {
      if (still()) toastError("Change failed", e);
    } finally {
      setChoosingHidden(false);
    }
  };
  // The open document read again where it stands, after a decision on one of its drafts:
  // its text and drafts list follow the decision, and the review over it stays open (no
  // loading state).
  const rereadPreview = () => {
    const r = previewEntry;
    if (!r) return;
    const opened = ++openSeq.current;
    void readPreview(r, opened).then((d) => {
      if (d && opened === openSeq.current) setPreviewDoc(d);
    });
  };
  // One revision of the open document, chosen in the panel's list.
  const openRevision = async (revision: number) => {
    const r = previewEntry;
    if (!r) return;
    const opened = ++openSeq.current;
    setPreviewLoading(true);
    try {
      const d = await getKnowledge(placeOf(r), r.source_uri, { revision });
      if (opened !== openSeq.current) return;
      if (!d.history_coverage) throw new Error(NOT_ANSWERED);
      setPreviewDoc(d);
    } catch (e) {
      if (opened === openSeq.current) toastError("Open failed", e, { read: true });
    } finally {
      if (opened === openSeq.current) setPreviewLoading(false);
    }
  };
  // A document by its address and place (the place shown unless given): from the rows
  // loaded, else read on its own (a link or a passage past the first page).
  const openByUri = (uri: string, onMissing: () => void, ns = identity.namespace) => {
    const target = rows?.find((r) => r.source_uri === uri && placeOf(r).namespace === ns);
    if (target) {
      void onOpen(target);
      return;
    }
    openRead(uri, onMissing, ns);
  };
  // A document with its row read on its own, as it is now, under one abort so a newer open
  // wins; `onMissing` when the namespace `ns` does not hold it.
  const openRead = (uri: string, onMissing: () => void, ns: string) => {
    linkRead.current?.abort();
    const ac = new AbortController();
    linkRead.current = ac;
    void findDocument({ org: identity.org, namespace: ns }, uri, ac.signal)
      .then((found) => {
        if (ac.signal.aborted) return;
        // The latest render's open: its preview state, not the one this read started from.
        if (found) void handlers.current.onOpen({ ...found, namespace: found.namespace || ns });
        else onMissing();
      })
      .catch((e) => {
        if (!ac.signal.aborted) toastError("Open failed", e, { read: true });
      });
  };
  // A conflict's Reload: the dialog closes, the list is read again and the document opens
  // with its row as it is now, so its actions start from what is live; one no longer live
  // only leaves the list.
  const reloadDocument = (entry: KnowledgeEntry, live: boolean) => {
    setReplacing(null);
    setEditEntry(null);
    setDeleteConflict(null);
    reloadAfterWrite();
    if (live) openRead(entry.source_uri, () => sayGone(entry.source_uri), placeOf(entry).namespace);
  };
  // A Replace from the preview writes over the revision the preview loaded: the document as
  // it is now, not as read at a time or at a revision picked in its list.
  const replaceFromPreview = (entry: KnowledgeEntry, text?: string) => {
    const live = previewDoc?.found && !previewDoc.history_coverage ? liveOf(previewDoc) : undefined;
    closePreview();
    setReplacing({ entry, live, text });
  };
  const onMove = (r: KnowledgeEntry, action?: "add-to-collection") =>
    openMove(placeOf(r).namespace, [r.source_uri], { action });
  // Stable, so the passage list is not built again on each render of the page.
  const openPassage = useCallback(
    (uri: string, ns?: string) => handlers.current.openByUri(uri, () => sayGone(uri), ns),
    [],
  );

  // Set by "Ask about this", which closes the preview for the assistant panel's field.
  const leavingPreview = useRef(false);
  const closePreview = () => {
    linkRead.current?.abort();
    if (previewFile?.url) {
      try {
        URL.revokeObjectURL(previewFile.url);
      } catch {
        /* */
      }
    }
    setPreviewFile(null);
    setPreviewEntry(null);
    setPreviewDoc(null);
    setShowText(false);
    setLinkingReplaced(false);
    setViewParam("doc", null);
  };

  // A preview or a dialog belongs to the place it was opened in: another place shown (Back
  // into a collection, a collection confirmed after a wait) closes it, so nothing opened for
  // one is written to the other. The address is the new place's own.
  const openedIn = useRef(place);
  useEffect(() => {
    if (openedIn.current === place) return;
    openedIn.current = place;
    linkRead.current?.abort();
    openSeq.current += 1;
    setPreviewLoading(false);
    // The address stops naming the document the preview showed; a pending one (Back to an
    // entry that names its own) is left to open.
    setPreviewEntry((open) => {
      if (open && new URLSearchParams(window.location.search).get("doc") === open.source_uri) setViewParam("doc", null);
      return null;
    });
    setPreviewDoc(null);
    setPreviewFile((f) => {
      if (f?.url) URL.revokeObjectURL(f.url);
      return null;
    });
    setShowText(false);
    // A batch that has started keeps sending where it began; a dialog with nothing sent closes.
    if (!batchStarted.current) setAddOpen(false);
    setAddingSource(false);
    setReplacing(null);
    setDeleteConflict(null);
    setEditEntry(null);
    setStewardOf(null);
    setTablesFor(null);
  }, [place]);

  // The first screen mounts with the page, the rest of the rows in a transition after the
  // first frame — the Memories rule for the Library's fifty-row template (280 ms of long
  // tasks at 4x CPU).
  const [firstScreenOnly, setFirstScreenOnly] = useState(true);
  useEffect(() => {
    if (!firstScreenOnly || rows === null) return;
    const raf = requestAnimationFrame(() => {
      startTransition(() => setFirstScreenOnly(false));
    });
    return () => cancelAnimationFrame(raf);
  }, [firstScreenOnly, rows]);
  // The words the browser matches over the loaded rows: the Memories parser's text, and an
  // `agent:` token as words (a document has no agent).
  const words = `${parsedQuery.text} ${parsedQuery.agent === null ? "" : `agent:${parsedQuery.agent}`}`.trim();
  const freeText = useMemo(() => words.toLowerCase().split(/\s+/).filter(Boolean), [words]);
  const visibleRows = useMemo(() => {
    if (!rows) return rows;
    let r = rows;
    // The server already asked for every tag; a build a release behind matches any one.
    const requiredTags = parsedQuery.tags.map((t) => t.toLowerCase());
    if (requiredTags.length > 0) {
      r = r.filter((row) => {
        const lower = (row.tags || []).map((t) => t.toLowerCase());
        return requiredTags.every((t) => lower.includes(t));
      });
    }
    if (freeText.length > 0) {
      r = r.filter((row) => {
        const haystack = [
          row.title || "",
          row.original_filename || "",
          row.source_uri || "",
          row.description || "",
          ...(row.tags || []),
        ]
          .join(" ")
          .toLowerCase();
        return freeText.every((t) => haystack.includes(t));
      });
    }
    // By the source's date, and on the stale list, the rows stay as the server ordered and
    // paged them.
    const sorted = [...r];
    if (living.stale) return sorted;
    if (sortBy === "recency") {
      sorted.sort((a, b) => (b.ingested_at || "").localeCompare(a.ingested_at || ""));
    } else if (sortBy === "title") {
      const key = (row: KnowledgeEntry) => (row.title || row.original_filename || row.source_uri || "").toLowerCase();
      sorted.sort((a, b) => key(a).localeCompare(key(b)));
    } else if (sortBy === "chunks") {
      sorted.sort((a, b) => (b.chunk_count || 0) - (a.chunk_count || 0));
    } else if (sortBy === "size") {
      sorted.sort((a, b) => (b.blob_size || 0) - (a.blob_size || 0));
    }
    return sorted;
  }, [rows, parsedQuery.tags, freeText, sortBy, living.stale]);

  // Checkboxes: one row, a Shift-click range, every row shown; Escape clears them while no
  // dialog is up (each owns its Escape).
  const shownRows = firstScreenOnly ? visibleRows?.slice(0, FIRST_SCREEN_ROWS) : visibleRows;
  // Each row's trust word: its marks, the checks of what it tracks, else its stewardship state.
  const listedPlaces = useMemo(
    () => (rows ?? []).map((r) => r.namespace || identity.namespace),
    [rows, identity.namespace],
  );
  const stewardState = useStewardshipStates(identity.org, listedPlaces);
  const trustByRow = useMemo(() => {
    const words = new Map<string, readonly TrustPart[]>();
    for (const r of rows ?? []) {
      const parts = trustWord(r, checked, stewardState(r.namespace || identity.namespace, r.source_uri));
      if (parts.length) words.set(rowKeyOf(r, across), parts);
    }
    return words;
  }, [rows, checked, stewardState, across, identity.namespace]);
  // The filters show where they can apply, so a library with no tracked or stewarded document
  // spends no row on them: a listed document has a word or tracks a checked repository, or
  // one is on.
  const livingShown = livingOn || checked.length > 0 || trustByRow.size > 0;
  // The property filters offer the keys and values of the rows loaded, and show with Hide
  // replaced once a row has a property or a replacement, or one is on.
  const values = useMemo(() => propertyValues(rows ?? []), [rows]);
  const propertiesShown =
    propertyFiltered(living) || Object.keys(values).length > 0 || !!rows?.some((r) => r.replaced_by);
  // Why a row's writes are unavailable: the place shown's reason, or, for a row of another
  // place, that place's role (a viewer of a collection; the server decides the rest).
  const reasonFor = useCallback(
    (r: KnowledgeEntry): string | null => {
      const ns = r.namespace || identity.namespace;
      if (then || ns === identity.namespace) return writeReason;
      const c = byName.get(ns);
      if (c) return c.role === "viewer" ? needsRole("writer", collectionTitle(c)) : null;
      // With a collection shown, `viewerHere` does not wait for the namespace's role: this does.
      if (ns === picked.namespace) return roleRead.loading || !whoami ? ROLE_LOADING : viewerHere;
      return null;
    },
    [identity.namespace, then, writeReason, byName, picked.namespace, roleRead.loading, whoami, viewerHere],
  );
  // Only rows whose place takes the writes can be selected: the selection holds bulk writes.
  const rowKeys = useMemo(
    () => (visibleRows ?? []).filter((r) => reasonFor(r) === null).map((r) => rowKeyOf(r, across)),
    [visibleRows, across, reasonFor],
  );
  // A reason that appears while Edit details is open closes it. Add and Replace stay: they
  // hold an upload in flight, which the server refuses if the role no longer reaches it.
  const editReason = editEntry ? reasonFor(editEntry) : null;
  useEffect(() => {
    if (editReason) setEditEntry(null);
  }, [editReason]);
  // The preview's writes: the previewed document's place's.
  const previewReason = previewEntry ? reasonFor(previewEntry) : writeReason;
  const previewNs = previewEntry ? placeOf(previewEntry).namespace : identity.namespace;
  // The repositories' link templates for View change, and who may confirm a mark.
  const templateOf = useLinkTemplates(identity.org, checked);
  const writerReason = useWriterReason();
  const previewCollection = byName.get(previewNs);
  const previewIn = previewCollection ? collectionTitle(previewCollection) : previewNs;
  const previewLink = displayLink(previewEntry?.source_link);
  const rowByKey = useMemo(() => new Map((rows ?? []).map((r) => [rowKeyOf(r, across), r])), [rows, across]);
  const dialogOpen =
    !!previewEntry ||
    addOpen ||
    addingSource ||
    !!replacing ||
    !!editEntry ||
    !!moving ||
    !!stewardOf ||
    !!deleteConflict ||
    !!protecting;
  const selection = useRowSelection(rowKeys, { enabled: !dialogOpen && rowKeys.length > 0 });
  const { selected } = selection;
  const clearSelection = selection.clear;
  // One tab stop over the rows: the arrows move, Enter previews, Space selects.
  const passagesHaveKeys = passageHitsShown && keysIn === "passages";
  const listNav = useRowNav({ enabled: !dialogOpen && !!visibleRows?.length && !passagesHaveKeys });
  const listRef = useCallback(
    (el: HTMLDivElement | null) => {
      listNav(el);
      listBox.current = el;
    },
    [listNav],
  );
  const passagesBox = useRef<HTMLDivElement | null>(null);
  // Finding a passage: once the place's list has returned a document or been read inside a
  // date range on this visit, and through a later filtered or failed read (it searches the
  // whole namespace). A new place folds it.
  const canFindPassages = !emptyLibrary && listedScope === place;
  // Taken away (a new place, or the library emptied), the panel comes back folded.
  useEffect(() => {
    if (!canFindPassages) setPassagesOpen(false);
  }, [canFindPassages]);
  const passagesToggle = (className: string) => (
    <Button
      type="secondary"
      htmlType="button"
      iconLeft={passagesOpen ? "chevron-down" : "search"}
      className={className}
      aria-expanded={passagesOpen}
      aria-controls={passagesOpen ? PASSAGES_PANEL_ID : undefined}
      onClick={() => setPassagesOpen((v) => !v)}
    >
      Find a passage
    </Button>
  );
  useEffect(() => {
    const onFocusIn = (e: FocusEvent) => {
      const at = e.target instanceof Node ? e.target : null;
      if (passagesBox.current?.contains(at)) setKeysIn("passages");
      else if (listBox.current?.contains(at)) setKeysIn("documents");
    };
    document.addEventListener("focusin", onFocusIn);
    return () => document.removeEventListener("focusin", onFocusIn);
  }, []);

  const onBulkDelete = async () => {
    if (selected.size === 0 || bulkBusy) return;
    if (
      !(await confirmAction({
        title: `Delete ${selected.size} document${selected.size === 1 ? "" : "s"}?`,
        message:
          "Their chunks leave search at once. A bulk delete has no Undo here: each document can be restored through the API, though its uploaded file may not come back.",
        confirmLabel: "Delete",
        danger: true,
      }))
    )
      return;
    setBulkBusy(true);
    // One call per place the selected rows are in.
    const groups = selectedByPlace();
    let deleted = 0;
    let answered = false;
    // The keys sent in calls that went through: only those leave the selection.
    const gone: string[] = [];
    try {
      for (const [ns, inPlace] of groups) {
        const uris = inPlace.map((r) => r.source_uri);
        const keys = inPlace.map((r) => rowKeyOf(r, across));
        try {
          const r = await bulkDeleteKnowledge({ org: identity.org, namespace: ns }, uris);
          deleted += r.total_tombstoned;
          answered = true;
          gone.push(...keys);
        } catch (e) {
          // A legal hold refused the whole call: the rows it holds can be deselected and the
          // rest deleted.
          const held = holdErrorCopy(e, "delete", uris.length);
          if (held) {
            const rest = inPlace.filter((x) => !held.held.includes(x.source_uri));
            const action =
              rest.length > 0 && rest.length < inPlace.length
                ? {
                    label: `Deselect ${inPlace.length - rest.length === 1 ? "it" : "them"} and delete ${rest.length}`,
                    run: () => void deleteTheRest(ns, inPlace, rest),
                  }
                : undefined;
            toast(held.text, "error", { action });
            continue;
          }
          // Deleted, with only lists and search behind: the selection goes, so none is sent again.
          const lead = groups.size > 1 ? `Bulk delete failed in ${placeLabel(ns)}` : "Bulk delete failed";
          if (committedAnyway(lead, e)) gone.push(...keys);
        }
      }
      if (answered) {
        toast(`Deleted ${deleted} document${deleted === 1 ? "" : "s"}`, "ok");
      }
      // A place that refused keeps its rows selected; the rest leave the selection.
      selection.drop(gone);
      if (gone.length) reloadAfterWrite();
    } finally {
      setBulkBusy(false);
    }
  };
  // Remove the protection a person set on each document, one call per document; a protected
  // prefix of its place stays (the place's document rules hold it). The server refuses
  // anyone but the setter and an admin of the place, naming them.
  const onRemoveProtection = async (docs: KnowledgeEntry[]) => {
    const own = docs.filter((r) => r.protected_by);
    if (own.length === 0 || unprotecting) return;
    setUnprotecting(true);
    const done = new Set<string>();
    try {
      for (const r of own) {
        try {
          await setDocumentProtection(placeOf(r), r.source_uri, false);
          done.add(rowKeyOf(r, across));
        } catch (e) {
          toastError(docsText("ui.review.remove_failed", { name: r.title || r.source_uri }), e);
        }
      }
      if (done.size === 0) return;
      toast(docsCount("ui.review.removed", done.size), "ok");
      const lifted = (r: KnowledgeEntry): KnowledgeEntry =>
        done.has(rowKeyOf(r, across))
          ? { ...r, protected: r.protected_prefix != null || null, protected_by: "", protected_at: null }
          : r;
      setRows((prev) => prev && prev.map(lifted));
      setPreviewEntry((p) => p && lifted(p));
      reload();
    } finally {
      if (mounted.current) setUnprotecting(false);
    }
  };
  const selectedRows = () => [...selectedByPlace().values()].flat();
  // After a legal hold refused a bulk delete: its held rows leave the selection, and the
  // rest of that place's rows are deleted.
  const deleteTheRest = async (ns: string, inPlace: KnowledgeEntry[], rest: KnowledgeEntry[]) => {
    selection.drop(inPlace.filter((x) => !rest.includes(x)).map((x) => rowKeyOf(x, across)));
    const keys = rest.map((x) => rowKeyOf(x, across));
    setBulkBusy(true);
    try {
      const r = await bulkDeleteKnowledge(
        { org: identity.org, namespace: ns },
        rest.map((x) => x.source_uri),
      );
      toast(`Deleted ${r.total_tombstoned} document${r.total_tombstoned === 1 ? "" : "s"}`, "ok");
      selection.drop(keys);
      reloadAfterWrite();
    } catch (e) {
      const held = holdErrorCopy(e, "delete", rest.length);
      if (held) toast(held.text, "error");
      else if (committedAnyway("Bulk delete failed", e)) {
        selection.drop(keys);
        reloadAfterWrite();
      }
    } finally {
      setBulkBusy(false);
    }
  };
  // The selected rows, by the place each is in, in the list's order.
  const selectedByPlace = () => {
    const out = new Map<string, KnowledgeEntry[]>();
    for (const key of rowKeys) {
      const r = selected.has(key) ? rowByKey.get(key) : undefined;
      if (!r) continue;
      const ns = placeOf(r).namespace;
      out.set(ns, [...(out.get(ns) ?? []), r]);
    }
    return out;
  };
  // Documents dragged from the list onto the tree: the row, or the selection when the row is in
  // it. A selection across places does not drag, as Move to… takes one place at a time.
  const { held: heldDocs, start: holdDocs, end: endDrag } = useDragHold<{ from: string; uris: string[] }>();
  const startDrag = (r: KnowledgeEntry, key: string, e: DragEvent) => {
    let held = { from: placeOf(r).namespace, uris: [r.source_uri] };
    if (selected.has(key)) {
      const groups = [...selectedByPlace()];
      const only = groups.length === 1 ? groups[0] : undefined;
      if (!only) {
        e.preventDefault();
        return;
      }
      held = { from: only[0], uris: only[1].map((x) => x.source_uri) };
    }
    holdDocs(e, held);
  };
  // The deep-link effect, the rows and the passage panel call the latest render's handlers
  // without re-firing on them or rendering every row again.
  const handlers = useRef({ onOpen, onDownload, onDelete, onExclude, openByUri, onMove, startDrag });
  handlers.current = { onOpen, onDownload, onDelete, onExclude, openByUri, onMove, startDrag };
  // The open document is read again when the time changes: the panel never shows one
  // time's answer under another.
  const openAt = useRef(then);
  useEffect(() => {
    if (openAt.current === then) return;
    openAt.current = then;
    if (previewEntry) void handlers.current.onOpen(previewEntry);
  }, [then, previewEntry]);
  // The answer the panel shows for a time or a revision, and whether it shows one at all.
  const pastDoc = previewDoc?.history_coverage ? previewDoc : null;
  const pastPanel = !!then || !!pastDoc;
  // The open marks of the document as it is now, each above its section in the text.
  const previewMarks = (!pastPanel && previewDoc?.found && previewDoc.stale_sections) || [];
  // A marked document with no stored file shows its text where the file would be.
  const textInPlace = previewMarks.length > 0 && !!previewEntry && !previewEntry.has_blob;
  // A linked mark's callout, once the document's text shows it.
  useEffect(() => {
    const id = linkedMark.current;
    if (!id || !previewDoc?.stale_sections?.some((m) => m.mark_id === id)) return;
    linkedMark.current = null;
    const callout = document.getElementById(calloutId({ mark_id: id }));
    callout?.scrollIntoView?.({ block: "start" });
    callout?.focus();
  }, [previewDoc]);
  // After a confirm the document and the list are read again.
  const reopenPreview = () => {
    if (previewEntry) void onOpen(previewEntry);
    reload();
  };

  const aggregateStats = useMemo(() => {
    if (!rows) return null;
    let chunks = 0;
    let bytes = 0;
    let withBlob = 0;
    for (const r of rows) {
      chunks += r.chunk_count || 0;
      if (r.has_blob) {
        withBlob += 1;
        bytes += r.blob_size || 0;
      }
    }
    return { chunks, bytes, withBlob };
  }, [rows]);

  const failed = !!loadError;
  // The server refused the range itself (it ends before it starts).
  const rangeRefused = refusedSearchControl(loadError) === "range";
  const timeShown = datesOpen || !!then;
  const rangeShown = (datesOpen || rangeRefused) && !emptyLibrary && !resolving;
  const docCount = aggregateStats && rows ? `${rows.length.toLocaleString()}${nextCursor ? "+" : ""}` : "";
  // The tags and the two orders by time are the server's (they cover the library); the
  // words and the other sorts run here, over the rows loaded so far. While the cursor
  // holds more, what they found is said of those rows, never of the library.
  const partial = !!nextCursor && !!rows;
  const loaded = `the first ${(rows?.length ?? 0).toLocaleString()}`;
  const browserOnly = partial && (freeText.length > 0 || (sortBy !== "recency" && sortBy !== "source"));
  // One count, at the end of the toolbar: how many rows are shown (the
  // cursor has no total), the matches for a search or a tag, nothing on an error or before
  // the first read. While a new filter is read the last one stays up.
  const matches = (n: number, more = false) =>
    `${n.toLocaleString()}${more ? "+" : ""} match${n === 1 && !more ? "" : "es"}`;
  const shownCount = visibleRows?.length ?? 0;
  const countText =
    rows === null || failed || emptyLibrary
      ? ""
      : filtering
        ? browserOnly
          ? `${matches(shownCount)} in ${loaded}`
          : matches(shownCount, partial)
        : browserOnly
          ? `The first ${(rows?.length ?? 0).toLocaleString()}, sorted`
          : `${shownCount.toLocaleString()} shown`;
  const reading = rows !== null && rowsFor !== readStamp;
  const lastCount = useRef("");
  if (countText && !reading) lastCount.current = countText;
  const countShown = reading ? lastCount.current : countText;
  // A filter the server applies to the whole library, so it is drawn whatever the rows loaded
  // hold: once, in the line of figures under the title, or under a phone's toolbar. Neither
  // toolbar has room for it beside the search.
  const hiddenFilter = !emptyLibrary && !resolving && (
    <Checkbox label="Holds hidden text" checked={hiddenOnly} onCheckedChange={(v) => setHiddenOnly(v === true)} />
  );
  const sortSelect = (className: string) => (
    <Select
      value={sortBy}
      onSelect={(value) => {
        const v = oneOf(
          SORTS.map((o) => o.value),
          value,
        );
        if (v !== null) setSortBy(v);
      }}
      triggerProps={{ "aria-label": "Sort documents" }}
      className={className}
    >
      {SORTS.map((o) => (
        <Select.Item key={o.value} value={o.value}>
          {o.label}
        </Select.Item>
      ))}
    </Select>
  );
  const toggleRow = selection.toggle;
  // The facts behind the held rows' badges: one read of the holds of their namespaces.
  const holdFacts = useHoldFacts(
    identity.org,
    (rows ?? []).filter((r) => r.on_hold).map((r) => r.namespace || identity.namespace),
  );
  // Whether this place's admin may place a legal hold from a document's menu.
  const { placement, ask: askPlacement } = usePlacement(
    { org: identity.org, namespace: identity.namespace },
    sourcesAdmin,
  );
  const placesHolds = sourcesAdmin && canPlace(placement);
  const rowActions = useMemo<DocRowActions>(
    () => ({
      open: (r) => void handlers.current.onOpen(r),
      download: (r) => void handlers.current.onDownload(r),
      replace: (r) => setReplacing({ entry: r }),
      edit: setEditEntry,
      steward: setStewardOf,
      remove: (r) => void handlers.current.onDelete(r),
      exclude: (r) => void handlers.current.onExclude(r),
      move: (r, action) => handlers.current.onMove(r, action),
      toggle: toggleRow,
      tag: (t) => setQuery((cur) => toggleQueryToken(cur, `tag:${t}`)),
      openPlace: (p) => goTo(p),
      openDocument: openPassage,
      dragStart: (r, key, e) => handlers.current.startDrag(r, key, e),
      dragEnd: endDrag,
      holdNamespace: (r) => r.namespace || identity.namespace,
      openHold: (r, id) =>
        useStore
          .getState()
          .navigate("admin:legal_holds", holdLink({ hold_id: id, namespace: r.namespace || identity.namespace })),
      holdFacts,
      menuOpened: askPlacement,
      // A hold is placed in this place: a row of another place has no item.
      placeHold: placesHolds
        ? (r) => (!r.namespace || r.namespace === identity.namespace ? () => setHolding(r) : null)
        : () => null,
    }),
    [toggleRow, goTo, endDrag, openPassage, identity.namespace, holdFacts, askPlacement, placesHolds],
  );
  // Each place's line on a row, once per place, so a memoised row keeps its props.
  const whereOf = useMemo(() => {
    const out = new Map<string, DocPlace>();
    for (const ns of everyRead) {
      out.set(ns, { label: placeLabel(ns), place: byName.has(ns) ? ns : null });
    }
    return out;
  }, [everyRead, placeLabel, byName]);
  const selectedGroups = selected.size > 0 ? selectedByPlace() : null;
  const selectedPlaces = selectedGroups ? [...selectedGroups.keys()] : [];
  const moveSelection = (action?: "add-to-collection") => {
    const from = selectedPlaces[0];
    const docs = from ? selectedGroups?.get(from) : undefined;
    if (selectedPlaces.length === 1 && from && docs)
      openMove(
        from,
        docs.map((r) => r.source_uri),
        { action },
      );
  };
  const passagesLeftOut = across && report ? everyPlace.length - report.read.length : 0;
  // All documents with nothing to read: no place listed, or the collections not read.
  const noneToRead = across && rows !== null && readPlaces.length === 0;
  // The search's scope, under the bar while something is searched and there is another place
  // to search: the bar keeps the field's room, and the list starts where it did.
  const scopeLine = !all && filtering && everyPlace.length > 1 && (
    <div className="-mt-1 mb-3 flex items-center gap-2">
      <ButtonGroup
        aria-label="Search in"
        selected={scope}
        onClick={(v) => setScopeOf({ at: place, scope: v === "everywhere" ? "everywhere" : "here" })}
        options={[
          { value: "here", label: shown ? "This collection" : "This namespace" },
          { value: "everywhere", label: "Everywhere" },
        ]}
      />
    </div>
  );
  // What a read of several places left out, said where the rows start: never more than read.
  // One status region for the whole visit of a list of several places, so each note is said.
  const readNotes = across && (
    <div role="status" className="mb-3 space-y-1 text-xs text-text-muted empty:mb-0">
      {report && (
        <ReadNotes
          failed={leftOut}
          firstOnly={report.oneAtATime ? placeLabel(report.read[0] ?? "") : null}
          // The places asked but the one read and those skipped as refused (named apart).
          others={report.oneAtATime ? readPlaces.length - leftOut.length - 1 : 0}
          cut={placesCut}
          collectionsFailed={
            ownShelf && !!collections.error && !collections.kept ? namespaceLabel(picked.namespace) : null
          }
          label={placeLabel}
          onRetry={reload}
        />
      )}
    </div>
  );

  // The top level's collections, below the documents so they start where the list rules
  // want them. Inside a collection the chips on its path's line list them; on a phone the
  // select, a tree, does.
  const topLevel = !phone && !besideTree && collections.rows && (!shown || shown.personal) && (
    <TopLevelPlaces
      key={shown?.namespace ?? ""}
      rows={collections.rows}
      repeated={repeated}
      byName={byName}
      truncated={collections.truncated}
      onPick={goTo}
      className="mt-6"
    />
  );
  // Whether the place shown reaches the caller's sessions: a collection's documents through
  // the coding plugins' file hook, a namespace's guide and pinned memories. My files and All
  // documents state nothing.
  const sessions = all
    ? null
    : headerCollection
      ? headerCollection.personal
        ? null
        : {
            entry: takenUp.has(headerCollection.namespace)
              ? { ...headerCollection, in_sessions: true }
              : headerCollection,
            kind: "documents" as const,
            takeUp: () => takeUpCollection(headerCollection.namespace),
          }
      : ownShelf && !collection
        ? {
            entry: mine?.find((r) => r.namespace === picked.namespace),
            kind: "memory" as const,
            takeUp: () => takeUpNamespace(picked.org, picked.namespace),
          }
        : null;
  const picker = (
    <LibraryCollections
      org={picked.org}
      namespace={ownShelf ? picked.namespace : null}
      collections={collections}
      repeated={repeated}
      byName={byName}
      current={shown}
      // All documents with no place but the collections says their failure once, as its list.
      quietError={all && !ownShelf && !collections.kept}
      opening={resolving ? collection : null}
      place={urlPlace}
      onPick={goTo}
      onLeave={pickCollection}
      creating={creatingCollection}
      onCreatingChange={setCreatingCollection}
      claimCreateVersion={claimCreateVersion}
      onCreated={openCreated}
      besideTree={besideTree}
      takenUp={takenUp}
      onTakeUp={(c) =>
        void takeUpCollection(c.namespace).catch((e) =>
          toastError(docsText("ui.sessions.take_up_failed_named", { namespace: c.namespace }), e),
        )
      }
    />
  );

  // The Library's collections and the one shown, when the list is whole: only then can a
  // folder be placed where the person looks, so the dialog takes one.
  const folderTree =
    collections.rows && !collections.truncated && (!collection || shown)
      ? { rows: collections.rows, shown }
      : undefined;
  // Where documents can go from the place they are in: the header's namespace when the person
  // adds there, and the collections they write, in tree order; not their own place.
  const addsToHeader = ownShelf && canCall("knowledge.add", roleRead.role, whoami);
  const placesFrom = useCallback(
    (from: string): MovePlace[] => {
      const out: MovePlace[] = [];
      if (addsToHeader && from !== picked.namespace) {
        out.push({ namespace: picked.namespace, label: `Namespace ${picked.namespace}`, depth: 0, kind: "namespace" });
      }
      for (const { c, depth } of treeOrder(collections.kept?.rows ?? [])) {
        if (c.role === "viewer" || c.namespace === from) continue;
        out.push({
          namespace: c.namespace,
          label: c.personal ? collectionTitle(c) : distinctTitle(c, repeated),
          depth: c.personal ? 0 : depth,
          kind: c.personal ? "personal" : "collection",
        });
      }
      return out;
    },
    [collections.kept, repeated, addsToHeader, picked.namespace],
  );
  const movingFrom = moving?.from ?? identity.namespace;
  const movePlaces = useMemo(() => placesFrom(movingFrom), [placesFrom, movingFrom]);
  // The tree's places that take the documents held: those Move to… lists for them.
  const documentDrop = useMemo<DocumentDrop | null>(() => {
    if (!heldDocs) return null;
    const { from, uris } = heldDocs;
    return {
      targets: new Set(placesFrom(from).map((p) => p.namespace)),
      onDrop: (to) => {
        endDrag();
        openMove(from, uris, { to });
      },
    };
  }, [heldDocs, placesFrom, endDrag, openMove]);
  const placesTree = treeHeight !== null && (
    <LibraryTree
      // One per person and org: nothing read or opened in one shows in, or is saved for, another.
      key={expandedKey(subject, picked.org)}
      subject={subject}
      org={picked.org}
      rows={collections.kept?.rows ?? null}
      repeated={repeated}
      byName={byName}
      truncated={collections.kept?.truncated}
      viewHeight={treeHeight}
      failed={!!listFailed}
      busy={collections.refreshing}
      namespace={ownShelf ? picked.namespace : null}
      current={treeCurrent}
      onPick={goTo}
      claimCreateVersion={claimCreateVersion}
      onCreated={openCreated}
      documentDrop={documentDrop}
    />
  );
  const moveDialog = moving && (
    <MoveDocumentsDialog
      org={identity.org}
      from={moving.from}
      fromLabel={placeLabel(moving.from)}
      sourceUris={moving.uris}
      action={moving.action}
      places={movePlaces}
      initialTo={moving.to}
      placesReading={collectionsListState(collections)}
      onMoved={(moved) => {
        // Any answer may have changed the list, a failed call's too.
        if (moved.length) movedSome.current = true;
        reloadAfterWrite();
      }}
      onClose={() => setMoving(null)}
      onCloseAutoFocus={(e) => {
        if (!movedSome.current) return;
        const search = searchRef.current;
        if (!search && moveOpener.current?.isConnected) return;
        // The rows, the menu or the selection bar that opened it may have left.
        e.preventDefault();
        if (search) search.focus();
        else focusViewHeading();
      }}
    />
  );
  // Mounted while open, beside either page, so a batch outlives a page move.
  const addDialog = addOpen && (
    <AddDocumentDialog
      open={addOpen}
      onOpenChange={(v) => {
        if (!v) batchStarted.current = false;
        setAddOpen(v);
      }}
      onBatchStarted={(v) => {
        batchStarted.current = v;
      }}
      identity={{ org: identity.org, namespace: identity.namespace }}
      place={addsTo ? distinctTitle(addsTo, repeated) : identity.namespace}
      // The collection's row as this page lists it, which holds the role there.
      placeRole={addsTo ?? undefined}
      tree={folderTree}
      initialDrop={initialDrop}
      // Folders wait for a list still being read (or read again after it failed), or one too
      // long to show; a collection not in a whole list takes none.
      foldersLater={!folderTree && (collections.rows === null || collections.truncated)}
      onAdded={reloadAfterWrite}
    />
  );
  // A person's own files take no source: from there one goes to a collection picked, or
  // made, in the dialog, which reads the source list the page did not.
  const sourceDialog = addingSource && shown?.personal && (
    <Suspense fallback={null}>
      <AddSourceToDestination
        org={identity.org}
        opened={null}
        own={shown.namespace}
        admin={false}
        destinations={{ collections, repeated, byName, onOpenPlace: goTo }}
        onOpenChange={(v) => {
          if (!v) setAddingSource(false);
        }}
        onAdded={(name, to) =>
          // The source is in another place than the one in view: Open leads to it.
          toast(`Added ${name} to ${to.title}`, "ok", {
            action: { label: "Open", run: () => goTo(to.namespace) },
          })
        }
      />
    </Suspense>
  );
  const emptyDropAllowed = !!shown && !across && writeReason === null;
  const emptyAdd = (
    <Unavailable reason={writeReason}>
      <Button type="primary" htmlType="button" iconLeft="plus" onClick={() => setAddOpen(true)}>
        Add document
      </Button>
    </Unavailable>
  );
  // Either page beside the places tree, when there is room for one. The dialog keeps one
  // place in React's tree whichever page shows, so React keeps it.
  const libraryPage = (page: ReactNode) => (
    <>
      <div className={besideTree ? "library-layout" : undefined}>
        {placesTree}
        {page}
      </div>
      {addDialog}
      {sourceDialog}
      {moveDialog}
      {share.dialog}
    </>
  );

  if (noPlace) {
    // Where this namespace's data lives instead, as the memory views' empty page says.
    const kind = kindOf(picked.namespace, mine);
    const go = useStore.getState();
    // The list's answer decides: none while it is read, and a failure is not "none".
    const listed = collections.rows;
    // Nothing said while the list is read, or while one's own files open by themselves.
    const unknown = !picked.namespace && ((listed === null && !listFailed) || !!opensFirst);
    // No namespace, but collections to pick: the page asks only for the pick.
    const picking = !picked.namespace && !!listed?.length;
    const action = picking
      ? undefined
      : !picked.namespace
        ? { label: "Find public namespaces to join", onClick: () => go.setView("browse") }
        : kind === "qa" || kind === "tracker"
          ? { label: "Open in Patterns", onClick: () => go.navigate("graph", { query: { mode: "patterns" } }) }
          : kind === "code"
            ? { label: "Open repositories", onClick: () => go.setView("code") }
            : undefined;
    const none = listed !== null && listed.length === 0;
    // Width-neutral: the places are a select above the page, or the tree beside it.
    const pick = none ? "Create a collection" : "Pick a collection";
    const orNamespace = !picked.namespace
      ? ""
      : none
        ? ", or pick a memory namespace from the namespace picker"
        : ", or a memory namespace from the namespace picker";
    const where = picked.namespace
      ? `${picked.namespace} holds no documents. `
      : picking
        ? "Collections are shared document libraries. "
        : "Your token reaches no namespace yet. ";
    const page = (
      <PageContainer>
        <PageHeader title="Library">
          <ScopeBadge kind="namespace" value={picked.namespace} />
        </PageHeader>
        {picker}
        {/* Not known yet: nothing said, so nothing is taken back. */}
        {!unknown && (
          <EmptyState
            icon="folder-open"
            title={none ? "No collection yet" : "Pick a collection"}
            // With no namespace to reach, the namespace picker holds none to offer.
            description={`${where}${pick}${orNamespace}.`}
            action={none ? { label: "New collection", onClick: () => setCreatingCollection(true) } : action}
            actions={
              none &&
              action && (
                <Button type="secondary" htmlType="button" onClick={action.onClick}>
                  {action.label}
                </Button>
              )
            }
          />
        )}
        {picked.namespace && (
          <p className="text-center text-sm text-text-muted">
            <Link component="button" type="button" onClick={() => go.openNamespacePicker(true)}>
              Open the namespace picker
            </Link>
          </p>
        )}
        {topLevel}
      </PageContainer>
    );
    return libraryPage(page);
  }

  return libraryPage(
    <PageContainer>
      <PageHeader
        title="Library"
        description={collection === null ? "Browse documents and find the passages your agents can cite." : undefined}
        tab={all ? "All documents" : placeTitle(shown, repeated, ownShelf && !resolving ? picked.namespace : null)}
        actions={
          <>
            {/* A place's own sources; All documents is no one place. */}
            {!resolving && !all && !shown?.personal && (
              // Where this place's documents are pulled from; SourcesList decides when its
              // button shows, and opens the list below the header.
              <Suspense fallback={null}>
                <SourcesList
                  key={`${identity.org}/${identity.namespace}`}
                  org={identity.org}
                  namespace={identity.namespace}
                  place={
                    shown
                      ? { label: collectionTitle(shown), noun: "collection" }
                      : { label: identity.namespace, noun: "namespace" }
                  }
                  manageable={sourcesAdmin}
                  connectedManageable={sourcesConnected}
                  section="Sources"
                  panel={sourcesPanel}
                  // The add dialog lists the Library's collections as destinations.
                  destinations={{ collections, repeated, byName, onOpenPlace: goTo }}
                  onShowDocuments={showSourceDocuments}
                  // An exclusion made in a source's details retired a copy this list may
                  // show. The details stay open and keep the focus.
                  onExclusionsChanged={reloadAfterWrite}
                />
              </Suspense>
            )}
            {/* My files hold no source and read no source list: the button is the way to add
                one elsewhere. Its icon alone on a phone, as Sources. */}
            {!resolving &&
              !all &&
              shown?.personal &&
              (phone ? (
                <IconButton icon="connect" label="Add a source" onClick={() => setAddingSource(true)} />
              ) : (
                <Button type="secondary" htmlType="button" iconLeft="connect" onClick={() => setAddingSource(true)}>
                  Add a source
                </Button>
              ))}
            {/* A disclosure toggle: its icon alone in a phone's header, as Sources; wider, the
                line of figures under the title holds it, since the title row has no room
                for it beside the scope and the other actions. */}
            {seesChecks && !resolving && !all && phone && (
              <IconButton
                icon="check-in-circle"
                label={docsText("ui.checks.button")}
                aria-expanded={checksOpen}
                aria-controls={checksOpen ? CHECKS_PANEL_ID : undefined}
                onClick={toggleChecks}
              />
            )}
            {seesGaps && !resolving && !all && (
              <QueryHistorySources
                key={`${identity.org}/${identity.namespace}`}
                org={identity.org}
                namespace={identity.namespace}
                panel={sourcesPanel}
              />
            )}
            {/* In the header from the `sm` width up, where the toolbar beside the tree has no
                room for it; a phone has it under the toolbar. */}
            {datesButton("hidden sm:inline-flex")}
            {protectedButton("hidden sm:inline-flex")}
            {draftButton("hidden sm:inline-flex")}
            {share.button}
            {/* The empty state's own Add is the one primary while it shows. */}
            {!emptyLibrary && !resolving && (
              <Unavailable reason={writeReason}>
                <Button
                  type="primary"
                  htmlType="button"
                  iconLeft="plus"
                  aria-label="Add document"
                  onClick={() => setAddOpen(true)}
                >
                  <span className="sm:hidden">Add</span>
                  <span className="hidden sm:inline">Add document</span>
                </Button>
              </Unavailable>
            )}
          </>
        }
      >
        {/* The phone's top bar names the namespace; the title row keeps its action beside it. */}
        <span className="hidden sm:contents">
          {/* On a collection the select or the path below names where the documents are. */}
          {!shown && !resolving && !all && <ScopeBadge kind="namespace" value={picked.namespace} />}
        </span>
      </PageHeader>
      {picker}
      {seesGaps && !resolving && !all && <KnowledgeGaps org={identity.org} namespace={identity.namespace} />}
      {/* One line: who can see the collection shown, the library's figures once they are read,
          what the library is behind the tip. A phone, with the place picker above the list, has
          room for who can see it only: the bar's count says how many are shown. */}
      <div
        className={`mb-4 min-h-6 flex-wrap items-center gap-x-3 gap-y-1 text-sm text-text-muted tabular ${headerCollection ? "flex" : "hidden sm:flex"}`}
      >
        {share.line}
        {sessions && <InYourSessions entry={sessions.entry} kind={sessions.kind} onTakeUp={sessions.takeUp} />}
        {!phone && hiddenFilter}
        <span className={`min-w-0 items-center gap-1 ${headerCollection ? "hidden shrink-0 sm:flex" : "flex"}`}>
          <span className="min-w-0 truncate">
            {docCount && aggregateStats && rows && rows.length > 0
              ? [
                  `${docCount} document${rows.length === 1 && !nextCursor ? "" : "s"}`,
                  `${aggregateStats.chunks.toLocaleString()} chunk${aggregateStats.chunks === 1 ? "" : "s"}`,
                  ...(aggregateStats.withBlob > 0 ? [formatBytesShort(aggregateStats.bytes)] : []),
                  ...(across && report ? [placesRead(report.read.length, everyPlace.length, placesKnown)] : []),
                ].join(" · ")
              : "Reference docs your agents can read."}
          </span>
          <IconButton
            icon="info-in-circle"
            size="xs"
            label="About the library"
            tooltip="Reference docs your agents can read. Memories are what the agent remembered; the library is what you gave it to read."
          />
        </span>
        {/* Its negative margin keeps the line the height of its text. */}
        {seesChecks && !resolving && !all && !phone && (
          <Button
            type="empty"
            htmlType="button"
            className="-my-1 ml-auto"
            aria-expanded={checksOpen}
            aria-controls={checksOpen ? CHECKS_PANEL_ID : undefined}
            iconRight={checksOpen ? "chevron-up" : "chevron-down"}
            onClick={toggleChecks}
          >
            {docsText("ui.checks.button")}
          </Button>
        )}
      </div>
      {seesChecks && checksOpen && !resolving && !all && (
        <div id={CHECKS_PANEL_ID}>
          <Suspense fallback={<Loading label="Loading the document checks" />}>
            <LibraryChecks
              key={`${identity.org}/${identity.namespace}`}
              org={identity.org}
              namespace={identity.namespace}
              onOpenDocument={openPassage}
              writeReason={writeReason}
            />
          </Suspense>
        </div>
      )}

      {/* The Sources button opens the place's sources here, so a closed list costs the rows
          no room. */}
      <div ref={setSourcesPanel} />

      {/* The search, the sort and the count, in the one bar that stays at the top as the list
          scrolls, in every state: nothing moves when the rows land. A tag picked from a row
          further down is seen to apply, as its `tag:` in the field. While documents are
          selected, the bar holds their actions. */}
      <ListToolbar
        label="Search and filters"
        count={countShown && <span aria-busy={reading || undefined}>{countShown}</span>}
        selection={
          selected.size > 0
            ? {
                count: selected.size,
                onClear: clearSelection,
                all: { total: rowKeys.length, checked: selection.allSelected, onToggle: selection.toggleAll },
                actions: [
                  {
                    label: "Move to…",
                    icon: "arrow-right",
                    reason: selectedPlaces.length > 1 ? "Move to… takes documents from one place at a time." : null,
                    onClick: () => moveSelection(),
                  },
                  {
                    label: "Add to collection…",
                    icon: "folder-closed",
                    reason:
                      selectedPlaces.length > 1 ? "Add to collection… takes documents from one place at a time." : null,
                    onClick: () => moveSelection("add-to-collection"),
                  },
                  {
                    label: docsText("ui.review.protect_selected"),
                    icon: "lock",
                    onClick: () => setProtecting(selectedRows()),
                  },
                  {
                    label: docsText("ui.review.remove_protection"),
                    icon: "cross",
                    loading: unprotecting,
                    reason: selectedRows().some((r) => r.protected_by) ? null : docsText("ui.review.none_protected"),
                    onClick: () => void onRemoveProtection(selectedRows()),
                  },
                  { label: "Delete", icon: "trash", danger: true, loading: bulkBusy, onClick: onBulkDelete },
                ],
              }
            : null
        }
      >
        <ListToolbarSearch>
          <SearchField
            ref={searchRef}
            value={query}
            onChange={(value) => setQuery(value)}
            // The short form on a phone and beside the tree, whose column leaves the field
            // narrow.
            placeholder={
              phone || besideTree ? "Search, or tag:specs" : "Search title, filename, description, or tag (tag:specs)"
            }
            aria-label="Search library"
          />
        </ListToolbarSearch>
        {queryTags.length > 0 && (
          <Button
            type="empty"
            htmlType="button"
            className="hidden shrink-0 sm:inline-flex"
            onClick={() => {
              // The button leaves with the tags: focus goes to the search.
              searchRef.current?.focus();
              setQuery(words);
            }}
          >
            Clear filters
          </Button>
        )}
        {canFindPassages && passagesToggle("hidden shrink-0 sm:inline-flex")}
        {sortSelect("hidden w-40 shrink-0 sm:block")}
      </ListToolbar>
      {/* A phone's toolbar has room for the search only; the passage toggle, the sort and
          the Dates button sit under it. */}
      <div className="-mt-1 mb-3 flex items-center justify-end gap-2 sm:hidden">
        {canFindPassages && passagesToggle("mr-auto")}
        {sortSelect("w-32 shrink sm:w-40")}
        {datesButton("inline-flex shrink-0")}
        {protectedButton("inline-flex shrink-0")}
        {draftButton("inline-flex shrink-0")}
      </div>
      {phone && hiddenFilter && <div className="-mt-1 mb-3">{hiddenFilter}</div>}
      {!emptyLibrary && !resolving && livingShown && <LivingFilters filter={living} onChange={setLiving} />}
      {!emptyLibrary && !resolving && propertiesShown && (
        <LibraryPropertyFilters filter={living} values={values} onChange={(f) => setLiving({ ...living, ...f })} />
      )}
      {scopeLine}
      {readNotes}
      {/* Folding hides only a field with nothing to say: a time in force keeps its field, its
          coverage and Today, and a refused range its fields and why. An edit in either opens
          Dates, so the field stays, focus in it, once what kept it is gone. */}
      {(timeShown || rangeShown) && (
        <div id={DATES_PANEL_ID} className="mb-3">
          {/* The list's date range sits beside the record time, in its row: it takes no
              height from the rows where the page has the width for both. */}
          <div className="flex flex-wrap items-end gap-x-6 gap-y-2">
            {timeShown && (
              <div className="min-w-0 flex-1 basis-64">
                <PastTimeControl
                  recordOnly
                  time={time}
                  onChange={(next) => {
                    setDatesOpen(true);
                    setTime(next);
                  }}
                  coverage={then ? (pastDoc?.history_coverage ?? passagesCoverage) : null}
                />
              </div>
            )}
            {/* The range narrows the list on the server; a refused one says why under its fields. */}
            {rangeShown && (
              <DateRange
                label="Document dates"
                value={{ from, to }}
                onChange={(next) => {
                  setDatesOpen(true);
                  setRange(next);
                }}
                error={rangeRefused ? errorLine(loadError, { read: true }) : null}
              />
            )}
          </div>
        </div>
      )}
      {/* Said while a time is in force, the fields folded or not. */}
      {then && (
        <p className="-mt-1 mb-3 text-xs text-text-muted">
          Find a passage and an opened document read at this time. The list below is today's.
        </p>
      )}

      {/* Inside the documents: a passage, cited by revision and place, opens its document. */}
      {canFindPassages && passagesOpen && (
        <div ref={passagesBox}>
          <LibraryPassages
            identity={{ org: identity.org, namespace: passagesIn?.[0] ?? identity.namespace }}
            // A search at a time reads the one namespace.
            namespaces={then ? [] : (passagesIn?.slice(1) ?? [])}
            knownAsOf={then}
            tags={passageTags}
            onCoverage={setPassagesCoverage}
            waiting={passagesIn === null && !failed}
            unavailable={
              passagesIn === null && failed
                ? "The places to search could not be read; the search runs once the list is read again."
                : null
            }
            notSearched={passagesLeftOut}
            placeLabel={across ? placeLabel : undefined}
            everywhere={across && !then}
            navEnabled={!dialogOpen && keysIn === "passages"}
            onHitsShown={setPassageHitsShown}
            onOpen={openPassage}
          />
        </div>
      )}

      {replacing && (
        <AddDocumentDialog
          open
          onOpenChange={(v) => {
            if (!v) setReplacing(null);
          }}
          identity={placeOf(replacing.entry)}
          placeRole={byName.get(placeOf(replacing.entry).namespace)}
          onAdded={reloadAfterWrite}
          replaceMode={{
            sourceUri: replacing.entry.source_uri,
            listedAt: replacing.entry.ingested_at,
            live: replacing.live,
            title: replacing.entry.title,
            description: replacing.entry.description,
            tags: replacing.entry.tags,
            sourceLink: replacing.entry.source_link,
            sourceModifiedAt: replacing.entry.source_modified_at,
            text: replacing.text,
            openDrafts: replacing.entry.open_drafts ?? undefined,
          }}
          onReviewDraft={(id) => {
            // The review opens over the document's preview, as from its drafts list.
            const entry = replacing.entry;
            setReplacing(null);
            void onOpen(entry);
            setDraft(id);
          }}
          onReload={(live) => reloadDocument(replacing.entry, live)}
        />
      )}
      <EditDocumentMetadataDialog
        open={!!editEntry}
        onOpenChange={(v) => {
          if (!v) setEditEntry(null);
        }}
        identity={editEntry ? placeOf(editEntry) : { org: identity.org, namespace: identity.namespace }}
        entry={editEntry}
        onSaved={reloadAfterWrite}
        onReload={(live) => editEntry && reloadDocument(editEntry, live)}
      />
      {deleteConflict && (
        <WriteConflictDialog
          title="Not deleted"
          act="delete"
          conflict={deleteConflict.conflict}
          onReload={() => reloadDocument(deleteConflict.entry, !!deleteConflict.conflict.current)}
          onClose={() => setDeleteConflict(null)}
        />
      )}
      {protecting && (
        <Suspense fallback={null}>
          <ProtectDialog
            org={identity.org}
            target={{ kind: "documents", rows: protecting, fallbackNamespace: identity.namespace }}
            onClose={() => setProtecting(null)}
            onDone={(docs) => {
              if (docs.length === 0) return;
              const done = new Set(docs.map((d) => `${d.namespace}\n${d.source_uri}`));
              const keys = protecting
                .filter((r) => done.has(`${placeOf(r).namespace}\n${r.source_uri}`))
                .map((r) => rowKeyOf(r, across));
              selection.drop(keys);
              reload();
            }}
          />
        </Suspense>
      )}
      {holding && (
        <Suspense fallback={null}>
          <PlaceLegalHoldDialog
            {...placeOf(holding)}
            from={{ kind: "document", value: holding.source_uri, title: holding.title || holding.source_uri }}
            onClose={() => setHolding(null)}
            onPlaced={(placed) => {
              setHolding(null);
              toast(`${holding.title || holding.source_uri} is on legal hold ${placed.hold_id}`, "ok", {
                action: {
                  label: "Open the hold",
                  run: () => useStore.getState().navigate("admin:legal_holds", holdLink(placed)),
                },
              });
              reloadAfterWrite();
            }}
          />
        </Suspense>
      )}
      {stewardOf && (
        <Suspense fallback={null}>
          <StewardshipDialog
            key={`${placeOf(stewardOf).namespace}/${stewardOf.source_uri}`}
            {...placeOf(stewardOf)}
            target={{ kind: "document", uri: stewardOf.source_uri }}
            onClose={() => setStewardOf(null)}
            // The row's own document, in the place shown: a navigation by address alone
            // leaves a collection for the header's namespace, which does not hold it.
            onOpenDocument={() => void onOpen(stewardOf)}
          />
        </Suspense>
      )}

      {rows === null && (
        <LoadingSkeleton label="Loading documents">
          <div className="space-y-2">
            <RowSkeleton kind="document" />
            <RowSkeleton kind="document" />
            <RowSkeleton kind="document" />
          </div>
        </LoadingSkeleton>
      )}

      {/* A refused range is said under its fields, where it is changed: a Retry would send it again. */}
      {failed && !rangeRefused && <ListState kind="error" things="documents" error={loadError} onRetry={reload} />}

      {/* All documents with no place to read: the collections' failure, or none at all. */}
      {noneToRead &&
        (collections.error ? (
          <ListState kind="error" things="collections" error={collections.error} onRetry={collections.retry} />
        ) : (
          <ListState
            kind="empty"
            icon="folder-open"
            title="No place to read yet"
            description="Collections you make or are shared with you, and a memory namespace you pick in the header, list their documents here."
            action={{ label: "New collection", onClick: () => setCreatingCollection(true) }}
          />
        ))}

      {emptyLibrary && !noneToRead && (
        <ListState
          kind="empty"
          icon="document"
          title={
            across
              ? wholeRead
                ? "No documents in any place you read"
                : "No documents in the places read"
              : shown
                ? "This collection is empty"
                : "Your library is empty"
          }
          description={
            all && knownReadOnly
              ? "Nothing has been added to the places you read yet. Open a collection you write to add documents there."
              : knownReadOnly
                ? "Nothing has been added yet. Its members who write can add documents."
                : all
                  ? `Upload a PDF, Word, slide deck, spreadsheet, Markdown or text file to ${placeLabel(identity.namespace)}, or open a collection and add it there: the server extracts each, and your agents search them.`
                  : folderTree
                    ? "Upload a PDF, Word, slide deck, spreadsheet, Markdown or text file, or a folder of them: the server extracts each, your agents search them, and you can download the originals back any time."
                    : "Upload a PDF, Word, slide deck, spreadsheet, Markdown or text file: the server extracts it, your agents search it, and you can download the original back any time."
          }
          // One Add, unavailable with why to a role that cannot add or is still loading, so it
          // keeps its focus as the role resolves.
          actions={
            emptyDropAllowed ? (
              <DropZone
                data-testid="library-empty-drop"
                onDrop={(e) => {
                  const captured = captureFileDrop(e.dataTransfer);
                  if (!captured.files.length && !captured.entries.length) return;
                  setInitialDrop(captured);
                  setAddOpen(true);
                }}
              >
                <p className="drop-hint text-sm text-text-muted">
                  {folderTree ? "Drop files or folders here" : "Drop files here"}
                </p>
                {emptyAdd}
              </DropZone>
            ) : (
              emptyAdd
            )
          }
        >
          {/* A skill folder is not a document: the page that lists skills is one link away. */}
          <p className="mt-3 text-xs text-text-muted">
            Instructions an agent loads are skills, not documents.{" "}
            <SkillsLink>See the skills this server holds</SkillsLink>
          </p>
        </ListState>
      )}

      {living.stale && rows !== null && !failed && !notSupported && (
        <StaleHeader org={identity.org} checks={checked} rows={rows} onChanged={reload} />
      )}

      {livingOn && rows !== null && rows.length === 0 && !failed && (
        <LivingEmpty filter={living} notSupported={notSupported} org={identity.org} namespace={identity.namespace} />
      )}

      {rows !== null &&
        !emptyLibrary &&
        !failed &&
        !(livingOn && rows.length === 0) &&
        rowsFor === readStamp &&
        tagKey === serverTags &&
        readRange === rangeKey &&
        visibleRows?.length === 0 && (
          <ListState
            kind="filtered"
            things="documents"
            filter={listQuery.trim()}
            among={
              partial
                ? `${loaded} loaded${partPlaces ? " from the places read" : ""}`
                : partPlaces
                  ? "the places read"
                  : undefined
            }
            onClear={() => {
              setQuery("");
              setHiddenOnly(false);
              if (ranged) setRange({ from: "", to: "" });
              setProtectedOnly(false);
            }}
          />
        )}

      {rows !== null && rows.length > 0 && shownRows && shownRows.length > 0 && (
        <div ref={listRef} className="space-y-2" aria-busy={reading || undefined}>
          {shownRows.map((r) => (
            <DocRow
              key={rowKeyOf(r, across)}
              rowKey={rowKeyOf(r, across)}
              entry={r}
              active={!!previewEntry && rowKeyOf(previewEntry, across) === rowKeyOf(r, across)}
              checked={selected.has(rowKeyOf(r, across))}
              selecting={selected.size > 0}
              activeTags={activeTags}
              actions={rowActions}
              writeReason={reasonFor(r)}
              where={across ? (whereOf.get(placeOf(r).namespace) ?? null) : null}
              draggable={besideTree}
              trust={trustByRow.get(rowKeyOf(r, across)) ?? NO_TRUST}
            />
          ))}
        </div>
      )}

      {nextCursor && !failed && (
        <div className="mt-4">
          <BusyButton type="secondary" htmlType="button" busy={loadingMore} onClick={loadMore}>
            Load more
          </BusyButton>
        </div>
      )}

      {topLevel}

      <Modal
        open={!!previewEntry}
        onOpenChange={(v) => {
          if (!v) closePreview();
        }}
        // "Ask about this" closed it for the assistant panel's field: no focus handed back.
        onCloseAutoFocus={(e) => {
          if (!leavingPreview.current) return;
          leavingPreview.current = false;
          e.preventDefault();
        }}
        title={previewEntry?.title || previewEntry?.original_filename || previewEntry?.source_uri || "Document"}
        className="max-w-[900px] w-full"
        initialFocus="dialog"
      >
        <div className="flex flex-wrap sm:flex-nowrap items-start justify-between gap-4 mb-4">
          <div className="min-w-0 text-xs text-text-muted flex items-center gap-2 flex-wrap">
            {previewEntry?.ingested_at && (
              <span>
                Uploaded <ListTime time={previewEntry.ingested_at} quiet />
              </span>
            )}
            {previewEntry?.source_modified_at && (
              <>
                <span>·</span>
                <span>
                  Source date <ListTime time={previewEntry.source_modified_at} quiet />
                </span>
              </>
            )}
            {/* Only a link that passed the check is an `href`. */}
            {previewLink && (
              <>
                <span>·</span>
                <ExternalLink href={previewLink} size="sm">
                  Source link
                </ExternalLink>
              </>
            )}
            {previewEntry?.has_blob && previewEntry.blob_size != null && (
              <>
                <span>·</span>
                <span>{formatBytesShort(previewEntry.blob_size)}</span>
              </>
            )}
            {previewEntry?.blob_content_type && (
              <>
                <span>·</span>
                <span className="font-mono">{previewEntry.blob_content_type}</span>
              </>
            )}
            <TagList tags={previewEntry?.tags || []} max={4} />
            {/* Answered to a namespace admin alone: a link to the hold, with a tab stop. */}
            {previewEntry?.on_hold && previewEntry.hold_ids?.length ? (
              <LegalHoldBadge holdIds={previewEntry.hold_ids} namespace={previewNs} facts={holdFacts} />
            ) : null}
            {!pastPanel && (
              <ReplacedByBadge replacedBy={previewDoc?.replaced_by} pageNs={previewNs} onOpen={openPassage} />
            )}
            {previewEntry?.protected && (
              <LockBadge
                protection={previewEntry}
                // A repository's document is protected in the repository, not here.
                onRemove={
                  previewReason || isRepositoryDocument(previewEntry)
                    ? undefined
                    : () => void onRemoveProtection([previewEntry])
                }
                removing={unprotecting}
              />
            )}
          </div>
          {previewEntry && (
            // On a phone the buttons wrap under the details; wider, they stay at the right and
            // wrap there once they outgrow the dialog's width.
            <div className="flex flex-wrap items-center gap-2 sm:justify-end">
              {previewEntry.has_blob && (
                <Button type="secondary" htmlType="button" iconLeft="table" onClick={() => setTablesFor(previewEntry)}>
                  Tables
                </Button>
              )}
              <Unavailable reason={previewReason} tip="Upload a new file version of this document">
                <Button
                  type="secondary"
                  htmlType="button"
                  iconLeft="refresh"
                  onClick={() => replaceFromPreview(previewEntry)}
                >
                  Edit content
                </Button>
              </Unavailable>
              {/* A server that serves no replaces has no list to edit. */}
              {!pastPanel && previewDoc?.found && previewDoc.replaces && (
                <Unavailable reason={previewReason}>
                  <Button type="secondary" htmlType="button" onClick={() => setLinkingReplaced(true)}>
                    {docsText("ui.links.replaces")}
                  </Button>
                </Unavailable>
              )}
              <LeaveOutOfChecks
                org={identity.org}
                namespace={previewNs}
                sourceUri={previewEntry.source_uri}
                reason={previewReason}
                left={leftOutOfChecks.has(`${previewNs}/${previewEntry.source_uri}`)}
                onLeft={(uri) => setLeftOutOfChecks((s) => new Set(s).add(`${previewNs}/${uri}`))}
              />
              <AskAboutThis
                what="document"
                // A collection's document is not in the namespace the answer reads: said by title.
                reason={
                  ownShelf && previewNs !== picked.namespace
                    ? `Ask AI answers about ${picked.namespace}; this document is in the collection ${previewIn}.`
                    : undefined
                }
                item={{
                  chip: `document ${previewEntry.title || previewEntry.original_filename || previewEntry.source_uri}`,
                  line: `document ${exact(previewEntry.source_uri)}${
                    previewEntry.title ? ` (title ${quoted(previewEntry.title)})` : ""
                  }`,
                }}
                leave={() => {
                  leavingPreview.current = true;
                  closePreview();
                }}
              />
              {/* At a record time nothing is offered until the document of that time is on
                  screen: the dialog's own read would name today's revision. */}
              {(!then || previewDoc?.found) && (
                <ReportProblemButton
                  place={placeOf(previewEntry)}
                  target={{ kind: "document", uri: previewEntry.source_uri }}
                  name={previewEntry.title || previewEntry.original_filename || previewEntry.source_uri}
                  read={{
                    // The copy and the revision the preview read; neither while it holds none,
                    // and the dialog then reads the document itself.
                    write: {
                      kind: "document",
                      docId: previewDoc?.found ? (previewDoc.doc_id ?? "") : "",
                      revision: previewDoc?.found ? (previewDoc.revision ?? 0) : 0,
                    },
                  }}
                />
              )}
              <Tip
                content={
                  hasOriginalFile(previewEntry) ? "Download the original file" : "Save the stored text as Markdown"
                }
              >
                <Button type="primary" htmlType="button" iconLeft="download" onClick={() => onDownload(previewEntry)}>
                  {hasOriginalFile(previewEntry) ? "Download" : "Download text (.md)"}
                </Button>
              </Tip>
            </div>
          )}
        </div>
        {pastPanel && previewLoading && <Loading label="Loading the document" className="h-24" />}
        {pastPanel && !previewLoading && pastDoc && <DocumentAtTime doc={pastDoc} />}
        {pastPanel && !previewLoading && !pastDoc && (
          <p className="rounded-lg bg-surface-2 p-4 text-sm text-text-muted">
            The document could not be read at the time set.
          </p>
        )}
        {/* Sized to what the dialog leaves after its header and footer, so only the pane scrolls. */}
        <div
          hidden={pastPanel || textInPlace}
          className="h-[max(12rem,calc(75vh-14rem))] overflow-hidden rounded-lg bg-surface-2 relative"
        >
          {previewLoading && <Loading label="Loading preview" className="absolute inset-0" />}
          {/* Only passive types reach here (previewKind): text as a text node, which nothing
                  parses, and images as <img>. Nothing else is drawn from the file's bytes. */}
          {!previewLoading && previewFile?.url && previewEntry?.has_blob && previewFile.kind === "image" && (
            <div className="absolute inset-0 grid place-items-center p-6 overflow-auto">
              <img
                src={previewFile.url}
                alt={previewEntry.original_filename || "document"}
                className="max-w-full max-h-full object-contain shadow"
              />
            </div>
          )}
          {!previewLoading && previewFile?.text != null && previewEntry?.has_blob && previewFile.kind === "text" && (
            <section
              aria-label={previewEntry.original_filename || "document preview"}
              // biome-ignore lint/a11y/noNoninteractiveTabindex: the file scrolls in this box, and the keyboard scrolls it only once it has focus
              tabIndex={0}
              className="doc-preview-text absolute inset-0 overflow-auto bg-surface"
            >
              {previewFile.size > PREVIEW_TEXT_BYTES && (
                <p className="m-0 px-3 pt-3 text-xs text-text-muted">
                  The first {formatBytesShort(PREVIEW_TEXT_BYTES)}; Download has the whole file.
                </p>
              )}
              <pre className="m-0 p-3 font-mono text-xs text-text whitespace-pre-wrap break-words">
                {previewFile.text}
              </pre>
            </section>
          )}
          {!previewLoading && previewFile?.kind === "download" && previewEntry?.has_blob && (
            <div className="absolute inset-0 grid place-items-center px-8 text-center">
              <div className="max-w-md">
                <Icon name="document" size="xl" aria-hidden="true" className="mx-auto mb-3" />
                <div className="text-sm font-medium text-text">No preview for this file type</div>
                <div className="text-xs text-text-muted mt-2">
                  Only text and images are shown here. Click <strong>Download</strong> above to open the file.
                </div>
              </div>
            </div>
          )}
          {!previewLoading && !previewFile && previewEntry && !previewEntry.has_blob && (
            <div className="absolute inset-0 grid place-items-center px-8 text-center">
              <div className="max-w-md">
                <Icon name="document" size="xl" aria-hidden="true" className="mx-auto mb-3" />
                <div className="text-sm font-medium text-text">No original file preserved</div>
                <div className="text-xs text-text-muted mt-2">
                  This document was added as text (or uploaded before file preservation was enabled).
                  <strong>Download text (.md)</strong> above saves its text as Markdown; re-upload it to attach an
                  original file.
                </div>
                <Unavailable reason={previewReason}>
                  <Button
                    type="secondary"
                    htmlType="button"
                    iconLeft="refresh"
                    className="mt-4"
                    onClick={() => replaceFromPreview(previewEntry)}
                  >
                    Re-upload
                  </Button>
                </Unavailable>
              </div>
            </div>
          )}
          {!previewLoading && previewEntry?.has_blob && !previewFile && (
            <div className="absolute inset-0 grid place-items-center px-8 text-center">
              <div className="max-w-md">
                <Icon name="document" size="xl" aria-hidden="true" className="mx-auto mb-3" />
                <div className="text-sm font-medium text-text">Couldn't load preview</div>
                <div className="text-xs text-text-muted mt-2">
                  The original file is preserved but couldn't be rendered inline. Click <strong>Download</strong> above
                  to fetch it directly.
                </div>
              </div>
            </div>
          )}
        </div>
        <JumpList marks={previewMarks} onJump={(m) => jumpToCallout(m, () => setShowText(true))} />
        {previewEntry && previewDoc?.found && previewDoc.discussion && !pastPanel && (
          // Keyed by the document and its revision: a rewrite reads its turns from the start.
          <DiscussionTurns
            key={`${placeOf(previewEntry).namespace}/${previewEntry.source_uri}@${previewDoc.revision ?? 0}`}
            place={placeOf(previewEntry)}
            sourceUri={previewEntry.source_uri}
            discussion={previewDoc.discussion}
            sourceLink={previewDoc.source_link}
          />
        )}
        <div hidden={pastPanel} className="mt-4 border-t border-border">
          {previewEntry && previewDoc?.found && !pastPanel && (
            <HiddenTextBanner
              passages={previewDoc.hidden_passages ?? []}
              reviewedBy={previewEntry.hidden_reviewed_by}
              newSinceReview={previewEntry.hidden_new_since_review}
              writeReason={previewReason}
              busy={choosingHidden}
              onChoose={(visible) => void chooseHidden(visible)}
            />
          )}
          {previewDoc?.drafts && <DraftList drafts={previewDoc.drafts} onOpen={setDraft} />}
          <button
            type="button"
            aria-expanded={showText}
            onClick={() => setShowText((v) => !v)}
            className="w-full flex items-center justify-between px-1 py-2.5 text-xs text-text-muted hover:text-text hover:bg-surface-2 transition-colors"
          >
            <span>Extracted text (what your agents search)</span>
            <Icon name={showText ? "chevron-down" : "chevron-right"} size="xs" aria-hidden="true" />
          </button>
          {showText && previewEntry && previewDoc && previewDoc.found && (
            <MarkedText
              text={previewDoc.content || "(no extracted text)"}
              marks={previewMarks}
              passages={previewDoc.hidden_passages}
              templateOf={templateOf}
              target={{
                ...placeOf(previewEntry),
                sourceUri: previewEntry.source_uri,
                revision: previewDoc.revision ?? 0,
              }}
              owner={previewDoc.text_owner}
              writeReason={writerReason(previewNs)}
              onUpload={() => replaceFromPreview(previewEntry)}
              onReplace={() => replaceFromPreview(previewEntry, previewDoc.content ?? "")}
              onOpenSource={openPassage}
              openDrafts={previewEntry.open_drafts ?? undefined}
              onReviewDraft={setDraft}
              onConfirmed={reopenPreview}
              onReload={reopenPreview}
            />
          )}
          {showText && previewDoc && !previewDoc.found && (
            <div className="text-xs text-text-muted px-1 pb-4">
              Document not found — it may have been deleted in another tab.
            </div>
          )}
          {previewEntry && previewDoc?.found && !pastPanel && (
            // Keyed by the document: another one opened starts with an empty form.
            <CheckQuote
              key={`${placeOf(previewEntry).namespace}/${previewEntry.source_uri}`}
              place={placeOf(previewEntry)}
              sourceUri={previewEntry.source_uri}
              revision={previewDoc.revision ?? 0}
              text={previewDoc.content ?? ""}
            />
          )}
          {previewEntry && previewDoc?.found && (
            // Keyed by the document, as the quote check is: another one opened reads its own.
            <SchemaCheckSection
              key={`schema-check:${placeOf(previewEntry).namespace}/${previewEntry.source_uri}`}
              place={placeOf(previewEntry)}
              target={{ kind: "document", uri: previewEntry.source_uri }}
              read={{
                sha: previewDoc.content_sha256 || null,
                write: { kind: "document", docId: previewDoc.doc_id ?? "", revision: previewDoc.revision ?? 0 },
              }}
            />
          )}
          {previewEntry && previewDoc?.found && (
            <Suspense fallback={null}>
              <ServedRevisionsSection
                // Keyed by the document, as the checks above are: another one opened reads its own.
                key={`served:${placeOf(previewEntry).namespace}/${previewEntry.source_uri}`}
                namespace={placeOf(previewEntry).namespace}
                kind="document"
                itemKey={previewEntry.source_uri}
              />
            </Suspense>
          )}
          {/* The Runs page lists the header's namespace: a collection holds no run, and a key
              over the op's bound would open the page on a refusal. */}
          {previewEntry &&
            previewDoc?.found &&
            placeOf(previewEntry).namespace === picked.namespace &&
            previewEntry.source_uri.length <= RUN_LIST_MAX_SERVED_KEY && (
              <div>
                <PageLink
                  view="runs"
                  query={{ served_kind: "document", served_key: previewEntry.source_uri }}
                  namespace={picked.namespace}
                  mono={false}
                >
                  {RUNS_SERVED_THIS}
                </PageLink>
              </div>
            )}
          {previewEntry && previewDoc?.found && !pastPanel && (
            <Suspense fallback={null}>
              <DocumentPanels
                key={`living:${placeOf(previewEntry).namespace}/${previewEntry.source_uri}`}
                place={placeOf(previewEntry)}
                sourceUri={previewEntry.source_uri}
                revision={previewDoc.revision ?? 0}
                writeReason={writerReason(previewNs)}
                onReload={reopenPreview}
                derivedFrom={previewDoc.derived_from}
                properties={previewDoc.properties}
                onOpen={openPassage}
              />
            </Suspense>
          )}
        </div>
        {linkingReplaced && previewEntry && previewDoc?.replaces && (
          <Suspense fallback={null}>
            <ReplacesDialog
              onOpenChange={setLinkingReplaced}
              place={placeOf(previewEntry)}
              sourceUri={previewEntry.source_uri}
              revision={previewDoc.revision ?? 0}
              replaces={previewDoc.replaces}
              onSaved={reopenPreview}
              onReload={() => {
                setLinkingReplaced(false);
                reopenPreview();
              }}
            />
          </Suspense>
        )}
        {previewEntry && (
          <DocumentRevisions
            key={`${placeOf(previewEntry).namespace}/${previewEntry.source_uri}`}
            place={{ org: identity.org, namespace: placeOf(previewEntry).namespace }}
            sourceUri={previewEntry.source_uri}
            shown={pastDoc && !then ? (pastDoc.revision ?? null) : null}
            onChoose={(revision) => void openRevision(revision)}
          />
        )}
      </Modal>
      {/* After the preview, so the review draws over it. */}
      <Modal
        open={!!reviewed}
        onOpenChange={(v) => {
          if (v) return;
          setDraft(null);
          if (!previewEntry && newDraftAt) {
            setNewDraftAt(null);
            setViewParam("doc", null);
          }
        }}
        title={docsText("ui.review.title", { uri: reviewed?.uri ?? "" })}
        className="max-w-[1100px] w-full"
        initialFocus="dialog"
      >
        {reviewed && draftId && (
          <Suspense fallback={<Loading label={docsText("ui.review.draft_loading")} className="h-24" />}>
            <DraftReview
              org={identity.org}
              namespace={reviewed.namespace}
              sourceUri={reviewed.uri}
              draftId={draftId}
              // A decision changes the document's drafts, a publish its text and its row's
              // badge: the list and the preview under the review are read again.
              onDecided={() => {
                reload();
                rereadPreview();
              }}
            />
          </Suspense>
        )}
      </Modal>
      {tablesFor && (
        <DatasetsDialog
          identity={{ ...identity, ...placeOf(tablesFor) }}
          sourceUri={tablesFor.source_uri}
          approveReason={reasonFor(tablesFor)}
          onClose={() => setTablesFor(null)}
        />
      )}
    </PageContainer>,
  );
}

/** The More menu's download item, naming what it saves: "Download PDF, 1.8 MB" for an
 *  original file, "Download text (.md)" for a text-only document. */
function downloadLabel(r: KnowledgeEntry): string {
  if (!hasOriginalFile(r)) return "Download text (.md)";
  const ext = /\.([a-z0-9]{1,8})$/i.exec(r.original_filename || "")?.[1];
  const kind = (ext || r.blob_content_type?.split("/")[1]?.split(/[;+.]/)[0] || "").toUpperCase();
  const size = r.blob_size ? formatBytesShort(r.blob_size) : "";
  return ["Download" + (kind ? ` ${kind}` : " original file"), size].filter(Boolean).join(", ");
}

/** Whether a document has an original file to download. False for a
 *  text-only document (no blob, size 0, no filename), whose Download
 * button saves the stored text as Markdown instead. */
function hasOriginalFile(r: KnowledgeEntry): boolean {
  return Boolean(r.has_blob || r.blob_size || r.original_filename);
}

/** What a row asks of the page; one object for the page's life, so a memoised row keeps
 *  its props across a keystroke. */
interface DocRowActions {
  open: (r: KnowledgeEntry) => void;
  download: (r: KnowledgeEntry) => void;
  /** The writes. */
  replace: (r: KnowledgeEntry) => void;
  edit: (r: KnowledgeEntry) => void;
  /** Who answers for the document: a read every reader of the row can make. */
  steward: (r: KnowledgeEntry) => void;
  remove: (r: KnowledgeEntry) => void;
  /** Exclude a source's copy from its source. */
  exclude: (r: KnowledgeEntry) => void;
  move: (r: KnowledgeEntry, action?: "add-to-collection") => void;
  /** Selection, for the bulk writes, by the row's key; a row whose writes are unavailable has none. */
  toggle: (key: string, range?: boolean) => void;
  tag: (tag: string) => void;
  /** Open a place: a collection, or null for the header's namespace. */
  openPlace: (place: string | null) => void;
  /** Open another document, by its address and namespace. */
  openDocument: OpenDocument;
  /** A drag of the row (by its key) onto the tree starts, or ends. */
  dragStart: (r: KnowledgeEntry, key: string, e: DragEvent) => void;
  dragEnd: () => void;
  /** The namespace that holds the row's document, whose legal holds preserve it. */
  holdNamespace: (r: KnowledgeEntry) => string;
  /** Open one of the legal holds that preserve the row's document. */
  openHold: (r: KnowledgeEntry, holdId: string) => void;
  /** The page's read of the held rows' holds, by `<namespace>/<hold id>`. */
  holdFacts: ReadonlyMap<string, LegalHold>;
  /** A row's menu opens: its **Place legal hold…** waits for the placement read here. */
  menuOpened: () => void;
  /** What **Place legal hold…** opens for the row; null when it has no such item. */
  placeHold: (r: KnowledgeEntry) => (() => void) | null;
}

/** Where a row's document lives, on a list of several places: the place's name and the
 *  collection its link opens (null for the header's namespace). */
interface DocPlace {
  label: string;
  place: string | null;
}

/** "9 places", or "7 of 9 places" when some were not read; "7 places read" when how many
 *  there are is not known (the collections failed, or their list stops early). */
function placesRead(read: number, known: number, whole: boolean): string {
  if (!whole) return `${fmtInt(read)} place${read === 1 ? "" : "s"} read`;
  const n = read === known ? fmtInt(read) : `${fmtInt(read)} of ${fmtInt(known)}`;
  return `${n} place${known === 1 ? "" : "s"}`;
}

/** What a read of several places left out, under the toolbar: places refused or failed, all
 *  but the first on a server that reads one per call, those past one read's most. */
function ReadNotes({
  failed,
  firstOnly,
  others,
  cut,
  collectionsFailed,
  label,
  onRetry,
}: {
  failed: PlaceFailure[];
  /** The one place read, on a server that reads one per call; else null. */
  firstOnly: string | null;
  others: number;
  cut: number;
  /** The one place read when the collections' list failed; else null. */
  collectionsFailed: string | null;
  label: (ns: string) => string;
  onRetry: () => void;
}) {
  const refused = failed.filter((f) => isRefusal(f.error));
  const broken = failed.filter((f) => !refused.includes(f));
  const names = (list: PlaceFailure[]) => list.map((f) => label(f.namespace)).join(", ");
  const lines: string[] = [];
  if (firstOnly !== null) {
    lines.push(
      `Only ${firstOnly} is shown: this server lists one place per read, so ${fmtInt(others)} other place${others === 1 ? " is" : "s are"} not.`,
    );
  }
  if (cut > 0) {
    lines.push(
      `${fmtInt(cut)} place${cut === 1 ? " is" : "s are"} past the most one read takes (${fmtInt(MAX_PLACES_READ)}), and not read.`,
    );
  }
  if (collectionsFailed !== null) {
    lines.push(`Only ${collectionsFailed} is shown: the collections could not be loaded.`);
  }
  if (refused.length)
    lines.push(`Not shown, as you can't read ${refused.length === 1 ? "it" : "them"}: ${names(refused)}.`);
  if (lines.length === 0 && broken.length === 0) return null;
  return (
    <>
      {lines.map((l) => (
        <p key={l}>{l}</p>
      ))}
      {broken.length > 0 && (
        <p className="flex flex-wrap items-center gap-2 text-danger">
          {/* The error's words end the line. */}
          <span>{`Couldn't read ${names(broken)}; the other places are shown: ${errorLine(broken[0].error, { read: true })}`}</span>
          <Button type="empty" htmlType="button" onClick={onRetry}>
            Read again
          </Button>
        </p>
      )}
    </>
  );
}

interface DocRowProps {
  /** The row's key in the list: its address, with its place on a list of several. */
  rowKey: string;
  entry: KnowledgeEntry;
  active: boolean;
  checked: boolean;
  /** Some row is checked: a click on the row checks it instead of previewing it. */
  selecting: boolean;
  activeTags: ReadonlySet<string>;
  actions: DocRowActions;
  /** Why the row's writes are unavailable (its place's role, or still loading), or null; they
   *  stay in the menu with it, and the row has no checkbox. */
  writeReason: string | null;
  /** Where the document lives, on a list of several places. */
  where: DocPlace | null;
  /** The tree is beside the list: a row whose writes are available drags onto it. */
  draggable: boolean;
  /** The document's trust word: its marks, what was not checked, or its stewardship state. */
  trust: readonly TrustPart[];
}

// Memoised: a hundred rows of Click UI checkboxes, badges, icons and menus rendered again
// on every keystroke in the search.
const DocRow = memo(function DocRow({
  rowKey,
  entry: r,
  active,
  checked,
  selecting,
  activeTags,
  actions,
  writeReason,
  where,
  draggable,
  trust,
}: DocRowProps) {
  const name = r.title || r.original_filename || r.source_uri;
  const file = r.title ? r.original_filename || r.source_uri : "";
  const { replace, edit, remove, move } = actions;
  const toggle = writeReason === null ? actions.toggle : undefined;
  const drags = draggable && writeReason === null;
  const holds = r.on_hold ? orderedHolds(r.hold_ids ?? []) : [];
  const placeHold = actions.placeHold(r);
  const menu: RowMenuItem[] = [
    { label: "Preview", icon: "eye", onSelect: () => actions.open(r) },
    { label: downloadLabel(r), icon: "download", onSelect: () => actions.download(r) },
    // Uploading a file into a text-only document is the same replace flow.
    { label: "Replace content", icon: "refresh", reason: writeReason, onSelect: () => replace(r) },
    { label: "Edit details", icon: "pencil", reason: writeReason, onSelect: () => edit(r) },
    { label: "Move to…", icon: "arrow-right", reason: writeReason, onSelect: () => move(r) },
    {
      label: "Add to collection…",
      icon: "folder-closed",
      reason: writeReason,
      onSelect: () => move(r, "add-to-collection"),
    },
    { label: "Stewardship…", icon: "user", onSelect: () => actions.steward(r) },
    ...(placeHold ? [{ label: "Place legal hold…", icon: "lock", onSelect: placeHold } satisfies RowMenuItem] : []),
    ...openHoldItems(holds, (id) => actions.openHold(r, id)),
    {
      label: "Copy URI",
      icon: "copy",
      onSelect: () => {
        void navigator.clipboard?.writeText(r.source_uri).then(
          () => toast("Copied", "ok"),
          () => toast("Couldn't copy", "error"),
        );
      },
    },
    // Only a source's copy: a delete of one is undone by the next sync, an exclusion is not.
    ...(sourceOfTags(r.tags)
      ? [
          {
            label: EXCLUDE_FROM_SOURCE,
            icon: "line-in-circle",
            danger: true,
            reason: writeReason,
            onSelect: () => actions.exclude(r),
          } satisfies RowMenuItem,
        ]
      : []),
    { label: "Delete", icon: "trash", danger: true, reason: writeReason, onSelect: () => remove(r) },
  ];
  return (
    <ListRow
      data-doc-row={rowKey}
      data-focus-key={`doc:${rowKey}`}
      active={active}
      checked={checked}
      draggable={drags || undefined}
      onDragStart={drags ? (e) => actions.dragStart(r, rowKey, e) : undefined}
      onDragEnd={drags ? actions.dragEnd : undefined}
      trailing={<RowMenu name={name} items={menu} onOpen={actions.menuOpened} />}
      leading={
        toggle && (
          <Checkbox
            checked={checked}
            aria-label={`Select ${name}`}
            onClick={(e) => {
              e.stopPropagation();
              toggle(rowKey, e.shiftKey);
            }}
            className="list-row-control"
          />
        )
      }
    >
      <button
        type="button"
        data-row-open=""
        onClick={() => (selecting && toggle ? toggle(rowKey) : actions.open(r))}
        className="list-row-open block w-full"
        aria-label={`Preview ${name}`}
      >
        {/* Line 1: the document and its state; right, how much is indexed and when. */}
        <span className="flex flex-wrap items-center gap-x-2 gap-y-1">
          {/* The icon, the name and its state stay on one line; a long name is cut. */}
          <span className="flex min-w-0 max-w-full items-center gap-2">
            <Icon name="document" size="sm" aria-hidden="true" className="shrink-0" />
            {/* An untitled document is named by its file name or URI, an identifier. */}
            {r.title ? (
              <span className="min-w-0 truncate text-text text-sm font-semibold">{name}</span>
            ) : (
              <code className="min-w-0 truncate text-text font-mono text-xs">{name}</code>
            )}
            {r.superseded && (
              <span className="inline-flex shrink-0">
                <Badge text="Superseded" state="neutral" size="sm" aria-hidden="true" />
                <span className="sr-only">, superseded: a newer version of this URI was uploaded</span>
              </span>
            )}
            {r.holds_hidden_text && (
              <span className="inline-flex shrink-0">
                <Badge
                  text={r.hidden_new_since_review ? "New hidden text" : "Hidden text"}
                  state="warning"
                  size="sm"
                  aria-hidden="true"
                />
                <span className="sr-only">
                  {r.hidden_new_since_review
                    ? ", new hidden text since the last review"
                    : ", holds text its original hid"}
                </span>
              </span>
            )}
            {r.hidden_checked === false && (
              <span className="inline-flex shrink-0">
                <Badge text="Not checked for hidden text" state="neutral" size="sm" aria-hidden="true" />
                <span className="sr-only">, not checked for text its original hid</span>
              </span>
            )}
            {r.protected && <LockBadge compact protection={r} />}
            {(r.open_drafts?.length ?? 0) > 0 && (
              <span className="inline-flex shrink-0">
                <Badge text={docsText("ui.review.draft_waiting")} state="warning" size="sm" aria-hidden="true" />
                <span className="sr-only">{docsText("ui.review.draft_waiting_sr")}</span>
              </span>
            )}
          </span>
          {/* The meta slot: flush right; under 640 px its own line. */}
          <span className="basis-full text-xs text-text-muted tabular sm:ml-auto sm:basis-auto sm:shrink-0">
            {(r.chunk_count ?? 0).toLocaleString()} chunk{r.chunk_count === 1 ? "" : "s"} ·{" "}
            {/* The date of its source when it has one, else when it was uploaded. */}
            {r.source_modified_at ? (
              <>
                Source date <ListTime time={r.source_modified_at} quiet />
              </>
            ) : (
              <ListTime time={r.ingested_at} quiet />
            )}
          </span>
        </span>
        {/* Line 2: the file it came from and what it is about. */}
        {(file || r.description) && (
          <span className="mt-1 block truncate text-xs text-text-muted">
            {file && <span className="font-mono">{file}</span>}
            {file && r.description && " · "}
            {r.description}
          </span>
        )}
      </button>
      <TrustLine parts={trust} className="mt-1" />
      <ReplacedByBadge
        replacedBy={r.replaced_by}
        pageNs={r.namespace ?? ""}
        onOpen={actions.openDocument}
        className="list-row-control mt-1 block w-fit"
      />
      {holds.length > 0 && (
        <span className="mt-1 flex">
          <LegalHoldBadge holdIds={holds} namespace={actions.holdNamespace(r)} facts={actions.holdFacts} inRow />
        </span>
      )}
      {/* Where it lives, a link to that place, on a list of several places. */}
      {where && (
        <span className="mt-1 flex min-w-0 items-center gap-1 text-xs text-text-muted">
          <span className="shrink-0">In</span>
          <PlaceTitleLink
            collection={where.place}
            title={where.label}
            titleClassName="min-w-0 truncate"
            className="list-row-control doc-row-place min-w-0 max-w-full"
            onOpen={() => actions.openPlace(where.place)}
          />
        </span>
      )}
      <TagList tags={r.tags ?? []} activeTags={activeTags} onTagClick={actions.tag} className="mt-2" />
    </ListRow>
  );
});
