import { lazy, Suspense, useCallback, useEffect, useId, useMemo, useRef, useState } from "react";
import type React from "react";
import * as Dialog from "@radix-ui/react-dialog";
import { Badge, type BadgeState } from "@clickhouse/click-ui/Badge";
import { Button } from "@clickhouse/click-ui/Button";
import { Checkbox } from "@clickhouse/click-ui/Checkbox";
import { Dropdown } from "@clickhouse/click-ui/Dropdown";
import { Icon, type IconName } from "@clickhouse/click-ui/Icon";
import { Link } from "@clickhouse/click-ui/Link";
import { TextAreaField } from "@clickhouse/click-ui/TextAreaField";
import { TextField } from "@clickhouse/click-ui/TextField";
import { Title } from "@clickhouse/click-ui/Title";
import type {
  CodeLink,
  Identity,
  MemoryDetail,
  MemoryHistoryEntry,
  RelatedMemoryRow,
  LineageStep,
  MemoryProvenance,
  MemoryMoveResult,
} from "../api";
import {
  memoryBacklinks,
  memoryEvidence,
  recordMemoryOutcome,
  redactMemoryVersion,
  reviseMemoryById,
  shareMemory,
  unlockMemory,
  unshareMemory,
  type MemoryBacklinkEdge,
  type MemoryEvidenceItem,
} from "../api/memoryLifecycle";
import type { StewardTarget } from "../api/stewardship";
import type { ReportProblemProps } from "../flows/ReportProblemDialog";
import { sharedTagVocabulary } from "../lib/sharedReads";
import { readSession, writeSession } from "../lib/afterPaint";
import {
  applyEverywhere,
  getMemory,
  isSingleUser,
  setMemory,
  pinMemory,
  rowIdentity,
  unpinMemory,
  deleteMemory,
  verifyMemory,
  memoryHistory,
  memoryRelated,
  memoryLineage,
  conflictKeys,
  getProvenance,
  moveMemory,
  restoreMemory,
  relatedFacts,
} from "../api";
import { LockMemoryDialog, RedactVersionDialog, RejectMemoryDialog } from "../flows/MemoryReasonDialogs";
import { navigationHref, useStore } from "../lib/state";
import { keyedTarget, openerUsable } from "../lib/place";
import { graphSeedHref, isModifiedClick, openGraphAt } from "../lib/graphLink";
import { ApiError, isPublicationPending } from "../lib/errors";
import { AgentBadge } from "./AgentBadge";
import { AmendPastPeriod } from "./AmendPastPeriod";
import { ProcedureValue } from "./ProcedureValue";
import { SkillsLink } from "./SkillsLink";
import { MemoryDraftStart } from "../views/skills/StartDraft";
import { type SuiteHold, SuiteHoldNotice, suiteHold } from "./SuiteHoldNotice";
import { DiffView } from "./DiffView";
import { DecisionReviewActions } from "./DecisionReviewActions";
import { ConfirmationLabel, OriginBadge, ReviewHistory, reviewNotice, SaidBy, SourceGoneBanner } from "./DecisionTrust";
import { RevisionCompare } from "./RevisionCompare";
import { keepOpenOnToasts, toast, toastError, toastWithId } from "./Toast";
import { committedAnyway, errorLine, toastCommitted } from "../lib/errorWords";
import { IconButton } from "./IconButton";
import { SkeletonText } from "./Skeleton";
import { Alert, Chip, ExternalLink, fieldError, Loading, LoadingSkeleton, Tip, Unavailable } from "./ui";
import { CopyButton } from "./CopyButton";
import { inFile, refPath, refRepo } from "../lib/instructionRefs";
import { factScopeOf, scopeBadge, scopeWords } from "../lib/factScope";
import { AnchoredPopover } from "./ui/AnchoredPopover";
import { CHIP_OUTLINE_CLASS } from "./ui/Chip";
import { confirmAction } from "./ConfirmDialog";
import { CopyToNamespaceDialog } from "../flows/CopyToNamespaceDialog";
import { SchemaCheckSection } from "../flows/SchemaCheckSection";
import { AskAboutThis, exact, quoted } from "./AskAboutThis";
import { ThreadReplayDialog, type ReplayThread } from "./ThreadReplayDialog";
import {
  absoluteTime,
  relativeTime,
  formatValue,
  PROPOSED_TAG,
  SENTINEL_AGENTS,
  tagLabel,
  UNDECIDED_TIP,
  USER_TAG,
} from "../lib/format";
import { parseChTime } from "../lib/chTime";
import { isOwnPlace } from "../lib/namespace";
import { detectEncodedValue } from "../lib/encoded";
import { useNamespaceRoleRead } from "../lib/namespaceRole";
import { canCall } from "../lib/canCall";
import { ACCESS_LOADING, callReason, codeMember } from "../lib/callReason";
import {
  NO_PERSON_HERE,
  outOfDateLines,
  PERSON_ONLY,
  STILL_TRUE_DONE,
  STILL_TRUE_TITLE,
  stillTrueMessage,
} from "../lib/outOfDate";
import { hasWriterClaim } from "../lib/role";
import { historyChange, previousVersion } from "../lib/historyChange";
import { PastTimeAnswer, PastTimeControl, timeChosen, usePastRead, usePastTime } from "./PastTimeControl";
import { RESTORE_LOCKED, restoreRefusal } from "../lib/restoreVersion";
import {
  AMENDED_PERIOD,
  compareLabel,
  CURRENT_LABEL,
  holdsLine,
  newestShown,
  OLDER_FAILED,
  REDACT_GONE,
  REDACT_LIVE,
  REDACT_NO_VERSION,
  REDACT_TITLE,
  redactedToast,
  redactionLine,
  RESTORE_TITLE,
  restoreByEdit,
  restoreDescription,
  restoredToast,
  restoreUnpinFirst,
  retiredLine,
  RETRY_OLDER,
  SHOW_OLDER,
  versionCount,
  versionLabel,
  versionPhrase,
  WITHHELD_WORDS,
} from "../lib/pastTimeWords";
import { useLastPageFocus } from "../lib/useLastPageFocus";
import { RestoreVersionDialog } from "../flows/RestoreVersionDialog";
import {
  changedUpstreams,
  confirmedOn,
  deleteAdds,
  editAlert,
  editLine,
  editNotSaved,
  lineNames,
  noLongerRestsOn,
  refusalLine,
  rememberRow,
  rememberSettled,
  removeLinkConfirm,
  restoreAdds,
  savedLine,
  stillTrueDone,
  stillTrueLine,
  SUPERSEDED_ABOUT,
} from "../lib/upstream";
import { useRestingOn } from "../lib/useRestingOn";
import { linkEdge } from "../api/upstream";
import {
  repointFirst,
  SupersededBy,
  upstreamUnknown,
  UpstreamChangesSection,
  useRepoints,
  useUpstreamNow,
  type OpenRow,
} from "./UpstreamChangesSection";
import { RestsOnPicker } from "./RestsOnPicker";
import { EntityChipIdentity } from "./EntityChipIdentity";
import { DecisionHost } from "./entityDecisions";
import { BusyButton } from "./ui/BusyButton";
import { MenuTrigger } from "./ui/Menu";
import { GatedItem, menuReasons } from "./ui/GatedItem";

// Who answers for the memory opens on a click: its chunk loads on the first open, here and
// on the Review queue's Stewardship tab.
const StewardshipDialog = lazy(() =>
  import("../flows/StewardshipDialog").then((m) => ({ default: m.StewardshipDialog })),
);

// The other definitions of a definition's name: its chunk, and the client of the read it
// makes, load when the drawer opens on a namespace-wide definition and for no other row.
const DefinitionsOfName = lazy(() => import("./DefinitionsOfName").then((m) => ({ default: m.DefinitionsOfName })));

/** The term of a memory that is a namespace-wide definition, or null for any other row: its
 *  type is `definition`, its key starts with `definition/`, it was saved for the whole
 *  namespace (agent, user and session `-`) and its value is an object with a string `term`. */
function namespaceWideTerm(memoryKey: string, row: MemoryDetail): string | null {
  const wide = row.agent === "-" && (row.user_id ?? "-") === "-" && (row.session_id ?? "-") === "-";
  if (row.memory_type !== "definition" || !memoryKey.startsWith("definition/") || !wide) return null;
  const value = row.value;
  if (typeof value !== "object" || value === null || Array.isArray(value)) return null;
  const term = (value as Record<string, unknown>).term;
  return typeof term === "string" && term.trim() ? term : null;
}

// A report of the memory opens on a click too: its chunk loads on the first open.
const ReportProblemDialog = lazy(() =>
  import("../flows/ReportProblemDialog").then((m) => ({ default: m.ReportProblemDialog })),
);

// The served revisions of the memory are read when their section opens: the chunk loads then.
const ServedRevisions = lazy(() => import("../flows/ServedRevisions").then((m) => ({ default: m.ServedRevisions })));

type SectionId = "history" | "related" | "provenance" | "lineage" | "evidence" | "served" | "links";
const SECTIONS_KEY = "loom_inspector_sections_v1";
const SECTIONS_KEPT_MS = 7 * 24 * 3600_000;
// Set when the server answered that it does not know the served-revisions read: the
// section is not drawn again in this browser session.
const SERVED_ABSENT_KEY = "loom_inspector_served_absent_v1";
const CLOSED: Record<SectionId, boolean> = {
  history: false,
  related: false,
  provenance: false,
  lineage: false,
  evidence: false,
  served: false,
  links: false,
};

/** The versions one read of the History section asks for. */
const HISTORY_PAGE = 20;
/** The largest `limit` memory.history takes: a re-read after a write asks for the rows
 *  shown, up to this many, in one call. */
const HISTORY_REREAD_MAX = 500;

/** A history row by what tells it from every other: its memory and its exact version. The
 *  version as a number is not enough: it is epoch nanoseconds, past 2^53, so an amendment
 *  stamped two below the head's copy, or a retirement one above the version it retires,
 *  rounds to its neighbour's number. */
const historyRowId = (h: MemoryHistoryEntry) => `${h.memory_id ?? ""}:${h.version_text ?? String(h.version)}`;

/** The read of an older page: in flight, failed since the last one that answered, and the
 *  failure's words until the next press. */
const OLDER_IDLE: { busy: boolean; failed: boolean; error: string | null } = {
  busy: false,
  failed: false,
  error: null,
};

/** A secondary section of the drawer: a heading that opens, and reads, on demand. */
function Disclosure({
  id,
  title,
  icon,
  open,
  onToggle,
  count,
  children,
}: {
  id: SectionId;
  title: string;
  icon: IconName;
  open: boolean;
  onToggle: (id: SectionId) => void;
  count?: string | number;
  children: React.ReactNode;
}) {
  return (
    <section>
      <button
        type="button"
        onClick={() => onToggle(id)}
        aria-expanded={open}
        aria-controls={`loom-inspector-${id}`}
        className="w-full flex items-center gap-1.5 text-xs font-medium text-text-muted hover:text-text transition-colors mb-2"
      >
        <Icon name={open ? "chevron-down" : "chevron-right"} size="xs" aria-hidden="true" />
        <Icon name={icon} size="xs" aria-hidden="true" /> {title}
        {count !== undefined && <span className="normal-case tracking-normal font-normal">· {count}</span>}
      </button>
      {open && <div id={`loom-inspector-${id}`}>{children}</div>}
    </section>
  );
}

/** "Ask about this"'s words for a memory: its key, and the writer agent, user and session
 *  it was read under, so the assistant's memory.get (which takes user_id and session_id,
 *  '-' when absent) reads the same row. */
function memoryLine(key: string, agent: string | undefined, identity: Identity): string {
  const named = (v: string | undefined) => !!v && !SENTINEL_AGENTS.has(v);
  const under = [
    named(agent) ? `agent ${quoted(agent ?? "")}` : "",
    named(identity.user_id) ? `user ${exact(identity.user_id ?? "")}` : "",
    named(identity.session_id) ? `session ${exact(identity.session_id ?? "")}` : "",
  ].filter(Boolean);
  return `memory ${exact(key)}${under.length ? ` (${under.join(", ")})` : ""}`;
}

function SectionEmpty({ children }: { children: React.ReactNode }) {
  return <div className="text-xs text-text-muted">{children}</div>;
}

interface InspectorProps {
  identity: Identity;
  verifyWriter?: boolean;
  memoryKey: string;
  onClose: () => void;
  onChanged: () => void;
  /** "Open in Graph" on an entity, where the drawer already sits on the Graph: walk from
   *  it there. Elsewhere the Graph opens as a new history entry (`openGraphAt`). */
  onWalkEntity?: (entity: string) => void;
  /** Open another memory in this drawer, where the drawer is the page's own (the Graph's):
   *  elsewhere it is the store's `inspect`, which drives the app's drawer. */
  onInspectMemory?: (key: string) => void;
}

/** The editor's field error for text that is no JSON over a stored object. */
const NOT_JSON =
  "This memory holds an object and the text is not valid JSON, so it was not saved. Correct it, or cancel to keep the stored value.";

const isStoredObject = (value: unknown) => typeof value === "object" && value !== null && !Array.isArray(value);

function parsesAsJson(text: string) {
  try {
    JSON.parse(text);
    return true;
  } catch {
    return false;
  }
}

/**
 * Right-edge drawer showing one memory: value, metadata, tags, provenance,
 * related rows, history and lineage. The footer holds Edit, Ask about this, a More menu with
 * the rest of the row's actions, and Delete at the end: one row, two on a narrow drawer.
 *
 * The shell is a Radix `Dialog`: portal, overlay, focus trap, Escape, body scroll lock;
 * focus returns to the card that opened it on close (captured here — a triggerless Radix
 * dialog restores nothing on its own). Focus lands on the drawer itself so the key is
 * announced. The slide-in animates `transform`/`opacity` only
 * and is disabled under `prefers-reduced-motion`; the expand toggle swaps width
 * instantly.
 */

export function MemoryInspector({
  identity,
  verifyWriter,
  memoryKey,
  onClose,
  onChanged,
  onWalkEntity,
  onInspectMemory,
}: InspectorProps) {
  const [detail, setDetail] = useState<MemoryDetail | null>(null);
  const [history, setHistory] = useState<MemoryHistoryEntry[] | null>(null);
  // Where the versions older than the loaded ones start; null when none is left.
  const [historyCursor, setHistoryCursor] = useState<string | null>(null);
  const [older, setOlder] = useState(OLDER_IDLE);
  // Bumped by each re-read of the list after a write: an older page asked for before it
  // would be appended to rows it does not follow.
  const historyReads = useRef(0);
  const [related, setRelated] = useState<RelatedMemoryRow[] | null>(null);
  const [lineage, setLineage] = useState<LineageStep[] | null>(null);
  const [provenance, setProvenance] = useState<MemoryProvenance | null>(null);
  const [evidence, setEvidence] = useState<MemoryEvidenceItem[] | null>(null);
  const [evidenceCut, setEvidenceCut] = useState(false);
  const [evidenceLinksUnread, setEvidenceLinksUnread] = useState(false);
  // The inspection whose row `detail` holds: the section reads keyed to the row (Evidence)
  // wait for it, since a key change leaves the previous row on screen for a render.
  const detailOf = useRef(-1);
  const [links, setLinks] = useState<{ in: MemoryBacklinkEdge[]; out: MemoryBacklinkEdge[] } | null>(null);
  // The Lock or Mark-as-wrong dialog, over the drawer.
  const [reasonDialog, setReasonDialog] = useState<"lock" | "reject" | null>(null);
  const [redacting, setRedacting] = useState<{ entry: MemoryHistoryEntry; label: string } | null>(null);
  // The earlier version being brought back, confirmed in a dialog over the drawer.
  const [bringingBack, setBringingBack] = useState<{ entry: MemoryHistoryEntry; label: string } | null>(null);
  const [conflictCount, setConflictCount] = useState<number>(0);
  const [loading, setLoading] = useState(true);
  // A Restore in flight for the memory on screen; reset when the drawer moves on.
  const [restoring, setRestoring] = useState(false);
  const [editing, setEditing] = useState(false);
  // The upstream whose group on the Upstream changes tab opened the editor, or null.
  const [editFrom, setEditFrom] = useState<string | null>(null);
  // The refusal of a required regression suite, kept beside the form that was refused: the
  // open editor's save, and the Restore of the superseded row on screen.
  const [editHold, setEditHold] = useState<SuiteHold | null>(null);
  const [restoreHold, setRestoreHold] = useState<SuiteHold | null>(null);
  // Whether the editor is open now, for a save that answers after its render.
  const editOpen = useRef(false);
  editOpen.current = editing;
  const [draft, setDraft] = useState("");
  // "Keep it undecided" on the edit of an undecided row: the save rewords the idea and
  // leaves it undecided. Unticked whenever the form opens.
  const [keepUndecided, setKeepUndecided] = useState(false);
  // Save refused the draft as no JSON over a stored object; cleared by the next keystroke.
  const [draftRefused, setDraftRefused] = useState(false);
  // The history row whose difference with the current value is open (`historyRowId`).
  const [diffVersion, setDiffVersion] = useState<string | null>(null);
  // The versions ticked in History, as decimal strings, oldest tick first: two are compared.
  const [ticked, setTicked] = useState<string[]>([]);
  const [expanded, setExpanded] = useState(false);
  const [copyOpen, setCopyOpen] = useState(false);
  // Who answers for the memory, read and assigned in a dialog over the drawer. It holds the
  // row it was opened on, not a flag: the first render after a move to another key still
  // holds the row left, and a dialog addressed by the drawer's key would read the new key
  // under that row's agent.
  const [stewardOf, setStewardOf] = useState<StewardTarget | null>(null);
  // A report of the memory, filed in a dialog over the drawer. It holds the row and the
  // revision it was opened on, as the stewardship dialog holds its row.
  const [reportOf, setReportOf] = useState<Pick<ReportProblemProps, "target" | "read" | "owner"> | null>(null);
  // The source conversation, replayed in a dialog over the drawer.
  const [sourceThread, setSourceThread] = useState<ReplayThread | null>(null);
  const menuHandsOff = useRef(false);
  // The "Rename (keep redirect)" form — open, the draft destination key, whether the old
  // key stays readable, the last dry-run.
  const [renaming, setRenaming] = useState(false);
  const [namespaceTags, setNamespaceTags] = useState<string[]>([]);
  const [tagDraft, setTagDraft] = useState("");
  // The drawer reads what is open. History, related, provenance, lineage, evidence and
  // links are disclosures, closed by default; a section reads once when it is opened, and which
  // ones a person keeps open is remembered for the session so their next card opens the
  // same way.
  const [sections, setSections] = useState<Record<SectionId, boolean>>(
    // Over the closed set: a state remembered before a section existed holds no entry for it.
    () => ({ ...CLOSED, ...readSession<Partial<Record<SectionId, boolean>>>(SECTIONS_KEY, SECTIONS_KEPT_MS) }),
  );
  const [servedAbsent, setServedAbsent] = useState(
    () => readSession<boolean>(SERVED_ABSENT_KEY, SECTIONS_KEPT_MS) === true,
  );
  const [done, setDone] = useState<Set<SectionId>>(() => new Set());
  const requested = useRef<Set<SectionId>>(new Set());
  // Bumped whenever the drawer moves to another memory or identity, or closes.
  const inspection = useRef(0);
  // The memory the drawer has open, compared by value (parents rebuild identity): a write
  // that answers late checks it before touching the drawer.
  const shown = useRef<string | null>(null);
  // Bumped by each Edit and each Rename, so a save or a move that answers late closes only
  // the form it came from. `renameSession` is the count when Rename opened: `onRenamed`
  // runs in the closure of that render.
  const formSession = useRef(0);
  const [renameSession, setRenameSession] = useState(0);
  // "Served revisions" on a finding opens its fact with that section unfolded, once. The
  // request is taken whenever it is made, not only as a memory loads: asked for on the memory
  // already shown, it would otherwise wait and unfold the next one.
  const servedAsked = useStore((s) => s.inspectedSection === "served");
  useEffect(() => {
    if (!servedAsked) return;
    setSections((cur) => (cur.served ? cur : { ...cur, served: true }));
    useStore.setState({ inspectedSection: undefined });
  }, [servedAsked]);
  const toggleSection = (id: SectionId) =>
    setSections((cur) => {
      const next = { ...cur, [id]: !cur[id] };
      writeSession(SECTIONS_KEY, next);
      return next;
    });
  const contentRef = useRef<HTMLDivElement | null>(null);
  // The element that opened the drawer (the card, usually), captured on the
  // first render — before Radix moves focus in — and refocused on close. A
  // Radix modal Dialog otherwise restores to its Trigger, which this
  // drawer has none of, so focus would fall to <body>.
  const [{ opener, focusKey }] = useState(() => {
    const el = typeof document === "undefined" ? null : document.activeElement;
    return {
      opener: el instanceof HTMLElement ? el : null,
      focusKey: el?.closest("[data-focus-key]")?.getAttribute("data-focus-key"),
    };
  });
  const [openedAt] = useState(() => useStore.getState().navSeq);
  // Set by "Ask about this", which closes the drawer for the assistant panel's field.
  const leaving = useRef(false);
  const inspect = useStore((s) => s.inspect);
  const openMemory = onInspectMemory ?? ((key: string) => inspect(key, { namespace: identity.namespace }));
  // Another definition of the name is a namespace-wide row: it opens as one, whoever reads.
  const openDefinition =
    onInspectMemory ?? ((key: string) => inspect(key, { agent: "-", namespace: identity.namespace }));
  // A rename's destination is this row moved: it opens under the writer identity this one
  // was read as. A redirect's target may be another writer's (a deduplicated row's
  // canonical), as may related rows, mentions and provenance links: those open as before.
  const followMoved =
    onInspectMemory ??
    ((key: string) =>
      inspect(key, {
        agent: identity.agent,
        userId: identity.user_id,
        sessionId: identity.session_id,
        namespace: identity.namespace,
        exact: verifyWriter,
      }));
  const readMemory = useCallback(async (): Promise<MemoryDetail> => {
    const row = await getMemory(identity, memoryKey, { include_recall_breakdown: true });
    // A key lookup can fall back to a namesake if the selected writer's row disappeared.
    if (
      verifyWriter &&
      row.found &&
      (row.agent !== identity.agent || row.user_id !== identity.user_id || row.session_id !== identity.session_id)
    ) {
      return {
        found: false,
        value: null,
        memory_type: null,
        confidence: null,
        version: null,
        pinned: false,
        created_at: null,
      };
    }
    return row;
  }, [identity, memoryKey, verifyWriter]);
  const searchByTag = useStore((s) => s.searchByTag);
  const openConversationThread = useStore((s) => s.openConversationThread);
  // A dialog over the drawer owns the keys and the outside clicks while it is open.
  const dialogOver =
    copyOpen ||
    stewardOf !== null ||
    reportOf !== null ||
    sourceThread !== null ||
    reasonDialog !== null ||
    redacting !== null ||
    bringingBack !== null;
  // An entity popover's memory link swaps the drawer in place; the focus goes to the
  // drawer, as on any open, since the chip that had it is about to go.
  const inspectInPlace = (key: string) => {
    openMemory(key);
    contentRef.current?.focus();
  };
  const walkEntity = (entity: string) => {
    if (onWalkEntity) onWalkEntity(entity);
    else openGraphAt(entity, { from: `memory ${memoryKey}`, focusKey: entityFocusKey(entity) });
  };
  // The rows sharing an entity with this memory, read once for it: every entity popover
  // keeps the ones that share its entity. A failed read is asked again on the next open.
  const mentionsRead = useRef<{ key: string; read: Promise<RelatedMemoryRow[]> } | null>(null);
  const readMentions = useCallback(() => {
    const key = `${identity.org}/${identity.namespace}/${memoryKey}`;
    if (mentionsRead.current?.key !== key) {
      const read = memoryRelated(identity, memoryKey, MENTION_READ).then((r) => r.results ?? []);
      read.catch(() => {
        if (mentionsRead.current?.read === read) mentionsRead.current = null;
      });
      mentionsRead.current = { key, read };
    }
    return mentionsRead.current.read;
  }, [identity, memoryKey]);

  // Escape: cancels an active edit first; while a field has focus it is
  // left to the field; otherwise it closes the drawer. Radix only delivers
  // this when the drawer is the topmost layer, so a dialog over the drawer
  // keeps its own Escape.
  const onEscapeKeyDown = (e: KeyboardEvent) => {
    if (editing) {
      e.preventDefault();
      setEditing(false);
      return;
    }
    if (renaming) {
      e.preventDefault();
      setRenaming(false);
      return;
    }
    const t = document.activeElement;
    if (t instanceof HTMLElement && (t.tagName === "TEXTAREA" || t.tagName === "INPUT" || t.isContentEditable))
      e.preventDefault();
  };

  // Outside pointer-down: a click on a toast (dismissing an error raised
  // from here) is not a dismissal; the expanded backdrop collapses back to
  // the drawer; an active edit or a dialog over the drawer keep it open;
  // otherwise it closes.
  const onPointerDownOutside = (e: Event) => {
    if (keepOpenOnToasts(e)) return;
    if (expanded) {
      e.preventDefault();
      setExpanded(false);
      return;
    }
    if (editing || renaming || dialogOver) e.preventDefault();
  };

  useEffect(() => {
    setLoading(true);
    // Another key: an edit, a rename or a dialog of the one left does not carry over.
    setEditing(false);
    setRenaming(false);
    setReasonDialog(null);
    setRedacting(null);
    setBringingBack(null);
    setStewardOf(null);
    setRestoring(false);
    setRestoreHold(null);
    setDetail(null);
    setHistory(null);
    setHistoryCursor(null);
    setOlder(OLDER_IDLE);
    setDiffVersion(null);
    // A change list opens its key with the change's two versions ticked, and History open.
    const opened = useStore.getState().inspectedCompare;
    const compare = opened?.key === memoryKey ? opened.versions : null;
    setTicked(compare ?? []);
    if (compare) setSections((cur) => (cur.history ? cur : { ...cur, history: true }));
    setRelated(null);
    setLineage(null);
    setProvenance(null);
    setEvidence(null);
    setEvidenceCut(false);
    setEvidenceLinksUnread(false);
    setLinks(null);
    inspection.current += 1;
    shown.current = shownAs(identity, memoryKey);
    requested.current = new Set();
    setDone(new Set());
    // A read for a key the drawer has moved off must not land: its value under the new
    // key would be what Edit, Pin and Verify then write back.
    let live = true;
    readMemory()
      .then((res) => {
        if (!live) return;
        detailOf.current = inspection.current;
        setDetail(res);
        setLoading(false);
      })
      .catch((e) => {
        if (!live) return;
        toastError("Load failed", e, { read: true });
        setLoading(false);
      });
    // Nothing else is read on open. The secondary sections read when opened (below);
    // the tag vocabulary when the add-tag input is focused. Reading every section on open
    // costs seven reads and about 118 MB of ClickHouse for six kilobytes on the screen.
    return () => {
      live = false;
      // Closing the drawer leaves this memory too, so a restore still in flight is stale.
      inspection.current += 1;
      shown.current = null;
    };
  }, [identity, memoryKey, readMemory]);

  const loadHistory = (key: string, limit: number = HISTORY_PAGE) => memoryHistory(identity, key, limit);
  const showHistory = (page: { rows: MemoryHistoryEntry[]; next_cursor?: string | null }) => {
    setHistory(page.rows || []);
    setHistoryCursor(page.next_cursor ?? null);
  };
  // Tick or untick a version for the comparison; a third tick drops the oldest one.
  const tick = (version: string) =>
    setTicked((cur) => (cur.includes(version) ? cur.filter((v) => v !== version) : [...cur, version].slice(-2)));
  // The History section reads the key at the times its control holds in the address.
  const [pastTime, setPastTime] = usePastTime();
  const pastRead = usePastRead(identity, memoryKey, pastTime, sections.history);
  useEffect(() => {
    const k = memoryKey;
    const mine = inspection.current;
    const fresh = () => inspection.current === mine;
    const finish = (id: SectionId) => {
      if (fresh()) setDone((d) => new Set(d).add(id));
    };
    const want = (id: SectionId, run: () => Promise<void>) => {
      if (!sections[id] || requested.current.has(id)) return;
      requested.current.add(id);
      run()
        .catch(() => {
          /* handled per section */
        })
        .finally(() => finish(id));
    };
    want("history", () =>
      loadHistory(k)
        .then((page) => {
          if (fresh()) showHistory(page);
        })
        .catch(() => {
          if (fresh()) setHistory([]);
        }),
    );
    want("related", () =>
      memoryRelated(identity, k, 5)
        .then((r) => {
          if (fresh()) setRelated(r.results ?? []);
        })
        .catch(() => {
          if (fresh()) setRelated([]);
        }),
    );
    want("lineage", () =>
      memoryLineage(identity, k)
        .then((r) => {
          if (fresh()) setLineage(r.steps || []);
        })
        .catch(() => {
          if (fresh()) setLineage([]);
        }),
    );
    // Evidence is looked up under the row's own identity (an extracted row carries its
    // session), so it waits for the row.
    if (detail && detailOf.current === mine)
      want("evidence", () =>
        memoryEvidence(rowIdentity(identity, detail), k)
          .then((r) => {
            if (fresh()) {
              setEvidence(r.items ?? []);
              setEvidenceCut(r.truncated);
              setEvidenceLinksUnread((r.degraded ?? []).some((n) => n.startsWith(EVIDENCE_LINKS_UNREAD)));
            }
          })
          .catch(() => {
            if (fresh()) setEvidence([]);
          }),
      );
    want("links", () =>
      memoryBacklinks(identity, k)
        .then((r) => {
          if (fresh()) setLinks({ in: r.links_in ?? [], out: r.links_out ?? [] });
        })
        .catch(() => {
          if (fresh()) setLinks({ in: [], out: [] });
        }),
    );
    want("provenance", () =>
      getProvenance(identity, k)
        .then((r) => {
          if (fresh()) setProvenance(r);
        })
        .catch(() => {
          if (fresh()) setProvenance(null);
        }),
    );
  }, [identity, memoryKey, sections, detail]);

  // The conflict count is its own effect so a role that resolves after the
  // drawer opened does not re-read the memory. Only when the role here is
  // known to allow conflicts.list: an unknown role sends nothing and the badge is simply
  // absent.
  const whoami = useStore((s) => s.whoami);
  const pageNamespace = useStore((s) => s.identity?.namespace);
  // A memory read in another namespace than the page's (a search hit's): every page shows
  // the page's, so what would leave the drawer for one says where the memory was read.
  const elsewhere = !!pageNamespace && identity.namespace !== pageNamespace;
  // Tags print as the list's chips print them; a chip still filters by the stored tag.
  const userSaid = !!detail?.tags?.includes(USER_TAG);
  const roleRead = useNamespaceRoleRead(identity.namespace);
  const { role } = roleRead;
  const conflictsReadable = canCall("conflicts.list", role, whoami);
  // Each role-gated action stays in view for a role that cannot call it, unavailable with
  // the role it needs (`callReason`), so nobody is sent a request the server would refuse.
  const why = (op: Parameters<typeof callReason>[0]) => callReason(op, roleRead, whoami, identity.namespace);
  // Set only for a namespace-wide definition: every other row makes no dispute read.
  const definedTerm = detail?.found ? namespaceWideTerm(memoryKey, detail) : null;
  const moveReason = why("memory.move");
  const pinReason = why(detail?.pinned ? "memory.unpin" : "memory.pin");
  const restoreReason = why("memory.restore");
  const lockReason = why(detail?.lock_mode ? "memory.unlock" : "memory.lock");
  const rejectReason = why("memory.reject");
  const shareReason = why("memory.promote");
  const unshareReason = why("memory.demote");
  // The server also refuses a definition past its expiry or one whose value reads medium.
  const namespaceWide = [detail?.agent, detail?.user_id, detail?.session_id].every((v) => !v || v === "-");
  const isDefinition = detail?.memory_type === "definition";
  const underDefinitionKey = memoryKey.startsWith("definition/");
  const definitionShareable =
    isDefinition &&
    underDefinitionKey &&
    namespaceWide &&
    (detail?.status ?? "active") === "active" &&
    detail?.sensitivity !== "medium";
  const governed = isDefinition || underDefinitionKey;
  const shareable =
    detail?.memory_type !== "profile" && detail?.sensitivity !== "high" && (!governed || definitionShareable);
  const redactReason = why("memory.redact");
  // Shown only to a role that can send it: the form is a rare, deliberate write.
  const mayAmend = why("memory.amend") === null;
  const judgeReason = why("memory.outcome");
  const reportReason = why("knowledge.reports.submit");
  // The value, its tags and its expiry are memory.set; Delete and Verify their own ops. Copy to
  // is checked without the namespace (memory.copy_to skips namespace authz): the transport wants
  // the token's flat writer claim, which a token scoped per namespace never passes, and the
  // handler the source readable and the target writable, which the dialog's targets are.
  const copyReason = !whoami
    ? ACCESS_LOADING
    : hasWriterClaim(whoami)
      ? null
      : "Copying needs a token with a writer claim or above.";
  // A repository's member may write and delete its own rows there: the server decides.
  const member = codeMember(roleRead, identity.namespace);
  const setReason = member ? null : why("memory.set");
  const deleteReason = member ? null : why("memory.delete");
  const verifyReason = why("memory.verify");
  // A decision whose read serves its review actions is confirmed through them: Confirm takes
  // Verify's place, writing the same record, and Still true goes where Confirm is offered or
  // where the reviews went unread. A server a release behind serves none: Verify stays.
  const reviewed = detail?.memory_type === "decision" && Array.isArray(detail.review_actions);
  const reviewState = reviewed ? reviewNotice(detail?.degraded) : null;
  const reviewsUnreadHere = reviewState !== null && !reviewState.labelKept;
  const stillTrueHidden = reviewsUnreadHere || (reviewed && !!detail?.review_actions?.includes("confirm"));
  // Still true is a person's attestation, sent with no actor: a person signed in, or with
  // sign-in off the single user of a server only this machine reaches. Anywhere else with
  // sign-in off the server would refuse it, and the coding agent's keep marks it instead.
  const person =
    whoami?.authenticated === false ? isSingleUser() : !!whoami?.subject && whoami.is_service_account === false;
  const stillTrueReason =
    verifyReason ??
    (!whoami ? ACCESS_LOADING : person ? null : whoami.authenticated === false ? NO_PERSON_HERE : PERSON_ONLY);
  // The actor the server records for that attestation (`memory.verify`).
  const attester = whoami?.authenticated === false ? "human:you" : `human:${whoami?.subject ?? ""}`;
  // The upstreams the row rests on that changed, less what a settle here cleared; the
  // replaced ones are re-pointed first, as ticked, by Still true and by a save.
  const upstreamNow = useUpstreamNow(detail);
  const repoints = useRepoints(detail?.memory_id, upstreamNow);
  const linkReason = why("memory.link");
  // How many memories rest on this key, said before an edit, a delete or a restore.
  const resting = useRestingOn(identity, detail?.found ? [memoryKey] : []);
  const openRow: OpenRow = (r, versions) =>
    inspect(r.key, {
      agent: r.agent,
      userId: r.user_id,
      sessionId: r.session_id,
      namespace: identity.namespace,
      ...(versions ? { versions } : {}),
    });
  // The row as a search hit names it, for the settle memory.
  const hitRow = detail
    ? {
        namespace: identity.namespace,
        key: memoryKey,
        agent: detail.agent || identity.agent,
        user_id: detail.user_id || "-",
        session_id: detail.session_id || "-",
      }
    : null;
  const applyEverywhereReason = why("memory.apply_everywhere");
  // Whether the reader administers the memory's namespace: a suite's hold then tells them
  // to record results, and offers the suite's page and the held text's cases when the
  // pages show that namespace, which the notice decides.
  const suiteAdmin = why("knowledge.suites.get") === null;
  // A steward answers for a memory the namespace shares, never one user's or session's row
  // and never a sensitive one: the server would answer those as not found or refuse them.
  const stewardReason = ![detail?.user_id, detail?.session_id].every((v) => !v || v === "-")
    ? "Only a memory the whole namespace shares takes a steward. This one belongs to one user or session."
    : detail?.sensitivity === "high"
      ? "A sensitive memory takes no steward."
      : why("stewardship.get");
  const tagsWhyId = useId();
  const menuId = useId();
  // Both lock modes refuse a delete; read_only also refuses a value or expiry change. No
  // lock gates tags (server/memory/domain/lock.py).
  const valueLocked = detail?.lock_mode === "read_only";
  // Bringing a version back revises the row by its id, which that lock refuses as an edit.
  const bringBackReason = valueLocked ? RESTORE_LOCKED : why("memory.update_by_id");
  // A read_only lock that lands while an edit or a rename is open closes it, and says so:
  // both would answer 423.
  const formOpen = editing || renaming;
  useEffect(() => {
    if (!valueLocked || !formOpen) return;
    toast(`Locked read only: the open ${editing ? "edit" : "rename"} was closed`, "info");
    setEditing(false);
    setRenaming(false);
  }, [valueLocked, formOpen]);
  // A reason that appears while a form or dialog is open closes it, as a lock does.
  useEffect(() => {
    if (setReason) setEditing(false);
  }, [setReason]);
  useEffect(() => {
    if (moveReason) setRenaming(false);
  }, [moveReason]);
  useEffect(() => {
    if (copyReason) setCopyOpen(false);
  }, [copyReason]);
  useEffect(() => {
    if (redactReason) setRedacting(null);
  }, [redactReason]);
  useEffect(() => {
    if (bringBackReason) setBringingBack(null);
  }, [bringBackReason]);
  useEffect(() => {
    setReasonDialog((d) => ((d === "lock" && lockReason) || (d === "reject" && rejectReason) ? null : d));
  }, [lockReason, rejectReason]);
  const deleteLocked = !!detail?.lock_mode;
  const linkCount = links ? links.in.length + links.out.length : 0;
  const verified = detail?.verification === "human" || detail?.verification === "process";
  useEffect(() => {
    setConflictCount(0);
    if (!conflictsReadable) return;
    let cancelled = false;
    // The keys, not 200 rows with their values.
    conflictKeys({ org: identity.org, namespace: identity.namespace })
      .then((keys) => {
        if (cancelled) return;
        setConflictCount(keys.filter((k) => k === memoryKey).length);
      })
      .catch(() => {
        /* leave at 0 */
      });
    return () => {
      cancelled = true;
    };
  }, [identity, memoryKey, conflictsReadable]);

  // A row that reads undecided by its tags: a person's pin or text edit writes its
  // `kept_tags`, which decide it. A server a release behind sends neither field.
  const deciding = detail?.stage === "undecided" && !!detail.kept_tags?.length;
  // Where a decided memory loads, by the dashboard's own-place rule. A namespace the rule
  // cannot tell is the person's own gets the shared words, which are still true.
  const reach = isOwnPlace(identity.namespace) ? "for your sessions" : `for everyone using ${identity.namespace}`;

  const onPin = async () => {
    if (!detail || pinReason) return;
    const wasPinned = detail.pinned;
    setDetail({ ...detail, pinned: !wasPinned });
    try {
      if (wasPinned) {
        // The row pinMemory writes to.
        const result = await unpinMemory(rowIdentity(identity, detail), memoryKey);
        if (!result.unpinned && result.reason !== "not_pinned") {
          throw new Error(result.reason || "memory was not unpinned");
        }
      } else {
        await pinMemory(identity, memoryKey, detail);
      }
      toast(
        wasPinned ? "Unpinned" : deciding ? `Pinned and decided: it loads at session start ${reach}.` : "Pinned",
        "ok",
      );
    } catch (e) {
      if (!committedAnyway("Pin failed", e)) {
        setDetail((d) => (d ? { ...d, pinned: wasPinned } : d));
        return;
      }
    }
    // A row whose tags read undecided changes stage on a pin or an unpin, and a pin writes
    // its kept tags: read it again to show both.
    if (detail.kept_tags?.length) await reread();
    else onChanged();
  };

  // Attest (or revoke). The server picks the actor from the token and binds
  // the attestation to the current content hash; an edit afterwards flips
  // the state to "stale" on its own, so there is nothing to un-set here.
  const onVerify = async () => {
    if (!detail || verifyReason) return;
    const live = detail.verification === "human" || detail.verification === "process";
    try {
      // At the row's own identity: the hash is that row's, and the drawer's agent may
      // name another row or none.
      const r = await verifyMemory(rowIdentity(identity, detail), memoryKey, {
        revoke: live,
        ifMatchSha256: detail.content_sha256,
      });
      if (!r.found) {
        // The row went after the drawer read it: nothing was attested or revoked.
        toast("This memory is no longer live", "info");
        await reread();
        return;
      }
      toast(live ? "Verification removed" : `Verified as ${r.verified_by}`, "ok");
      // A person's attestation decides a row that reads undecided, and a revoke can undo
      // that: a row with a stage is read again to show it.
      if (detail.stage) {
        await reread();
        return;
      }
      setDetail({ ...detail, verified_by: r.verified_by, verified_at: r.verified_at, verification: r.verification });
      onChanged();
    } catch (e) {
      await verifyFailed(e, "Verify failed");
    }
  };

  // A verify refused because the row holds other content than the drawer shows reads the row
  // again to show what it holds; any other failure is said under `title`.
  const verifyFailed = async (e: unknown, title: string) => {
    if (e instanceof ApiError && e.status === 409 && e.code === "PRECONDITION_FAILED") {
      toastWithId("This memory changed since it was opened. Check the current content, then try again.", "info", e);
      await reread();
      return;
    }
    toastError(title, e);
  };

  // Still true signs the text the drawer shows as checked after the event that made it out
  // of date. It always attests, never revokes: Verify toggles, and on a verified memory it
  // would take the attestation away. A fresh attestation is dated after the event, so the
  // mark goes, and the row is read again to show that.
  // On a row that rests on changed upstreams it also settles their notes, after re-pointing
  // each ticked upstream replaced at another key.
  const onStillTrue = async () => {
    if (!detail || stillTrueReason) return;
    const outOfDate = outOfDateLines(detail).events.length > 0;
    const n = upstreamNow.length > 0 ? changedUpstreams(upstreamNow, detail.upstream_changes_more) : 0;
    const outOfDateMessage = outOfDate || n === 0 ? stillTrueMessage(detail.actor ?? "", attester) : undefined;
    const ok = await confirmAction({
      title: STILL_TRUE_TITLE,
      message: n > 0 ? stillTrueLine(n, outOfDateMessage) : (outOfDateMessage ?? ""),
      confirmLabel: "Still true",
    });
    if (!ok) return;
    const moved = n > 0 ? await repointFirst(identity, memoryKey, repoints.ticked) : [];
    // An edge moved, or one was refused after others moved.
    if (moved === null || moved.length > 0) rereadLinks();
    if (moved === null) {
      await reread();
      return;
    }
    try {
      const r = await verifyMemory(rowIdentity(identity, detail), memoryKey, {
        revoke: false,
        ifMatchSha256: detail.content_sha256,
      });
      if (!r.found) {
        toast("This memory is no longer live", "info");
        await reread();
        return;
      }
      setDetail({ ...detail, verified_by: r.verified_by, verified_at: r.verified_at, verification: r.verification });
      if (n > 0 && detail.memory_id && hitRow)
        rememberRow(detail.memory_id, hitRow, parseChTime(r.verified_at)?.getTime() ?? 0);
      toast(n > 0 ? stillTrueDone(n, { outOfDate, moved }) : STILL_TRUE_DONE, "ok");
      await reread();
    } catch (e) {
      await verifyFailed(e, "Still true failed");
    }
  };

  // A person's verdict on the fact: it helped, or relying on it went badly.
  const onOutcome = async (outcome: "positive" | "negative") => {
    if (!detail?.memory_id) return;
    try {
      // By id: the op resolves a key in the `-` session only, and an extracted row has its own.
      const r = await recordMemoryOutcome(identity, detail.memory_id, outcome);
      if (!r.recorded) {
        toast("Couldn't record that", "error");
        return;
      }
      if (r.quarantined) {
        // Enough bad outcomes retire the memory: it leaves search.
        toast("Recorded as unhelpful; the memory is now rejected", "ok");
        await reread();
        return;
      }
      toast(outcome === "positive" ? "Recorded as helpful" : "Recorded as unhelpful", "ok");
    } catch (e) {
      toastError("Couldn't record that", e);
    }
  };

  // A write changed the versions: the list is read again, unless the drawer moved off the
  // memory this closure was made for. One read asks for as many versions as were shown, so
  // a version changed on a later page stays on screen. The count of reads moves when the
  // read starts and when its answer replaces the list, so an older page asked for before
  // either is dropped: its cursor follows a list no longer shown. A dropped page would
  // leave its button busy, so that state is cleared with each move.
  const rereadHistory = () => {
    if (!showing()) return;
    const mine = inspection.current;
    historyReads.current += 1;
    const read = historyReads.current;
    setOlder(OLDER_IDLE);
    loadHistory(memoryKey, Math.min(HISTORY_REREAD_MAX, Math.max(HISTORY_PAGE, history?.length ?? 0)))
      .then((page) => {
        if (inspection.current !== mine || historyReads.current !== read) return;
        historyReads.current += 1;
        setOlder(OLDER_IDLE);
        showHistory(page);
      })
      .catch(() => {});
  };

  // The last page removes "Show older versions", which held the focus: the first version it
  // added takes it. The head's button is disabled and takes none.
  const markHistoryShown = useLastPageFocus({
    loading: older.busy,
    more: historyCursor !== null,
    rows: () =>
      [...(contentRef.current?.querySelectorAll<HTMLElement>("button[data-history-row]:not(:disabled)") ?? [])].map(
        (el) => [el.dataset.historyRow ?? "", el],
      ),
    fallback: () => contentRef.current,
  });
  // The next page of versions, by the cursor of the last one, under the identity the first
  // read used: the server binds a cursor to the identity, the key and the period as sent.
  // A press after a failure sends the same cursor.
  const showOlder = () => {
    if (historyCursor === null || history === null) return;
    const mine = inspection.current;
    const read = historyReads.current;
    const current = () => inspection.current === mine && historyReads.current === read;
    markHistoryShown(history.map(historyRowId));
    setOlder((cur) => ({ busy: true, failed: cur.failed, error: null }));
    memoryHistory(identity, memoryKey, HISTORY_PAGE, { cursor: historyCursor })
      .then((page) => {
        if (!current()) return;
        setHistory((cur) => [...(cur ?? []), ...(page.rows || [])]);
        setHistoryCursor(page.next_cursor ?? null);
        setOlder(OLDER_IDLE);
      })
      .catch((err: unknown) => {
        if (current()) setOlder({ busy: false, failed: true, error: errorLine(err, { read: true }) });
      });
  };

  // A past version's value is scrubbed in place, with the reason (for a leaked secret or
  // personal data): `memory.redact`, through RedactVersionDialog.
  const redact = async (h: MemoryHistoryEntry, label: string, reason: string) => {
    if (!h.memory_id || !h.version_text) throw new Error(REDACT_NO_VERSION);
    const r = await redactMemoryVersion(identity.org, h.memory_id, h.version_text, reason);
    if (r.refused_head) throw new Error(REDACT_LIVE);
    if (!r.redacted) throw new Error(REDACT_GONE);
    toast(redactedToast(versionPhrase(label), r), "ok");
    rereadHistory();
  };

  // An earlier version's value comes back as a new version over the head the drawer shows
  // (`memory.update_by_id`): the row keeps its tags, pin, files and expiry, and the head's
  // hash goes with the write, so a value the drawer never showed is not written over.
  const bringBack = async (h: MemoryHistoryEntry, label: string) => {
    if (!detail?.memory_id || !detail.content_sha256) return;
    const phrase = versionPhrase(label);
    let unwritten = false;
    try {
      const r = await reviseMemoryById(identity.org, detail.memory_id, h.value, {
        ifMatchSha256: detail.content_sha256,
        charLimit: detail.char_limit,
      });
      if (r.updated) toast(restoredToast(phrase), "ok");
      else unwritten = true;
    } catch (e) {
      const refusal = restoreRefusal(e);
      // A refusal that leaves the row as shown stays in the confirmation, as a failure does.
      if (refusal && !refusal.stale) throw new Error(refusal.line);
      if (refusal) toastWithId(refusal.line, "info", e);
      else if (isPublicationPending(e)) toastCommitted(e);
      else throw e;
    }
    // The row is no longer what the drawer shows: read it and its versions again.
    rereadHistory();
    const row = await reread();
    if (!unwritten) return;
    // Nothing written: the id reaches no one live row the caller can write. The row was
    // deleted since, or a second namespace the caller writes holds the id too (a restored
    // copy keeps the ids). An edit writes by the key, which that case takes once the row
    // carries no pin: memory.set refuses a changed value over a pinned row.
    if (!row) toast("Nothing was restored", "info");
    else if (!row.found) toast("This memory is no longer live", "info");
    else if (row.pinned) toast(restoreUnpinFirst(phrase), "info");
    else toast(restoreByEdit(phrase), "info");
  };

  // A write changes the row: read it again, unless the drawer moved off the key this
  // closure was made for; a failed re-read leaves the drawer as it was. Answers the row it
  // read, or null when it read none.
  const showing = () => shown.current === shownAs(identity, memoryKey);
  const reread = async (): Promise<MemoryDetail | null> => {
    onChanged();
    if (!showing()) return null;
    try {
      const row = await readMemory();
      if (!showing()) return null;
      setDetail(row);
      // A row the write took away leaves no form open behind "not found".
      if (!row.found) {
        setEditing(false);
        setRenaming(false);
      }
      return row;
    } catch (e) {
      if (showing()) toastError("Couldn't read the memory again", e, { read: true });
      return null;
    }
  };

  const onUnlock = async () => {
    if (!detail) return;
    try {
      const r = await unlockMemory(rowIdentity(identity, detail), memoryKey);
      if (!r.unlocked) {
        toast(r.reason === "not_found" ? "This memory is no longer live" : "This memory carried no lock", "info");
        return;
      }
      toast("Unlocked", "ok");
    } catch (e) {
      toastError("Unlock failed", e);
      return;
    }
    await reread();
  };

  // A memory kept for one session, branch or person made to apply everywhere, as a new
  // version; the toast's Undo gives it back the scope it had.
  const onApplyEverywhere = async (undo = false, row: MemoryDetail | null = detail) => {
    if (!row?.memory_id || applyEverywhereReason) return;
    try {
      const r = await applyEverywhere(identity.org, row.memory_id, {
        undo,
        ifMatchSha256: undo ? undefined : (row.content_sha256 ?? undefined),
      });
      if (r.applied && undo) toast(`Back to ${scopeWords(r.scope_after, row)}.`, "ok");
      else if (r.applied) {
        toast("Applies everywhere now.", "ok", {
          action: { label: "Undo", run: () => void onApplyEverywhere(true, row) },
        });
      } else toast(APPLY_EVERYWHERE_REASONS[r.reason] ?? "This memory is no longer live", "info");
    } catch (e) {
      const said = applyEverywhereRefusal(e);
      if (said) toast(said, "error");
      else toastError(undo ? "Undo failed" : "Apply everywhere failed", e);
      return;
    }
    await reread();
  };

  // Promote copies the row to the namespace's shared layer, read by every agent there;
  // demote removes that copy and leaves this row as it is.
  const onShare = async () => {
    if (!detail) return;
    const ok = await confirmAction({
      title: `Share ${memoryKey} with every agent in ${identity.namespace}?`,
      message: "This value becomes the namespace's shared memory under the key, replacing any shared there now.",
      confirmLabel: "Share",
    });
    if (!ok) return;
    try {
      // A definition's promotion names the text it approves: the one shown.
      const approved = detail.memory_type === "definition" ? detail.content_sha256 : undefined;
      const r = await shareMemory(rowIdentity(identity, detail), memoryKey, approved);
      toast(`Shared as ${r.shared_memory_key}`, "ok");
      onChanged();
    } catch (e) {
      toastError("Share failed", e);
    }
  };

  const onUnshare = async () => {
    const ok = await confirmAction({
      title: `Stop sharing ${memoryKey} in ${identity.namespace}?`,
      message:
        "The namespace's shared memory under the key goes, whichever agent shared it, if there is one. This memory stays.",
      confirmLabel: "Stop sharing",
    });
    if (!ok) return;
    try {
      const r = await unshareMemory(identity, memoryKey);
      toast(r.demoted ? "No longer shared" : "This memory was not shared", "ok");
      onChanged();
    } catch (e) {
      toastError("Stop sharing failed", e);
    }
  };

  // Copy the whole memory — key, value, and every metadata field + tags —
  // as a readable text block, matching what the panel shows.
  const onCopyAll = () => {
    if (!detail) return;
    const v = detail.value;
    const valueText = typeof v === "string" ? v : v == null ? "" : JSON.stringify(v, null, 2);
    const lastRecalled = recalledLabel(detail);
    const tags = detail.tags && detail.tags.length ? detail.tags.join(", ") : "—";
    const block = [
      `Key:           ${memoryKey}`,
      `Type:          ${detail.memory_type || "—"}`,
      `Agent:         ${detail.agent || "No agent (admin / me)"}`,
      `Status:        ${statusLabel(detail.status)}`,
      `Created:       ${detail.created_at ? relativeTime(detail.created_at) : "—"}`,
      `Expires:       ${detail.expires_at ? relativeTime(detail.expires_at) : "Never expires"}`,
      `Last recalled: ${lastRecalled}`,
      `Recall credit: ${creditLabel(detail.recall_count)}`,
      `Tags:          ${tags}`,
      ``,
      `Value:`,
      valueText,
    ].join("\n");
    navigator.clipboard.writeText(block);
    toast("Copied memory", "ok");
  };

  const onStartEdit = () => {
    if (!detail || setReason) return;
    formSession.current += 1;
    setEditFrom(null);
    setDraft(formatValue(detail.value));
    setKeepUndecided(false);
    setDraftRefused(false);
    setEditHold(null);
    setEditing(true);
  };

  // Edit on the Review queue's Upstream changes tab opens the row with its editor open, once
  // the row it asked for is read (a read for the row left behind does not count). The line
  // above Save then names the other upstreams the row rests on.
  const editAsked = useStore((s) => (typeof s.inspectedSection === "object" ? s.inspectedSection.editFrom : null));
  useEffect(() => {
    if (editAsked === null || !detail || detailOf.current !== inspection.current) return;
    useStore.setState({ inspectedSection: undefined });
    if (!detail.found) return;
    onStartEdit();
    setEditFrom(editAsked);
    // onStartEdit reads the row this render holds.
  }, [editAsked, detail]);

  // Persist a tag list outside Edit mode — each click is its own commit.
  const persistTags = async (nextTags: string[]) => {
    if (!detail) return;
    const prev = detail.tags || [];
    setDetail({ ...detail, tags: nextTags });
    try {
      await setMemory(rowIdentity(identity, detail), memoryKey, detail.value, {
        memoryType: detail.memory_type || "semantic",
        tags: nextTags,
        charLimit: detail.char_limit ?? undefined,
      });
    } catch (e) {
      if (!committedAnyway("Tag update failed", e)) {
        setDetail((d) => (d ? { ...d, tags: prev } : d));
        return;
      }
    }
    // The stage and kept_tags follow the tags: read them again before a pin or an edit
    // writes the kept tags.
    if (detail.stage) await reread();
    else onChanged();
  };

  const onRemoveTag = (t: string) => {
    if (!detail || setReason) return;
    const next = (detail.tags || []).filter((x) => x !== t);
    void persistTags(next);
  };

  const onAddTag = (raw: string) => {
    if (!detail || setReason) return;
    const t = raw.trim().toLowerCase();
    if (!t) return;
    if ((detail.tags || []).includes(t)) return;
    void persistTags([...(detail.tags || []), t]);
  };

  const onChangeExpiry = async (ttlSeconds: number | null) => {
    if (!detail || setReason) return;
    try {
      await setMemory(rowIdentity(identity, detail), memoryKey, detail.value, {
        memoryType: detail.memory_type || "semantic",
        tags: detail.tags,
        // ttlSeconds=null is "Never expire" — clearExpiry overrides any
        // inherited per-tag retention default.
        ttlSeconds: ttlSeconds ?? undefined,
        clearExpiry: ttlSeconds === null,
        charLimit: detail.char_limit ?? undefined,
      });
      toast(ttlSeconds === null ? "Expiry cleared — never expires" : "Expiry updated", "ok");
    } catch (e) {
      if (!committedAnyway("Expiry update failed", e)) return;
    }
    await reread();
  };

  const onSaveEdit = async () => {
    if (!detail || setReason) return;
    const session = formSession.current;
    // Over a stored object, text that is no JSON is refused: saved as it is, it would
    // replace the object with a string.
    if (isStoredObject(detail.value) && !parsesAsJson(draft)) {
      setDraftRefused(true);
      return;
    }
    // A save settles every upstream note on the row, but moves no edge: each ticked
    // upstream replaced at another key is re-pointed first, and a refusal saves nothing.
    // Text that differs only in whitespace settles nothing.
    const collapse = (t: string) => t.replace(/\s+/g, " ").trim();
    const settles = upstreamNow.length > 0 && collapse(draft) !== collapse(formatValue(detail.value));
    const moved = settles ? await repointFirst(identity, memoryKey, repoints.ticked) : [];
    // An edge moved, or one was refused after others moved.
    if (moved === null || moved.length > 0) rereadLinks();
    if (moved === null) return;
    try {
      // Parse JSON if it looks like an object/array; else keep the string.
      let nextValue: unknown = draft;
      const trimmed = draft.trim();
      if (trimmed.startsWith("{") || trimmed.startsWith("[")) {
        try {
          nextValue = JSON.parse(draft);
        } catch {
          /* keep raw string */
        }
      }
      const saved = await setMemory(rowIdentity(identity, detail), memoryKey, nextValue, {
        memoryType: detail.memory_type || "semantic",
        // The person read the text and saved it: that decides a row that reads undecided by
        // its tags, unless they kept it undecided to reword the idea only.
        tags: detail.kept_tags?.length && !keepUndecided ? detail.kept_tags : detail.tags,
        charLimit: detail.char_limit ?? undefined,
      });
      // The new version is epoch nanoseconds: the settle memory keeps whole milliseconds, as
      // a note's `since` reads, so a note raised after this write still shows.
      if (settles && detail.memory_id && hitRow) rememberRow(detail.memory_id, hitRow, Math.floor(saved.version / 1e6));
      toast(savedLine(moved), "ok");
    } catch (e) {
      // A save that answers after its editor or the drawer closed, or after another Edit, has
      // no form to stand beside: its failure is toasted and leaves the open form's notice
      // alone. A closed drawer renders no more, so `editOpen` alone would still read open.
      const here = formSession.current === session && editOpen.current && showing();
      const hold = here ? suiteHold(e) : null;
      if (here) setEditHold(hold);
      // A suite's hold is shown under the text it refused, in place of a toast.
      if (hold) return;
      // The re-points stand: the failure says so.
      if (moved.length > 0) {
        toast(editNotSaved(moved, errorLine(e)), "error");
        return;
      }
      if (!committedAnyway("Save failed", e)) return;
    }
    // A save that answers after another Edit leaves that editor open.
    if (formSession.current === session) setEditing(false);
    await reread();
  };

  // After a move: with a redirect the old key still answers (now carrying
  // `canonical_key`), so the row is re-read and the badge appears; without
  // one the old key is tombstoned and the drawer follows the new key.
  const onRenamed = async (r: MemoryMoveResult) => {
    const left = r.redirected ? "the old key redirects to it" : "the old key was deleted";
    // A move that answers after the drawer moved, or after another Edit or Rename, only
    // reports and reads the row again.
    if (!showing() || formSession.current !== renameSession) {
      toast(`Renamed ${memoryKey} to ${r.to_key} — ${left}`, "ok");
      await reread();
      return;
    }
    setRenaming(false);
    toast(`Renamed to ${r.to_key} — ${left}`, "ok");
    if (r.redirected) {
      await reread();
    } else {
      onChanged();
      followMoved(r.to_key);
    }
  };

  // A superseded row (Loom retired it, or a later write replaced it) comes back live.
  const onRestore = async () => {
    if (!detail || restoring) return;
    const mine = inspection.current;
    const stale = () => inspection.current !== mine;
    setRestoring(true);
    try {
      const r = await restoreMemory({ ...identity, agent: detail.agent || identity.agent }, memoryKey, {
        user_id: detail.user_id || undefined,
        session_id: detail.session_id || undefined,
        // Only the retirement on screen, never a delete since. A row retired behind one
        // outside the reader's scope shows no successor, so it is guarded by status.
        if_superseded_by: detail.superseded_by,
        only_if_superseded: true,
      });
      // Either way the row changed, so the list behind the drawer is stale too,
      // even if the drawer has moved on to another memory.
      onChanged();
      if (stale()) {
        // Toasts are app-wide, so still report it, naming the key the drawer has left.
        toast(r.restored ? `Restored ${memoryKey}` : `Nothing to restore for ${memoryKey}`, r.restored ? "ok" : "info");
        // Back on this memory (A, B, A): its load read may have shown the row before the
        // restore, so read it again.
        if (r.restored && showing()) {
          const now = inspection.current;
          readMemory()
            .then((fresh) => {
              if (inspection.current === now) setDetail(fresh);
            })
            .catch(() => {
              /* the restore was reported; the drawer keeps what it shows */
            });
        }
        return;
      }
      setRestoreHold(null);
      // Nothing to restore means the row changed since it was read: show it as it is now.
      toast(r.restored ? "Restored" : "Nothing to restore", r.restored ? "ok" : "info");
      try {
        const fresh = await readMemory();
        if (!stale()) setDetail(fresh);
      } catch (e) {
        if (!stale()) toastError("Reload failed", e, { read: true });
      }
    } catch (e) {
      if (stale()) toastError(`Restore of ${memoryKey} failed`, e);
      else {
        // A suite's hold is shown under the row it refused, in place of a toast.
        const hold = suiteHold(e);
        setRestoreHold(hold);
        if (!hold) toastError("Restore failed", e);
      }
    } finally {
      if (!stale()) setRestoring(false);
    }
  };

  const onDelete = async () => {
    if (!detail || deleteReason) return;
    if (
      !(await confirmAction({
        title: `Delete ${memoryKey}?`,
        message: `The row gets tombstoned but stays restorable for 14 days from Recently deleted.${
          resting ? ` ${deleteAdds(resting.n)}` : ""
        }`,
        confirmLabel: "Delete",
        danger: true,
      }))
    )
      return;
    try {
      const r = await deleteMemory(rowIdentity(identity, detail), memoryKey);
      if (!r.tombstoned) {
        toast("This memory is no longer live", "info");
        return;
      }
      toast("Deleted", "ok");
      onChanged();
      onClose();
    } catch (e) {
      toastError("Delete failed", e);
    }
  };

  // A write that moved an edge: the Links section reads again, once it has been read (an
  // unread one reads when it opens).
  const rereadLinks = () => {
    if (!requested.current.has("links")) return;
    const mine = inspection.current;
    memoryBacklinks(identity, memoryKey)
      .then((r) => {
        if (inspection.current === mine) setLinks({ in: r.links_in ?? [], out: r.links_out ?? [] });
      })
      .catch(() => {
        /* the section keeps what it shows */
      });
  };
  // Rests on… links a key, a link's removal unlinks it, and a settle in the Upstream changes
  // section re-affirms, moves or removes one: the Links section reads again, and the row
  // too, whose upstream changes the write may settle.
  const reloadLinks = () => {
    rereadLinks();
    void reread();
  };
  const onRemoveLink = async (key: string) => {
    if (linkReason) return;
    const flagged = upstreamNow.find((c) => c.key === key && c.relation === "depends_on");
    if (!(await confirmAction({ ...removeLinkConfirm(key, flagged), danger: true }))) return;
    try {
      const r = await linkEdge(identity.org, {
        namespace: identity.namespace,
        from_key: memoryKey,
        to_key: key,
        relation: "depends_on",
        tombstone: true,
      });
      rememberSettled(r.notes_settled, { namespace: identity.namespace, fromKey: memoryKey });
      toast(noLongerRestsOn(key), "ok");
    } catch (e) {
      toast(refusalLine(e, key), "error");
    }
    reloadLinks();
  };

  // The More menu in one list: each item in order, with its reason when the role cannot use it.
  // The menu says each distinct reason once, below the items, and an item refers to it.
  const handOff = (open: () => void) => () => {
    menuHandsOff.current = true;
    open();
  };
  const moreEntries: (MoreItem | false)[] = detail
    ? [
        {
          label: detail.pinned ? "Unpin" : deciding ? "Pin and decide" : "Pin",
          icon: detail.pinned ? "unpin" : "pin",
          reason: pinReason,
          onSelect: onPin,
        },
        !reviewed && {
          label: detail.verification === "stale" ? "Re-verify" : verified ? "Remove verification" : "Verify",
          icon: detail.verification === "stale" ? "warning" : verified ? "check-in-circle" : "secure",
          reason: verifyReason,
          onSelect: onVerify,
        },
        {
          label: "Stewardship…",
          icon: "user",
          reason: stewardReason,
          onSelect: handOff(() => setStewardOf({ kind: "memory", key: memoryKey, agent: detail.agent || "-" })),
        },
        factScopeOf(detail) !== "everywhere" && {
          label: "Apply everywhere",
          icon: "globe",
          reason: applyEverywhereReason,
          onSelect: () => void onApplyEverywhere(),
        },
        { label: "Copy to…", icon: "folder-open", reason: copyReason, onSelect: handOff(() => setCopyOpen(true)) },
        detail.lock_mode
          ? { label: "Unlock", icon: "lock", reason: lockReason, onSelect: onUnlock }
          : { label: "Lock…", icon: "lock", reason: lockReason, onSelect: handOff(() => setReasonDialog("lock")) },
        shareable && {
          label: "Share with every agent",
          icon: "users",
          reason: shareReason,
          onSelect: () => void onShare(),
        },
        { label: "Stop sharing", icon: "user", reason: unshareReason, onSelect: () => void onUnshare() },
        !editing &&
          !valueLocked && {
            label: "Rename",
            icon: "arrow-right",
            reason: moveReason,
            onSelect: handOff(() => {
              formSession.current += 1;
              setRenameSession(formSession.current);
              setRenaming(true);
            }),
          },
        { label: "Copy", icon: "copy", onSelect: onCopyAll },
        // The Runs page lists the page's namespace: a memory read in another has no such list.
        !elsewhere && {
          label: "Runs that read this",
          icon: "list-numbered",
          onSelect: handOff(() =>
            useStore.getState().navigate("runs", { query: { served_key: memoryKey }, back: `memory ${memoryKey}` }),
          ),
        },
        { label: "This helped", icon: "check", reason: judgeReason, onSelect: () => void onOutcome("positive") },
        { label: "This misled", icon: "warning", reason: judgeReason, onSelect: () => void onOutcome("negative") },
        {
          label: "Report a problem…",
          icon: "flag",
          reason: reportReason,
          onSelect: handOff(() => {
            const row = rowIdentity(identity, detail);
            setReportOf({
              target: { kind: "memory", key: memoryKey, agent: row.agent },
              // The version as the text the read served: a number would round it.
              read: {
                write: {
                  kind: "memory",
                  version: detail.version_text ?? undefined,
                  sha256: detail.content_sha256 ?? "",
                },
              },
              owner: { user_id: row.user_id, session_id: row.session_id },
            });
          }),
        },
        !detail.lock_mode && {
          label: "Mark as wrong…",
          icon: "cross",
          reason: rejectReason,
          danger: true,
          onSelect: handOff(() => setReasonDialog("reject")),
        },
      ]
    : [];
  const moreItems = moreEntries.filter((i): i is MoreItem => !!i);
  const moreReasons = menuReasons(
    moreItems.map((i) => i.reason),
    menuId,
  );
  const scopeText = detail?.found ? scopeBadge(detail) : "";

  return (
    <Dialog.Root
      open
      onOpenChange={(v) => {
        if (!v) onClose();
      }}
    >
      <Dialog.Portal>
        {/* Transparent while docked (the page stays visible, as before); a
            dimmed, blurred backdrop when expanded — pointer-down on it
            collapses back to the drawer. */}
        <Dialog.Overlay
          className={`fixed inset-0 z-20 animate-fade-in ${expanded ? "bg-overlay backdrop-blur-sm" : "bg-transparent"}`}
        />
        <Dialog.Content
          ref={contentRef}
          tabIndex={-1}
          aria-modal="true"
          aria-describedby={undefined}
          onOpenAutoFocus={(e) => {
            e.preventDefault();
            contentRef.current?.focus();
          }}
          onCloseAutoFocus={(e) => {
            e.preventDefault();
            // A navigation since the drawer opened (a tag, a graph link) moved the focus to
            // its page; an opener in an assistant panel that closed is hidden.
            if (leaving.current || useStore.getState().navSeq !== openedAt) return;
            // Refreshed lists can replace the opener while the drawer is open.
            const target = opener?.isConnected ? opener : focusKey ? keyedTarget(focusKey) : null;
            if (openerUsable(target)) target?.focus();
          }}
          onEscapeKeyDown={onEscapeKeyDown}
          onPointerDownOutside={onPointerDownOutside}
          className={`fixed top-0 bottom-0 right-0 z-30 bg-surface border-l border-border shadow-2xl animate-slide-in flex flex-col ${
            expanded ? "w-[90vw] md:w-[85vw] max-w-none" : "w-full md:w-[640px] md:max-w-[90vw]"
          }`}
        >
          <header className="flex items-center justify-between px-6 py-5 border-b border-border shrink-0 gap-3">
            <div className="flex items-center gap-2.5 min-w-0 flex-wrap">
              {detail?.pinned && <Icon name="star" size="sm" aria-hidden="true" />}
              <Dialog.Title asChild>
                <h2 className="font-mono text-text truncate m-0">{memoryKey}</h2>
              </Dialog.Title>
              <LifecycleBadge status={detail?.status} pinned={!!detail?.pinned} />
              {detail?.stage === "undecided" && <UndecidedBadge />}
              {scopeText && <Badge size="sm" state="neutral" text={scopeText} />}
              {detail?.status === "duplicate" && detail.canonical_key && (
                <RedirectBadge canonicalKey={detail.canonical_key} onFollow={openMemory} />
              )}
              {/* The whole id: a rule Loom could not add names the memory by it. */}
              {detail?.found && detail.memory_id && (
                <CopyButton text={detail.memory_id} label="Copy id" ariaLabel="Copy memory id" className="shrink-0" />
              )}
            </div>
            <div className="flex items-center gap-1 shrink-0">
              <IconButton
                icon={expanded ? "popin" : "popout"}
                label={expanded ? "Collapse inspector" : "Expand inspector"}
                tooltip={expanded ? "Collapse" : "Expand to full width"}
                onClick={() => setExpanded((v) => !v)}
              />
              <IconButton icon="cross" label="Close inspector" onClick={onClose} />
            </div>
          </header>

          {/* Body */}
          <div className="min-h-0 flex-1 overflow-y-auto px-6 py-5 space-y-6">
            {loading && (
              <LoadingSkeleton label="Loading memory">
                <SkeletonText lines={5} />
              </LoadingSkeleton>
            )}

            {!loading && detail && !detail.found && (
              <div className="text-sm text-text-muted">Memory not found. It may have been deleted.</div>
            )}

            {!loading && detail && detail.found && (
              <>
                <TrustPanel detail={detail} conflictCount={conflictCount} />
                <CodeLinks links={detail.code ?? []} />
                <OutOfDateEvents detail={detail}>
                  {!stillTrueHidden && (
                    <Unavailable reason={stillTrueReason}>
                      <Button type="secondary" htmlType="button" iconLeft="check" onClick={onStillTrue}>
                        Still true
                      </Button>
                    </Unavailable>
                  )}
                  {/* The drawer's own Edit and Delete, offered where the footer offers them. */}
                  {!editing && !renaming && !valueLocked && (
                    <Unavailable reason={setReason}>
                      <Button type="secondary" htmlType="button" iconLeft="pencil" onClick={onStartEdit}>
                        Edit
                      </Button>
                    </Unavailable>
                  )}
                  {!deleteLocked && (
                    <Unavailable reason={deleteReason}>
                      <Button type="danger" htmlType="button" iconLeft="trash" onClick={onDelete}>
                        Delete
                      </Button>
                    </Unavailable>
                  )}
                </OutOfDateEvents>
                {detail.memory_id && hitRow && (
                  <UpstreamChangesSection
                    key={detail.memory_id}
                    scope={identity}
                    memoryKey={memoryKey}
                    row={{ ...hitRow, memory_id: detail.memory_id }}
                    changes={upstreamNow}
                    unknown={upstreamUnknown(detail)}
                    linkReason={linkReason}
                    repointBoxes={repoints.boxes}
                    stillTrue={
                      stillTrueHidden ? null : (
                        <Unavailable reason={stillTrueReason}>
                          <Button type="secondary" htmlType="button" iconLeft="check" onClick={onStillTrue}>
                            Still true
                          </Button>
                        </Unavailable>
                      )
                    }
                    onOpen={openRow}
                    onSettled={reloadLinks}
                  />
                )}
                {renaming && (
                  <RenameForm
                    identity={identity}
                    fromKey={memoryKey}
                    mustRedirect={deleteLocked}
                    onCancel={() => setRenaming(false)}
                    onRenamed={onRenamed}
                  />
                )}
                <section>
                  {detail.memory_type === "decision" && detail.source_gone && (
                    <div className="mb-3">
                      <SourceGoneBanner />
                    </div>
                  )}
                  {editing ? (
                    <div className="space-y-2">
                      <InstructionFileWarning detail={detail} />
                      {resting && <Alert state="warning" size="small" text={editAlert(resting.n)} />}
                      <TextAreaField
                        aria-label="Memory value"
                        value={draft}
                        onChange={(v) => {
                          setDraft(v);
                          setDraftRefused(false);
                        }}
                        rows={Math.min(12, Math.max(3, draft.split("\n").length))}
                        autoFocus
                        {...fieldError("memory-value-error", draftRefused && NOT_JSON)}
                      />
                      {editHold && <SuiteHoldNotice hold={editHold} scope={identity} admin={suiteAdmin} retry="save" />}
                      {upstreamNow.length > 0 && (
                        <div className="space-y-1">
                          <p className="m-0 text-xs text-text-muted [overflow-wrap:anywhere]">
                            {editLine(upstreamNow, editFrom)}
                          </p>
                          {repoints.boxes}
                        </div>
                      )}
                      <div className="flex items-center justify-end gap-2">
                        <Button type="secondary" htmlType="button" onClick={() => setEditing(false)}>
                          Cancel
                        </Button>
                        {/* The edit closes when its reason appears; onSaveEdit guards the render before. */}
                        <Button type="primary" htmlType="button" iconLeft="disk" onClick={onSaveEdit}>
                          Save new version
                        </Button>
                      </div>
                      {deciding && (
                        <>
                          <Checkbox
                            label="Keep it undecided"
                            checked={keepUndecided}
                            onCheckedChange={(c) => setKeepUndecided(c === true)}
                          />
                          {!keepUndecided && (
                            <p className="text-xs text-text-muted">
                              Saving marks this memory decided: it will load at session start {reach}.
                            </p>
                          )}
                        </>
                      )}
                    </div>
                  ) : detail.memory_type === "procedural" ? (
                    <ProcedureValue
                      value={detail.value}
                      stored={<EncodedAwareValue raw={formatValue(detail.value)} />}
                    />
                  ) : (
                    <EncodedAwareValue raw={formatValue(detail.value)} />
                  )}
                  {!editing && detail.memory_type === "decision" && detail.quote && detail.origin && (
                    <SaidBy quote={detail.quote} origin={detail.origin} />
                  )}
                  {!editing && reviewed && detail.memory_id && (
                    <DecisionReviewActions
                      key={detail.memory_id}
                      org={identity.org}
                      namespace={identity.namespace}
                      memoryId={detail.memory_id}
                      origin={detail.origin ?? "recorded"}
                      contentSha256={detail.content_sha256 ?? ""}
                      fields={detail}
                      onReviewed={() => void reread()}
                    />
                  )}
                  {!editing && detail.memory_type === "decision" && detail.memory_id && (
                    <ReviewHistory key={detail.memory_id} org={identity.org} memoryId={detail.memory_id} />
                  )}
                </section>

                <section>
                  <Title type="h3" size="sm" className="mb-3">
                    Metadata
                  </Title>
                  <dl className="grid grid-cols-[110px_1fr] gap-y-2 text-sm">
                    <Row label="Type" value={detail.memory_type || "—"} mono />
                    {detail.memory_type === "decision" && detail.origin && (
                      <dd className="col-start-2 flex flex-wrap gap-1">
                        <OriginBadge origin={detail.origin} />
                        {/* A read whose reviews went unread says so where the actions sit. */}
                        {!reviewsUnreadHere && (
                          <ConfirmationLabel
                            origin={detail.origin}
                            confirmation={detail.confirmation}
                            status={detail.status}
                            degraded={detail.degraded}
                          />
                        )}
                      </dd>
                    )}
                    {/* A procedure an agent saved is a memory; the ones packaged as folders
                        are skills, listed on their own page. Its text can start one. */}
                    {detail.memory_type === "procedural" && (
                      <dd className="col-start-2 text-xs text-text-muted">
                        A procedure saved as a memory. <SkillsLink>See the skills this server holds</SkillsLink>
                        <MemoryDraftStart identity={identity} memoryKey={memoryKey} detail={detail} />
                      </dd>
                    )}
                    {detail.char_limit != null && (
                      <Row label="Char limit" value={`${detail.char_limit.toLocaleString()} chars`} mono />
                    )}
                    {detail.agent && (
                      <>
                        <dt className="text-text-muted">Agent</dt>
                        <dd>
                          <AgentBadge agent={detail.agent} />
                        </dd>
                      </>
                    )}
                    {detail.status === "superseded" ? (
                      <>
                        <dt className="text-text-muted">Status</dt>
                        <dd className="text-text flex items-center gap-2 flex-wrap">
                          {detail.superseded_by ? (
                            <SupersededBy
                              org={identity.org}
                              memoryId={detail.superseded_by}
                              fallback={statusLabel(detail.status)}
                              onOpen={openRow}
                            />
                          ) : (
                            statusLabel(detail.status)
                          )}
                          <Unavailable reason={restoreReason}>
                            <Button
                              type="secondary"
                              htmlType="button"
                              iconLeft="refresh"
                              onClick={onRestore}
                              disabled={restoring}
                            >
                              Restore
                            </Button>
                          </Unavailable>
                        </dd>
                        {resting && <dd className="col-start-2 text-xs text-text-muted">{restoreAdds(resting.n)}</dd>}
                        {restoreHold && (
                          <dd className="col-span-2">
                            <SuiteHoldNotice hold={restoreHold} scope={identity} admin={suiteAdmin} retry="restore" />
                          </dd>
                        )}
                      </>
                    ) : (
                      <Row label="Status" value={statusLabel(detail.status)} />
                    )}
                    <Row label="Created" value={detail.created_at ? relativeTime(detail.created_at) : "—"} />
                    {detail.updated_at && detail.updated_at !== detail.created_at && (
                      <Row label="Updated" value={relativeTime(detail.updated_at)} />
                    )}
                    <dt className="text-text-muted">Expires</dt>
                    <dd>
                      {valueLocked ? (
                        detail.expires_at ? (
                          relativeTime(detail.expires_at)
                        ) : (
                          "Never expires"
                        )
                      ) : (
                        <ExpiryEditor
                          expiresAt={detail.expires_at ?? null}
                          onChange={onChangeExpiry}
                          unavailable={setReason}
                        />
                      )}
                    </dd>
                    <TipRow label="Last recalled" tip={RECALLED_TIP} value={recalledLabel(detail)} />
                    <TipRow label="Recall credit" tip={CREDIT_TIP} value={creditLabel(detail.recall_count)} />
                    {(() => {
                      // Drop sentinel agents (* wildcard, - no-agent default);
                      // they're query artefacts, not real tools.
                      const rows = (detail.recall_by_agent || []).filter(
                        (r) => r.agent && !SENTINEL_AGENTS.has(r.agent),
                      );
                      if (rows.length === 0) return null;
                      return (
                        <>
                          <dt className="text-text-muted">Recalled by</dt>
                          <dd>
                            <div className="flex flex-wrap gap-1">
                              {rows.map((r) => (
                                <Badge
                                  key={r.agent}
                                  size="sm"
                                  state="neutral"
                                  text={`${r.agent} ${r.count}×${r.last_at ? ` · last ${relativeTime(r.last_at)}` : ""}`}
                                />
                              ))}
                            </div>
                          </dd>
                        </>
                      );
                    })()}
                  </dl>
                </section>

                <section>
                  <Title type="h3" size="sm" className="mb-2">
                    Tags
                  </Title>
                  <div className="flex flex-wrap gap-1.5 items-center">
                    {/* The Memories list shows the page's namespace: a tag of a memory read in
                        another is named, and filters nothing. */}
                    {(detail.tags || [])
                      // decision:proposed reads "undecided" only while the row is, as on a card: a pin decided it.
                      .filter((t) => t !== PROPOSED_TAG || detail.stage === undefined || detail.stage === "undecided")
                      .map((t) => {
                        const label = tagLabel(t, userSaid);
                        return (
                          <Chip
                            key={t}
                            label={label}
                            tip={
                              elsewhere
                                ? `Read in ${identity.namespace}: switch to it to list its memories tagged ${label}`
                                : `Show all memories tagged ${label}`
                            }
                            onClick={elsewhere ? undefined : () => searchByTag(t)}
                            onRemove={setReason ? undefined : () => onRemoveTag(t)}
                          />
                        );
                      })}
                    <span className="w-36">
                      <TextField
                        aria-label="Add a tag"
                        disabled={!!setReason}
                        aria-describedby={setReason ? tagsWhyId : undefined}
                        placeholder={(detail.tags || []).length > 0 ? "Add tag" : "Add tags…"}
                        list="loom-inspector-tags"
                        value={tagDraft}
                        onChange={(v) => setTagDraft(v)}
                        onFocus={() => {
                          // The vocabulary is read when someone goes to add a tag, not on
                          // every open.
                          if (namespaceTags.length === 0)
                            sharedTagVocabulary(identity)
                              .then(setNamespaceTags)
                              .catch(() => setNamespaceTags([]));
                        }}
                        onKeyDown={(e) => {
                          if (e.key === "Enter" || e.key === ",") {
                            e.preventDefault();
                            onAddTag(tagDraft);
                            setTagDraft("");
                          }
                        }}
                        onBlur={() => {
                          if (tagDraft.trim()) {
                            onAddTag(tagDraft);
                            setTagDraft("");
                          }
                        }}
                      />
                    </span>
                    {/* A chip has no unavailable state and a disabled field shows no tooltip, so a
                        role that cannot set tags reads why below them. */}
                    {setReason && (
                      <p id={tagsWhyId} className="m-0 basis-full text-xs text-text-muted">
                        {setReason}
                      </p>
                    )}
                    {namespaceTags.length > 0 && (
                      <datalist id="loom-inspector-tags">
                        {namespaceTags
                          .filter((t) => !(detail.tags || []).includes(t))
                          .map((t) => (
                            <option key={t} value={t} />
                          ))}
                      </datalist>
                    )}
                  </div>
                </section>

                {definedTerm && (
                  <Suspense fallback={null}>
                    <DefinitionsOfName
                      identity={identity}
                      memoryKey={memoryKey}
                      term={definedTerm}
                      onOpen={openDefinition}
                    />
                  </Suspense>
                )}

                {/* The Graph is reached from here — an entity on the
                memory opens the Explorer walked from it — not from the rail. */}
                {(detail.entities || []).length > 0 && (
                  <section>
                    <Title type="h3" size="sm" className="mb-2">
                      Entities
                    </Title>
                    <div className="flex flex-wrap gap-1.5 items-center">
                      {(detail.entities || []).map((en) => (
                        <EntityChip
                          key={en}
                          entity={en}
                          identity={identity}
                          readMentions={readMentions}
                          onInspect={inspectInPlace}
                          onWalk={walkEntity}
                        />
                      ))}
                    </div>
                  </section>
                )}

                <Disclosure
                  id="provenance"
                  title="Provenance"
                  icon="git-merge"
                  open={sections.provenance}
                  onToggle={toggleSection}
                >
                  {!done.has("provenance") ? (
                    <LoadingSkeleton label="Loading provenance">
                      <SkeletonText lines={2} />
                    </LoadingSkeleton>
                  ) : provenance && provenance.found ? (
                    <ProvenanceSection
                      provenance={provenance}
                      onInspect={openMemory}
                      onOpenThread={(threadId) =>
                        setSourceThread({ thread_id: threadId, namespace: identity.namespace })
                      }
                      embedded
                    />
                  ) : (
                    <SectionEmpty>Nothing recorded about where this memory came from.</SectionEmpty>
                  )}
                </Disclosure>

                <Disclosure
                  id="evidence"
                  title="Evidence"
                  icon="chat"
                  open={sections.evidence}
                  onToggle={toggleSection}
                  count={evidence?.length || undefined}
                >
                  {!done.has("evidence") || evidence === null ? (
                    <LoadingSkeleton label="Loading evidence">
                      <SkeletonText lines={2} />
                    </LoadingSkeleton>
                  ) : evidence.length === 0 ? (
                    <SectionEmpty>No source turn is linked to this memory.</SectionEmpty>
                  ) : (
                    <>
                      <EvidenceList
                        items={evidence}
                        linksUnread={evidenceLinksUnread}
                        onOpenTurn={(threadId, msgId) =>
                          setSourceThread({
                            thread_id: threadId,
                            namespace: identity.namespace,
                            focusMsgId: msgId || undefined,
                          })
                        }
                      />
                      {evidenceLinksUnread && (
                        <p className="mt-2 text-xs text-text-muted">
                          The conversation links could not be read. Reopen the memory to try again.
                        </p>
                      )}
                      {evidenceCut && (
                        <p className="mt-2 text-xs text-text-muted">The first {evidence.length} turns.</p>
                      )}
                    </>
                  )}
                </Disclosure>

                {!servedAbsent && (
                  <Disclosure
                    id="served"
                    title="Served revisions"
                    icon="history"
                    open={sections.served}
                    onToggle={toggleSection}
                  >
                    <Suspense fallback={<Loading layout="inline" label="Loading served revisions" />}>
                      <ServedRevisions
                        // Keyed by the memory: another one opened reads its own, on the first window.
                        key={`${identity.namespace}/${memoryKey}`}
                        namespace={identity.namespace}
                        kind="memory"
                        itemKey={memoryKey}
                        note="Harm labels are counted against the key, not a version, and are not in this table."
                        onAbsent={() => {
                          writeSession(SERVED_ABSENT_KEY, true);
                          setServedAbsent(true);
                        }}
                      />
                    </Suspense>
                  </Disclosure>
                )}

                <Disclosure
                  id="related"
                  title="Related"
                  icon="url"
                  open={sections.related}
                  onToggle={toggleSection}
                  count={related ? related.length : undefined}
                >
                  {!done.has("related") || related === null ? (
                    <LoadingSkeleton label="Loading related memories">
                      <SkeletonText lines={2} />
                    </LoadingSkeleton>
                  ) : related.length === 0 ? (
                    <SectionEmpty>No memory shares an entity with this one.</SectionEmpty>
                  ) : (
                    <div className="space-y-1">
                      {related.slice(0, 5).map((r) => (
                        <div
                          key={r.memory_key}
                          className="px-2 py-1.5 rounded-md hover:bg-surface-2 transition-colors group"
                        >
                          <button
                            type="button"
                            onClick={() => openMemory(r.memory_key)}
                            className="w-full text-left font-mono text-xs text-text truncate group-hover:text-accent"
                          >
                            {r.memory_key}
                          </button>
                          {r.shared_entities.length > 0 && (
                            <div className="mt-1 flex flex-wrap gap-1">
                              {r.shared_entities.slice(0, 6).map((en) => (
                                <EntityChip
                                  key={en}
                                  entity={en}
                                  identity={identity}
                                  readMentions={readMentions}
                                  onInspect={inspectInPlace}
                                  onWalk={walkEntity}
                                />
                              ))}
                            </div>
                          )}
                        </div>
                      ))}
                    </div>
                  )}
                </Disclosure>

                <Disclosure
                  id="links"
                  title="Links"
                  icon="url"
                  open={sections.links}
                  onToggle={toggleSection}
                  count={linkCount || undefined}
                >
                  {!done.has("links") || links === null ? (
                    <LoadingSkeleton label="Loading links">
                      <SkeletonText lines={2} />
                    </LoadingSkeleton>
                  ) : (
                    <div className="space-y-2">
                      {linkCount === 0 ? (
                        <SectionEmpty>No typed link points to or from this memory.</SectionEmpty>
                      ) : (
                        <LinkList
                          links={links}
                          onOpen={openMemory}
                          removeReason={linkReason}
                          onRemove={(key) => void onRemoveLink(key)}
                        />
                      )}
                      <RestsOnPicker
                        identity={identity}
                        memoryKey={memoryKey}
                        restsOn={links.out.filter((l) => l.relation === "depends_on").map((l) => l.memory_key)}
                        flagged={upstreamNow.filter((c) => c.relation === "depends_on").map((c) => c.key)}
                        reason={linkReason}
                        onLinked={reloadLinks}
                      />
                    </div>
                  )}
                </Disclosure>

                <Disclosure
                  id="history"
                  title="History"
                  icon="history"
                  open={sections.history}
                  onToggle={toggleSection}
                  // A count here reads as the total: it is shown once no older version is left.
                  count={
                    history && historyCursor === null && history.length > 1 ? versionCount(history.length) : undefined
                  }
                >
                  <div className="mb-3">
                    <PastTimeControl
                      time={pastTime}
                      onChange={setPastTime}
                      coverage={pastRead.state === "answered" ? pastRead.coverage : null}
                      scope={{ org: identity.org, namespace: identity.namespace }}
                    />
                  </div>
                  {!timeChosen(pastTime) && ticked.length === 2 && history !== null && (
                    <div className="mb-3">
                      <RevisionCompare
                        identity={identity}
                        memoryKey={memoryKey}
                        versions={[ticked[0], ticked[1]]}
                        rows={history}
                        labelOf={(version) => {
                          const at = history.findIndex((h) => h.version_text === version);
                          return at < 0 ? null : versionLabel(history[at], at === 0);
                        }}
                      />
                    </div>
                  )}
                  {mayAmend && detail && (
                    <div className="mb-3">
                      <AmendPastPeriod
                        id={rowIdentity(identity, detail)}
                        memoryKey={memoryKey}
                        headSha256={detail.content_sha256}
                        onAmended={rereadHistory}
                        onStale={() => {
                          void reread();
                          rereadHistory();
                        }}
                      />
                    </div>
                  )}
                  {timeChosen(pastTime) ? (
                    <PastTimeAnswer read={pastRead} />
                  ) : !done.has("history") || history === null ? (
                    <LoadingSkeleton label="Loading history">
                      <SkeletonText lines={2} />
                    </LoadingSkeleton>
                  ) : history.length <= 1 && historyCursor === null ? (
                    <SectionEmpty>Only this version.</SectionEmpty>
                  ) : (
                    <div className="space-y-1">
                      {history.map((h, idx) => {
                        const isCurrent = idx === 0;
                        const rowId = historyRowId(h);
                        const isOpen = diffVersion === rowId;
                        const label = versionLabel(h, isCurrent);
                        const writtenAt = relativeTime(h.written_at || h.created_at);
                        const changed = historyChange(h, previousVersion(history, idx));
                        // A delete holds no text, so it has no period.
                        const period = h.tombstoned_at ? null : holdsLine(h);
                        const amended = !h.tombstoned_at && h.amend === true;
                        const redaction = redactionLine(h.redaction_reason);
                        return (
                          <div key={rowId} className="rounded-md bg-surface-2 overflow-hidden">
                            {h.version_text && (
                              // The space under the 16 px box keeps the row's button out of its
                              // 24 px target.
                              <div className="px-2 pt-1.5 pb-1">
                                <Checkbox
                                  label={compareLabel(label)}
                                  checked={ticked.includes(h.version_text)}
                                  onCheckedChange={() => tick(h.version_text ?? "")}
                                />
                              </div>
                            )}
                            <button
                              type="button"
                              data-history-row={rowId}
                              onClick={() => (isCurrent ? undefined : setDiffVersion(isOpen ? null : rowId))}
                              disabled={isCurrent}
                              aria-expanded={isCurrent ? undefined : isOpen}
                              className={`w-full px-2 py-1.5 text-left transition-colors ${
                                !isCurrent ? "hover:bg-surface-3" : ""
                              }`}
                            >
                              <div className="flex items-center justify-between text-xs tabular text-text-muted mb-0.5 gap-2">
                                <span className="inline-flex items-center gap-1">
                                  {!isCurrent && (
                                    <Icon
                                      name={isOpen ? "chevron-down" : "chevron-right"}
                                      size="xs"
                                      aria-hidden="true"
                                    />
                                  )}
                                  <span className={isCurrent ? "text-success font-medium" : undefined}>{label}</span>
                                </span>
                                <span>{writtenAt}</span>
                              </div>
                              <div className="text-xs text-text line-clamp-1">
                                {formatValue(h.value).slice(0, 80)}
                                {h.tombstoned_at && <span className="ml-1 text-danger">· tombstoned</span>}
                                {h.redacted_at && <span className="ml-1 text-warn">· redacted</span>}
                              </div>
                              {changed.length > 0 && (
                                <div
                                  data-testid="history-change"
                                  className="text-xs text-text-muted [overflow-wrap:anywhere]"
                                >
                                  {changed.join(" · ")}
                                </div>
                              )}
                            </button>
                            {/* Lines under the button, so its name does not grow with them. */}
                            {h.withheld && (
                              <p data-testid="history-withheld" className="px-2 pb-1.5 text-xs text-text-muted">
                                {WITHHELD_WORDS}
                              </p>
                            )}
                            {(amended || period) && (
                              <div
                                data-testid="history-period"
                                className="px-2 pb-1.5 flex flex-wrap items-center gap-1.5 text-xs text-text-muted"
                              >
                                {amended && <Chip label={AMENDED_PERIOD} />}
                                {period && <span>{period}</span>}
                              </div>
                            )}
                            {/* A person's own words: text, with its line breaks kept. */}
                            {redaction && (
                              <p
                                data-testid="history-redaction-reason"
                                className="px-2 pb-1.5 text-xs text-text-muted whitespace-pre-wrap [overflow-wrap:anywhere]"
                              >
                                {redaction}
                              </p>
                            )}
                            {h.retired_at && (
                              <p data-testid="history-retired" className="px-2 pb-1.5 text-xs text-text-muted">
                                {retiredLine(h.retired_at)}
                              </p>
                            )}
                            {/* A reviewer's own words: text, with its line breaks kept. */}
                            {h.rejection_reason && (
                              <p
                                data-testid="history-rejection-reason"
                                className="px-2 pb-1.5 text-xs text-text-muted whitespace-pre-wrap [overflow-wrap:anywhere]"
                              >
                                Rejected: {h.rejection_reason}
                              </p>
                            )}
                            {isOpen && history[0] && (
                              <div className="px-2 pb-2">
                                <DiffView
                                  prev={formatValue(h.value)}
                                  next={formatValue(history[0].value)}
                                  prevLabel={`${label} (${writtenAt})`}
                                  nextLabel={CURRENT_LABEL}
                                />
                                {/* A scrubbed value has nothing to bring back, and the text the
                                    row holds now is already current. */}
                                {!h.redacted_at &&
                                  h.value != null &&
                                  detail?.memory_id &&
                                  detail.content_sha256 &&
                                  h.content_sha256 !== detail.content_sha256 && (
                                    <Unavailable reason={bringBackReason}>
                                      <Button
                                        type="secondary"
                                        htmlType="button"
                                        className="mt-2 mr-2"
                                        onClick={() => setBringingBack({ entry: h, label })}
                                      >
                                        {RESTORE_TITLE}
                                      </Button>
                                    </Unavailable>
                                  )}
                                {!detail?.lock_mode && !h.redacted_at && h.memory_id && h.version_text && (
                                  <Unavailable reason={redactReason}>
                                    <Button
                                      type="danger"
                                      htmlType="button"
                                      className="mt-2"
                                      onClick={() => setRedacting({ entry: h, label })}
                                    >
                                      {REDACT_TITLE}
                                    </Button>
                                  </Unavailable>
                                )}
                              </div>
                            )}
                          </div>
                        );
                      })}
                      {historyCursor !== null && (
                        <div className="pt-1 space-y-2">
                          {older.error && (
                            <Alert role="alert" state="danger" size="small" text={`${OLDER_FAILED} ${older.error}`} />
                          )}
                          <div className="flex flex-wrap items-center gap-2">
                            <BusyButton type="secondary" htmlType="button" busy={older.busy} onClick={showOlder}>
                              {older.failed ? RETRY_OLDER : SHOW_OLDER}
                            </BusyButton>
                            {/* Mounted with the first page, so the count a later page changes is announced. */}
                            <span role="status" className="text-xs text-text-muted">
                              {newestShown(history.length)}
                            </span>
                          </div>
                        </div>
                      )}
                    </div>
                  )}
                </Disclosure>

                <Disclosure
                  id="lineage"
                  title="Lineage"
                  icon="git-merge"
                  open={sections.lineage}
                  onToggle={toggleSection}
                >
                  {!done.has("lineage") || lineage === null ? (
                    <LoadingSkeleton label="Loading lineage">
                      <SkeletonText lines={2} />
                    </LoadingSkeleton>
                  ) : lineage.length === 0 ? (
                    <SectionEmpty>No lineage steps.</SectionEmpty>
                  ) : (
                    <div className="space-y-2 pl-2 border-l border-border">
                      {lineage.map((s, i) => (
                        <div key={i} className="text-xs -ml-[5px] pl-3 relative">
                          <span className="absolute left-[-3px] top-1.5 w-1.5 h-1.5 rounded-full bg-border-strong" />
                          <div className="flex items-center gap-2">
                            <span className="font-mono font-medium text-text">{s.step}</span>
                            <span className="text-text-muted">{s.actor}</span>
                            <span className="text-text-muted tabular ml-auto">{relativeTime(s.ts)}</span>
                          </div>
                          {s.detail && <div className="text-xs text-text-muted mt-0.5">{s.detail}</div>}
                        </div>
                      ))}
                    </div>
                  )}
                </Disclosure>

                {/* A check binds content the namespace shares: one user's or one session's
                    memory and a sensitive one have none, as they take no steward. */}
                {[detail.user_id, detail.session_id].every((v) => !v || v === "-") && detail.sensitivity !== "high" && (
                  <SchemaCheckSection
                    key={`${identity.namespace}/${memoryKey}/${detail.agent || "-"}`}
                    place={{ org: identity.org, namespace: identity.namespace }}
                    target={{ kind: "memory", key: memoryKey, agent: detail.agent || "-" }}
                    read={{
                      sha: detail.content_sha256 || null,
                      write: {
                        kind: "memory",
                        version: detail.version_text ?? undefined,
                        sha256: detail.content_sha256 ?? "",
                      },
                    }}
                  />
                )}
              </>
            )}
          </div>

          {/* The actions are the drawer's last row, below the scrolling body, never over it:
              they wrap to two rows on a narrow drawer. */}
          {detail && detail.found && (
            <footer className="px-5 py-3 border-t border-border bg-surface flex flex-wrap items-center gap-2 shrink-0">
              {!editing && !renaming && !valueLocked && (
                <Unavailable reason={setReason}>
                  <Button type="secondary" htmlType="button" iconLeft="pencil" onClick={onStartEdit}>
                    Edit
                  </Button>
                </Unavailable>
              )}
              {/* Asking about a memory does not depend on editing it: it stays in view while
                  a form is open, unavailable until the form is saved or cancelled. */}
              <AskAboutThis
                what="memory"
                item={{
                  chip: `key ${memoryKey}`,
                  line: memoryLine(memoryKey, detail.agent, identity),
                }}
                reason={
                  formOpen
                    ? "Save or cancel the edit first."
                    : elsewhere
                      ? "Ask AI reads the page's namespace, not this memory's."
                      : null
                }
                leave={() => {
                  leaving.current = true;
                  onClose();
                }}
              />
              <Dropdown modal={false}>
                <MenuTrigger>
                  <IconButton icon="dots-horizontal" label="More actions" tooltip="More" />
                </MenuTrigger>
                {/* Radix names the menu after its trigger; the label names it instead. */}
                <Dropdown.Content
                  align="start"
                  side="top"
                  aria-label="More actions"
                  aria-labelledby={undefined}
                  // An item that opens a form or a dialog keeps the focus there, not on the
                  // trigger.
                  onCloseAutoFocus={(e) => {
                    if (menuHandsOff.current) e.preventDefault();
                    menuHandsOff.current = false;
                  }}
                >
                  {moreItems.map((item) => (
                    <GatedItem
                      key={item.label}
                      danger={item.danger}
                      reason={item.reason ?? null}
                      describedBy={item.reason ? moreReasons.idOf(item.reason) : undefined}
                      onSelect={item.onSelect}
                    >
                      <MenuLabel icon={item.icon}>{item.label}</MenuLabel>
                    </GatedItem>
                  ))}
                  {moreReasons.lines}
                </Dropdown.Content>
              </Dropdown>
              {/* Verify sits in More; who attested stays in view. */}
              {(verified || detail.verification === "stale") && (
                <span className="min-w-0 inline-flex items-center gap-1 text-xs text-text-muted">
                  <Icon name={verified ? "check-in-circle" : "warning"} size="sm" aria-hidden="true" />
                  <span className="truncate">
                    {verified ? `Verified by ${detail.verified_by}` : "Edited since verified"}
                  </span>
                </span>
              )}
              {detail.lock_mode && (
                <Tip content={lockTip(detail)}>
                  <span className="min-w-0 inline-flex items-center gap-1 text-xs text-text-muted">
                    <Icon name="lock" size="sm" aria-hidden="true" />
                    <span className="truncate">{detail.lock_mode === "read_only" ? "Read only" : "No delete"}</span>
                  </span>
                </Tip>
              )}
              <div className="flex-1" />
              {!deleteLocked && (
                <Unavailable reason={deleteReason}>
                  <Button type="danger" htmlType="button" iconLeft="trash" onClick={onDelete}>
                    Delete
                  </Button>
                </Unavailable>
              )}
            </footer>
          )}
          <CopyToNamespaceDialog open={copyOpen} onOpenChange={setCopyOpen} source={identity} memoryKey={memoryKey} />
          {stewardOf && (
            <Suspense fallback={null}>
              <StewardshipDialog
                org={identity.org}
                namespace={identity.namespace}
                target={stewardOf}
                onClose={() => setStewardOf(null)}
                onChanged={onChanged}
              />
            </Suspense>
          )}
          {reportOf && (
            <Suspense fallback={null}>
              <ReportProblemDialog
                place={{ org: identity.org, namespace: identity.namespace }}
                {...reportOf}
                onClose={() => setReportOf(null)}
              />
            </Suspense>
          )}
          {redacting && (
            <RedactVersionDialog
              memoryKey={memoryKey}
              label={versionPhrase(redacting.label)}
              onSubmit={(reason) => redact(redacting.entry, redacting.label, reason)}
              onClose={() => setRedacting(null)}
            />
          )}
          {bringingBack && (
            <RestoreVersionDialog
              title={RESTORE_TITLE}
              description={`${restoreDescription(versionPhrase(bringingBack.label), memoryKey)}${
                resting ? ` ${restoreAdds(resting.n)}` : ""
              }`}
              text={formatValue(bringingBack.entry.value)}
              onSubmit={() => bringBack(bringingBack.entry, bringingBack.label)}
              onClose={() => setBringingBack(null)}
            />
          )}
          {reasonDialog === "lock" && detail && (
            <LockMemoryDialog
              row={rowIdentity(identity, detail)}
              memoryKey={memoryKey}
              onDone={() => void reread()}
              onClose={() => setReasonDialog(null)}
            />
          )}
          {reasonDialog === "reject" && detail && (
            <RejectMemoryDialog
              row={rowIdentity(identity, detail)}
              memoryKey={memoryKey}
              onDone={() => void reread()}
              onClose={() => setReasonDialog(null)}
            />
          )}
          {/* Reading the source conversation keeps the drawer: the replay opens over it, and
              Conversations is one link away. */}
          <ThreadReplayDialog
            identity={identity}
            thread={sourceThread}
            onClose={() => setSourceThread(null)}
            actions={
              sourceThread && (
                <Link
                  href={navigationHref("sessions", { thread: sourceThread.thread_id }, sourceThread.namespace)}
                  size="sm"
                  onClick={(e: React.MouseEvent) => {
                    if (isModifiedClick(e)) return;
                    e.preventDefault();
                    const { thread_id, namespace } = sourceThread;
                    setSourceThread(null);
                    openConversationThread(thread_id, namespace);
                  }}
                >
                  Open in Conversations
                  <Icon name="arrow-right" size="sm" aria-hidden="true" />
                </Link>
              )
            }
          />
          {/* The entity chips' decisions open their dialog here, over the drawer. */}
          <DecisionHost />
        </Dialog.Content>
      </Dialog.Portal>
    </Dialog.Root>
  );
}

function shownAs(identity: Identity, memoryKey: string): string {
  const { org, namespace, agent, user_id = "-", session_id = "-" } = identity;
  return `${org}/${namespace}/${agent}/${user_id}/${session_id}/${memoryKey}`;
}

/** Map the backend's status enum to a human label. */
/** A memory's run_id, shown as the "trigger" that caused it to be written.
 *  Loom is app-neutral: it displays the id verbatim and only linkifies it when
 *  the app itself supplied an absolute URL — it makes no assumptions about what
 *  the id means or where it points. */
function triggerFrom(runId: string | null | undefined): { label: string; url?: string } | null {
  const r = (runId || "").trim();
  if (!r || r === "-") return null;
  return /^https?:\/\/\S+$/i.test(r) ? { label: r, url: r } : { label: r };
}

/** Compact display for a long URL — `host/…/last/segments` — link keeps the full URL. */
function shortUrl(u: string): string {
  try {
    const url = new URL(u);
    const seg = url.pathname.split("/").filter(Boolean);
    const tail = seg.slice(-2).join("/");
    return url.hostname + "/" + (seg.length > 2 ? "…/" : "") + tail;
  } catch {
    return u;
  }
}

/** One grouped "Provenance" block: where a memory came from and what led to it —
 *  Source (origin/stage or conversation), Trigger (run_id), Cited source, and
 *  authored derived_from/etc. Links. Renders nothing when there's no signal. */
function ProvenanceSection({
  provenance,
  onInspect,
  onOpenThread,
  embedded = false,
}: {
  provenance: MemoryProvenance | null;
  onInspect: (key: string) => void;
  onOpenThread: (threadId: string) => void;
  /** Inside a Disclosure: the heading is the disclosure's. */
  embedded?: boolean;
}) {
  if (!provenance || !provenance.found) return null;
  const p = provenance;
  const showSource = !!p.source_kind && p.source_kind !== "manual";
  const trig = triggerFrom(p.run_id);
  const cited = p.source_resource_id;
  const links = p.links || [];
  if (!showSource && !trig && !cited && links.length === 0) return null;

  const isUrl = (s: string) => /^https?:\/\/\S+$/i.test(s);

  return (
    <section>
      {!embedded && (
        <Title type="h3" size="sm" className="mb-2 flex items-center gap-1.5">
          <Icon name="git-merge" size="xs" aria-hidden="true" /> Provenance
        </Title>
      )}
      <dl className="grid grid-cols-[92px_1fr] gap-y-1.5 text-xs mb-2">
        {showSource && (
          <>
            <dt className="text-text-muted">Source</dt>
            <dd>
              {p.source_kind === "conversation" && p.thread_exists ? (
                <Tip content="Open the conversation that produced this memory">
                  <Link
                    component="button"
                    type="button"
                    size="sm"
                    onClick={() => onOpenThread(p.thread_id)}
                    className="break-all text-left"
                  >
                    {p.thread_title || "View source conversation"}
                  </Link>
                </Tip>
              ) : p.source_kind === "conversation" ? (
                <>
                  From a conversation · <span className="text-text-muted">transcript not available</span>
                  <div className="text-xs text-text-muted">
                    Recording was off, it expired past the 180-day window, or you may not read it.
                  </div>
                </>
              ) : (
                <>
                  {p.source_label}
                  {p.source_trace && p.source_trace !== p.source_label && (
                    <div className="text-xs text-text-muted font-mono break-all">{p.source_trace}</div>
                  )}
                </>
              )}
            </dd>
          </>
        )}
        {trig && (
          <>
            <dt className="text-text-muted">Trigger</dt>
            <dd>
              {trig.url ? (
                <ExternalLink href={trig.url} size="sm" className="break-all">
                  {shortUrl(trig.url)}
                </ExternalLink>
              ) : (
                <span>{trig.label}</span>
              )}
            </dd>
          </>
        )}
        {cited && (
          <>
            <dt className="text-text-muted">Cited source</dt>
            <dd>
              {isUrl(cited) ? (
                <ExternalLink href={cited} size="sm" className="break-all">
                  {shortUrl(cited)}
                </ExternalLink>
              ) : (
                <span className="font-mono break-all">{cited}</span>
              )}
            </dd>
          </>
        )}
      </dl>
      {links.length > 0 && (
        <div className="space-y-1">
          {links.map((lk, i) => (
            <button
              type="button"
              key={`${lk.memory_key}-${i}`}
              onClick={() => onInspect(lk.memory_key)}
              className="w-full text-left px-2 py-1.5 rounded-md hover:bg-surface-2 transition-colors group"
            >
              <div className="flex items-center gap-1.5 text-xs text-text-muted mb-0.5">
                <Icon name={lk.direction === "out" ? "arrow-right" : "arrow-left"} size="xs" aria-hidden="true" />
                <span className="sr-only">{lk.direction === "out" ? "Links to" : "Linked from"}</span>
                <span>{lk.relation || "linked"}</span>
                {lk.label && <span className="text-text-muted">· {lk.label}</span>}
              </div>
              <div className="font-mono text-xs text-text truncate group-hover:text-accent">{lk.memory_key}</div>
            </button>
          ))}
        </div>
      )}
    </section>
  );
}

const RECALLED_TIP =
  "Times an agent read recalled this memory (a search, a context pack or memory stack, an ask, a " +
  "procedure match, a pre-edit file read), across its copies you can read. A read by key and the " +
  "dashboard's own reads are not counted, and a read takes a few seconds to show.";
const CREDIT_TIP =
  "Searches by readers that report outcomes. Search ranking reads these; " +
  "a context pack, an ask or an uncredited search adds none.";

/** "N× · <when>" from the agent reads that returned the key (`served_count`), else "No
 *  agent read recorded". Without the served figures (an older server, or a lookup that
 *  failed) only the recall credits are known, so none of them reads "Not available" rather
 *  than claiming no read. A missing time or the epoch sentinel (ClickHouse toDateTime(0) →
 *  1970-01-01) prints the count alone — the sentinel is truthy, so a plain `? :` would
 *  print "01/01/1970". */
function recalledLabel(detail: {
  recall_count?: number;
  last_recalled_at?: string | null;
  served_count?: number | null;
  last_served_at?: string | null;
}): string {
  const served = detail.served_count != null;
  const n = (served ? detail.served_count : detail.recall_count) ?? 0;
  const at = served ? detail.last_served_at : detail.last_recalled_at;
  if (n === 0) return served ? "No agent read recorded" : "Not available";
  const last = parseChTime(at);
  // A count a bulk import seeded can come with no time.
  if (!last || last.getFullYear() <= 1970) return `${n}×`;
  return `${n}× · ${relativeTime(at)}`;
}

function creditLabel(recallCount: number | undefined): string {
  const n = recallCount ?? 0;
  return n === 0 ? "None" : `${n}×`;
}

function statusLabel(s?: string): string {
  switch (s) {
    case "":
    case undefined:
    case "active":
      return "Active";
    case "conflicted":
      return "Conflicted — needs review";
    case "tombstoned":
      return "Deleted";
    case "duplicate":
      return "Duplicate of another memory";
    case "superseded":
      return "Superseded by a newer version";
    case "rejected":
      return "Rejected — not promoted";
    default:
      return s;
  }
}

/** A Row whose label explains itself in a tooltip; the label takes a tab stop so the
 *  tooltip opens from the keyboard too. */
function TipRow({ label, tip, value }: { label: string; tip: string; value: string }) {
  return (
    <>
      <dt className="text-text-muted">
        <Tip content={tip}>
          {/* biome-ignore lint/a11y/noNoninteractiveTabindex: the tab stop is how the keyboard opens the tooltip that explains the figure */}
          <span tabIndex={0} role="note" className="rounded underline decoration-dotted underline-offset-2">
            {label}
          </span>
        </Tip>
      </dt>
      <dd className="text-text">{value}</dd>
    </>
  );
}

function Row({ label, value, mono }: { label: string; value: string; mono?: boolean }) {
  return (
    <>
      <dt className="text-text-muted">{label}</dt>
      <dd className={`text-text ${mono ? "font-mono" : ""}`}>{value}</dd>
    </>
  );
}

/**
 * Warning panel for conflicts and judge-uncertain extractions.
 * Reconfirmation count + last_recalled_at live in the Metadata section,
 * so when there's nothing to warn about the panel doesn't render.
 */
/** The stored value, with a decode toggle when an agent base64-encoded it. Display only —
 *  the stored bytes are never rewritten. */
function EncodedAwareValue({ raw }: { raw: string }) {
  const [showDecoded, setShowDecoded] = useState(true);
  const encoded = useMemo(() => detectEncodedValue(raw), [raw]);
  if (!encoded) {
    return (
      <pre className="text-sm font-mono whitespace-pre-wrap break-words text-text bg-surface-2 rounded-lg p-3 leading-relaxed">
        {raw}
      </pre>
    );
  }
  const what =
    encoded.kind === "envelope"
      ? `base64 envelope (field "${encoded.field}"${encoded.encoding ? `, encoding "${encoded.encoding}"` : ""})`
      : "whole value base64-encoded";
  return (
    <div className="space-y-2">
      <div
        className="flex items-start gap-2 text-xs text-text-muted bg-surface-2 border border-border rounded-lg px-3 py-2"
        role="note"
      >
        <Icon name="warning" size="sm" color="var(--color-warn)" aria-hidden="true" className="shrink-0 mt-0.5" />
        <div className="min-w-0 flex-1">
          <span className="font-medium text-text">Agent-encoded value</span> — {what}. Loom stores values verbatim and
          hashes them itself; base64 defeats search, fact extraction and dedup. Ask the agent to write plain text or
          JSON.
        </div>
        <Button
          type="secondary"
          htmlType="button"
          onClick={() => setShowDecoded((v) => !v)}
          aria-pressed={showDecoded}
          className="shrink-0"
        >
          {showDecoded ? "Show stored" : "Show decoded"}
        </Button>
      </div>
      <pre className="text-sm font-mono whitespace-pre-wrap break-words text-text bg-surface-2 rounded-lg p-3 leading-relaxed">
        {showDecoded ? encoded.decoded : raw}
      </pre>
    </div>
  );
}

function TrustPanel({ detail, conflictCount }: { detail: MemoryDetail; conflictCount: number }) {
  const sourceTrace = detail.source_trace || "";
  const verdictUncertain = /verdict=uncertain/i.test(sourceTrace);

  if (conflictCount === 0 && !verdictUncertain) return null;

  const primary =
    conflictCount > 0
      ? {
          label:
            conflictCount === 1 ? "Conflicts with 1 other memory" : `Conflicts with ${conflictCount} other memories`,
        }
      : { label: "Judge flagged this as uncertain at extraction" };

  return (
    <section className="rounded-xl border border-border bg-surface overflow-hidden">
      <div className="flex items-center gap-2.5 px-4 py-3 text-warn bg-surface-2">
        <Icon name="warning" size="sm" color="var(--color-warn)" aria-hidden="true" className="shrink-0" />
        <span className="text-sm font-medium">{primary.label}</span>
      </div>
      {conflictCount > 0 && verdictUncertain && (
        <div className="px-4 py-2 border-t border-border text-xs text-text-muted flex items-center gap-1.5">
          <Icon name="warning" size="xs" color="var(--color-warn)" aria-hidden="true" />
          Judge also flagged this as uncertain at extraction.
        </div>
      )}
    </section>
  );
}

const CODE_STATE: Record<CodeLink["state"], { state: BadgeState; label: string }> = {
  fresh: { state: "neutral", label: "Current" },
  moved: { state: "info", label: "Moved" },
  changed: { state: "warning", label: "Code changed" },
  unresolved: { state: "warning", label: "Possibly renamed" },
  missing: { state: "danger", label: "Code removed" },
};

/** The code the memory is linked to, each with whether that code still matches it. */
function CodeLinks({ links }: { links: CodeLink[] }) {
  if (links.length === 0) return null;
  return (
    <section className="rounded-xl border border-border bg-surface px-4 py-3">
      <div className="text-xs font-medium text-text-muted mb-2">Linked code</div>
      <ul className="space-y-1.5">
        {links.map((l) => {
          const state = CODE_STATE[l.state] ?? CODE_STATE.fresh;
          const since = l.state === "changed" && l.changed_since ? ` since ${l.changed_since.slice(0, 7)}` : "";
          const lines = l.start_line ? `:${l.start_line}-${l.end_line}` : "";
          // what the memory's text still calls it: the symbol, or the path when only the file moved
          const was = l.was_path ? (l.was_symbol && l.was_symbol !== l.symbol ? l.was_symbol : l.was_path) : "";
          return (
            <li key={`${l.code_namespace}:${l.path}:${l.symbol}`} className="min-w-0">
              <div className="flex items-center gap-2 min-w-0">
                <span className="font-mono text-xs truncate">{l.symbol || l.path}</span>
                <Badge state={state.state} text={state.label + since} size="sm" />
              </div>
              <p className="text-xs font-mono text-text-muted break-all">
                {l.code_namespace}
                {l.symbol ? ` · ${l.path}${lines}` : ""}
              </p>
              {was && (
                <p className="text-xs text-text-muted break-all">
                  Written as <span className="font-mono">{was}</span>
                </p>
              )}
              {l.suggestion && <p className="mt-1 text-xs text-text-muted">Suggested: {l.suggestion}</p>}
            </li>
          );
        })}
      </ul>
    </section>
  );
}

/** The PRs and issues that make the memory out of date, and what to do about it (the
 *  `children`): drawn only while one does. */
function OutOfDateEvents({ detail, children }: { detail: MemoryDetail; children: React.ReactNode }) {
  const { events, verifiedBefore } = outOfDateLines(detail);
  if (events.length === 0) return null;
  return (
    <section aria-label="Out of date" className="rounded-xl border border-border bg-surface px-4 py-3">
      <div className="flex items-start gap-2">
        <Icon name="warning" size="sm" color="var(--color-warn)" aria-hidden="true" className="mt-0.5 shrink-0" />
        <div className="min-w-0 space-y-1">
          {events.map((line) => (
            <p key={line} className="text-sm font-medium text-warn">
              {line}
            </p>
          ))}
          {verifiedBefore && <p className="text-xs text-text-muted">{verifiedBefore}</p>}
        </div>
      </div>
      <div className="mt-3 flex flex-wrap items-center gap-2">{children}</div>
    </section>
  );
}

/** What the lock badge's tip says: why, by whom, and until when. */
function lockTip(detail: MemoryDetail): string {
  const parts = [detail.lock_reason || "Locked"];
  if (detail.locked_by) parts.push(`by ${detail.locked_by}`);
  if (detail.lock_until) parts.push(`until ${absoluteTime(detail.lock_until)}`);
  return parts.join(" · ");
}

// The `degraded` note of a memory.evidence answer whose conversation links were not read.
const EVIDENCE_LINKS_UNREAD = "memory.evidence: turn_links_unread";

const EVIDENCE_SCOPE: Record<MemoryEvidenceItem["scope"], string> = {
  cited: "Cited",
  lexical: "Matched",
  window: "Window",
  derived: "Derived",
  other: "Other",
};

/** The source turns behind a memory (memory.evidence): who said it, when, and the span,
 *  and the recorded turn it opens, or why there is none. */
function EvidenceList({
  items,
  linksUnread,
  onOpenTurn,
}: {
  items: MemoryEvidenceItem[];
  /** The server could not read the conversation links: no item says why it has none. */
  linksUnread: boolean;
  onOpenTurn: (threadId: string, msgId: string) => void;
}) {
  return (
    <ul className="space-y-2">
      {items.map((e) => {
        const textId = `evidence-${e.evidence_id}`;
        return (
          <li key={e.evidence_id} className="rounded-md bg-surface-2 px-2 py-1.5 text-xs">
            <div className="flex items-center gap-2 text-text-muted">
              <Badge text={EVIDENCE_SCOPE[e.scope] ?? e.scope} state="neutral" size="sm" />
              <span>{e.role}</span>
              {e.observed_at && <span className="ml-auto tabular">{relativeTime(e.observed_at)}</span>}
            </div>
            <p id={textId} className="mt-1 text-text line-clamp-3 [overflow-wrap:anywhere]">
              {e.span || e.content}
            </p>
            {e.recorded && e.thread_id ? (
              <Link
                component="button"
                size="sm"
                className="mt-1"
                aria-describedby={textId}
                onClick={() => onOpenTurn(e.thread_id ?? "", e.msg_id ?? "")}
              >
                {e.msg_id ? "Open turn" : "Open session"}
              </Link>
            ) : (
              // One text for an unrecorded, deleted or unreadable session, so it never says
              // which. The server sends no `recorded` for a sessionless turn, a memory or an
              // unreadable evidence row.
              e.recorded === false &&
              !linksUnread && (
                <p className="mt-1 text-text-muted">
                  Not in Conversations for you: the session was not recorded, was deleted, or is outside your access.
                </p>
              )
            )}
          </li>
        );
      })}
    </ul>
  );
}

/** Every typed link in and out, each with its relation and the date of its last write; a
 *  `depends_on` link out can be removed (`onRemove`) by a role `removeReason` leaves null. */
function LinkList({
  links,
  onOpen,
  removeReason,
  onRemove,
}: {
  links: { in: MemoryBacklinkEdge[]; out: MemoryBacklinkEdge[] };
  onOpen: (key: string) => void;
  removeReason: string | null;
  onRemove: (key: string) => void;
}) {
  const rows = [
    ...links.out.map((l) => ({ ...l, dir: "out" as const })),
    ...links.in.map((l) => ({ ...l, dir: "in" as const })),
  ];
  return (
    <ul className="space-y-1">
      {rows.map((l) => (
        <li key={`${l.dir}-${l.relation}-${l.memory_key}`} className="flex items-center gap-2 text-xs">
          <span className="text-text-muted shrink-0">{l.dir === "out" ? l.relation : `${l.relation} from`}</span>
          <Link component="button" size="sm" onClick={() => onOpen(l.memory_key)} className="font-mono truncate">
            {l.memory_key}
          </Link>
          {l.created_at && <span className="text-text-muted shrink-0">{confirmedOn(l.created_at)}</span>}
          {l.dir === "out" && l.relation === "depends_on" && (
            <Unavailable reason={removeReason}>
              <Button
                type="secondary"
                htmlType="button"
                aria-label={lineNames.noLongerRestsOn(l.memory_key)}
                onClick={() => onRemove(l.memory_key)}
              >
                {noLongerRestsOn(l.memory_key)}
              </Button>
            </Unavailable>
          )}
        </li>
      ))}
    </ul>
  );
}

const EXPIRY_PRESETS: Array<{ label: string; ttl: number | null }> = [
  { label: "Never", ttl: null },
  { label: "1 hour", ttl: 60 * 60 },
  { label: "1 day", ttl: 60 * 60 * 24 },
  { label: "1 week", ttl: 60 * 60 * 24 * 7 },
  { label: "30 days", ttl: 60 * 60 * 24 * 30 },
  { label: "90 days", ttl: 60 * 60 * 24 * 90 },
  { label: "1 year", ttl: 60 * 60 * 24 * 365 },
];

function ExpiryEditor({
  expiresAt,
  onChange,
  unavailable,
}: {
  expiresAt: string | null;
  onChange: (ttlSeconds: number | null) => void;
  /** Why the caller cannot change it: Change stays in view, unavailable, with no menu. */
  unavailable: string | null;
}) {
  const current = expiresAt ? `Expires ${relativeTime(expiresAt)}` : "Never expires";
  const expiry = parseChTime(expiresAt);
  const isExpired = !!expiry && expiry.getTime() < Date.now();
  const [open, setOpen] = useState(false);
  // A reason that appears while the menu is open closes it, and it stays shut when one clears.
  useEffect(() => {
    if (unavailable) setOpen(false);
  }, [unavailable]);

  return (
    <div className="inline-flex items-center gap-2">
      <span className={isExpired ? "text-danger" : "text-text"}>{isExpired ? "Expired" : current}</span>
      {/* One tree whether or not a reason applies, so Change keeps its focus as one comes
          and goes; while unavailable the menu does not open. */}
      <Dropdown modal={false} open={open} onOpenChange={(o) => setOpen(o && !unavailable)}>
        <Unavailable reason={unavailable}>
          <MenuTrigger>
            {/* Its own variant's disabled look: the trigger it sits in carries none. */}
            <Button
              type="empty"
              htmlType="button"
              iconRight="chevron-down"
              {...(unavailable ? { "data-unavailable": "empty" } : {})}
            >
              Change
            </Button>
          </MenuTrigger>
        </Unavailable>
        <Dropdown.Content align="end">
          {EXPIRY_PRESETS.map((opt) => (
            <Dropdown.Item key={opt.label} onSelect={() => onChange(opt.ttl)}>
              {opt.label}
            </Dropdown.Item>
          ))}
        </Dropdown.Content>
      </Dropdown>
    </div>
  );
}

/** Above the edit form of a memory a repository's instruction file carries: a new wording
 *  makes the next plan rewrite the file's line. */
function InstructionFileWarning({ detail }: { detail: MemoryDetail }) {
  const ref = (detail.instruction_refs ?? []).find(inFile);
  if (!ref) return null;
  return (
    <Alert
      state="warning"
      size="small"
      text={`This memory is in ${refPath(ref)} of ${refRepo(ref)}; editing it makes the next plan rewrite that line.`}
    />
  );
}

/** "redirects to <key>" on a `status='duplicate'` row whose payload names
 * its canonical: the badge is the way to the row that answers for this one. */
function RedirectBadge({ canonicalKey, onFollow }: { canonicalKey: string; onFollow: (key: string) => void }) {
  return (
    <Tip content="This key answers with the row it redirects to. Open the canonical.">
      <Button
        type="secondary"
        htmlType="button"
        iconLeft="arrow-right"
        onClick={() => onFollow(canonicalKey)}
        aria-label={`Redirects to ${canonicalKey}; open it`}
        data-testid="redirect-badge"
        className="max-w-full min-w-0"
      >
        <span className="shrink-0">redirects to </span>
        <span className="font-mono truncate">{canonicalKey}</span>
      </Button>
    </Tip>
  );
}

/** "Rename (keep redirect)": `to_key`, the redirect checkbox, a dry-run preview and the
 *  real move — all through
 * `memory.move`, never a delete-and-rewrite from here. */
function RenameForm({
  identity,
  fromKey,
  mustRedirect,
  onCancel,
  onRenamed,
}: {
  identity: Identity;
  fromKey: string;
  /** A locked row keeps its old key: a rename without the redirect deletes it. */
  mustRedirect: boolean;
  onCancel: () => void;
  onRenamed: (r: MemoryMoveResult) => void;
}) {
  const [toKey, setToKey] = useState(fromKey);
  const [keepRedirect, setKeepRedirect] = useState(true);
  // A lock that lands while the form is open holds the redirect on.
  const redirect = keepRedirect || mustRedirect;
  const [preview, setPreview] = useState<MemoryMoveResult | null>(null);
  const [busy, setBusy] = useState<"preview" | "rename" | null>(null);
  // A move half done (the new key written, the old one not moved yet): only the same move
  // finishes it, so the key and the redirect hold until it does.
  const [halfDone, setHalfDone] = useState(false);
  const target = toKey.trim();
  const valid = target.length > 0 && target !== fromKey;

  const call = async (dryRun: boolean) => {
    setBusy(dryRun ? "preview" : "rename");
    try {
      const r = await moveMemory(identity, fromKey, target, { keepRedirect: redirect, dryRun });
      if (dryRun) setPreview(r);
      else onRenamed(r);
    } catch (e) {
      if (dryRun) toastError("Preview failed", e, { read: true });
      // The new key is written, but the server answers before it moves the old one: a second
      // Rename finishes the move, so the form stays open and says so.
      else if (isPublicationPending(e)) {
        setHalfDone(true);
        toastCommitted(e, `${target} is written, but ${fromKey} is not moved yet. Rename again to finish the move.`);
      } else toastError("Rename failed", e);
    } finally {
      setBusy(null);
    }
  };

  return (
    <section
      aria-labelledby="rename-heading"
      className="rounded-xl border border-border bg-surface-2/50 p-4 space-y-3"
      data-testid="rename-form"
    >
      <Title type="h3" size="sm" id="rename-heading" className="flex items-center gap-1.5">
        <Icon name="arrow-right" size="xs" aria-hidden="true" /> Rename (keep redirect)
      </Title>
      <TextField
        label="New key"
        value={toKey}
        readOnly={halfDone}
        onChange={(v) => {
          setToKey(v);
          setPreview(null);
        }}
        onKeyDown={(e) => {
          if (e.key === "Enter" && valid && !busy) {
            e.preventDefault();
            void call(true);
          }
        }}
        autoFocus
        spellCheck={false}
      />
      <Checkbox
        label="Keep old key readable (redirect)"
        checked={redirect}
        disabled={mustRedirect || halfDone}
        onCheckedChange={(c) => {
          setKeepRedirect(c === true);
          setPreview(null);
        }}
      />
      <p className="text-xs text-text-muted leading-relaxed">
        {redirect
          ? "A reader of the old key keeps getting the old value, with the new key named; nothing changes under an agent that still reads it."
          : "The old key is deleted (restorable for 14 days). An agent that still reads it will get “not found”."}
      </p>
      {!valid && target === fromKey && <p className="text-xs text-text-muted">Type a different key to rename.</p>}
      {preview && (
        <div
          role="status"
          className="rounded-lg border border-border bg-surface p-3 text-sm space-y-1"
          data-testid="rename-preview"
        >
          <div className="text-text">
            Would write <span className="font-mono">{preview.to_key}</span>
            {preview.memory_type && (
              <>
                {" "}
                as <span className="font-mono">{preview.memory_type}</span>
              </>
            )}
            {preview.redirected || redirect ? (
              <>
                {" "}
                and leave <span className="font-mono">{preview.from_key}</span> redirecting to it.
              </>
            ) : (
              <>
                {" "}
                and delete <span className="font-mono">{preview.from_key}</span>.
              </>
            )}
          </div>
          {preview.value_preview && (
            <pre className="text-xs font-mono whitespace-pre-wrap break-words text-text-muted max-h-32 overflow-y-auto">
              {preview.value_preview}
            </pre>
          )}
          {preview.advisories.length > 0 && (
            <ul className="text-xs text-warn list-disc pl-4">
              {preview.advisories.map((a, i) => (
                <li key={i}>{a}</li>
              ))}
            </ul>
          )}
        </div>
      )}
      {/* Click UI order: secondary actions first, the primary last, right-aligned. */}
      <div className="flex flex-wrap items-center justify-end gap-2">
        <Button type="secondary" htmlType="button" onClick={onCancel}>
          Cancel
        </Button>
        <Button
          type="secondary"
          htmlType="button"
          onClick={() => void call(true)}
          disabled={!valid || busy === "rename"}
          loading={busy === "preview"}
        >
          Preview
        </Button>
        <Button
          type="primary"
          htmlType="button"
          onClick={() => void call(false)}
          disabled={!valid || busy === "preview"}
          loading={busy === "rename"}
        >
          Rename
        </Button>
      </div>
    </section>
  );
}

const LIFECYCLE: Record<string, { state: BadgeState; text: string; about: string }> = {
  pinned: {
    state: "info",
    text: "Pinned · authoritative",
    about:
      "Pinned memories block conflicting writes from non-pinned candidates. Edit the pinned row explicitly to change the value.",
  },
  conflicted: {
    state: "warning",
    text: "Conflicted",
    about: "This memory disagrees with one or more peers. Resolve via the Review queue.",
  },
  duplicate: {
    state: "neutral",
    text: "Duplicate",
    about: "Exact-text duplicate of an older row. Kept for audit; the original is canonical.",
  },
  superseded: {
    state: "neutral",
    text: "Superseded",
    about: SUPERSEDED_ABOUT,
  },
  tombstoned: {
    state: "danger",
    text: "Deleted",
    about: "Tombstoned. Searchable history is preserved for 14 days before TTL hard-delete.",
  },
  rejected: {
    state: "danger",
    text: "Rejected",
    about: "The write-time LLM judge rejected this candidate. It never became active.",
  },
};

/** Lifecycle-state badge for the Inspector header, with what the state means on an info
 *  button beside it. */
function LifecycleBadge({ status, pinned }: { status?: string; pinned: boolean }) {
  // 'active' is the default — only badge it when also pinned.
  const key = !status || status === "active" ? (pinned ? "pinned" : "") : status;
  if (!key) return null;
  const info = LIFECYCLE[key];
  if (!info) return <Badge size="sm" state="neutral" text={key} />;
  return (
    <span className="inline-flex items-center gap-0.5">
      <Badge size="sm" state={info.state} text={info.text} />
      <IconButton icon="info-in-circle" size="sm" label={`About ${info.text.toLowerCase()}`} tooltip={info.about} />
    </span>
  );
}

/** The Undecided badge for the Inspector header (the server's `stage`), with what it means
 *  and how to decide it on an info button beside it. */
function UndecidedBadge() {
  return (
    <span className="inline-flex items-center gap-0.5">
      <Badge size="sm" state="neutral" text="Undecided" />
      <IconButton icon="info-in-circle" size="sm" label="About undecided" tooltip={UNDECIDED_TIP} />
    </span>
  );
}

/** What an apply everywhere that wrote nothing says, by the answer's reason. */
const APPLY_EVERYWHERE_REASONS: Partial<Record<string, string>> = {
  not_scoped: "This memory already applies everywhere.",
  nothing_to_undo: "Nothing to undo: the memory's last change was not an apply everywhere.",
  history_behind: "The memory's history is not caught up yet; try again in a few seconds.",
};

/** What a refused apply everywhere says, or null for an error the toast words itself. */
function applyEverywhereRefusal(e: unknown): string | null {
  if (!(e instanceof ApiError)) return null;
  if (e.status === 404) return "Apply everywhere is not on this server yet; try again after the upgrade.";
  if (e.status !== 409) return null;
  if (e.code === "PRECONDITION_FAILED") return "This memory changed since it was read; reload it.";
  if (e.code === "PINNED_CONFLICT")
    return "A pinned memory says otherwise. Edit or unpin it first, then apply everywhere.";
  if (e.code === "EXPIRED") return "This memory has expired; nothing was changed.";
  return `Not changed: ${e.serverMessage || e.message}`;
}

/** One More-menu item: `reason` is why the caller's role cannot use it, if it cannot. */
interface MoreItem {
  label: string;
  icon: IconName;
  onSelect: () => void;
  reason?: string | null;
  danger?: boolean;
}

/** A menu item's icon and label. Not Dropdown.Item's `icon`: Click UI names that svg
 *  after the icon, so the item's spoken name would carry it (as in layout/Header.tsx). */
function MenuLabel({ icon, children }: { icon: IconName; children: React.ReactNode }) {
  return (
    <span className="inline-flex items-center gap-2">
      <Icon name={icon} size="sm" aria-hidden="true" />
      {children}
    </span>
  );
}

/** The history focus key of an entity chip: Back from the Graph focuses it again. */
function entityFocusKey(entity: string): string {
  return `entity:${entity}`;
}

// `memory.related` is asked for this many rows to count the memories that share an entity.
const MENTION_READ = 100;
const POPOVER_LIST = 5;

/**
 * An entity on the memory. A plain click opens a popover in the drawer (reading it keeps
 * the person where they are): the memories that also mention it, which swap the drawer in
 * place, its first neighbours, and "Open in Graph". The chip stays an anchor to the walk,
 * so a cmd- or ctrl-click opens the Graph in a new tab. The popover takes the focus to its
 * first link; Escape closes it and gives the focus back to the chip, the drawer open.
 */
function EntityChip({
  entity,
  identity,
  readMentions,
  onInspect,
  onWalk,
}: {
  entity: string;
  identity: Identity;
  readMentions: () => Promise<RelatedMemoryRow[]>;
  onInspect: (key: string) => void;
  onWalk: (entity: string) => void;
}) {
  const [open, setOpen] = useState(false);
  const chipRef = useRef<HTMLAnchorElement | null>(null);
  // A pick that leaves the chip (a memory link, Open in Graph) does not hand focus back.
  const leaving = useRef(false);
  const leave = (go: () => void) => {
    leaving.current = true;
    setOpen(false);
    go();
  };
  // An entity of a memory read in another namespace than the page's: the anchor names that
  // namespace, so a new tab walks its graph, and the popover offers no walk in this tab,
  // whose Graph shows the page's.
  const pageNamespace = useStore((s) => s.identity?.namespace);
  const elsewhere = !!pageNamespace && identity.namespace !== pageNamespace;
  return (
    <AnchoredPopover
      open={open}
      onOpenChange={setOpen}
      anchor={
        <a
          ref={chipRef}
          href={graphSeedHref(entity, elsewhere ? identity.namespace : undefined)}
          data-focus-key={entityFocusKey(entity)}
          aria-label={`Entity ${entity}`}
          aria-haspopup="dialog"
          aria-expanded={open}
          onClick={(e) => {
            if (isModifiedClick(e)) return;
            e.preventDefault();
            leaving.current = false;
            setOpen((v) => !v);
          }}
          className={`${CHIP_OUTLINE_CLASS} no-underline transition-colors`}
        >
          <Icon name="share-network" size="xs" aria-hidden="true" />
          {entity}
        </a>
      }
      aria-label={`Entity ${entity}`}
      // The summary takes the focus and hands it to its first link once the links have
      // loaded (Radix would focus the one link drawn before they arrive).
      onOpenAutoFocus={(e) => {
        e.preventDefault();
        if (e.currentTarget instanceof HTMLElement)
          e.currentTarget.querySelector<HTMLElement>("[data-entity-summary]")?.focus();
      }}
      onCloseAutoFocus={(e) => {
        e.preventDefault();
        if (!leaving.current) chipRef.current?.focus();
      }}
    >
      {open && (
        <EntitySummary
          entity={entity}
          identity={identity}
          readMentions={readMentions}
          onInspect={(key) => leave(() => onInspect(key))}
          onWalk={elsewhere ? undefined : () => leave(() => onWalk(entity))}
          elsewhere={elsewhere}
          onLeave={leave}
        />
      )}
    </AnchoredPopover>
  );
}

/** The popover's body: what the entity is and where else it appears. Reads when opened —
 *  the memory's `memory.related` rows (read once per memory, kept to the ones sharing
 *  this entity), one hop of `facts.related` and the entity's identity (`EntityChipIdentity`). */
function EntitySummary({
  entity,
  identity,
  readMentions,
  onInspect,
  onWalk,
  elsewhere,
  onLeave,
}: {
  entity: string;
  identity: Identity;
  readMentions: () => Promise<RelatedMemoryRow[]>;
  onInspect: (key: string) => void;
  /** Absent for an entity read in another namespace than the page's: no walk is offered. */
  onWalk?: () => void;
  elsewhere: boolean;
  onLeave: (go: () => void) => void;
}) {
  const [mentions, setMentions] = useState<{ keys: string[]; capped: boolean } | null | { failed: string }>(null);
  const [neighbours, setNeighbours] = useState<string[] | null | { failed: string }>(null);
  const rootRef = useRef<HTMLDivElement | null>(null);
  // The focus moves to the first link once the mentions are in, unless the person has
  // already moved it.
  useEffect(() => {
    const root = rootRef.current;
    if (mentions && root && document.activeElement === root) root.querySelector<HTMLElement>("button, a")?.focus();
  }, [mentions]);
  useEffect(() => {
    let live = true;
    const want = entity.toLowerCase();
    readMentions()
      .then((rows) => {
        if (!live) return;
        const keys = rows
          .filter((row) => row.shared_entities.some((e) => e.toLowerCase() === want))
          .map((row) => row.memory_key);
        setMentions({ keys, capped: rows.length >= MENTION_READ });
      })
      .catch((e: unknown) => {
        // A failed read says so: "mentioned only in this memory" would be a claim.
        if (live) setMentions({ failed: errorLine(e, { read: true }) });
      });
    relatedFacts({ org: identity.org, namespace: identity.namespace }, want, { top_k: POPOVER_LIST })
      .then((r) => {
        if (live) setNeighbours((r.related || []).map((n) => n.entity).slice(0, POPOVER_LIST));
      })
      .catch((e: unknown) => {
        if (live) setNeighbours({ failed: errorLine(e, { read: true }) });
      });
    return () => {
      live = false;
    };
  }, [entity, identity, readMentions]);

  // This memory mentions it too.
  const total = mentions && "keys" in mentions ? mentions.keys.length + 1 : 0;
  return (
    <div ref={rootRef} tabIndex={-1} className="space-y-3 text-sm" data-entity-summary="" data-testid="entity-popover">
      <div>
        <div className="font-medium text-text break-words">{entity}</div>
        <div className="text-xs text-text-muted">Entity</div>
      </div>
      <section aria-label="Memories that mention it">
        {mentions === null ? (
          <Loading layout="inline" label="Loading memories" />
        ) : "failed" in mentions ? (
          <div role="alert" className="text-xs text-text-muted">
            Couldn't load the memories that mention it: {mentions.failed}
          </div>
        ) : (
          <>
            <div className="text-xs text-text-muted mb-1">
              {/* A cut-off read (rows ranked by all the entities they share) may miss rows
                  that share only this one: it says "at least", never "only". */}
              {mentions.capped
                ? `Mentioned in at least ${total} ${total === 1 ? "memory" : "memories"}`
                : total === 1
                  ? "Mentioned only in this memory"
                  : `Mentioned in ${total} memories`}
            </div>
            {mentions.keys.length > 0 && (
              <ul className="space-y-1">
                {mentions.keys.slice(0, POPOVER_LIST).map((key) => (
                  <li key={key} className="min-w-0">
                    <Link
                      component="button"
                      type="button"
                      size="sm"
                      onClick={() => onInspect(key)}
                      className="max-w-full font-mono text-left break-all"
                    >
                      {key}
                    </Link>
                  </li>
                ))}
              </ul>
            )}
          </>
        )}
      </section>
      <section aria-label="Neighbours">
        <div className="text-xs text-text-muted mb-1">Neighbours</div>
        {neighbours === null ? (
          <Loading layout="inline" label="Loading neighbours" />
        ) : "failed" in neighbours ? (
          <div role="alert" className="text-xs text-text-muted">
            Couldn't load neighbours: {neighbours.failed}
          </div>
        ) : neighbours.length === 0 ? (
          <div className="text-xs text-text-muted">None recorded</div>
        ) : (
          <ul className="flex flex-wrap gap-x-3 gap-y-1 text-xs text-text">
            {neighbours.map((n) => (
              <li key={n} className="break-all">
                {n}
              </li>
            ))}
          </ul>
        )}
      </section>
      {/* After the mentions: the popover's first link stays the first memory. */}
      <EntityChipIdentity
        entity={entity}
        scope={{ org: identity.org, namespace: identity.namespace }}
        elsewhere={elsewhere}
        onLeave={onLeave}
      />
      <div className="border-t border-border pt-2">
        {onWalk ? (
          <Link
            href={graphSeedHref(entity)}
            size="sm"
            onClick={(e: React.MouseEvent) => {
              if (isModifiedClick(e)) return;
              e.preventDefault();
              onWalk();
            }}
          >
            Open in Graph
            <Icon name="arrow-right" size="sm" aria-hidden="true" />
          </Link>
        ) : (
          <p className="text-xs text-text-muted">{`Read in ${identity.namespace}: switch to it to walk its graph.`}</p>
        )}
      </div>
    </div>
  );
}
