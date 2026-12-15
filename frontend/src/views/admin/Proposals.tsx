import { useCallback, useEffect, useId, useLayoutEffect, useMemo, useRef, useState, type ReactNode } from "react";
import { Badge } from "@clickhouse/click-ui/Badge";
import { Button } from "@clickhouse/click-ui/Button";
import { ButtonGroup } from "@clickhouse/click-ui/ButtonGroup";
import { Checkbox } from "@clickhouse/click-ui/Checkbox";
import { Link } from "@clickhouse/click-ui/Link";
import { Switch } from "@clickhouse/click-ui/Switch";
import { Table } from "@clickhouse/click-ui/Table";
import { TextAreaField } from "@clickhouse/click-ui/TextAreaField";
import {
  decideProposals,
  getMemoryById,
  getNamespace,
  isSingleUser,
  listProposals,
  type MemoryProposal,
  type MemoryById,
  type ProposalDecision,
  type ProposalOrder,
  type ReplacedMemory,
  type Scope,
} from "../../api";
import { type CuratorRequest, curatorStatus, type OpinionOnProposal, opinionsByProposal } from "../../api/curator";
import { setViewParam, urlParam, useIdentity, useStore } from "../../lib/state";
import { useNamespaceRoleRead } from "../../lib/namespaceRole";
import { callReason, roleReason } from "../../lib/callReason";
import { useAbortableEffect } from "../../lib/hooks";
import { openButtonRows, useRowNav } from "../../lib/useRowNav";
import { useRowSelection } from "../../lib/useRowSelection";
import { useLastPageFocus } from "../../lib/useLastPageFocus";
import { actorKind } from "../../lib/tasks";
import { actorName } from "../../lib/grantSubject";
import { CITATIONS_NOT_FOUND, citationsMissed } from "../../lib/citationReasons";
import { toast, toastError } from "../../components/Toast";
import { AgentBadge, NameBadge } from "../../components/AgentBadge";
import { CopyButton } from "../../components/CopyButton";
import { Alert } from "../../components/ui/Alert";
import { BusyButton } from "../../components/ui/BusyButton";
import { Chip } from "../../components/ui/Chip";
import { ListState } from "../../components/ui/ListState";
import { ListTime } from "../../components/ui/ListTime";
import { ListToolbar } from "../../components/ui/ListToolbar";
import { MetaList, MetaRow } from "../../components/ui/Meta";
import { TipTarget } from "../../components/ui/TipTarget";
import { Unavailable } from "../../components/ui/Unavailable";
import { Modal, ModalFooter } from "../../components/ui/Modal";
import { TableSkeleton } from "../../components/Skeleton";
import { ProposalChecks, requiredHold } from "../../components/SuiteChecksPanel";
import type { SuiteResults } from "../../api/suiteResults";
import { ChecksCell, checksUnread, hasChecksColumn, withChecksHeader } from "./ProposalChecksCell";
import { ProposalCitations, ReviewCitations, readCitations, type CitationRead } from "./ProposalCitations";
import { OPINIONS_MAX, OPINIONS_OVER, ProposalOpinionsRequest } from "./ProposalOpinionsRequest";
import { counted, ProposalOpinionsState } from "./ProposalOpinionsState";
import { ProposalSameText } from "./ProposalSameText";
import { ProposalSourceRow } from "./ProposalSource";

const HEADERS = [
  { label: "Fact" },
  { label: "Agent", width: "160px" },
  { label: "Proposed by", width: "150px" },
  { label: "Graded runs", width: "200px" },
  { label: "Written", width: "110px" },
];
// For a caller who can decide: the rows lead with their checkbox.
const SELECT_HEADERS = [{ label: <span className="sr-only">Select</span>, width: "40px" }, ...HEADERS];

// The list serves neither the text nor the hash of a sensitive row.
const SENSITIVE_ALONE = "Sensitive proposals are decided one at a time.";
// The server passes a sensitive row over, so its review opens no request for it.
const SENSITIVE_UNASKED = "A sensitive proposal is not sent to a model.";
// A decision takes one pending row per key and call.
const ONE_PER_BATCH = "More than one proposal holds this key; a batch takes one of them.";
// Among several pending rows of a key the server names one by the hash the list serves,
// and a review and an acceptance send the hash of the full read.
const HASH_LISTED_ELSEWHERE =
  "Another pending proposal of this key holds this text, so a decision cannot name this one.";
// The tab cannot tell a value whose two hashes differ from a list read before the text
// changed, so the words ask for a fresh list first.
const HASH_NOT_LISTED =
  "This text does not match the list. Refresh the list; if it still differs, reject it from its checkbox, or decide it once it is the key's only proposal.";

// The server keeps at most this much of a rejection's reason.
const REASON_MAX = 512;
// The dashboard offers no reopen; the server's reopen decision brings a rejected fact back.
const NO_UNDO = "This tab cannot undo a rejection: an API call puts a rejected fact back in the queue.";

/** The most proposals one acceptance takes: each is read and shown whole before it is sent. */
const ACCEPT_MAX = 20;
const ACCEPT_OVER = `Accept at most ${ACCEPT_MAX} proposals at a time: each is shown in full.`;

const ADVICE_TEXT = { accept: "Ready to accept", reject: "Suggest rejecting" } as const;

/** The ends of the queue the list can start from. */
const ORDERS: { value: ProposalOrder; label: string }[] = [
  { value: "newest", label: "Newest first" },
  { value: "oldest", label: "Oldest first" },
];
// A server a release behind lists the newest first whatever order it is asked for.
const ORDER_IGNORED = "Oldest first is not available on this deployment yet.";
// A server a release behind answers its first page again for a cursor.
const CURSOR_IGNORED = "More proposals wait. This deployment lists only the first page for now.";

// The Mine switch lists only the session memories waiting for the caller's review.
const MINE_LABEL = "Waiting for my review";
const MINE_EMPTY = "No memories from your sessions are waiting for review";
// A server a release behind lists every proposal whatever `mine` says.
const MINE_IGNORED = "Waiting for my review is not available on this deployment yet.";
// The tooltip of a Keep that records the caller as the memory's reviewer, where the
// namespace is the caller's own.
const KEEP_ATTESTS =
  "Keeping it here records you as its reviewer, so views of verified memories include it. A keep through your coding agent does not.";
// What a review and a keep plan say of a session memory whose keep records its text as the
// person's decision, where the namespace is the caller's own.
const KEEP_DECIDES = "Keeping this records it as your decision.";

/** The words of each decision: under Mine those of memories, which a person keeps or
 *  drops, else the panel's own. `done` is what a toast and a plan's result say. */
const DECISION_WORDS = {
  all: {
    accept: { verb: "Accept", done: "Accepted", plan: "Read each complete fact before accepting." },
    reject: { verb: "Reject", done: "Rejected", plan: "Each proposal is rejected as the list shows it." },
  },
  mine: {
    accept: { verb: "Keep", done: "Kept", plan: "Read each complete memory before keeping it." },
    reject: { verb: "Drop", done: "Dropped", plan: "Each memory is dropped as the list shows it." },
  },
} as const;

// The most proposals one read of the model's opinions names (`curator.status`).
const OPINION_IDS_MAX = 100;
// No request for opinions read yet, or none in the namespace.
const NO_REQUEST = { row: null, failure: null };

/** The complete row of a proposal once it is read, and why it cannot be shown. */
interface Read {
  row?: MemoryById;
  error?: string;
}

/** The proposal under review and its read. */
interface Review extends Read {
  proposal: MemoryProposal;
  /** The proposal's own citation check, read by key; absent until that read answers. */
  citations?: CitationRead;
}

/** A decision on the selected rows, as the list held them when its plan opened, and every
 *  row the list held then. */
interface Batch {
  decision: "accept" | "reject";
  proposals: MemoryProposal[];
  rows: MemoryProposal[];
}

/** Why a decision sent with `sha`, the hash it would send for `proposal`, cannot name it
 *  while another row of `rows` holds its key; null where it can. Among several pending rows
 *  of a key the server names one by the hash the list serves: a hash another row lists
 *  names that row, or neither, and a hash no pending row stores names none. A pending row
 *  the list does not hold can still match. */
function hashMiss(rows: MemoryProposal[], proposal: MemoryProposal, sha: string | undefined): string | null {
  const others = rows.filter((p) => p.memory_id !== proposal.memory_id && p.memory_key === proposal.memory_key);
  if (!sha || others.length === 0) return null;
  if (others.some((p) => p.content_sha256 === sha)) return HASH_LISTED_ELSEWHERE;
  // The list serves no hash for a sensitive row, so its own hash is not compared: a read
  // whose hash is not the stored one answers `changed`.
  return proposal.content_sha256 && proposal.content_sha256 !== sha ? HASH_NOT_LISTED : null;
}

/** The read behind a review and behind each text of an acceptance: the complete row of
 *  `proposal`, whose hash goes with the decision on the text it served. */
async function readProposal(scope: Scope, proposal: MemoryProposal): Promise<Read> {
  try {
    const row = await getMemoryById(scope.org, proposal.memory_id);
    const gone =
      !row.found || row.namespace !== scope.namespace || row.memory_key !== proposal.memory_key || !row.content_sha256;
    return { row, error: gone ? "This proposal is no longer available. Refresh the list." : undefined };
  } catch {
    return { error: "Could not read the full proposal. Close and try again." };
  }
}

/** Whether `proposal` is a session memory waiting for its writer's review: one the session
 *  capture extracted. The listing serves no session id, so the class the server stamped
 *  stands for it. */
function isCapture(proposal: MemoryProposal): boolean {
  return proposal.source?.source_class === "extracted";
}

/** Whether its writer keeps `proposal` with no other reviewer: a session memory where the
 *  namespace is the caller's own. There the hint that another administrator accepts a
 *  reviewer's own proposal does not hold. */
function writerKeeps(proposal: MemoryProposal, own: boolean): boolean {
  return own && isCapture(proposal);
}

/** Whether keeping `proposal` records its text as the keeper's decision: a session memory
 *  where the namespace is the caller's own, which the assistant alone said or nobody decided.
 *  Such a keep drops `decision:proposed` and adds the user to who said it. */
function keepDecides(proposal: MemoryProposal, own: boolean): boolean {
  return writerKeeps(proposal, own) && (proposal.stage === "undecided" || proposal.said_by === "assistant");
}

/** Two legends as one, each part once, in the order first met. A legend joins its parts
 *  with "; " and ends with a period; "" has none. */
function joinLegends(held: string, more: string): string {
  const parts = (legend: string) => (legend ? legend.replace(/\.$/, "").split("; ") : []);
  const all = [...new Set([...parts(held), ...parts(more)])];
  return all.length > 0 ? `${all.join("; ")}.` : "";
}

/** Whether `actor` (`human:<subject>` or `process:<subject>`) names the reader `subject`.
 *  A hint only: the server knows the reader's linked identities and decides. */
function proposedBy(actor: string, subject: string): boolean {
  return subject !== "" && actor.replace(/^(human|process):/, "").toLowerCase() === subject.toLowerCase();
}

/** How many memories accepting `proposal` flags as conflicting beside it. A server a release
 *  behind sends no count, and its `conflict_with` stands for it. */
function flaggedTotal(proposal: MemoryProposal): number {
  return proposal.flagged_total ?? (proposal.conflict_with ?? []).length;
}

/** Facts on trial (written with `proposed=true`) and how the runs that relied on each
 *  went: a row's key opens its review, which accepts it to serve it by default or rejects
 *  it to retire it. The address names the proposal under review (`?key=`). The toolbar's
 *  toggle lists the newest or the oldest end of the queue, and Load more under the table
 *  reads the page after the rows listed. A caller who can decide ticks rows and rejects or
 *  accepts them in one batch, from a plan that shows what is sent. The Mine switch lists only
 *  the session memories waiting for the caller's review, which it keeps or drops; it is on
 *  when the panel opens where the namespace is the caller's own, and for a writer elsewhere. */
export function ProposalsPanel() {
  const identity = useIdentity();
  const scope = { org: identity.org, namespace: identity.namespace };
  const [rows, setRows] = useState<MemoryProposal[] | null>(null);
  // The first answer's count of the queue; once Load more reaches the end, the rows read.
  const [total, setTotal] = useState(0);
  // The cursor of the page after the rows listed; "" when the queue ended.
  const [cursor, setCursor] = useState("");
  // A Load more answer came from a server that ignored the cursor.
  const [cursorIgnored, setCursorIgnored] = useState(false);
  const [loadingMore, setLoadingMore] = useState(false);
  // Aborts what Load more read for the rows listed, each page and its opinions: the next
  // first page abandons them all.
  const moreRead = useRef<AbortController | null>(null);
  // Whether the list answer says the server could not read the suite checks.
  const [unreadChecks, setUnreadChecks] = useState(false);
  // What the labels on the rows listed mean, in the server's words: the first page's legend,
  // joined with each page's Load more appends.
  const [legend, setLegend] = useState("");
  const panel = useRef<HTMLDivElement>(null);
  const [error, setError] = useState<unknown>(null);
  const [reload, setReload] = useState(0);
  const [busy, setBusy] = useState(false);
  const [review, setReview] = useState<Review | null>(null);
  // What the review's Suite checks panel read, and the content hash it read it for.
  const [checksRead, setChecksRead] = useState<{ results: SuiteResults | null; sha: string } | null>(null);
  // The key under review as of the latest render, for a read that answers after it opened.
  const reviewKey = useRef<string | null>(null);
  reviewKey.current = review?.proposal.memory_key ?? null;
  const [reason, setReason] = useState("");
  // What a key in the address opened instead of a review.
  const [notice, setNotice] = useState<string | null>(null);
  const reasonHint = useId();
  const whoami = useStore((s) => s.whoami);
  const subject = whoami?.subject ?? "";
  const roleRead = useNamespaceRoleRead(identity.namespace);

  // Whether the namespace is the caller's own (namespace.get `own`): null until the one
  // read the panel makes when it opens answers. A failed read counts as not own.
  const [own, setOwn] = useState<boolean | null>(null);
  useAbortableEffect(
    (signal, live) => {
      getNamespace(scope, { signal })
        .then((info) => live() && setOwn(info?.own === true))
        .catch(() => live() && setOwn(false));
    },
    [identity.org, identity.namespace],
  );

  // The Mine switch is offered where the namespace is the caller's own, whatever the role,
  // and to a writer elsewhere, and it is on until the person turns it off. Null until the
  // role and `own` are read: the list waits for it, so it is read once.
  const offersMine = own === null || roleRead.loading ? null : own || roleRead.role === "writer";
  // The person's choice, kept while the panel is open; null until they flip the switch.
  const [mineChoice, setMineChoice] = useState<boolean | null>(null);
  const mine = offersMine === null ? null : offersMine && (mineChoice ?? true);
  // A server a release behind ignored `mine`: the switch went off. The next flip clears it.
  const [mineIgnored, setMineIgnored] = useState(false);
  const words = DECISION_WORDS[mine ? "mine" : "all"];

  // Accept and Reject stay in view for a role that cannot decide, with the role it needs.
  // In a namespace that is the caller's own a writer keeps and drops the session memories
  // it wrote, and the server leaves any other row undecided (`not_writer`); elsewhere only
  // an administrator decides.
  const decideReason = own
    ? callReason("memory.proposal_decide", roleRead, whoami, identity.namespace)
    : roleReason("admin", roleRead, whoami, identity.namespace);

  // A person accepts: signed in and no service account, or with sign-in off the single
  // user of a server only this machine reaches, who has no second person to wait for. In a
  // namespace that is the caller's own, any signed-in writer keeps the session memories it
  // wrote, a service account included.
  const signedOut = whoami?.authenticated === false;
  const person = signedOut ? isSingleUser() : !!whoami?.subject && whoami.is_service_account === false;
  const keeps = person || (own === true && whoami?.authenticated === true);
  const acceptReason = decideReason ?? (keeps ? null : "Acceptance needs an authenticated human administrator.");
  // A Keep that records the caller as the memory's reviewer where the namespace is the
  // caller's own: every keep of the single user with sign-in off, and an administrator's
  // keep of a session memory another writer captured. A writer's keep of its own session
  // memory records no reviewer.
  const keepAttests = (p: MemoryProposal) =>
    own === true &&
    person &&
    (signedOut || (roleRead.role === "admin" && isCapture(p) && !proposedBy(p.actor ?? "", subject)));

  // Closing a review returns the focus to the row's key (the Modal's opener); after a
  // decision, or with no row behind it (the address opened it), the panel takes it.
  const focusPanel = useRef(false);

  // Counts the reviews opened. A read lands only on the review of its own opening: a row
  // closed and opened again is the same object, so the proposal does not tell them apart.
  const openings = useRef(0);
  const openReview = async (proposal: MemoryProposal, fromAddress = false) => {
    const opening = ++openings.current;
    const land = (read: Partial<Review>) =>
      setReview((current) => (current && openings.current === opening ? { ...current, ...read } : current));
    focusPanel.current = fromAddress;
    setNotice(null);
    setReason("");
    // What the review before this one read holds no accept here: this review's own panel
    // reports again when it is drawn.
    setChecksRead(null);
    // The read by key that found a proposal for the address answered its own check.
    setReview({ proposal, citations: fromAddress ? proposal.citation_check : undefined });
    setViewParam("key", proposal.memory_key);
    // A list row's check is its page's, so a row that cites reads its own beside its text.
    if (!fromAddress && proposal.citation_check)
      void readCitations(scope, proposal).then((citations) => land({ citations }));
    land(await readProposal(scope, proposal));
  };
  const closeReview = () => {
    setReview(null);
    setViewParam("key", null);
  };

  // The end of the queue the toggle asks for, and the end the rows on screen came from.
  const [order, setOrder] = useState<ProposalOrder>("newest");
  const [listed, setListed] = useState<ProposalOrder>("newest");
  // Says why the toggle went back to the newest; the next choice clears it.
  const [orderIgnored, setOrderIgnored] = useState(false);
  const reorder = (next: ProposalOrder) => {
    setOrderIgnored(false);
    setOrder(next);
  };

  // What the deployment's model answered about the rows listed, by proposal: one read
  // beside each page's, for a role that reaches the curator's report. Any other role makes
  // no call. The lines on screen stay until the read answers, so a row changes height once
  // when the list is read again, and a read that fails changes none of them.
  const readsOpinions = callReason("curator.status", roleRead, whoami, identity.namespace) === null;
  const [opinions, setOpinions] = useState<Map<string, OpinionOnProposal>>(new Map());
  // The namespace's newest request for opinions, which the same read answers, and what a
  // read of the opinions first failed with since the line was clear: null when none
  // failed, or once every row listed was read again after it. Counting up `opinionsRead`
  // makes the reads again.
  const [request, setRequest] = useState<{ row: CuratorRequest | null; failure: unknown }>(NO_REQUEST);
  const [opinionsRead, setOpinionsRead] = useState(0);
  // The opinion reads that failed so far: a pass takes the failure off the line only when
  // none failed while it was out, the read after Load more included.
  const failedReads = useRef(0);
  // The opinion reads asked so far, and per row the number of the read whose answer it
  // shows: the read after Load more and a read of every row listed can name the same row
  // while both are out.
  const readsAsked = useRef(0);
  const shownRead = useRef(new Map<string, number>());
  // Reads the opinions on `page`'s rows. The read that `leads` is the one whose request the
  // line shows: no other sets it, so the poll does not stop on a read that named other
  // rows. A read that fails, whichever it was, keeps what its rows held and puts its
  // failure on the line, which offers Retry; no read that answers takes it off by itself.
  // Answers what the read found of the request: "open" while it is queued or running,
  // which stores no opinion before it ends, "ended" otherwise, and null when the read did
  // not answer.
  const readOpinions = (
    page: MemoryProposal[],
    signal: AbortSignal,
    leads: boolean,
  ): Promise<"open" | "ended" | null> => {
    const ids = page.map((p) => p.memory_id).slice(0, OPINION_IDS_MAX);
    if (!readsOpinions || ids.length === 0) return Promise.resolve(null);
    const asked = ++readsAsked.current;
    // The page's rows take what this read answers; the rows of other pages keep theirs,
    // and so does a row that shows the answer of a read asked after this one.
    const land = (read: Map<string, OpinionOnProposal>) => {
      const shown = shownRead.current;
      const newer = new Set(ids.filter((id) => (shown.get(id) ?? 0) > asked));
      for (const id of ids) if (!newer.has(id)) shown.set(id, asked);
      setOpinions((held) => {
        const next = new Map(held);
        for (const id of ids) if (!newer.has(id)) next.delete(id);
        for (const [id, opinion] of read) if (!newer.has(id)) next.set(id, opinion);
        return next;
      });
    };
    return curatorStatus(scope, { limit: 1, sections: ["opinions"], memoryIds: ids, signal })
      .then((r) => {
        if (signal.aborted) return null;
        land(opinionsByProposal(r));
        const row = r.opinions?.request ?? null;
        if (leads) setRequest((held) => ({ ...held, row }));
        return row?.state === "queued" || row?.state === "running" ? "open" : "ended";
      })
      .catch((failure: unknown) => {
        // The first failure since the line was clear stays: each answer has its own
        // request id, and a line that changed at every tick would be announced at each.
        if (signal.aborted) return null;
        failedReads.current += 1;
        setRequest((held) => ({ ...held, failure: held.failure ?? failure }));
        return null;
      });
  };

  // A decision holds every row until the list is read again.
  const [reading, setReading] = useState(false);
  // The first page: a change of order, a decision and Retry read it again, which drops the
  // rows Load more appended and the cursor.
  const [firstPage, setFirstPage] = useState<MemoryProposal[] | null>(null);
  useAbortableEffect(
    (signal, live) => {
      // Not before the Mine switch has its default: the list is read once, under it.
      if (mine === null) return;
      setError(null);
      setReading(true);
      moreRead.current?.abort();
      moreRead.current = null;
      setLoadingMore(false);
      listProposals(scope, { order, mine, signal })
        .then((r) => {
          if (!live()) return;
          // A server a release behind names the order among the inputs it ignored and lists
          // the newest first: the toggle goes back, and the read that starts brings the rows.
          if (order === "oldest" && r.ignored_args?.includes("order")) {
            setOrderIgnored(true);
            setOrder("newest");
            return;
          }
          // The same for `mine`, with every proposal listed: the switch goes off.
          if (mine && r.ignored_args?.includes("mine")) {
            setMineIgnored(true);
            setMineChoice(false);
            return;
          }
          setRows(r.proposals);
          setFirstPage(r.proposals);
          setTotal(r.total);
          setCursor(r.next_cursor ?? "");
          setCursorIgnored(false);
          setUnreadChecks(checksUnread(r.degraded));
          setLegend(r.legend ?? "");
          setListed(order);
        })
        .catch((e) => live() && setError(e))
        .finally(() => live() && setReading(false));
    },
    [identity.org, identity.namespace, reload, order, mine],
  );

  // The opinions of the first rows listed, in the one read an open request is polled
  // with. Once that read finds no request queued or running, the rows after it are read
  // too, so a request's opinions reach the rows Load more added. After a read that failed
  // they are read under an open request as well: Retry and the next tick read every row
  // listed, and the failure comes off the line once all of those reads answered and no
  // other read failed meanwhile. A first page with no row, and a role that reads none,
  // hold no line and no request.
  useAbortableEffect(
    (signal) => {
      if (!readsOpinions || !firstPage?.length) {
        setRequest(NO_REQUEST);
        shownRead.current.clear();
        return void setOpinions(new Map());
      }
      const all = rows ?? firstPage;
      // As of this run, and no dependency: a failure must not start a read by itself.
      const again = request.failure != null;
      const failedBefore = failedReads.current;
      void readOpinions(all.slice(0, OPINION_IDS_MAX), signal, true).then(async (found) => {
        if (found === null || (found === "open" && !again)) return;
        const later: ReturnType<typeof readOpinions>[] = [];
        for (let at = OPINION_IDS_MAX; at < all.length; at += OPINION_IDS_MAX)
          later.push(readOpinions(all.slice(at, at + OPINION_IDS_MAX), signal, false));
        await Promise.all(later);
        // Every row listed when this run began answered and no other read failed meanwhile:
        // the failure comes off the line. A run that began with none leaves the line alone,
        // so it hides no failure of a read made beside it.
        if (again && failedReads.current === failedBefore && !signal.aborted)
          setRequest((held) => ({ ...held, failure: null }));
      });
    },
    [firstPage, readsOpinions, opinionsRead],
  );

  // The last page removes Load more, which held the focus: the first row it added takes it.
  const markShown = useLastPageFocus({
    loading: loadingMore,
    more: cursor !== "",
    rows: () => openButtonRows(panel.current),
    fallback: () => panel.current,
  });
  // A panel that left the page abandons the reads Load more made: none of them reads
  // opinions or reports a failure on the view shown after it.
  useEffect(() => () => moreRead.current?.abort(), []);
  // The page after the rows listed, from the end they came from. Its rows are appended; a
  // read that fails keeps the rows and the button. While the first page is read again the
  // cursor on screen is the one that read is about to replace.
  const loadMore = async () => {
    if (!cursor || loadingMore || reading) return;
    moreRead.current ??= new AbortController();
    const ctl = moreRead.current;
    markShown((rows ?? []).map((p) => p.memory_id));
    setLoadingMore(true);
    try {
      // The cursor is bound to `mine`: a flip of the switch reads the first page again, and
      // `reading` holds Load more until it has answered.
      const r = await listProposals(scope, { order: listed, mine: mine === true, cursor, signal: ctl.signal });
      if (ctl.signal.aborted) return;
      // A server a release behind names the cursor among the inputs it ignored and answers
      // its first page again: none of it is appended, and the list says it is cut.
      if (r.ignored_args?.includes("cursor")) {
        setCursor("");
        setCursorIgnored(true);
        return;
      }
      const read = (rows?.length ?? 0) + r.proposals.length;
      setRows((held) => [...(held ?? []), ...r.proposals]);
      setCursor(r.next_cursor ?? "");
      // The queue ended: its count is the rows read.
      if (!r.next_cursor) setTotal(read);
      if (checksUnread(r.degraded)) setUnreadChecks(true);
      setLegend((held) => joinLegends(held, r.legend ?? ""));
      // The line's request stays with the poll's read, which names the rows before these.
      void readOpinions(r.proposals, ctl.signal, false);
    } catch (e) {
      if (!ctl.signal.aborted) toastError("Couldn't load more proposals", e, { read: true });
    } finally {
      if (!ctl.signal.aborted) setLoadingMore(false);
    }
  };

  // The key the address names, as the panel opens and as Back or Forward lands on it.
  const [linked, setLinked] = useState(() => ({ key: urlParam("key") }));
  useEffect(() => {
    const sync = () => setLinked({ key: urlParam("key") });
    window.addEventListener("popstate", sync);
    return () => window.removeEventListener("popstate", sync);
  }, []);
  useAbortableEffect(
    (signal, live) => {
      const key = linked.key;
      if (!key) {
        // The address names no proposal, so none stays open over it.
        setNotice(null);
        setReview(null);
        return;
      }
      // A row opened or closed while this read is out rewrites the address. The answer for a
      // key the address does not name, or whose review is already open, changes nothing.
      const wanted = () => live() && urlParam("key") === key && reviewKey.current !== key;
      // One read beside the list's: the proposal may wait past the rows the list shows.
      listProposals(scope, { keys: [key], signal })
        .then((r) => {
          if (!wanted()) return;
          // Matched by key here: a server a release behind answers its whole list.
          const matches = r.proposals.filter((p) => p.memory_key === key);
          if (matches.length === 1) return void openReview(matches[0], true);
          setReview(null);
          setNotice(
            matches.length > 1
              ? `${matches.length} pending proposals hold this key, so this link opens none of them.`
              : r.ignored_args?.includes("memory_keys") && r.total > r.proposals.length
                ? `This proposal is not among the newest ${r.proposals.length} listed.`
                : "No pending proposal has this key.",
          );
        })
        // The address keeps the key, so a reload asks again.
        .catch((e) => wanted() && toastError("Couldn't open the proposal", e, { read: true }));
    },
    [identity.org, identity.namespace, linked],
  );

  // Why the review holds no decision on the text it read: the hash it would send names
  // another row of the key, or none.
  const hashReason = review && !review.error ? hashMiss(rows ?? [], review.proposal, review.row?.content_sha256) : null;

  const decide = async (decision: "accept" | "reject") => {
    if (!review?.row?.content_sha256 || hashReason) return;
    const key = review.proposal.memory_key;
    // The hash served with the text on screen goes with either decision.
    const read = { [key]: review.row.content_sha256 };
    setBusy(true);
    try {
      const r = await decideProposals(scope, [key], decision, read, reason.trim());
      const result = r.results[0];
      // A row decided from its review leaves a selection that held it.
      if (r.decided > 0) selection.drop([review.proposal.memory_id]);
      // The sidebar reads its counts again now, not at its next minute.
      useStore.setState((s) => ({ reviewDecisions: s.reviewDecisions + 1 }));
      if (r.decided === 0)
        // Not a proposal any more (rejected by the policy, or decided by someone else first),
        // or not one this caller decides here: the words of a code this build knows, else
        // the server's sentence.
        toast(
          `Not decided: ${UNDECIDED.get(result?.code ?? "") ?? (result?.reason || "it is no longer a proposal")}`,
          "info",
        );
      else {
        // What the server's check after the decision did not find among the accepted fact's
        // citations. The review closes with the decision, so the toast names the key and
        // stays until it is dismissed.
        const missed = decision === "accept" ? citationsMissed(result?.citation_check) : "";
        const conflicts = "it contradicts another fact, so it waits in Conflicts";
        if (missed) {
          const accepted = `${words.accept.done} ${key}`;
          const said = result?.status === "conflicted" ? `${accepted}; ${conflicts}.` : `${accepted}.`;
          toast(`${said} ${missed}`, "info", { stays: true });
        } else if (result?.status === "conflicted") toast(`${words.accept.done}; ${conflicts}`, "ok");
        else toast(words[decision].done, "ok");
      }
    } catch (e) {
      toastError("Decision failed", e);
      // No answer, so nothing is known to be decided: the review stays open with its text
      // and the typed reason, for another try.
      return;
    } finally {
      setBusy(false);
    }
    focusPanel.current = true;
    closeReview();
    // The decided row unmounts; focus goes to the panel, and the list is read again.
    setReading(true);
    panel.current?.focus();
    setReload((n) => n + 1);
  };
  const held = busy || reading;
  // A required suite whose results, read for the text under review, are not satisfied:
  // the server refuses that accept. Before the read answers, and when it fails, Accept
  // stays available and the server decides.
  const unmet = review?.row?.content_sha256 === checksRead?.sha ? requiredHold(checksRead?.results ?? null) : null;
  const checksReason = unmet ? `A required suite's checks are not satisfied: ${unmet}` : null;
  const rejectReason = decideReason ?? hashReason;
  const keepReason = acceptReason ?? hashReason ?? checksReason;
  const unread = !review?.row || !!review.error;

  // A batch names each row by the hash served with it, so it takes the rows the caller can
  // decide whose text and hash the list serves. Checkboxes show on the same condition; the
  // server authorizes the call whatever the page offers.
  const canDecide = decideReason === null;
  // The key of each row a batch can take, by the row's id.
  const batchKeys = useMemo(
    () =>
      new Map(
        (canDecide ? (rows ?? []) : []).filter((p) => p.sensitivity !== "high").map((p) => [p.memory_id, p.memory_key]),
      ),
    [rows, canDecide],
  );
  const batchable = useMemo(() => [...batchKeys.keys()], [batchKeys]);
  const keyOf = useCallback((id: string) => batchKeys.get(id) ?? id, [batchKeys]);
  const [batch, setBatch] = useState<Batch | null>(null);
  // Counts the plans opened: each starts with no reason typed, no text read and no result.
  const [batchNo, setBatchNo] = useState(0);
  // The selected rows a request for the model's opinions was opened on, in the list's order.
  const [asking, setAsking] = useState<string[] | null>(null);
  const askReason = callReason("curator.opinions_request", roleRead, whoami, identity.namespace);
  // A decision takes one pending row per key and call, so a batch holds one row per key.
  // Escape clears the selection only while no dialog is over the list.
  const selection = useRowSelection(batchable, {
    enabled: review === null && batch === null && asking === null,
    groupOf: keyOf,
  });
  const selected = selection.selected;
  // The line under a row's key, by its id: a sensitive row has no checkbox, and a row whose
  // key another row with a checkbox holds says a batch takes one of them. It stands whether
  // or not a row is ticked, so a tick moves no row, and it describes a checkbox that is
  // unavailable.
  const notes = useMemo(() => {
    const perKey = new Map<string, number>();
    for (const key of batchKeys.values()) perKey.set(key, (perKey.get(key) ?? 0) + 1);
    const out = new Map<string, string>();
    for (const p of canDecide ? (rows ?? []) : []) {
      if (p.sensitivity === "high") out.set(p.memory_id, SENSITIVE_ALONE);
      else if ((perKey.get(p.memory_key) ?? 0) > 1) out.set(p.memory_id, ONE_PER_BATCH);
    }
    return out;
  }, [rows, canDecide, batchKeys]);
  // A row's checkbox is unavailable while another row of its key is selected.
  const selectedKeys = useMemo(() => new Set([...selected].map(keyOf)), [selected, keyOf]);
  const untickable = (p: MemoryProposal) => !selected.has(p.memory_id) && selectedKeys.has(p.memory_key);
  const whyId = useId();
  // The bar stays over the skeleton, the rows and a failed read. An empty answer takes it
  // away, unless it holds the Mine switch, which lists the other set.
  const barShown = !!error || rows?.length !== 0 || offersMine === true;
  // What last took the focus inside the panel: once it is off the page, it left with the focus.
  const focused = useRef<Element | null>(null);
  useEffect(() => {
    const el = panel.current;
    const note = (e: FocusEvent) => {
      focused.current = e.target as Element | null;
    };
    el?.addEventListener("focusin", note);
    return () => el?.removeEventListener("focusin", note);
  }, []);
  // The selection bar leaves with its last row, and the bar that takes its place holds no
  // search; the whole bar leaves with the rows for the empty state. The focus one of their
  // controls held goes to the panel. The panel holds the whole table, so the focus must not
  // scroll it into view.
  const selecting = selected.size > 0;
  const wasSelecting = useRef(selecting);
  useLayoutEffect(() => {
    const lost = !document.activeElement || document.activeElement === document.body;
    // An empty first answer takes the bar from a page that held no focus, and gives it none.
    const taken = !barShown && focused.current?.isConnected === false;
    if (lost && ((wasSelecting.current && !selecting) || taken)) panel.current?.focus({ preventScroll: true });
    wasSelecting.current = selecting;
  }, [selecting, barShown]);
  // Retry leaves when the reads answer, after a click or a tick.
  const retryShown = !error && request.failure != null;
  useLayoutEffect(() => {
    const lost = !document.activeElement || document.activeElement === document.body;
    if (!retryShown && lost && focused.current?.isConnected === false) panel.current?.focus({ preventScroll: true });
  }, [retryShown]);
  const openBatch = (decision: Batch["decision"]) => {
    setBatch({ decision, proposals: (rows ?? []).filter((p) => selected.has(p.memory_id)), rows: rows ?? [] });
    setBatchNo((n) => n + 1);
  };
  const batchAnswered = (decided: string[]) => {
    // Decided rows leave the selection at once; the rows left pending stay selected.
    selection.drop(decided);
    useStore.setState((s) => ({ reviewDecisions: s.reviewDecisions + 1 }));
    setReading(true);
    setReload((n) => n + 1);
  };
  // The column is drawn only when a listed row has checks to show, or they could not be read.
  const checksColumn = hasChecksColumn(rows ?? [], unreadChecks);
  // The rows are one tab stop; the dialog over them owns the keys while it is open.
  const rowNav = useRowNav({
    enabled: review === null && batch === null && asking === null && (rows?.length ?? 0) > 0,
  });

  // An empty answer's state, in the bar's place, or under the bar that holds the Mine switch.
  const emptyState = mine ? (
    <ListState kind="empty" icon="check-in-circle" title={MINE_EMPTY} />
  ) : (
    <ListState
      kind="empty"
      icon="check-in-circle"
      title="No proposals"
      description="A fact an agent writes as proposed waits here until it is accepted or rejected."
    />
  );

  // One wrapper in every state, so the focus a decision gives it survives an empty answer.
  return (
    <div ref={panel} tabIndex={-1} className="outline-none">
      <Modal
        open={review !== null}
        onOpenChange={(open) => !open && !busy && closeReview()}
        title="Review proposal"
        description="Read the complete fact before deciding."
        className="w-full max-w-[720px]"
        // The reviewer starts at the facts and the text, not in the reason field.
        initialFocus="dialog"
        onCloseAutoFocus={(e) => {
          if (!focusPanel.current) return;
          focusPanel.current = false;
          e.preventDefault();
          panel.current?.focus();
        }}
      >
        {review && (
          <>
            <ProposalFacts
              proposal={review.proposal}
              reader={writerKeeps(review.proposal, own === true) ? "" : subject}
              opinion={opinions.get(review.proposal.memory_id)}
              citations={review.citations}
              // The read by key opens that proposal's review, or says why it opens none.
              onOpen={(key) => {
                setViewParam("key", key);
                setLinked({ key });
              }}
            />
            {keepDecides(review.proposal, own === true) && <p className="m-0 mb-4 text-xs">{KEEP_DECIDES}</p>}
            <ReplacesLines proposal={review.proposal} className="mb-4" />
          </>
        )}
        {review?.error ? (
          <p role="alert">{review.error}</p>
        ) : !review?.row ? (
          <p role="status">Loading full proposal…</p>
        ) : (
          <pre className="max-h-[60vh] overflow-auto whitespace-pre-wrap break-words text-sm">
            {valueText(review.row.value)}
          </pre>
        )}
        {/* For the hash read with the text above, which is the hash a decision sends. */}
        {review?.proposal.checks && review.row?.content_sha256 && !review.error && (
          <ProposalChecks
            scope={scope}
            memoryKey={review.proposal.memory_key}
            contentSha256={review.row.content_sha256}
            checks={review.proposal.checks}
            onResults={(results, sha) => setChecksRead({ results, sha })}
          />
        )}
        <div className="mt-4">
          <TextAreaField
            label="Reason for rejecting"
            value={reason}
            onChange={setReason}
            disabled={busy || rejectReason !== null}
            maxLength={REASON_MAX}
            rows={2}
            aria-describedby={reasonHint}
          />
          <p id={reasonHint} className="m-0 mt-1 text-xs text-text-muted">
            Optional. Kept on the rejected fact. {NO_UNDO}
          </p>
        </div>
        <ModalFooter>
          <Button type="secondary" htmlType="button" disabled={busy} onClick={closeReview}>
            Cancel
          </Button>
          {/* The request dialog opens over the review, on this one proposal. */}
          <Unavailable reason={askReason ?? (review?.proposal.sensitivity === "high" ? SENSITIVE_UNASKED : null)}>
            <Button
              type="secondary"
              htmlType="button"
              disabled={busy}
              onClick={() => review && setAsking([review.proposal.memory_id])}
            >
              Get an opinion
            </Button>
          </Unavailable>
          <Unavailable reason={rejectReason}>
            <Button type="danger" htmlType="button" disabled={busy || unread} onClick={() => void decide("reject")}>
              {words.reject.verb}
            </Button>
          </Unavailable>
          <Unavailable
            reason={keepReason}
            tip={review && keepReason === null && keepAttests(review.proposal) ? KEEP_ATTESTS : undefined}
          >
            <Button htmlType="button" disabled={busy || unread} onClick={() => void decide("accept")}>
              {mine ? words.accept.verb : "Accept reviewed fact"}
            </Button>
          </Unavailable>
        </ModalFooter>
      </Modal>
      <BatchDialog
        key={batchNo}
        batch={batch}
        scope={scope}
        reader={subject}
        mine={mine === true}
        ownNamespace={own === true}
        keepTip={acceptReason === null && batch?.proposals.some(keepAttests) ? KEEP_ATTESTS : undefined}
        onAnswered={batchAnswered}
        onClose={() => setBatch(null)}
        onCloseAutoFocus={(e) => {
          // The selection bar leaves with its last row, and the button pressed with it.
          if (selected.size > 0) return;
          e.preventDefault();
          panel.current?.focus();
        }}
      />
      {/* A sent request is read at once, so its line does not wait for a poll. */}
      <ProposalOpinionsRequest
        ids={asking}
        scope={scope}
        layer={review ? "confirm" : "dialog"}
        onClose={() => setAsking(null)}
        onSent={() => setOpinionsRead((n) => n + 1)}
      />
      {notice && (
        <Alert
          role="status"
          state="info"
          text={notice}
          className="mb-3"
          dismissible
          onDismiss={() => {
            setNotice(null);
            setViewParam("key", null);
            // The button pressed leaves with the notice.
            panel.current?.focus();
          }}
        />
      )}
      {!barShown ? (
        emptyState
      ) : (
        <>
          <ListToolbar
            label="Proposal count and selection"
            search={false}
            // A cut list says how much of the whole it shows, and from which end; past the
            // count the first answer read, that more wait. A failed read shows no row to count.
            count={
              error || rows === null
                ? undefined
                : total > rows.length
                  ? `the ${listed} ${rows.length.toLocaleString()} of ${counted(total)}`
                  : cursor
                    ? `the ${listed} ${counted(rows.length)}, more below`
                    : counted(rows.length)
            }
            selection={
              selecting
                ? {
                    count: selected.size,
                    onClear: selection.clear,
                    all: {
                      total: selection.selectableCount,
                      checked: selection.allSelected,
                      onToggle: selection.toggleAll,
                    },
                    actions: [
                      {
                        label: `${words.reject.verb}…`,
                        icon: "cross",
                        danger: true,
                        onClick: () => openBatch("reject"),
                      },
                      {
                        label: `${words.accept.verb}…`,
                        icon: "check",
                        reason: acceptReason ?? (selected.size > ACCEPT_MAX ? ACCEPT_OVER : null),
                        onClick: () => openBatch("accept"),
                      },
                      {
                        label: "Get opinions…",
                        icon: "sparkle",
                        reason: askReason ?? (selected.size > OPINIONS_MAX ? OPINIONS_OVER : null),
                        onClick: () => setAsking((rows ?? []).map((p) => p.memory_id).filter((id) => selected.has(id))),
                      },
                    ],
                  }
                : null
            }
          >
            {/* Beside a long count on a phone the toggle scrolls in place, not the page. */}
            <div className="-m-1 flex min-w-0 items-center gap-2 overflow-x-auto p-1">
              <ButtonGroup
                aria-label="Proposal order"
                options={ORDERS}
                selected={order}
                onClick={(value) => reorder(value === "oldest" ? "oldest" : "newest")}
              />
              {offersMine && (
                <Switch
                  label={MINE_LABEL}
                  checked={mine === true}
                  onCheckedChange={(on) => {
                    setMineIgnored(false);
                    setMineChoice(on === true);
                  }}
                  orientation="horizontal"
                  dir="start"
                />
              )}
              {/* Mounted empty, so the line is announced when a toggle goes back, and when a
                  page asked by its cursor is not served. */}
              <span role="status" className="whitespace-nowrap text-xs text-text-muted">
                {orderIgnored ? ORDER_IGNORED : mineIgnored ? MINE_IGNORED : cursorIgnored && CURSOR_IGNORED}
              </span>
            </div>
          </ListToolbar>
          <ProposalOpinionsState
            request={request.row}
            // A list that could not be read says so below, with the one Retry on the tab.
            failure={error ? null : request.failure}
            onPoll={() => setOpinionsRead((n) => n + 1)}
            // Retry leaves when the reads answer: the panel takes the focus it held.
            onRetry={() => {
              panel.current?.focus({ preventScroll: true });
              setOpinionsRead((n) => n + 1);
            }}
          />
          {error ? (
            <ListState kind="error" things="proposals" error={error} onRetry={() => setReload((n) => n + 1)} />
          ) : rows?.length === 0 ? (
            emptyState
          ) : (
            <div ref={rowNav}>
              <Table
                aria-label="Proposals"
                aria-busy={rows === null || reading || undefined}
                noDataMessage={rows === null ? <TableSkeleton label="Loading proposals" /> : undefined}
                size="sm"
                headers={withChecksHeader(canDecide ? SELECT_HEADERS : HEADERS, checksColumn)}
                rows={(rows ?? []).map((p) => ({
                  id: p.memory_id,
                  isActive: selected.has(p.memory_id),
                  items: [
                    ...(canDecide
                      ? [
                          {
                            // The checkbox is a 44 px target under a touch pointer (styles.css).
                            className: batchKeys.has(p.memory_id) ? "row-check-cell" : undefined,
                            // Never a tab stop: Space on the row's key reaches it.
                            label: batchKeys.has(p.memory_id) ? (
                              <Checkbox
                                checked={selected.has(p.memory_id)}
                                disabled={untickable(p)}
                                aria-label={`Select ${p.memory_key}`}
                                aria-describedby={untickable(p) ? `${whyId}-${p.memory_id}` : undefined}
                                onClick={(e) => selection.toggle(p.memory_id, e.shiftKey)}
                              />
                            ) : null,
                          },
                        ]
                      : []),
                    {
                      label: (
                        <div className="min-w-0">
                          <Link
                            component="button"
                            type="button"
                            data-row-open=""
                            data-key={p.memory_id}
                            size="sm"
                            weight="mono"
                            className="min-w-0 max-w-full truncate text-left"
                            // Held while a decision or a read is out: the row may be leaving.
                            aria-disabled={held || undefined}
                            onClick={() => !held && void openReview(p)}
                          >
                            {p.memory_key}
                          </Link>
                          <StageLabels proposal={p} className="my-0.5" />
                          {p.sensitivity === "high" ? (
                            <Badge text="sensitive" state="neutral" size="sm" />
                          ) : (
                            <div className="text-sm line-clamp-2">{p.value_preview}</div>
                          )}
                          <ReplacesLines proposal={p} clamp className="mt-1 text-text-muted" />
                          {hasAdvice(p) && <ProposalAdvice proposal={p} className="mt-1" />}
                          <ProposalCitations check={p.citation_check} />
                          {notes.has(p.memory_id) && (
                            <div id={`${whyId}-${p.memory_id}`} className="mt-1 text-xs text-text-muted">
                              {notes.get(p.memory_id)}
                            </div>
                          )}
                          <ProposalOpinion opinion={opinions.get(p.memory_id)} />
                        </div>
                      ),
                      overflowMode: "wrap",
                    },
                    { label: <AgentBadge agent={p.agent} /> },
                    { label: p.actor ? <NameBadge name={actorName(p.actor)} quiet /> : null },
                    {
                      label: (
                        <span className="tabular">
                          {p.graded_passes} passed · {p.graded_fails} failed
                        </span>
                      ),
                    },
                    ...(checksColumn ? [{ label: <ChecksCell checks={p.checks} unread={unreadChecks} /> }] : []),
                    { label: <ListTime time={p.created_at} quiet /> },
                  ],
                }))}
              />
            </div>
          )}
          {/* What the rows' labels mean, said once under the whole list. */}
          {legend && !error && (rows?.length ?? 0) > 0 && <p className="m-0 mt-2 text-xs text-text-muted">{legend}</p>}
          {/* Outside the rows' one tab stop: the button is a stop of its own. */}
          {!error && cursor && (
            <div className="mt-3">
              <BusyButton type="secondary" htmlType="button" busy={loadingMore} onClick={() => void loadMore()}>
                Load more
              </BusyButton>
            </div>
          )}
        </>
      )}
    </div>
  );
}

/** Whether the server sent advice on `proposal`: a server a release behind sends none, and
 *  nothing stands in for it. */
function hasAdvice(proposal: MemoryProposal): boolean {
  return !!proposal.advice || (proposal.advice_reasons ?? []).length > 0;
}

/** The advice on a proposal and the reasons for it, in the server's order and words: an
 *  unknown code shows its title like any other. */
function ProposalAdvice({ proposal, className = "" }: { proposal: MemoryProposal; className?: string }) {
  return (
    <span className={`flex flex-wrap items-center gap-1.5 ${className}`}>
      {proposal.advice && <Badge text={ADVICE_TEXT[proposal.advice]} state="info" size="sm" />}
      {(proposal.advice_reasons ?? []).map((r) => (
        <Chip key={r.code} label={r.title} />
      ))}
    </span>
  );
}

/** The model's opinion on a row, on a line of its own under the advice: the server's words
 *  for the verdict, or for why the stored opinion is withheld. A row with neither draws
 *  nothing. */
function ProposalOpinion({ opinion }: { opinion: OpinionOnProposal | undefined }) {
  if (!opinion) return null;
  return (
    <div className="mt-1 text-xs text-text-muted" data-testid="proposal-opinion">
      {"served" in opinion
        ? `Model opinion: ${opinion.served.verdict.title}`
        : `Needs a new opinion: ${opinion.withheld.title}`}
    </div>
  );
}

/** What keeping `proposal` does to one memory the listing names: replaces it, or, for a
 *  pinned, locked or definition memory, leaves it beside the kept one. A sensitive memory's
 *  text is not served. */
function replacesLine(replaced: ReplacedMemory): string {
  const text = replaced.value_preview ? `"${replaced.value_preview}"` : "a sensitive memory";
  return replaced.by_edit
    ? `Keeping this leaves ${text} beside it, flagged as a conflict: it is pinned, locked or a definition.`
    : `Keeping this replaces: ${text}`;
}

/** What keeping a session memory replaces, where the namespace is the caller's own: a line
 *  for each memory the listing names, then how many more there are. A proposal that names
 *  none draws nothing. `clamp` cuts each line to two lines, for a list row. */
function ReplacesLines({
  proposal,
  clamp = false,
  className = "",
}: {
  proposal: MemoryProposal;
  clamp?: boolean;
  className?: string;
}) {
  const shown = proposal.replaces ?? [];
  if (shown.length === 0) return null;
  const more = (proposal.replaces_total ?? shown.length) - shown.length;
  const line = clamp ? "line-clamp-2" : "break-words";
  return (
    <ul aria-label="What keeping it replaces" className={`m-0 list-none p-0 text-xs ${className}`}>
      {shown.map((replaced) => (
        <li key={replaced.memory_id} className={line}>
          {replacesLine(replaced)}
        </li>
      ))}
      {more > 0 && <li>{`+${more} more`}</li>}
    </ul>
  );
}

/** Where the text a copy rule's run proposed came from: the source namespace, the rule and
 *  its revision, which the server answers as `<rule_id>@<revision>`. Null unless the answer
 *  names both: the server names a source only with the rule whose run wrote the text. */
function copySource(proposal: MemoryProposal): string | null {
  const rule = proposal.copy_rule ?? "";
  const at = rule.lastIndexOf("@");
  if (!proposal.copied_from || at < 1) return null;
  return `${proposal.copied_from} by copy rule ${rule.slice(0, at)}, revision ${rule.slice(at + 1)}`;
}

/** How a proposal's graded runs went, and which runs they are. An answer that carries
 *  `graded_set_aside` counts the runs that started after the proposal's current text was
 *  written and says how many earlier ones were set aside; one without it, from a server a
 *  release behind, counts every run that named the key. */
function GradedRuns({ proposal }: { proposal: MemoryProposal }) {
  const graded = proposal.graded_passes + proposal.graded_fails > 0;
  const setAside = proposal.graded_set_aside;
  const ofText = setAside !== undefined;
  const which = ofText
    ? "Graded runs that started after this text was written."
    : "Graded runs relied on this key, not on this exact text.";
  const none = ofText ? "No graded run started after this text was written." : "No graded run has used this key.";
  return (
    <>
      {graded ? (
        <>
          {proposal.graded_passes} passed · {proposal.graded_fails} failed
          <span className="block text-text-muted">{which}</span>
        </>
      ) : (
        none
      )}
      {setAside ? (
        <span className="block text-text-muted">
          {setAside === 1 ? "1 earlier run was set aside." : `${setAside} earlier runs were set aside.`}
        </span>
      ) : null}
    </>
  );
}

/** An undecided proposal's labels, in the words its printed line uses: "Undecided", and
 *  "said=assistant" when no user turn said it. Any other proposal draws nothing. The legend
 *  under the list says what they mean. */
function StageLabels({ proposal, className = "" }: { proposal: MemoryProposal; className?: string }) {
  if (proposal.stage !== "undecided") return null;
  return (
    <span className={`flex flex-wrap items-center gap-1.5 ${className}`}>
      <Badge text="Undecided" state="neutral" size="sm" />
      {proposal.said_by === "assistant" && <Badge text="said=assistant" state="neutral" size="sm" />}
    </span>
  );
}

/** What the reviewer weighs before the text: the key a decision names, the namespace and
 *  the copy rule a rule-made copy came from, who proposed it, whether nobody decided it,
 *  through which agent, since when, how the graded runs that used its key went, the advice
 *  on it, its citations as the read by key counted them (`citations`) and, for an
 *  administrator, the model's opinion. `onOpen` opens the proposal under another key that
 *  holds the same text. */
function ProposalFacts({
  proposal,
  reader,
  opinion,
  citations,
  onOpen,
}: {
  proposal: MemoryProposal;
  reader: string;
  opinion?: OpinionOnProposal;
  citations?: CitationRead;
  onOpen: (key: string) => void;
}) {
  const actor = proposal.actor ?? "";
  const source = copySource(proposal);
  return (
    <MetaList className="mb-4">
      <MetaRow label="Key" mono>
        {proposal.memory_key}
      </MetaRow>
      {source && <MetaRow label="Copied from">{source}</MetaRow>}
      <ProposalSourceRow proposal={proposal} />
      <ProposalSameText proposal={proposal} onOpen={onOpen} />
      {actor && (
        <MetaRow label="Proposed by">
          <Proposer actor={actor} reader={reader} />
        </MetaRow>
      )}
      {proposal.stage === "undecided" && (
        <MetaRow label="Stage">
          <StageLabels proposal={proposal} />
        </MetaRow>
      )}
      <MetaRow label="Agent">
        <AgentBadge agent={proposal.agent} />
      </MetaRow>
      <MetaRow label="First proposed">
        <ListTime time={proposal.created_at} />
      </MetaRow>
      <MetaRow label="Graded runs">
        <GradedRuns proposal={proposal} />
      </MetaRow>
      {hasAdvice(proposal) && (
        <MetaRow label="Advice">
          <ProposalAdvice proposal={proposal} />
        </MetaRow>
      )}
      <ReviewCitations listed={proposal.citation_check} read={citations} />
      {opinion && (
        <MetaRow label="Model opinion">
          {"served" in opinion ? (
            <>
              {opinion.served.verdict.title}. {opinion.served.reason.title}.
              <span className="block text-text-muted">An opinion is not evidence.</span>
            </>
          ) : (
            `Needs a new opinion. ${opinion.withheld.title}.`
          )}
        </MetaRow>
      )}
    </MetaList>
  );
}

/** Who proposed it, and whether that is a person or an agent. With `reader`, the line for a
 *  reviewer who proposed it: a hint only, since the server knows the reviewer's linked
 *  identities and decides. */
function Proposer({ actor, reader = "" }: { actor: string; reader?: string }) {
  return (
    <>
      <span className="inline-flex flex-wrap items-center gap-1.5">
        <NameBadge name={actorName(actor)} />
        {actorKind(actor) === "human" ? "a person" : "an agent"}
      </span>
      {proposedBy(actor, reader) && (
        <span className="block basis-full">You proposed this, so another administrator accepts it.</span>
      )}
    </>
  );
}

/** A stored value as the text a reviewer reads. */
function valueText(value: unknown): string {
  return typeof value === "string" ? value : (JSON.stringify(value, null, 2) ?? "");
}

// A format character (Unicode category Cf: the bidirectional controls, the zero-width
// characters, the tags). It draws nothing, or reorders the text after it.
const FORMAT = /\p{Cf}/gu;

/** `text` with each format character drawn as its code point, so a reviewer sees every
 *  character of a text and reads it in the order it is stored. */
function VisibleText({ text }: { text: string }) {
  const parts: ReactNode[] = [];
  let at = 0;
  for (const m of text.matchAll(FORMAT)) {
    const i = m.index ?? 0;
    if (i > at) parts.push(text.slice(at, i));
    const code = (m[0].codePointAt(0) ?? 0).toString(16).toUpperCase().padStart(4, "0");
    parts.push(
      <span key={i} className="rounded border border-border-strong px-0.5 text-xs text-text-muted">
        {`U+${code}`}
      </span>,
    );
    at = i + m[0].length;
  }
  parts.push(text.slice(at));
  return <>{parts}</>;
}

// The dashboard's words for each code that leaves a proposal undecided: the closed set of
// `server/memory/domain/proposal_triage.py`.
const UNDECIDED = new Map([
  ["not_found", "No proposal holds this key."],
  ["not_proposed", "Not a pending proposal."],
  ["hash_required", "Not decided: the request named no text."],
  ["changed", "Changed since you read it. Read it again."],
  ["ambiguous", "Several proposals of this key hold the same text."],
  ["not_independent", "You proposed this. Another administrator accepts it."],
  ["proposer_unknown", "No proposer is recorded, so it cannot be accepted. Reject it and propose it again."],
  ["value_refused", "An earlier deletion refuses this text. Delete the proposal."],
  ["checks_required", "A required suite's checks are not satisfied for this text."],
  ["not_writer", "Only its writer decides this here; an administrator decides the rest."],
  ["not_rejected", "Not dropped, so there is nothing to bring back."],
]);

/** Why `proposal` was left undecided: the words of its result's code, or the server's
 *  sentence for a code this build does not know and for a server a release behind, which
 *  sends none. */
function undecidedWords(result: ProposalDecision | undefined, proposal: MemoryProposal): string {
  // The result names the key's newest row. Only when that is this proposal's own row did
  // someone decide it before this call reached it: another row holds the key once the
  // proposal is gone.
  if (result?.code === "not_proposed" && result.memory_id === proposal.memory_id) {
    if (result.status === "active" || result.status === "conflicted") return "Already accepted.";
    if (result.status === "rejected") return "Already rejected.";
  }
  return UNDECIDED.get(result?.code ?? "") ?? (result?.reason || "Not decided.");
}

/** What a batch's answer left: how many of the proposals sent were decided, each one left
 *  pending with the reason, and each one accepted with a citation the server's check after
 *  the decision did not find, in the order sent. A rejection holds no such row. */
interface BatchResult {
  decided: number;
  sent: number;
  undecided: { key: string; why: string }[];
  missed: { key: string; said: string }[];
}

/** `n` memories, as a plan under Mine counts the rows it sends. */
function memoriesCounted(n: number): string {
  return `${n.toLocaleString()} ${n === 1 ? "memory" : "memories"}`;
}

// A plan's list scrolls inside the dialog, which stays within the window.
const PLAN_LIST = "max-h-[50vh] divide-y divide-border overflow-y-auto rounded-md border border-border";

// How many digits of a hash a plan's row shows: its tip and its copy control hold them all.
const HASH_SHOWN = 12;

/** The plan of a batch and, once it is sent, its result. A rejection lists each row as the
 *  list showed it, is bound to the listed hashes, and leaves out a row whose listed hash
 *  another listed row of its key lists. An acceptance reads each text whole,
 *  is bound to the hashes of those reads, and leaves out a text it could not read or whose
 *  hash would name another listed row of its key, or none. A plan shows the decision, the
 *  key, the proposer, the hash the decision sends and the text, and an acceptance also what
 *  a keep records and replaces. A row with no hash is left out of the call and says why.
 *  The result says how many were decided, then lists the keys left undecided with the reason
 *  and, in a second list, the accepted keys with a citation that was not found. */
function BatchDialog({
  batch,
  scope,
  reader,
  mine,
  ownNamespace,
  keepTip,
  onAnswered,
  onClose,
  onCloseAutoFocus,
}: {
  /** Null closes the dialog. The panel mounts one dialog per plan, by its `key`. */
  batch: Batch | null;
  scope: Scope;
  /** The reviewer's subject, for the hint on a proposal of their own. */
  reader: string;
  /** The rows are the session memories waiting for the reviewer's review: the plan says
   *  keep and drop. */
  mine: boolean;
  /** The namespace is the reviewer's own, where a writer keeps its own session memories. */
  ownNamespace: boolean;
  /** The tooltip of the acceptance's button, when it records the reviewer as a reviewer. */
  keepTip?: string;
  /** The batch was answered: the ids of the rows it decided. */
  onAnswered: (decided: string[]) => void;
  onClose: () => void;
  onCloseAutoFocus: (e: Event) => void;
}) {
  // The plan this dialog was mounted with: it is drawn until the dialog has closed.
  const [plan] = useState(batch);
  const accept = plan?.decision === "accept";
  const proposals = plan?.proposals ?? [];
  const [reads, setReads] = useState<Record<string, Read>>({});
  const [reason, setReason] = useState("");
  const [busy, setBusy] = useState(false);
  const [result, setResult] = useState<BatchResult | null>(null);
  const reasonHint = useId();
  const cancel = useRef<HTMLButtonElement>(null);
  const close = useRef<HTMLButtonElement>(null);

  // An acceptance reads every text whole as its plan opens, through the review's read. A
  // text whose hash would name another listed row of its key, or none, is left out like one
  // not read.
  const { org, namespace } = scope;
  useEffect(() => {
    if (plan?.decision !== "accept") return;
    let live = true;
    for (const p of plan.proposals)
      void readProposal({ org, namespace }, p).then((read) => {
        const error = read.error ?? hashMiss(plan.rows, p, read.row?.content_sha256) ?? undefined;
        if (live) setReads((prev) => ({ ...prev, [p.memory_id]: { ...read, error } }));
      });
    return () => {
      live = false;
    };
  }, [plan, org, namespace]);

  // Why a rejection leaves a row out, by its id: another listed row of its key lists the
  // same hash, so the server may decide that row instead, or neither. Read once per plan.
  const rejectLeftOut = useMemo(
    () => new Map((plan?.proposals ?? []).map((p) => [p.memory_id, hashMiss(plan?.rows ?? [], p, p.content_sha256)])),
    [plan],
  );
  const rejectMiss = (p: MemoryProposal) => rejectLeftOut.get(p.memory_id) ?? null;
  // The hash a row shows and its decision sends: of a rejection the one the list served, of
  // an acceptance the one its full read served. "" while that read is out, when it failed,
  // for a row listed with no hash and for a rejection left out.
  const hashOf = (p: MemoryProposal): string => {
    if (!accept) return rejectMiss(p) ? "" : p.content_sha256;
    const read = reads[p.memory_id];
    return (!read?.error && read?.row?.content_sha256) || "";
  };
  const awaited = (p: MemoryProposal) => accept && !reads[p.memory_id];
  const loading = proposals.some(awaited);
  // What the button counts: the rows with a hash, and those still being read, which hold it
  // unavailable. Once no read is out these are the rows the call sends.
  const sending = proposals.filter((p) => awaited(p) || hashOf(p) !== "");

  const apply = async () => {
    if (!plan || busy || loading || sending.length === 0) return;
    // The hashes the rows show: applying reads nothing, and no key goes out without one.
    const hashes = Object.fromEntries(sending.map((p) => [p.memory_key, hashOf(p)]));
    setBusy(true);
    try {
      const answer = await decideProposals(
        scope,
        sending.map((p) => p.memory_key),
        plan.decision,
        hashes,
        reason.trim(),
      );
      const byKey = new Map(answer.results.map((one) => [one.memory_key, one]));
      const decided = sending.filter((p) => byKey.get(p.memory_key)?.decided);
      setResult({
        decided: decided.length,
        sent: sending.length,
        undecided: sending
          .filter((p) => !byKey.get(p.memory_key)?.decided)
          .map((p) => ({ key: p.memory_key, why: undecidedWords(byKey.get(p.memory_key), p) })),
        missed:
          plan.decision === "accept"
            ? decided
                .map((p) => ({ key: p.memory_key, said: citationsMissed(byKey.get(p.memory_key)?.citation_check) }))
                .filter((row) => row.said !== "")
            : [],
      });
      onAnswered(decided.map((p) => p.memory_id));
    } catch (e) {
      // No answer, so nothing is known to be decided: the plan stays open for another try.
      toastError("Decision failed", e);
    } finally {
      setBusy(false);
    }
  };

  // The plan's buttons leave with the plan: Close takes the focus they held.
  useEffect(() => {
    if (result) close.current?.focus();
  }, [result]);

  const { verb, done, plan: planWords } = DECISION_WORDS[mine ? "mine" : "all"][accept ? "accept" : "reject"];
  return (
    <Modal
      open={batch !== null}
      onOpenChange={(open) => !open && !busy && onClose()}
      title={`${verb} ${mine ? "memories" : "proposals"}`}
      description={planWords}
      className="w-full max-w-[720px]"
      // Enter on a plan that has just opened does not send it.
      onOpenAutoFocus={(e) => {
        e.preventDefault();
        cancel.current?.focus();
      }}
      onCloseAutoFocus={onCloseAutoFocus}
    >
      {/* Mounted with the plan, so the result is said when it lands. */}
      <p role="status" className={`m-0 text-sm ${result ? "mb-3" : ""}`}>
        {result && `${done} ${result.decided} of ${result.sent}`}
      </p>
      {result ? (
        <>
          {result.undecided.length > 0 && (
            <ul
              aria-label="Not decided"
              // biome-ignore lint/a11y/noNoninteractiveTabindex: the list scrolls and holds nothing focusable, so a keyboard scrolls it from here
              tabIndex={0}
              className={PLAN_LIST}
            >
              {result.undecided.map((left) => (
                <li key={left.key} className="px-3 py-2 text-sm">
                  <span className="block font-mono text-xs break-all">{left.key}</span>
                  {left.why}
                </li>
              ))}
            </ul>
          )}
          {result.missed.length > 0 && (
            <ul
              aria-label={CITATIONS_NOT_FOUND}
              // biome-ignore lint/a11y/noNoninteractiveTabindex: the list scrolls and holds nothing focusable, so a keyboard scrolls it from here
              tabIndex={0}
              className={`${PLAN_LIST}${result.undecided.length > 0 ? " mt-3" : ""}`}
            >
              {result.missed.map((row) => (
                <li key={row.key} className="px-3 py-2 text-sm">
                  <span className="block font-mono text-xs break-all">{row.key}</span>
                  {row.said}
                </li>
              ))}
            </ul>
          )}
        </>
      ) : (
        <>
          <ul
            aria-label={accept ? "Proposals to accept" : "Proposals to reject"}
            // biome-ignore lint/a11y/noNoninteractiveTabindex: the list scrolls, so a keyboard scrolls it from here
            tabIndex={0}
            className={PLAN_LIST}
          >
            {proposals.map((p) => {
              const read = reads[p.memory_id];
              const hash = hashOf(p);
              return (
                <li key={p.memory_id} className="px-3 py-2">
                  <div className="flex flex-wrap items-center gap-x-2 gap-y-1 text-xs">
                    <span className="font-medium">{verb}</span>
                    <span className="font-mono break-all">{p.memory_key}</span>
                    {p.actor && (
                      <Proposer actor={p.actor} reader={accept && !writerKeeps(p, ownNamespace) ? reader : ""} />
                    )}
                    {accept && flaggedTotal(p) > 0 && (
                      <Badge text="Lands in Conflicts when accepted" state="neutral" size="sm" />
                    )}
                  </div>
                  {accept && keepDecides(p, ownNamespace) && <p className="m-0 mt-1 text-xs">{KEEP_DECIDES}</p>}
                  {accept && <ReplacesLines proposal={p} className="mt-1" />}
                  {hash && (
                    <div className="mt-1 flex flex-wrap items-center gap-2 text-xs">
                      <span>
                        Hash{" "}
                        <TipTarget tip={<span className="font-mono break-all">{hash}</span>} underline>
                          <span className="font-mono">{hash.slice(0, HASH_SHOWN)}</span>
                        </TipTarget>
                      </span>
                      <CopyButton
                        text={hash}
                        label="Copy"
                        ariaLabel={`Copy the hash of ${p.memory_key}`}
                        className="shrink-0"
                      />
                    </div>
                  )}
                  {!accept ? (
                    hash ? (
                      <p className="m-0 mt-1 whitespace-pre-wrap break-words text-sm">{p.value_preview}</p>
                    ) : rejectMiss(p) ? (
                      <p className="m-0 mt-1 text-sm">Left out. {rejectMiss(p)}</p>
                    ) : (
                      <p className="m-0 mt-1 text-sm">
                        Left out. The list served no hash for this proposal. Decide it from its review.
                      </p>
                    )
                  ) : !read ? (
                    <p className="m-0 mt-1 text-sm text-text-muted">Loading full proposal…</p>
                  ) : read.error ? (
                    <p className="m-0 mt-1 text-sm">Left out. {read.error}</p>
                  ) : (
                    <pre className="m-0 mt-1 whitespace-pre-wrap break-words text-sm">
                      <VisibleText text={valueText(read.row?.value)} />
                    </pre>
                  )}
                </li>
              );
            })}
          </ul>
          {!accept && (
            <div className="mt-4">
              <TextAreaField
                label="Reason for rejecting"
                value={reason}
                onChange={setReason}
                disabled={busy}
                maxLength={REASON_MAX}
                rows={2}
                aria-describedby={reasonHint}
              />
              <p id={reasonHint} className="m-0 mt-1 text-xs text-text-muted">
                Optional. Kept on each rejected fact.
              </p>
              <p className="m-0 mt-3 text-sm">{NO_UNDO}</p>
            </div>
          )}
        </>
      )}
      <ModalFooter>
        {result ? (
          <Button ref={close} type="secondary" htmlType="button" onClick={onClose}>
            Close
          </Button>
        ) : (
          <>
            <Button ref={cancel} type="secondary" htmlType="button" disabled={busy} onClick={onClose}>
              Cancel
            </Button>
            <Unavailable tip={accept ? keepTip : undefined}>
              <Button
                type={accept ? "primary" : "danger"}
                htmlType="button"
                disabled={busy || loading || sending.length === 0}
                onClick={() => void apply()}
              >
                {verb} {mine ? memoriesCounted(sending.length) : counted(sending.length)}
              </Button>
            </Unavailable>
          </>
        )}
      </ModalFooter>
    </Modal>
  );
}
