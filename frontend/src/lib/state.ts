import { create } from "zustand";
import type { Identity, MyNamespaceEntry, WhoAmI } from "../api";
import {
  getSavedNamespace,
  hasToken,
  isAuthDisabled,
  isProxyMode,
  keepSavedNamespace,
  listMine,
  postDefaultNamespace,
  setSavedNamespace,
} from "../api";
import { sameIdentity } from "./boot";
import { NAMESPACE_NAME, canReadNamespace, isCollectionName, withReached } from "./namespace";
import { hasPlatformAdminClaim } from "./role";
import { HANDOFF_QUERY_KEYS, readSessionHandoff, type SessionHandoffRef } from "./sessionHandoff";
import {
  patchEntry,
  readInspect,
  readPlace,
  rememberPlace,
  type InspectedOwner,
  type InspectedScope,
  type Place,
} from "./place";

export type View =
  | "memories"
  | "recall"
  | "copy-rules"
  | "profile"
  | "knowledge"
  | "skills"
  | "sharing"
  | "sessions"
  | "runs"
  | "graph"
  | "browse"
  | "code"
  | "tasks"
  | "setup"
  | "connected-accounts"
  | "worker-connect"
  | "admin:review_queue"
  | "admin:health"
  | "admin:guardrails"
  | "admin:policies"
  | "admin:legal_holds"
  | "admin:suites"
  | "admin:activity"
  | "admin:usage"
  | "admin:agents"
  | "admin:users"
  | "admin:orgs"
  | "admin:settings"
  | "admin:transfers";

export const ALL_VIEWS: View[] = [
  "memories",
  "recall",
  "copy-rules",
  "profile",
  "knowledge",
  "skills",
  "sharing",
  "sessions",
  "runs",
  "graph",
  "browse",
  "code",
  "tasks",
  "setup",
  "connected-accounts",
  "worker-connect",
  "admin:review_queue",
  "admin:health",
  "admin:guardrails",
  "admin:policies",
  "admin:legal_holds",
  "admin:suites",
  "admin:activity",
  "admin:usage",
  "admin:agents",
  "admin:users",
  "admin:orgs",
  "admin:settings",
  "admin:transfers",
];

/** A page's URL reads like its label. The view ids stay (they are the stable keys in
 *  code, tests and the ledger); a view without an entry here uses its id as its path. */
const CANONICAL_PATH: Partial<Record<View, string>> = {
  code: "repositories",
  knowledge: "library",
  sessions: "conversations",
  sharing: "flow",
  browse: "spaces",
  setup: "settings",
  "connected-accounts": "settings/connected-accounts",
  "admin:legal_holds": "admin/legal-holds",
  // Where a source worker profile's authorization server sends the browser back.
  "worker-connect": "worker-connect/callback",
};

/** View → URL path segment, e.g. "admin:health" → "admin/health". */
export function viewToPath(v: View): string {
  return CANONICAL_PATH[v] ?? v.replace(":", "/");
}

/** URL path segment → View, or null when no view has that path. */
export function pathToView(p: string): View | null {
  return ALL_VIEWS.find((v) => viewToPath(v) === p) ?? null;
}

export function viewHref(v: View): string {
  return `/${viewToPath(v)}`;
}

export const DEFAULT_SETTINGS_TAB = "tokens";

/** The address keys that name one item on the Review queue's Stewardship tab, as a link
 *  to it writes them. */
export const STEWARDSHIP_ITEM_KEYS = ["target_kind", "target_key", "target_agent"] as const;

/** Query-string keys a view owns. Graph links a walk with `?seed=`, the
 *  Repositories view a repo with `?repo=`; nobody else reads either, so a
 *  navigation carries a key only into the view that owns it — otherwise
 * `?seed=` rode along into every other view's URL. */
const VIEW_QUERY_KEYS: Partial<Record<View, readonly string[]>> = {
  // Patterns mode links a cell or an issue with
  // `?mode=patterns&component=…&severity=…&issue=N`; path mode links `?path=a->b`;
  // `?seed=<entity>&panel=identity` opens the seed's Identity section (Open identity).
  graph: ["seed", "mode", "component", "severity", "issue", "path", "panel"],
  // Repositories carries the open repository and its tab (`?tab=`), and a session's timeline
  // (`?session=`, the session it is compared with and the hours it reads).
  code: ["repo", "tab", "session", "compare", "hours"],
  // The Tasks view links an inbox with `?inbox=` and an open task with `?task=` (the bell
  // deep-links a triage queue).
  tasks: ["inbox", "task"],
  // The Audit log carries the filters of its Events tab: the period read, one actor and one
  // event type. Boot rewrites the address to the keys its view owns, so a reload or a
  // copied link keeps the filters only while they are listed here.
  "admin:activity": ["period", "actor", "event"],
  // Settings carries its open tab (`?tab=memory|system`).
  setup: ["tab"],
  // The Review queue carries its open tab, the item's key (the pending proposal open on
  // Proposals, the item whose reports the Reports tab lists), the report open on Reports,
  // the correction open on Corrections, the report the Corrections tab's list is filtered
  // to (`for_report`), the item the Stewardship tab marks, the name the Definitions tab's
  // differing names are filtered to (`term`) and the states the Schema checks tab is
  // filtered to (`check_state`) and the upstream the Upstream changes tab shows alone
  // (`upstream`). That item's agent is `target_agent`: Runs owns `agent`, and a navigation
  // keeps the keys its destination owns.
  "admin:review_queue": [
    "tab",
    "key",
    "report",
    "correction",
    "for_report",
    ...STEWARDSHIP_ITEM_KEYS,
    "term",
    "check_state",
    "upstream",
  ],
  "connected-accounts": ["kind"],
  // The object open on a page rides its URL, so a deep link, a reload and Back reopen it:
  // the memory in the drawer, the document in the preview, the thread and the run in
  // their replays.
  memories: ["memory"],
  // The Library also carries the marked section a link opens the document at (`?mark=`,
  // which the page reads once as the document opens and drops), the draft reviewed over
  // the open document (`draft`), the Has draft filter a link sets (`has_draft`), the place
  // it shows (`?collection=`, or `?place=all`), whether its Sources section is open
  // (`?sources=open`), whether its document check is open (`?checks=1`), how a connection
  // of the person's own worker account ended (`?worker_account=`, which the section says
  // once and drops), the list's date range (`from`, `to`) and the filter row of its
  // passage search (the `passage_` keys).
  knowledge: [
    "doc",
    "mark",
    "draft",
    "has_draft",
    "collection",
    "place",
    "sources",
    "checks",
    "worker_account",
    "from",
    "to",
    "passage_from",
    "passage_to",
    "passage_tags",
    "passage_mode",
    "passage_order",
    "passage_match",
    "passage_text",
    "passage_folder",
  ],
  // Conversations also carries the search hit whose turns are open (`?ref=`).
  sessions: ["thread", "ref", ...HANDOFF_QUERY_KEYS],
  // The Runs page also carries the namespace of the open run when it is not the page's
  // (`?run_namespace=`), starts its agent filter from the address (`?agent=`), so a link
  // opens on one agent's runs, keeps the runs that were served one memory, document or skill
  // (`?served_key=`, with `?served_kind=` for the last two), and shows what one request
  // served (`?request=`). `?runs_tab=history` opens the list rather than the board of active
  // runs: other pages own `tab`, and a navigation keeps the keys its destination owns.
  runs: ["run", "run_namespace", "agent", "served_key", "served_kind", "request", "runs_tab"],
  // The skill whose page is open (`?skill=builtin/<name>`, or `?skill=<namespace>/<name>`
  // with the revision shown), and the tab open on it.
  skills: ["skill", "tab", "revision"],
  // The regression suite whose page is open, the past revision of it on screen
  // (`?revision=`; without it the page shows the current one), and the shared collection
  // whose suites the page reads in place of the namespace's (`?suites_of=`).
  "admin:suites": ["suite", "revision", "suites_of"],
  // The hold open on Legal holds, by its namespace and id (hold numbers restart in each
  // namespace), and whether the page lists every namespace (`all=1`).
  "admin:legal_holds": ["hold", "hold_ns", "all"],
};

/** The key naming the namespace a page shows. The app's own addresses carry it first (a
 *  navigation, a switch, boot, an object's link), so a reload or a copied link shows the
 *  same namespace, and a link from elsewhere opens on it (App's boot). */
const NAMESPACE_KEY = "namespace";

/** The namespace the address names: the page's, or the one a link asked for while the
 *  account cannot read it. */
function pageNamespace(): string {
  const s = useStore.getState();
  return s.deniedNamespace ?? s.identity?.namespace ?? "";
}

/** `params` as a query string with `namespace` first, or without it when empty. */
export function withNamespace(params: URLSearchParams, namespace = pageNamespace()): string {
  params.delete(NAMESPACE_KEY);
  const rest = params.toString();
  if (!namespace) return rest;
  const head = new URLSearchParams({ [NAMESPACE_KEY]: namespace }).toString();
  return rest ? `${head}&${rest}` : head;
}

/** The current address naming `namespace`, without the query keys in `drop`. */
function addressFor(namespace: string, drop: readonly string[] = []): string {
  const params = new URLSearchParams(window.location.search);
  for (const key of drop) params.delete(key);
  const qs = withNamespace(params, namespace);
  return `${window.location.pathname}${qs ? `?${qs}` : ""}${window.location.hash}`;
}

/** The namespace a link names (`?namespace=`), or null when the value is no namespace name
 *  (`*`, a sentence): the page never prints text a link made up. */
export function linkedNamespace(): string | null {
  const ns = urlParam(NAMESPACE_KEY);
  return ns && NAMESPACE_NAME.test(ns) ? ns : null;
}

/** A link whose `?namespace=` is a collection opens that collection in the Library: no other
 *  view reads one, and the header never holds one. The address is rewritten in place (a
 *  Library link keeps its own `?collection=` and `?doc=`), and the view to boot is returned. */
export function collectionLinkView(view: View | null): View | null {
  const ns = linkedNamespace();
  if (!isCollectionName(ns)) return view;
  const kept = new URLSearchParams(view === "knowledge" ? window.location.search : "");
  kept.delete(NAMESPACE_KEY);
  // The root's `?view=` named the page the path now names.
  kept.delete("view");
  // A link naming the collection as its namespace: its `?doc=` is a document in it.
  if (!isCollectionName(kept.get("collection"))) kept.set("collection", ns);
  patchEntry({}, `${viewHref("knowledge")}?${kept}${window.location.hash}`);
  return "knowledge";
}

/** How a navigation goes. `query`: the keys the destination opens on (`{ seed }` for a
 *  walk), in place of the ones the current URL carries.
 *  `back`: what the person left, when the jump offers a way back to it ("memory
 *  api/rate-limit") — the destination shows "Back to <back>". `focusKey`: the element Back
 *  focuses when it is not the focused one. `note`: what the arrival says, in place of the
 *  page's title. */
export interface NavOptions {
  query?: Record<string, string>;
  back?: string;
  focusKey?: string;
  note?: string;
  /** The namespace the address names when it is not the page's (a drawer memory from another). */
  namespace?: string;
  /** The element the arrival focuses, by its `data-focus-key`, in place of the page's h1
   *  (`arriveAt`); `focusKey` stays the one Back focuses. */
  arriveFocus?: string;
}

/** The two times of a read of the past (`PastTimeControl`). The address a page boots on
 *  keeps them, so a reload and a copied link show the same read; a navigation to another
 *  page starts on today. */
const PAST_TIME_KEYS: readonly string[] = ["known_as_of", "as_of"];

/** The URL for `v`: the page's namespace, then with `query` exactly those keys, else only
 *  the current query keys `v` owns and those in `also`. */
export function navigationHref(
  v: View,
  query?: Record<string, string>,
  namespace?: string,
  also: readonly string[] = [],
): string {
  const want = viewHref(v);
  if (typeof window === "undefined") return want;
  const kept = new URLSearchParams(query);
  if (!query) {
    const current = new URLSearchParams(window.location.search);
    for (const key of [...(VIEW_QUERY_KEYS[v] ?? []), ...also]) {
      const value = current.get(key);
      if (value != null) kept.set(key, value);
    }
  }
  if (v === "setup" && kept.get("tab") === DEFAULT_SETTINGS_TAB) kept.delete("tab");
  const qs = withNamespace(kept, namespace);
  return qs ? `${want}?${qs}` : want;
}

/** A new history entry for `v`. The entry being left first remembers the place (scroll,
 *  focus, the open memory) so Back can restore it; skipped for a no-op. */
function pushView(v: View, opts: NavOptions = {}, remember = true): void {
  if (typeof window === "undefined") return;
  const want = navigationHref(v, opts.query, opts.namespace, remember ? [] : PAST_TIME_KEYS);
  if (window.location.pathname + window.location.search === want) return;
  // Boot (`remember` off) only rewrites the address it arrived at, and the entry keeps
  // its state.
  if (!remember) return patchEntry({}, want + window.location.hash);
  const s = useStore.getState();
  // The phone's assistant sheet has an entry of its own over the page (its Back closes it):
  // a navigation from it replaces that entry, so Back from the new page returns to the page
  // under the sheet, which remembered its place when the sheet opened.
  const replace = sheetEntry();
  if (!replace)
    rememberPlace(
      { key: s.inspectedMemoryKey, agent: s.inspectedAgent, owner: s.inspectedOwner, scope: s.inspectedScope },
      opts.focusKey,
    );
  // A navigation's entry is made in the namespace it opens: the current one unless it names
  // another (a thread the drawer opens in its own).
  const namespace = opts.namespace ?? s.identity?.namespace ?? null;
  const state = {
    ...(opts.back ? { loomBack: opts.back } : {}),
    ...(namespace !== null ? { loomNamespace: namespace } : {}),
  };
  if (replace) history.replaceState(state, "", want);
  else history.pushState(state, "", want);
}

/** The current history entry's state; null where there is no history. */
function entryState(): unknown {
  return typeof history === "undefined" ? null : history.state;
}

/** Whether the current history entry is the one the assistant's phone sheet pushed. */
export function sheetEntry(): boolean {
  const st = entryState();
  return !!st && typeof st === "object" && (st as Record<string, unknown>).loomSheet === true;
}

export function urlParam(key: string): string | null {
  if (typeof window === "undefined") return null;
  return new URLSearchParams(window.location.search).get(key);
}

/** Set (or with null, drop) one query key of the current entry, without a new entry: opening
 *  and closing the object a page shows is not a navigation. `state` merges into the
 *  entry's state. */
export function setViewParam(key: string, value: string | null, state: Record<string, unknown> = {}): void {
  if (typeof window === "undefined") return;
  const params = new URLSearchParams(window.location.search);
  if (value === null) params.delete(key);
  else params.set(key, value);
  const qs = params.toString();
  patchEntry(state, `${window.location.pathname}${qs ? `?${qs}` : ""}${window.location.hash}`);
}

// The URL keys that name an object of one namespace: a switch drops them. The Runs page's
// agent filter, its served item and its request go with them: another namespace's list
// starts on every agent and every run, and a request id is one namespace's.
export const SWITCH_CLEARS = [
  "memory",
  "thread",
  // A search hit's turns on Conversations.
  "ref",
  "doc",
  "mark",
  // A draft under review in the Library is one namespace's document's.
  "draft",
  "task",
  "key",
  "report",
  "correction",
  // The report a list of corrections is filtered to.
  "for_report",
  "run",
  // The namespace of the open run, when it is not the page's.
  "run_namespace",
  "suite",
  "agent",
  "served_key",
  "served_kind",
  "request",
  ...STEWARDSHIP_ITEM_KEYS,
  "candidate",
  // A disputed name is one namespace's.
  "term",
  // The Library's open Sources section lists one namespace's sources, its open Checks one
  // namespace's findings, and how a connection of a worker account ended is about one
  // namespace's collection.
  "sources",
  "checks",
  "worker_account",
  ...HANDOFF_QUERY_KEYS,
];
// A collection is the org's, not a namespace's: an entry made in another namespace keeps it,
// and only the person's own switch of namespace leaves it, in the Library (`collection`)
// and on the Regression suites page (`suites_of`).
const PICK_CLEARS = [...SWITCH_CLEARS, "collection", "suites_of"];

/** The namespace the current history entry was made in: the app's stamp, else the one its
 *  address names (the entry a link opened, which boot rewrites and never stamps). */
function entryNamespace(): string | null {
  const s = entryState();
  const ns = s && typeof s === "object" ? (s as Record<string, unknown>).loomNamespace : null;
  return typeof ns === "string" ? ns : urlParam(NAMESPACE_KEY);
}

/** A document the entry opens in a collection: the collection's, like the collection itself,
 *  so an entry made in another namespace keeps it. */
function collectionDoc(view: View): string | null {
  return view === "knowledge" && isCollectionName(urlParam("collection")) ? urlParam("doc") : null;
}

/** A thread the entry opens in a namespace of its own (`openConversationThread` with the
 *  namespace of the memory the thread is the source of): the entry names both, so it reopens
 *  the thread there under whatever namespace the page shows. Null once the address names
 *  another thread or none. */
function entryThread(view: View): { threadId: string; namespace: string } | null {
  const s = entryState();
  const stamped = s && typeof s === "object" ? (s as Record<string, unknown>).loomThread : null;
  const threadId = view === "sessions" ? urlParam("thread") : null;
  const namespace = entryNamespace();
  return threadId && namespace && stamped === threadId ? { threadId, namespace } : null;
}

/** Whether the current entry's address names a thread. A thread the drawer opens is a new
 *  entry, of the same page when the drawer was open on Conversations: Back and Forward onto
 *  it reopen the thread, though a move inside one view restores only what an entry
 *  remembers. */
export function entryNamesThread(view: View): boolean {
  return view === "sessions" && urlParam("thread") !== null;
}

/** Whether what the current entry names belongs to `namespace`: an entry made in another
 *  reopens nothing (a memory, a document, a thread) under this one. */
export function entryHere(namespace: string | null): boolean {
  const ns = entryNamespace();
  return ns === null || ns === namespace;
}

/** Back and Forward never switch namespace: the address names the page's, and nothing an
 *  entry made in another names. A move inside one view (the Graph's walks) calls it too. */
export function addressPageNamespace(): void {
  const namespace = useStore.getState().identity?.namespace ?? null;
  const here = entryHere(namespace);
  // A thread the entry opens in its own namespace is read there: its address stays as made.
  if (!here && entryThread(useStore.getState().view)) return;
  const keepDoc = !here && collectionDoc(useStore.getState().view) !== null;
  const want = addressFor(pageNamespace(), here ? [] : SWITCH_CLEARS.filter((k) => !(keepDoc && k === "doc")));
  // An entry made in another namespace becomes this one's, so what is opened on it next
  // reopens after a reload, and what it remembered of the other never does.
  if (!here || want !== window.location.pathname + window.location.search + window.location.hash)
    patchEntry(here ? {} : stampFor(namespace), want);
}

/** The entry state that makes the current entry `namespace`'s: stamped with it, and
 *  remembering no memory or thread of the namespace it was made in. */
function stampFor(namespace: string | null): Record<string, unknown> {
  const place = readPlace(entryState());
  const forgotten = { inspected: null, inspectedAgent: "", inspectedOwner: null, inspectedScope: null };
  return {
    loomNamespace: namespace,
    loomInspect: null,
    loomThread: null,
    ...(place ? { loomPlace: { ...place, ...forgotten } } : {}),
  };
}

function linkedSessionHandoff(v: View) {
  return v === "sessions" && typeof window !== "undefined"
    ? readSessionHandoff(new URLSearchParams(window.location.search), pageNamespace())
    : null;
}

/** What the URL opens on view `v`: the memory, document or thread its query names. */
function openedByUrl(v: View): Partial<AppState> {
  const memory = v === "memories" ? urlParam("memory") : null;
  const doc = v === "knowledge" ? urlParam("doc") : null;
  const thread = v === "sessions" ? urlParam("thread") : null;
  return {
    inspectedMemoryKey: memory,
    ...(memory ? readInspect(memory) : { inspectedAgent: "", inspectedOwner: null, inspectedScope: null }),
    ...(doc ? { pendingDocSourceUri: doc } : {}),
    ...(thread ? { pendingConversationThread: { threadId: thread } } : {}),
  };
}

/** Resolve the current view from window.location.pathname. The bare root has none unless
 *  its query names one, by id or by path (`?view=memories`, `?view=admin/health`); a
 *  `?memory=` link opens on Memories. */
export function pathnameView(): View | null {
  if (typeof window === "undefined") return null;
  const p = window.location.pathname;
  const m = p.match(/^\/(.+?)\/?$/);
  if (m) return pathToView(m[1]);
  const v = urlParam("view");
  if (v) return ALL_VIEWS.find((x) => x === v) ?? pathToView(v);
  return urlParam("memory") ? "memories" : null;
}

/** Why the sign-in gate is showing: a sign-in session's token the server no longer
 *  accepts is "expired" (SSO resumes by itself), any other stored token "ended"; a token a
 *  sign-in link brought that it refused is "refused"; a first visit carries null. */
export type GateReason = "expired" | "ended" | "refused" | null;

/** A namespace's review counts, budget status and new agents in the last 24 h.
 *  A null or absent count means the answer is unknown. */
export interface AdminBadges {
  conflicts: number | null;
  proposals?: number | null;
  skillDrafts?: number | null;
  documentDrafts?: number | null;
  overCap: boolean;
  newAgents: number;
  /** Upstream notes wait in the namespace: the Review queue entry's dot. */
  upstreamFlagged?: boolean;
}

export interface AppState {
  authed: boolean;
  whoami: WhoAmI | null;
  identity: Identity | null;
  gateReason: GateReason;
  /** The server refused the stored token mid-session: a card among the toasts says so and
   *  offers the sign-in, and the page stays as it is, so nothing typed into it is lost. */
  sessionExpired: boolean;
  /** The caller's namespaces with roles: `namespace.list_mine`'s rows plus the reached rows
   *  they do not name (`reachedNamespaces`). null = not fetched / the fetch failed, which the
   *  role helpers treat as "unknown", not "no access". */
  myNamespaces: MyNamespaceEntry[] | null;
  /** The boot's membership read has answered or failed. With `myNamespaces` still null, it
   *  failed: a surface that reads every namespace of the person falls back to the selected
   *  one (`fleetView`) rather than waiting for a list that never comes. */
  membershipSettled: boolean;
  /** Bumped after a task changes on the Tasks page: the counts it changed are read again. */
  taskCountsSeq: number;
  /** Namespaces a platform admin opened by link or saved pick that no claim or active grant
   *  names (`server/auth/authz.py`'s platform reach). Every view and the picker read a
   *  namespace's kind from its row, so each is a token row with the kind `namespace.get` gave:
   *  merged into `myNamespaces` where its rows do not name them (a pending request's row
   *  stays), and removed from it when whoami loses platform_admin. */
  reachedNamespaces: MyNamespaceEntry[];
  /** The namespace a link named that the account cannot read. The page says so, over the
   *  namespace a visit without the link opens, until a navigation or a pick leaves it. */
  deniedNamespace: string | null;
  /** The denied link's namespace when namespace.get, asked at boot for a platform admin,
   *  found no live one or refused it: its no-access page speaks to that role. */
  reachRefused: string | null;
  /** The namespace a link opened for this tab: never saved as the pick, so what saves a
   *  namespace on the way back from elsewhere (a tracker's Patterns board) skips it. A
   *  switch ends it, except a return to it (`setLinkOpened`). */
  linkOpened: string | null;
  /** The namespace a switch back returns to is the link's again (the tracker's Back). */
  setLinkOpened: (namespace: string | null) => void;
  view: View;
  /** Counts user navigations (setView and the open-X helpers), never the boot's
   *  application of the URL's view nor Back/Forward; the shell's scroll reset and its
   *  focus move key on it. */
  navSeq: number;
  /** Counts the writes of the address's past-time fields, which are no navigation: every
   *  reader of the two fields is drawn again by one (`usePastTime`). */
  pastTimeSeq: number;
  /** What the latest navigation's arrival says, when not just the page's title. */
  navNote: string | null;
  /** The element the latest navigation's arrival focuses (`NavOptions.arriveFocus`). */
  arriveFocus: string | null;
  inspectedMemoryKey: string | null;
  // Writer-identity override for the inspected memory: when the list ran
  // with agent="*", the writer's agent may differ from identity.agent and
  // a strict memory.get would 404. Empty string falls back to identity.agent.
  inspectedAgent: string;
  // The user and session the inspected row is filed under, when the view that opened it
  // names them (the Assistant's inspected and cited rows); null reads the caller's own.
  inspectedOwner: InspectedOwner | null;
  inspectedScope: InspectedScope | null;
  /** The two versions (decimal strings) a memory opens with ticked for a comparison in
   *  its History, and the key they are versions of; null opens a memory with none. */
  inspectedCompare: { key: string; versions: [string, string] } | null;
  /** The section a memory opens with unfolded (`served`), or its editor open from the
   *  Upstream changes tab's group for an upstream (`editFrom`, that upstream's key), set by
   *  the page that opens it beside its `inspect`; the drawer takes it whenever it is set and
   *  clears it. Optional, with no initial value and no line in `inspect`: the hand-off adds
   *  nothing to the index chunk. */
  inspectedSection?: "served" | { editFrom: string };
  // Tag-chip navigation target; Recent.tsx filters by it.
  memoryTagFilter: string | null;
  /** A search Memories is opened with (`openMemoriesSearching`), until Recent.tsx takes it.
   *  Optional, with no initial value: one card's hand-off adds nothing to the index chunk. */
  pendingMemoriesSearch?: string;
  // Header-search document target; Documents.tsx opens its preview dialog.
  pendingDocSourceUri: string | null;
  /** A thread to open on Conversations. */
  pendingConversationThread: { threadId: string; namespace?: string } | null;
  sessionHandoff: SessionHandoffRef | "invalid" | null;
  // Header-search profile-section target; App.tsx opens ProfileSectionDialog.
  inspectedProfileLabel: string | null;
  // Profile section to open directly in edit mode after navigation.
  pendingEditProfileLabel: string | null;
  /** The run whose recorded searches the Recall history tab shows; set by a run's replay,
   *  cleared by the tab's chip. */
  recallRunFilter: string | null;

  // actions
  setAuthed: (v: boolean) => void;
  setGateReason: (r: GateReason) => void;
  setSessionExpired: (v: boolean) => void;
  setMyNamespaces: (rows: MyNamespaceEntry[] | null) => void;
  addReachedNamespace: (row: MyNamespaceEntry) => void;
  setReachRefused: (namespace: string) => void;
  setWhoami: (w: WhoAmI | null) => void;
  setIdentity: (i: Identity | null) => void;
  /** Boot's identity, provisional or settled: not a switch, so the URL's object stays, and
   *  an equal identity keeps its object (views key their reads on it). `denied`: the
   *  namespace the link named, when the account cannot read it; `linkOpened`: the one it
   *  opened. */
  bootIdentity: (i: Identity | null, denied?: string | null, linkOpened?: string | null) => void;
  setView: (v: View) => void;
  /** A navigation to `v` with a query, a way back or an arrival note (see NavOptions). */
  navigate: (v: View, opts?: NavOptions) => void;
  /** The boot applying the view the URL names (or a fallback) — not a navigation. */
  bootView: (v: View) => void;
  /** Back or Forward reached `v`: the view, and the memory the entry had open — from its
   *  remembered place, else from its URL. Not a navigation: nothing is pushed. */
  arriveFromHistory: (v: View, place: Place | null) => void;
  /** Ask the header's namespace picker to open (the no-namespace landing opens it so the
   *  user picks one). The picker clears the flag once it has opened. */
  namespacePickerOpen: boolean;
  openNamespacePicker: (v: boolean) => void;
  /** The sidebar's latest badge answer for the current namespace, which it writes; the
   *  phone's More sheet reads it too. */
  adminBadges: AdminBadges | null;
  /** How many of the viewer's own runs need them (the Runs rail badge, `useRunsBadge`); null
   *  while not known, or when the server cannot count them. */
  runsNeedYou: number | null;
  /** Review queue decisions made in this tab; the sidebar reads its badges again on each. */
  reviewDecisions: number;
  inspect: (
    memoryKey: string | null,
    opts?: {
      agent?: string;
      userId?: string;
      sessionId?: string;
      namespace?: string;
      exact?: boolean;
      versions?: [string, string];
    },
  ) => void;
  toggleSidebar: () => void;
  sidebarCollapsed: boolean;
  /** Navigate to Memories filtered by tag. */
  searchByTag: (tag: string) => void;
  setMemoryTagFilter: (tag: string | null) => void;
  /** Open a document in the Library: of the page's namespace or of `collection`, at the
   *  callout of its open mark `mark` when given. */
  openDocument: (sourceUri: string, at?: { mark?: string; collection?: string }) => void;
  clearPendingDoc: () => void;
  /** The Library shows a place other than the header's namespace (a collection, or one it
   *  is confirming), or shows nothing of a namespace that holds no documents: the header's
   *  New › Document, which adds to the header's namespace, steps aside then. */
  libraryElsewhere: boolean;
  setLibraryElsewhere: (elsewhere: boolean) => void;
  openConversationThread: (threadId: string, namespace?: string) => void;
  clearPendingConversationThread: () => void;
  inspectProfile: (label: string | null) => void;
  requestEditProfile: (label: string | null) => void;
  /** Open Memories → Recall → history, filtered to one run. */
  openRecallForRun: (runId: string) => void;
  setRecallRunFilter: (runId: string | null) => void;

  // Bumped on memory writes so the active list view re-fetches immediately.
  memoriesVersion: number;
  bumpMemoriesVersion: () => void;

  /** Ask the header's search palette to open with `hint` typed in (the checklist's "Find it
   *  again" step opens the existing palette instead of a search of its own). The palette
   *  clears the request once it has honoured it; `nonce` lets the same hint be requested
   *  twice. */
  paletteRequest: { hint: string; nonce: number } | null;
  openPalette: (hint: string) => void;
  clearPaletteRequest: () => void;
  /** How many times the palette has opened this session — the checklist's
   * "Find it again" step ticks on the first. */
  paletteOpens: number;
  notePaletteOpened: () => void;
}

export const useStore = create<AppState>((set, get) => ({
  // Seed from auth-presence so a refresh skips the login gate: a stored token
  // (or proxy mode) means "probably authed" → first paint shows the app's
  // "Loading…" splash, not TokenGate, while whoami confirms. whoami still
  // flips this to false (→ gate) if the token turns out invalid/expired.
  authed: isProxyMode() || hasToken(),
  whoami: null,
  identity: null,
  gateReason: null,
  sessionExpired: false,
  myNamespaces: null,
  membershipSettled: false,
  taskCountsSeq: 0,
  reachedNamespaces: [],
  deniedNamespace: null,
  reachRefused: null,
  linkOpened: null,
  setLinkOpened: (linkOpened) => set({ linkOpened }),
  view: "memories",
  navSeq: 0,
  pastTimeSeq: 0,
  navNote: null,
  arriveFocus: null,
  inspectedMemoryKey: null,
  inspectedAgent: "",
  inspectedOwner: null,
  inspectedScope: null,
  inspectedCompare: null,
  memoryTagFilter: null,
  pendingDocSourceUri: null,
  pendingConversationThread: null,
  sessionHandoff: null,
  inspectedProfileLabel: null,
  pendingEditProfileLabel: null,
  recallRunFilter: null,
  sidebarCollapsed: typeof localStorage !== "undefined" && localStorage.getItem("loom_sidebar_collapsed") === "1",
  setAuthed: (authed) => set({ authed }),
  setGateReason: (gateReason) => set({ gateReason }),
  setSessionExpired: (sessionExpired) => set({ sessionExpired }),
  setMyNamespaces: (rows) => set((s) => ({ myNamespaces: rows && withReached(rows, s.reachedNamespaces) })),
  // Once per namespace: a second boot (StrictMode's) asks namespace.get again. Neither
  // reach setter keeps anything once whoami lacks the role (gone while namespace.get was out).
  addReachedNamespace: (row) =>
    set((s) => {
      if (!hasPlatformAdminClaim(s.whoami) || s.reachedNamespaces.some((r) => r.namespace === row.namespace)) return {};
      const reachedNamespaces = [...s.reachedNamespaces, row];
      return { reachedNamespaces, myNamespaces: s.myNamespaces && withReached(s.myNamespaces, reachedNamespaces) };
    }),
  setReachRefused: (reachRefused) => set((s) => (hasPlatformAdminClaim(s.whoami) ? { reachRefused } : {})),
  // What platform reach found (its rows) or refused lasts only while whoami holds the role;
  // withReached put these very row objects in myNamespaces.
  setWhoami: (whoami) =>
    set((s) =>
      hasPlatformAdminClaim(whoami)
        ? { whoami }
        : {
            whoami,
            reachRefused: null,
            reachedNamespaces: [],
            myNamespaces:
              s.reachedNamespaces.length === 0
                ? s.myNamespaces
                : s.myNamespaces && s.myNamespaces.filter((m) => !s.reachedNamespaces.includes(m)),
          },
    ),
  // A memory belongs to its namespace: a switch, from any picker, closes the open one. The
  // address names the new namespace and drops the keys that name an object of the one left
  // (`?memory=`, `?thread=`, `?doc=`, `?task=`, `?run=`, `?suite=`, `?collection=`, `?suites_of=`), and the entry is stamped with the new
  // namespace and forgets the memory it remembered, so neither a reload nor Back reopens
  // the old namespace's object here. Any pick leaves a link's unreadable namespace, the
  // namespace the page already shows included.
  setIdentity: (identity) => {
    const s = get();
    if (s.identity && identity && (s.identity.namespace !== identity.namespace || s.deniedNamespace)) {
      patchEntry(stampFor(identity.namespace), addressFor(identity.namespace, PICK_CLEARS));
      // The Recall Lab's run filter names a run of the namespace left.
      set({
        identity,
        deniedNamespace: null,
        linkOpened: null,
        inspectedMemoryKey: null,
        pendingConversationThread: null,
        sessionHandoff: null,
        pendingDocSourceUri: null,
        recallRunFilter: null,
      });
    } else set({ identity });
  },
  bootIdentity: (identity, denied = null, linkOpened = null) =>
    set((s) => ({
      identity: identity && sameIdentity(s.identity, identity) ? s.identity : identity,
      deniedNamespace: denied,
      linkOpened,
    })),
  setView: (view) => get().navigate(view),
  navigate: (view, opts = {}) => {
    // A navigation leaves a link's unreadable namespace for the one the picker shows.
    if (get().deniedNamespace) get().setIdentity(get().identity);
    // Mirror the view into the URL first (skipping no-op pushes): the entry being left
    // remembers the open memory before it is cleared.
    pushView(view, opts);
    // A navigation closes the memory the drawer had open; on Memories itself the URL is the
    // same page, so its `?memory=` goes too, or a reload would reopen what was closed.
    if (!opts.query && urlParam("memory") !== null) setViewParam("memory", null, { loomInspect: null });
    set((s) => ({
      view,
      inspectedMemoryKey: null,
      navSeq: s.navSeq + 1,
      sessionHandoff: linkedSessionHandoff(view),
      navNote: opts.note ?? null,
      arriveFocus: opts.arriveFocus ?? null,
      // A Library address that names a document opens it, as a link to one does.
      ...(view === "knowledge" && opts.query?.doc ? { pendingDocSourceUri: opts.query.doc } : {}),
    }));
  },
  bootView: (view) => {
    pushView(view, {}, false);
    // What a link names belongs to its namespace: none of it opens on another, and nothing
    // opens under the page that says the account cannot read the link's namespace.
    const here = !get().deniedNamespace && entryHere(get().identity?.namespace ?? null);
    set({
      view,
      sessionHandoff: here ? linkedSessionHandoff(view) : null,
      ...(here
        ? openedByUrl(view)
        : { inspectedMemoryKey: null, inspectedAgent: "", inspectedOwner: null, inspectedScope: null }),
    });
  },
  arriveFromHistory: (view, place) => {
    // An entry made in another namespace reopens nothing it names in this one, but a
    // collection's document and a thread the entry opens in its own namespace.
    const here = entryHere(get().identity?.namespace ?? null);
    const doc = collectionDoc(view);
    const thread = entryThread(view);
    const opened = here
      ? openedByUrl(view)
      : doc
        ? { pendingDocSourceUri: doc }
        : thread
          ? { pendingConversationThread: thread }
          : {};
    const inspected = here ? (place?.inspected ?? null) : null;
    set({
      view,
      ...opened,
      sessionHandoff: here ? linkedSessionHandoff(view) : null,
      inspectedMemoryKey: inspected ?? opened.inspectedMemoryKey ?? null,
      inspectedAgent: inspected ? (place?.inspectedAgent ?? "") : (opened.inspectedAgent ?? ""),
      inspectedOwner: inspected ? (place?.inspectedOwner ?? null) : (opened.inspectedOwner ?? null),
      inspectedScope: inspected ? (place?.inspectedScope ?? null) : (opened.inspectedScope ?? null),
    });
    addressPageNamespace();
  },
  namespacePickerOpen: false,
  openNamespacePicker: (namespacePickerOpen) => set({ namespacePickerOpen }),
  adminBadges: null,
  runsNeedYou: null,
  reviewDecisions: 0,
  inspect: (inspectedMemoryKey, opts) => {
    const { identity, deniedNamespace } = get();
    // A memory opens in the namespace the page reads (the palette searches that one): a
    // link's unreadable namespace is left first, as Continue leaves it.
    if (inspectedMemoryKey && deniedNamespace && identity) get().setIdentity(identity);
    const agent = opts?.agent || "";
    const owner =
      opts?.userId || opts?.sessionId ? { user_id: opts.userId || "-", session_id: opts.sessionId || "-" } : null;
    const scope = opts?.namespace || opts?.exact ? { namespace: opts.namespace, exact: !!opts.exact } : null;
    set({
      inspectedMemoryKey,
      inspectedAgent: agent,
      inspectedOwner: owner,
      inspectedScope: scope,
      inspectedCompare:
        inspectedMemoryKey && opts?.versions ? { key: inspectedMemoryKey, versions: opts.versions } : null,
    });
    // On Memories the open memory is the page's URL (`?memory=`), with the agent, user and
    // session it was read as and its namespace in the entry's state for a reload.
    if (get().view === "memories") {
      setViewParam("memory", inspectedMemoryKey, {
        loomInspect: inspectedMemoryKey ? { key: inspectedMemoryKey, agent, owner, scope } : null,
      });
    }
  },
  searchByTag: (tag) => {
    get().navigate("memories");
    set({ memoryTagFilter: tag });
  },
  setMemoryTagFilter: (tag) => set({ memoryTagFilter: tag }),
  openDocument: (sourceUri, { mark, collection } = {}) =>
    get().navigate("knowledge", {
      query: { ...(collection ? { collection } : {}), doc: sourceUri, ...(mark ? { mark } : {}) },
    }),
  clearPendingDoc: () => set({ pendingDocSourceUri: null }),
  openConversationThread: (threadId, namespace) => {
    get().navigate("sessions", { query: { thread: threadId }, namespace });
    // A thread read outside the page's namespace: its entry says which thread its namespace
    // is for, so Back and Forward reopen it there (`entryThread`).
    if (namespace && namespace !== get().identity?.namespace) patchEntry({ loomThread: threadId });
    set({ pendingConversationThread: { threadId, namespace } });
  },
  clearPendingConversationThread: () => set({ pendingConversationThread: null }),
  inspectProfile: (inspectedProfileLabel) => set({ inspectedProfileLabel }),
  openRecallForRun: (runId) => {
    get().navigate("recall");
    set({ recallRunFilter: runId });
  },
  setRecallRunFilter: (recallRunFilter) => set({ recallRunFilter }),
  requestEditProfile: (pendingEditProfileLabel) => {
    get().navigate("profile");
    set({ pendingEditProfileLabel, inspectedProfileLabel: null });
  },
  memoriesVersion: 0,
  bumpMemoriesVersion: () => set((s) => ({ memoriesVersion: s.memoriesVersion + 1 })),
  libraryElsewhere: false,
  setLibraryElsewhere: (libraryElsewhere) => set({ libraryElsewhere }),
  paletteRequest: null,
  openPalette: (hint) => set((s) => ({ paletteRequest: { hint, nonce: (s.paletteRequest?.nonce ?? 0) + 1 } })),
  clearPaletteRequest: () => set({ paletteRequest: null }),
  paletteOpens: 0,
  notePaletteOpened: () => set((s) => ({ paletteOpens: s.paletteOpens + 1 })),
  toggleSidebar: () =>
    set((state) => {
      const next = !state.sidebarCollapsed;
      try {
        localStorage.setItem("loom_sidebar_collapsed", next ? "1" : "0");
      } catch {
        /* quota */
      }
      return { sidebarCollapsed: next };
    }),
}));

/** Save a namespace pick: in this browser, and as the server-side default, which steers the
 *  person's agent calls that name no namespace. A platform admin's pick becomes that default
 *  only once a fresh list_mine has an active row for it, while it is still the pick, so
 *  platform reach alone never moves those calls. list_mine lists each live claim as a token
 *  row, so a claim that outlived its grant does not count. A namespace the person has just
 *  created, accepted or opened from their own tracker list is theirs: those callers save it
 *  with `setSavedNamespace`. */
export function savePick(ns: string): void {
  const { whoami, identity } = useStore.getState();
  // Auth off keeps the pick in this browser alone (`setSavedNamespace`), so it asks nothing.
  if (!hasPlatformAdminClaim(whoami) || isAuthDisabled()) return setSavedNamespace(ns);
  keepSavedNamespace(ns);
  if (!identity) return;
  listMine(identity.org).then(
    (rows) => {
      if (getSavedNamespace() === ns && canReadNamespace(ns, [], rows)) postDefaultNamespace(ns);
    },
    () => {}, // fail-quiet: the pick stays in this browser
  );
}

/**
 * The caller's identity, for components App renders only once identity is set
 * (its gate is `identity && whoami`, and nothing sets identity back to null).
 * The invariant is checked here once; outside the gate this throws a named
 * error rather than handing null to the caller.
 */
export function useIdentity(): Identity {
  const identity = useStore((s) => s.identity);
  if (!identity) throw new Error("useIdentity: no identity (rendered outside App's identity gate)");
  return identity;
}
