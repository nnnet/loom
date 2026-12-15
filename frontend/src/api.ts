// Thin fetch wrapper. In proxy mode, an upstream reverse proxy adds
// Authorization on every request; in paste mode, we use the token from
// localStorage.

import { noteCallEnd, noteCallStart } from "./lib/vitalsCounter";
import { claimsFromToken } from "./lib/boot";
import { ApiError, apiErrorFromResponse } from "./lib/errors";
import { DECLARATION, observe } from "./lib/sessionProtection";
export { ApiError } from "./lib/errors";
// The two code-plane shapes the shell reads; the plane itself lives in api/code.ts and rides with the Repositories view.
import type { CodeIndexStatus, CodeRepoSummary } from "./api/code";
import type { UpstreamChange } from "./api/upstream";

const PROXY_MODE: boolean = !!window.__LOOM_PROXY_AUTH;
const KEY_TOKEN = "loom_token_v1";
const KEY_NAMESPACE = "loom_namespace_v1";

export function getSavedNamespace(): string | null {
  return localStorage.getItem(KEY_NAMESPACE);
}

/** Save the pick in this browser and, signed in, as the person's server-side default. With
 *  auth off it stays in this browser: a call that names no namespace keeps landing in
 *  LOOM_DEFAULT_NAMESPACE, so a dashboard pick never retargets agent writes. */
export function setSavedNamespace(ns: string): void {
  keepSavedNamespace(ns);
  if (!isAuthDisabled()) postDefaultNamespace(ns);
}

/** Save the pick in this browser alone (`savePick`). */
export function keepSavedNamespace(ns: string): void {
  localStorage.setItem(KEY_NAMESPACE, ns);
}

/** The person's server-side default, so MCP clients pick up the same namespace the next
 *  time they call a Loom tool. Failure is non-fatal: the browser's pick keeps working. */
export function postDefaultNamespace(ns: string): void {
  void post("/v1/me/set-default-namespace", { namespace: ns }).catch(() => {
    /* fail-quiet */
  });
}

/** Forget the saved pick in this browser. The server-side default stays: no call clears it. */
export function forgetSavedNamespace(): void {
  localStorage.removeItem(KEY_NAMESPACE);
}

// Auth-disabled mode: when LOOM_AUTH_REQUIRED=false, the server accepts every call
// without a token, as its single user. The SPA skips the TokenGate and acts as that user.
const _AUTH_DISABLED: boolean = !!window.__LOOM_AUTH_DISABLED;

export function isAuthDisabled(): boolean {
  return _AUTH_DISABLED;
}

// Whether this page's user makes the decisions of a single-user server only this
// machine reaches (publish, accept, review): the server takes them from the dashboard
// with sign-in off, as the one person there is (`server/auth/single_user.py`).
const _SINGLE_USER: boolean = !!window.__LOOM_SINGLE_USER;

export function isSingleUser(): boolean {
  return _SINGLE_USER;
}

// Where an auth-disabled deployment's calls that name no namespace land
// (LOOM_DEFAULT_NAMESPACE, injected by the dashboard's boot snippet). "local" is the
// default for `npm run dev` against the static globals.
const _DEFAULT_NAMESPACE: string = window.__LOOM_DEFAULT_NAMESPACE || "local";

export function defaultNamespace(): string {
  return _DEFAULT_NAMESPACE;
}

/** The single user an auth-disabled page acts as: the subject and org every call without a
 *  token acts as on the server (the boot snippet names both; "you" in "dev" for `npm run
 *  dev`). Every namespace is the user's to read, so the role is the platform's. */
export function authOffWhoami(): WhoAmI {
  return {
    // As the server's /v1/whoami answers with no token: every gate that reads it admits
    // what sign-in off admits.
    authenticated: false,
    subject: window.__LOOM_AUTH_OFF_SUBJECT || "you",
    org: window.__LOOM_AUTH_OFF_ORG || "dev",
    namespaces: [defaultNamespace()],
    roles: ["PLATFORM_ADMIN"],
    is_service_account: false,
  };
}

function token(): string | null {
  if (PROXY_MODE) return null;
  return localStorage.getItem(KEY_TOKEN);
}

export function authHeader(): Record<string, string> {
  if (PROXY_MODE) return {};
  const t = token();
  return t ? { Authorization: `Bearer ${t}` } : {};
}

export function setToken(jwt: string): void {
  // Strip all whitespace before persisting — a pasted JWT can carry
  // internal newlines/spaces that make the Authorization header invalid.
  const cleaned = jwt.replace(/\s+/g, "");
  localStorage.removeItem(KEY_SIGNED_OUT);
  localStorage.setItem(KEY_TOKEN, cleaned);
}

// Set by a sign-out in this browser and cleared by the next sign-in: until then, a tab that
// loses the token or reloads goes to a plain sign-in, not "your session ended", whose SSO
// gate would sign the person back in.
const KEY_SIGNED_OUT = "loom_signed_out_v1";

/** Whether the person signed out in this browser (in any tab) and has not signed in since. */
export function signedOut(): boolean {
  return localStorage.getItem(KEY_SIGNED_OUT) !== null;
}

export function clearToken(): void {
  localStorage.removeItem(KEY_TOKEN);
}

/** Call `fn` with each token another tab of this origin stores (a sign-in there), or null
 *  when one drops it or signs out, and the token stored before; the returned function
 *  stops listening. */
export function onTokenStored(fn: (token: string | null, before: string | null) => void): () => void {
  const listener = (e: StorageEvent) => {
    // A browser fires it only on a change. A sign-out elsewhere counts even when this tab's
    // token was already gone (its own removal, when there was one, follows as a token
    // event), and so does a clear of the whole storage (no key), which drops the token.
    if (e.key === KEY_TOKEN || e.key === null || (e.key === KEY_SIGNED_OUT && !!e.newValue && !token()))
      fn(token(), e.oldValue);
  };
  window.addEventListener("storage", listener);
  return () => window.removeEventListener("storage", listener);
}

// The person this page belongs to: boot's whoami answer (App keeps it in step).
let pageOwner: WhoAmI | null = null;
export function setPageOwner(owner: WhoAmI | null): void {
  pageOwner = owner;
}

/** Whether `t` (none, or one an auth-off install ignores, counts) is the page's person's. */
export function ownsToken(t: string | null): boolean {
  if (!t || !pageOwner?.subject || isAuthDisabled()) return true;
  const c = claimsFromToken(t);
  // Claims it cannot read name no one: the server's answer to that token decides.
  return !c || (c.subject === pageOwner.subject && (c.org ?? "") === (pageOwner.org ?? ""));
}

// The app's answer to a stored token the server refuses (expired or revoked): the session
// ends (a card over the page, or the gate while booting). Registered by App, so this
// module stays free of the store.
let signInRejected: (() => void) | null = null;
export function onSignInRejected(fn: () => void): void {
  signInRejected = fn;
}

/** Forget the stored token in this browser only, as signed out, and leave its session on
 *  the server alone: with auth off the page acts as the single user, and a `loom login`
 *  token pasted in while auth was on may still serve its CLI. */
export function forgetToken(): void {
  localStorage.setItem(KEY_SIGNED_OUT, "1");
  clearToken();
}

/** Sign out: forget the stored token here at once, and end its session on the server
 *  when it belongs to one (the dashboard's SSO token, or a `loom login` token pasted in).
 *  The revocation is sent without waiting for it: `keepalive` lets it finish across the
 *  page reload that follows, and it gives up after a few seconds. A token with no
 *  sign-in session (a minted one, maybe a CI job's too) is only forgotten here. Returns
 *  false when another person's token is the stored one (another tab signed them in a
 *  moment ago): it is not this page's to end, and the reload that follows opens their page. */
export function signOut(): boolean {
  const t = token();
  if (!ownsToken(t)) return false;
  forgetToken();
  if (!t || !claimsFromToken(t)?.session) return true;
  fetch("/oauth/revoke", {
    method: "POST",
    headers: { "Content-Type": "application/x-www-form-urlencoded" },
    body: new URLSearchParams({ token: t, client_id: "loom-dashboard" }),
    keepalive: true,
    signal: AbortSignal.timeout(5000),
  }).catch(() => {
    // Offline, too slow or the route is absent: the token is gone from this browser anyway.
  });
  return true;
}

// Presence check that seeds auth state at boot: if a token is already stored, the SPA can
// skip painting the login gate before whoami resolves (otherwise a refresh flashes
// TokenGate, then snaps back to the app).
export function hasToken(): boolean {
  return typeof localStorage !== "undefined" && !!localStorage.getItem(KEY_TOKEN);
}

/** The stored token itself, for boot to read its own claims; null in proxy mode or when
 *  none is stored. Never logged, never sent anywhere but the Authorization header. */
export function storedToken(): string | null {
  return token();
}

export function isProxyMode(): boolean {
  return PROXY_MODE;
}

export interface WhoAmI {
  authenticated: boolean;
  /** The server's read limits, including for a token a proxy supplies. */
  read_scope?: "own_user" | "own_session";
  read_user_pinned?: boolean;
  subject?: string;
  org?: string;
  namespaces?: string[];
  /** The `roles` claim as minted. */
  roles?: string[];
  /** The roles the server's checks count; absent from an older replica (`wieldedRoles`). */
  wielded_roles?: string[];
  is_service_account?: boolean;
  /** The token carries a `creator` and acts within that account's live grants; absent from
   *  an older replica. */
  delegated?: boolean;
  kid?: string;
  exp?: number;
  iat?: number;
}

/** Who the stored token signs in as; with `asToken`, who that token would, asked before
 *  anything is stored. */
export async function whoami(asToken?: string): Promise<WhoAmI> {
  const headers = { ...DECLARATION, ...(asToken ? { Authorization: `Bearer ${asToken}` } : authHeader()) };
  const r = await fetch("/v1/whoami", { headers, signal: boundedSignal() });
  // A refused token answers 200 with authenticated=false. Anything else not ok (a replica
  // whose keys are still loading answers 503) says nothing about the token: it is kept.
  // Behind a proxy a refusal is the proxy's own 401 or 403: signed out, as before.
  if (PROXY_MODE && (r.status === 401 || r.status === 403)) return { authenticated: false };
  if (!r.ok) throw await apiErrorFromResponse(r);
  return readJson(r);
}

/** `undecided`: an idea put forward in a session and never decided, which session start
 *  leaves out. `decided` or "" for any other row. */
export type MemoryStage = "" | "decided" | "undecided";
/** Where a memory applies: everywhere, or only in one session, on one branch or for one
 *  person (its `scope:` tag). */
export type FactScope = "everywhere" | "session" | "branch" | "person";

/** Where a row applies, as memory.list and memory.get send it: the scope, the branch of a
 *  branch row, and whose a person row is ("(applies to you)"). Absent for a row that
 *  applies everywhere and from a server a release behind. */
export interface FactScopeFields {
  fact_scope?: FactScope;
  fact_branch?: string;
  fact_scope_label?: string;
  /** A session row whose session idled, or a branch row written before its branch merged
   *  (memory.list only; memory.get does not tell). */
  fact_scope_ended?: boolean;
}

export interface MemoryListEntry extends FactScopeFields {
  version_text?: string;
  memory_key: string;
  memory_type: string; // semantic/episodic/procedural/preference + custom types
  confidence: number;
  version: number;
  created_at: string;
  // Last write to this memory_key.
  updated_at?: string | null;
  expires_at: string | null;
  // When set, this row is soft-deleted (in 14-day grace window).
  tombstoned_at?: string | null;
  pinned: boolean;
  tags: string[];
  // Writer identity, so cross-agent list views can re-issue memory.get
  // with the identity that wrote each row. Empty string = caller should
  // fall back to its current identity.agent.
  agent?: string;
  user_id?: string;
  session_id?: string;
  // The namespace a ranked preview was read in, when it is not the page's.
  namespace?: string;
  value?: unknown;
  // Provenance, e.g. "conversation:<thread_id>" for seeder-promoted facts.
  source_trace?: string;
  // Attestation: who verified this row and whether that still holds.
  verified_by?: string;
  verification?: VerificationState;
  value_truncated?: boolean;
  content_sha256?: string;
  char_limit?: number | null;
  // "" | low | medium | high. A high row's value is not in the list: memory.get reads it.
  sensitivity?: string;
  // This row's status (`active`, `conflicted`, ...): another row under the same key, an
  // other agent's or user's, has its own.
  status?: string;
  // Who said it (`user`, `assistant`, `mixed`, or "" for a row with no role tag), and
  // whether it is an idea put forward and never decided. Both come with every entry; a
  // replica a release behind sends neither.
  said_by?: string;
  stage?: MemoryStage;
  // Only on a list with `known_as_of` or `as_of`: `value` or `redacted`, when the version
  // listed was recorded, what happened to the key since (`current`, `changed`, `deleted`),
  // and `refused` when the text matches a deletion and is not served.
  verdict?: string;
  recorded_at?: string | null;
  since?: string | null;
  withheld?: string | null;
  /** The repositories whose instruction files carry this memory, or whose review declined
   *  its line; absent when there is none and from a server a release behind. */
  instruction_refs?: InstructionRef[];
}

/** One repository's instruction-file state of a memory: `present` while a line on its
 *  default branch carries the memory, `kept` when a reviewer kept a line Loom proposed to
 *  remove, `declined` when a review refused it. `current`: the line holds the memory's
 *  current wording. `rewrite_declined`: a review refused the rewrite to that wording. */
export interface InstructionRef {
  repo: string;
  repo_name?: string;
  path?: string;
  commit?: string;
  state: "present" | "kept" | "declined";
  current: boolean;
  rewrite_declined?: boolean;
}

/** human | process: attested and unchanged since. stale: attested, then
 *  edited. none: never attested. Derived server-side against the live hash. */
export type VerificationState = "human" | "process" | "stale" | "none";

export type MemoryChangeKind = "added" | "revised" | "retired" | "deleted" | "restored";

/** One key that changed between two record times (`memory.changes`). It carries no text. */
export interface MemoryChange {
  memory_key: string;
  agent: string;
  user_id: string;
  session_id: string;
  kind: MemoryChangeKind;
  /** The version before the window as a decimal string; null for a key added in it. */
  version_before_text: string | null;
  version_after_text: string;
  /** When the change took effect. */
  changed_at: string;
  actor: string;
  source_class: string;
  text_changed: boolean;
  versions_in_window: number;
}

export interface MemoryChangesResponse {
  since: string;
  until: string;
  changes: MemoryChange[];
  /** Changed keys by kind over the whole window, whatever the page holds. */
  counts: Record<MemoryChangeKind, number>;
  truncated: boolean;
  next_cursor?: string | null;
  coverage: Coverage;
}

export interface MemoryListResponse {
  entries: MemoryListEntry[];
  truncated: boolean;
  // Rows the page read from `offset` before the server dropped any: the next offset is
  // `offset + rows_read`, not `offset + entries.length`.
  rows_read?: number;
  // Total rows in this namespace scope, ignoring the page `limit`. Lets the
  // UI show "N of TOTAL" instead of "N of <page cap>".
  total: number;
  // Of `total`, how many were created since UTC midnight today.
  today: number;
  // The namespace's newest memory version; send it back as `known_version` and an
  // unchanged namespace answers `unchanged: true` with no rows, total or today. A decimal
  // string: the value is above 2^53, which a JS number would round.
  namespace_version?: string;
  unchanged?: boolean;
  // Inputs this server does not know (a release behind), named rather than refused.
  ignored_args?: string[];
  // Only on a list with `known_as_of` or `as_of`: what the page covers, and the cursor of
  // the next page while more keys follow. An answer to such a list without `coverage` is
  // not an answer for the time asked.
  coverage?: Coverage | null;
  next_cursor?: string | null;
}

/** One row a bulk change selected, with what the call did or would do to it. The three
 *  marks describe the row before any write; a server one release behind sends none. */
export interface MemoryApplyRow {
  memory_key: string;
  status: "would_apply" | "applied" | "refused" | "noop" | "failed";
  /** The row's version as decimal text: the number is above 2^53, which a JSON number
   *  rounds. A write names a previewed row by it; a server one release behind sends none. */
  version_text?: string;
  /** Why a row was refused or failed, in the server's words. */
  detail: string;
  pinned?: boolean;
  verified?: boolean;
  has_files?: boolean;
  /** For a lowering, on a row that would be written, was written or needed no change: the
   *  confidence the call read and the one the lowering leaves. Absent or null on every
   *  other row, and from a server one release behind. */
  confidence?: number | null;
  confidence_after?: number | null;
}

/** A bulk change's answer: its counts, and one row per memory it selected. */
export interface MemoryApplyResult {
  dry_run: boolean;
  matched: number;
  applied: number;
  would_apply: number;
  refused: number;
  noop: number;
  failed: number;
  /** More memories match than the request's row cap. */
  truncated: boolean;
  /** How many of `rows` carry each mark; a server one release behind sends none. */
  protected?: { pinned: number; verified: number; has_files: number };
  rows: MemoryApplyRow[];
}

/** What a bulk expire selects: every predicate given must hold. The three marks only narrow
 *  what the others select, and each is sent only as `false`, which leaves out the rows that
 *  carry it. */
export interface MemoryApplyFilter {
  tags_all?: string[];
  memory_type?: string;
  key_prefix?: string;
  created_before?: string;
  pinned?: false;
  verified?: false;
  has_files?: false;
}

/** A bulk expiry's block: how long until the memories expire and, when the request names
 *  one, what each does then. Without `on_expire` each memory keeps what it is set to do. */
export interface MemoryApplyExpire {
  ttl_seconds: number;
  on_expire?: "tombstone" | "demote" | "anonymize";
}

/** The block of a label, a lock or a lowered confidence: the one its action names. A lock
 *  with no `ttl_seconds` lasts until it is unlocked; a lowering multiplies the confidence
 *  by `confidence_factor` or adds the negative `confidence_delta`, and leaves no memory
 *  below `floor`. */
export interface MemoryApplyChange {
  lock?: { mode: "read_only" | "no_delete"; ttl_seconds?: number };
  label?: { tags: string[]; mode: "add" | "replace" | "remove" };
  demote?: { confidence_factor: number; floor: number } | { confidence_delta: number; floor: number };
}

/** The preview of a bulk expire of one agent's memories filed under no user and no
 *  session: what a filter selects, with nothing written. */
export interface MemoryApplyBody {
  agent: string;
  target: { filter: MemoryApplyFilter };
  action: "expire";
  expire: MemoryApplyExpire;
  reason: string;
  limit: number;
  dry_run: true;
}

/** The preview of a change to the memories of one writer that a page lists: the keys, read
 *  under that writer's agent, user and session, with nothing written. Every action but
 *  `delete` carries its own block. */
export interface MemoryApplyKeys extends MemoryApplyChange {
  agent: string;
  user_id: string;
  session_id: string;
  target: { keys: string[] };
  action: "delete" | "expire" | "lock" | "label" | "demote";
  /** Sent with `expire`. */
  expire?: MemoryApplyExpire;
  reason: string;
  dry_run: true;
}

/** The write of a previewed change: the previewed rows to change, each at the version the
 *  preview showed, with the action, its block and the reason that were previewed. A row
 *  written since is refused, not written over. Without a user and a session the rows are
 *  read under none, as a filter's preview reads them. */
export interface MemoryApplyWrite extends MemoryApplyChange {
  agent: string;
  user_id?: string;
  session_id?: string;
  target: { rows: Array<{ memory_key: string; version: string }> };
  action: "delete" | "expire" | "lock" | "label" | "demote";
  expire?: MemoryApplyExpire;
  reason: string;
  dry_run: false;
}

export interface Identity {
  org: string;
  namespace: string;
  agent: string;
  /** The user and session a row is filed under, when the inspector reads a row it was
   *  opened on by its whole writer identity; absent reads the caller's own (`-`). */
  user_id?: string;
  session_id?: string;
}

// In-flight tracking — every active request() bumps the counter; the UI
// subscribes via subscribeInflight() to drive the top progress bar.
let _inflight = 0;
const _inflightListeners = new Set<(n: number) => void>();
function _bump(delta: number): void {
  _inflight = Math.max(0, _inflight + delta);
  _inflightListeners.forEach((fn) => fn(_inflight));
}
export function subscribeInflight(fn: (n: number) => void): () => void {
  _inflightListeners.add(fn);
  fn(_inflight);
  return () => {
    _inflightListeners.delete(fn);
  };
}

/** Optional per-call plumbing shared by the read wrappers below. `signal`
 *  lets a view cancel a read its effect no longer wants; omitting it keeps every existing
 *  call's shape. */
export interface RequestOpts {
  signal?: AbortSignal;
}

/** No request waits forever. A caller's own signal wins; otherwise the request aborts
 *  after 60 s so a stalled server surfaces as an error instead of a spinner that never
 *  clears. */
const REQUEST_TIMEOUT_MS = 60_000;

/** The bound for a call that runs a whole erasure, clear or consolidation inside it, or
 *  waits out publishers there: up to the shipped proxy's 600 s read timeout. */
export const LONG_CALL_MS = 10 * 60_000;
export function boundedSignal(signal?: AbortSignal): AbortSignal | undefined {
  if (signal) return signal;
  try {
    return typeof AbortSignal !== "undefined" && "timeout" in AbortSignal
      ? AbortSignal.timeout(REQUEST_TIMEOUT_MS)
      : undefined;
  } catch {
    return undefined;
  }
}

/** The dashboard's consumer: usage reports leave out a person's reads through it
 *  (`namespace.audit` and `namespace.summary` still count a change the person makes). */
export const UI_CONSUMER = "loom-ui";

// A registry op's path, `/v1/<op>`: its input takes `consumer`. The other routes
// (`/v1/admin/...`, `/v1/me/...`) have their own bodies, and some refuse an unknown field.
const OP_PATH = /^\/v1\/[^/]+$/;

function asDashboardCall(path: string, body: unknown): unknown {
  if (!OP_PATH.test(path) || body === null || typeof body !== "object" || Array.isArray(body)) return body;
  // A body's own `consumer` is kept: some ops take it as an input (a cost summary's filter).
  return { consumer: UI_CONSUMER, ...(body as Record<string, unknown>) };
}

/** The one request path every authenticated call rides: the inflight counter, the view's
 *  call count, the bounded signal, the session protection declaration, and a typed ApiError
 *  (status, server code, message, request id) for any non-2xx — never a "403: {json}"
 *  string. Answers the ok Response. */
async function request(
  method: "GET" | "POST",
  path: string,
  body?: unknown,
  signal?: AbortSignal,
  headers: Record<string, string> = {},
): Promise<Response> {
  _bump(+1);
  noteCallStart(); // the view's call count and span
  try {
    return await send(method, path, body, signal, false, headers);
  } finally {
    _bump(-1);
    noteCallEnd();
  }
}

async function send(
  method: "GET" | "POST",
  path: string,
  body: unknown,
  signal: AbortSignal | undefined,
  retried: boolean,
  headers: Record<string, string>,
): Promise<Response> {
  const sent = token();
  // Another tab may have stored another person's token a moment ago, before this one heard
  // of it (and reloads): this page's call never carries it.
  if (!ownsToken(sent)) {
    // Its words are the ended session's (sessionEnded): no message of its own is shown.
    const err = new ApiError({ status: 401 });
    err.sessionEnded = true;
    throw err;
  }
  // A file goes as its bytes (`knowledge.upload`); any other body is the op's JSON.
  const raw = body instanceof Blob;
  const r = await fetch(
    path,
    method === "POST"
      ? {
          method,
          headers: {
            "Content-Type": raw ? "application/octet-stream" : "application/json",
            ...headers,
            ...DECLARATION,
            ...authHeader(),
          },
          body: raw ? body : JSON.stringify(asDashboardCall(path, body)),
          signal: boundedSignal(signal),
        }
      : { method, headers: { ...headers, ...DECLARATION, ...authHeader() }, signal: boundedSignal(signal) },
  );
  if (r.status === 401 && sent) {
    // The first refusal of the stored token ends the session, before any await, so
    // concurrent ones end it once.
    const ending = sent === token();
    if (ending) signInRejected?.();
    // A single-user install has no sign-in: the stale token is gone (this refusal or a
    // concurrent one dropped it), so the call goes again without it.
    if (isAuthDisabled() && !retried) return send(method, path, body, signal, true, headers);
    // A call raced by another tab's sign-in is not sent again under a token this tab has
    // not checked: Retry sends it, and the error says so instead of "sign in again".
    if (!ending && token() && ownsToken(token())) throw new ApiError({ status: 401, code: "SIGNED_IN_ELSEWHERE" });
    const err = await apiErrorFromResponse(r);
    err.sessionEnded = true;
    throw err;
  }
  if (!r.ok) throw await apiErrorFromResponse(r);
  return r;
}

/** An ok answer's JSON body, its privacy flag observed before anything shows it. A body
 *  that is not JSON (a proxy's page in place of Loom's answer) is an ApiError that says so,
 *  not the parser's words: the dashboard passes a SyntaxError through only for text the
 *  person typed or a file they picked. */
export async function readJson<T>(r: Response): Promise<T> {
  try {
    const body: unknown = await r.json();
    observe(body);
    return body as T;
  } catch (e) {
    // Only the parser's refusal is a body that is not JSON; anything else (a cut body, an
    // abort) keeps its own name. A DOMException is not an Error in every engine.
    if (typeof e !== "object" || e === null || !("name" in e) || e.name !== "SyntaxError") throw e;
    // The status was ok, so a write may well have committed: errorWords says so to a writer.
    throw new ApiError({ status: r.status, code: "ANSWER_UNREADABLE", requestId: r.headers.get("X-Request-Id") ?? "" });
  }
}

/** POST an op's JSON body and parse the answer. `idempotencyKey` goes as the
 *  `Idempotency-Key` header: a call sent again with the same key and body answers what the
 *  first one did, so a retry after a lost answer writes nothing twice. `onRequestId` hears
 *  the answer's `X-Request-Id`, "" without the header: a report of a search names it. */
export async function post<T>(
  path: string,
  body: unknown,
  signal?: AbortSignal,
  opts: { idempotencyKey?: string; onRequestId?: (id: string) => void } = {},
): Promise<T> {
  const headers = opts.idempotencyKey ? { "Idempotency-Key": opts.idempotencyKey } : undefined;
  const r = await request("POST", path, body, signal, headers);
  opts.onRequestId?.(r.headers.get("X-Request-Id") ?? "");
  return readJson(r);
}

/** POST JSON and answer the ok Response unread, for a body that streams (the assistant's
 *  chat). `signal` is required: a stream is bounded by its caller, not the 60 s default.
 *  The request counts as done for the progress bar and the view's call span once its
 *  headers arrive: the caller shows that the body is still coming in. */
export async function postStreaming(
  path: string,
  body: unknown,
  headers: Record<string, string>,
  signal: AbortSignal,
): Promise<Response> {
  return request("POST", path, body, signal, headers);
}

/** POST a file's bytes as the body (`/v1/knowledge.upload?...`), parsed as JSON. Pass a
 *  `signal` for a large file: without one the call is bounded like any other. */
export async function postFile<T>(path: string, file: Blob, signal?: AbortSignal): Promise<T> {
  return readJson(await request("POST", path, file, signal));
}

/** A GET read on the shared request path, parsed as JSON. */
export async function getJson<T>(path: string, opts: RequestOpts = {}): Promise<T> {
  return readJson(await request("GET", path, undefined, opts.signal));
}

/** A GET whose body is not JSON (a download): the ok Response, for the caller to read. */
export async function getResponse(path: string, opts: RequestOpts = {}): Promise<Response> {
  return request("GET", path, undefined, opts.signal);
}

/** The namespace's memory total, and nothing else: `memory.list` with `count_only`, two
 *  cached counts and no page — asking for `limit 1` instead would cost the whole page
 *  statement. */
export async function countMemories(id: Identity, opts: RequestOpts = {}): Promise<number> {
  const r = await post<{ total?: number | null }>(
    "/v1/memory.list",
    { ...id, agent: "*", limit: 1, count_only: true },
    opts.signal,
  );
  return r.total ?? 0;
}

/** Where a decision came from: a meeting transcript, a Slack thread or channel-day, any
 *  other document, or `decision.record` by an agent or a person. */
export type DecisionOrigin = "meeting" | "chat" | "document" | "recorded";

/** A mined decision's outcome quote as the document holds it, with the turn it was said in
 *  (`QuoteOut`). Offsets count from the start of the turn's own recording file. */
export interface DecisionQuote {
  text: string;
  /** null when the document has no turn map or the quote was not located. */
  turn_id: number | null;
  /** '' when unknown. */
  speaker: string;
  offset_start_ms: number | null;
  offset_end_ms: number | null;
  said_at: string | null;
  /** The chat message's own link; '' for meetings. */
  permalink: string;
  /** 1-based; 0 for chat, a Meet export and a quote with no turn. */
  recording_file: number;
  /** 0 when not known. */
  recording_files: number;
  /** "12:34 into the recording", "0:05 into recording 2 of 2", "12:34 into the meeting";
   *  '' with no offset. The one offset text a surface prints. */
  offset_text: string;
  /** The recording's share link (opens at its start), the transcript's own link, or the
   *  chat message; '' when none is known or the document's namespace is not readable. */
  link: string;
  /** What `link` opens; '' with no link. A meeting whose recording link is not kept links
   *  its transcript, where no offset applies. */
  link_kind: "recording" | "transcript" | "chat" | "";
  time_precision: "turn" | "marker" | "section";
  /** "10:00–15:00" for a quote with no turn in a meeting with one recording file; else ''. */
  section_window: string;
}

/** A word of a meeting decision to check against the recording. */
export interface DecisionCheckFlag {
  category: "number" | "name" | "term" | "term_near";
  text: string;
  field: "outcome" | "reasoning" | "scenario" | "alternatives" | "quote";
  quote_index: number | null;
  char_start: number;
  char_end: number;
  offset_ms: number | null;
  said_at: string | null;
  suggestion: string;
  reviewed: boolean;
}

/** A person who confirmed a decision's current content (`ConfirmedBy`). */
export interface DecisionConfirmer {
  /** `human:<subject>`, case-folded; `human:<erased>` once a user erasure reached them. */
  actor: string;
  at: string;
  /** Their verified email was on the item's participant list. */
  participant: boolean;
}

/** Whether a person stands behind a decision at its current content, folded from its
 *  review records (`Confirmation`). */
export interface DecisionConfirmation {
  /** corrected: the current content is a reviewer's correction. */
  state: "unconfirmed" | "confirmed" | "corrected";
  /** Newest first, one entry per person. */
  by: DecisionConfirmer[];
  /** A service account checked the current content; not a confirmation. */
  process_checked: boolean;
  /** A person confirmed an earlier content. */
  stale_review: boolean;
  /** A steward asked for evidence after the newest confirmation. */
  needs_evidence: boolean;
  /** The standing mark that keeps the decision out; null when none stands. */
  marked_wrong: { actor: string; at: string } | null;
}

/** One review record of a decision, served with `include_reviews` (`ReviewEntry`). */
export interface DecisionReview {
  review_id: string;
  /** confirm | correct | reject | withdraw | cleared | process_checked | needs_evidence */
  action: string;
  /** decision.review | memory.verify | stewardship.review | upgrade */
  via: string;
  actor: string;
  at: string;
  participant: boolean;
  /** A correction's changed field names; ["as_admin"] on an admin's withdraw. */
  fields: string[];
  /** A correction's text before and after it; null when that version is no longer kept. */
  before: string | null;
  after: string | null;
  /** Served to writers of the namespace only; '' otherwise. */
  reason: string;
  note: string;
  /** A withdraw's undone review_id. */
  withdraws: string;
}

/** The fields a decision row carries on a read by key or by id; absent on every other row
 *  and from a server a release behind. */
export interface DecisionTrustFields {
  origin?: DecisionOrigin;
  confirmation?: DecisionConfirmation;
  /** The review records, oldest first, on a read with `include_reviews`. */
  reviews?: DecisionReview[] | null;
  check_flags?: DecisionCheckFlag[];
  /** The outcome quote of a mined decision; null for a recorded one. */
  quote?: DecisionQuote | null;
  /** The document the decision was mined from was removed while a person kept the
   *  decision. */
  source_gone?: boolean;
  /** On a read of one decision: the review actions (decision.review) the caller may take,
   *  absent from a server a release behind. */
  review_actions?: string[];
  /** action -> why it is closed to the caller, for the actions shown closed. */
  review_refusals?: Record<string, string>;
  /** action -> the sentence a person reads for that refusal; the dashboard has none of
   *  its own. */
  review_refusal_text?: Record<string, string>;
  /** One of the caller's verified emails is on the meeting's or Slack conversation's
   *  participant list. */
  caller_participant?: boolean;
  /** The action of the caller's standing review: "confirm", "correct" or "" for none. */
  caller_review?: string;
}

/** Wire shape returned by /v1/memory.get. `found=false` means the row
 *  doesn't exist; gate on it before reading the other fields. */
export interface MemoryDetail extends FactScopeFields, DecisionTrustFields {
  found: boolean;
  memory_id?: string;
  value: unknown;
  memory_type: string | null;
  confidence: number | null;
  version: number | null;
  /** `version` as decimal text, exact where the number is rounded: a version is a
   *  nanosecond timestamp above 2^53. */
  version_text?: string | null;
  pinned: boolean;
  created_at: string | null;
  updated_at?: string | null;
  expires_at?: string | null;
  agent?: string;
  user_id?: string;
  session_id?: string;
  source_trace?: string;
  /** How the content entered memory: asserted | extracted | observed | derived |
   *  imported | external. */
  source_class?: string;
  /** The resource the fact was lifted from; "" when none. */
  source_resource_id?: string;
  /** '' | low | medium | high. */
  sensitivity?: string;
  /** SHA-256 of the live value; a write sends it as if_match_sha256. */
  content_sha256?: string;
  /** When the fact became true, and the closing bound of its validity; null when unset. */
  valid_at?: string | null;
  valid_to?: string | null;
  /** Recall credits: reads from a reader that posts outcomes, the ranking signal. */
  recall_count?: number;
  last_recalled_at?: string | null;
  /** Agent reads that returned the key, credited or not (searches, context packs, asks);
   *  only with include_recall_breakdown. */
  served_count?: number | null;
  last_served_at?: string | null;
  /** Agent reads of the key per named agent, last 30 days. */
  recall_by_agent?: Array<{ agent: string; count: number; last_at: string | null }>;
  tags?: string[];
  /** Entity names on the row (memory.get returns them; the drill-down into the Graph
   *  starts from one). */
  entities?: string[];
  status?: string;
  /** For a `status='superseded'` row, the memory_id of the row it retired behind. */
  superseded_by?: string;
  /** Server-enforced cap on the stringified value; NULL = no cap. The
   *  Inspector reads this to preserve the cap when editing the value,
   *  since the write path is write-through. */
  char_limit?: number | null;
  verified_by?: string;
  verified_at?: string | null;
  verification?: VerificationState;
  /** The lock in force (memory.lock): `read_only` | `no_delete`; "" when unlocked or lapsed. */
  lock_mode?: string;
  lock_reason?: string;
  /** When the lock lapses; null when open-ended. */
  lock_until?: string | null;
  locked_by?: string;
  /** On the wire only for a `status='duplicate'` row — the key that answers for it (a
   *  hash-collapsed duplicate, or the destination of a `memory.move` redirect). Absent
   *  otherwise. */
  canonical_key?: string;
  /** Only on a `follow: true` read — the key that was asked for when the canonical was
   *  served instead. */
  resolved_from?: string;
  /** The code the memory is linked to; `symbol` is "" for a file link. */
  code?: CodeLink[];
  /** The upstreams this memory rests on that changed after it was written or last
   *  confirmed, newest first (at most 10); absent when none changed. */
  upstream_changes?: UpstreamChange[];
  upstream_changes_more?: number;
  /** What the read fell back on or left out, each `source: effect (kind)`. */
  degraded?: string[];
  /** The PRs and issues the memory's current text names, in repositories the caller may
   *  read; absent when there is none. */
  events?: EventRef[];
  /** The repositories whose instruction files carry this memory, or whose review declined
   *  its line; absent when there is none. */
  instruction_refs?: InstructionRef[];
  /** Only on a read with `known_as_of` or `as_of`: what the key answers at that time
   *  (`value`, `no_recorded_assertion`, `not_retained`, `withdrawn`, `ended`, `redacted`,
   *  `pending`), the served version's times, and what the answer covers. An answer to
   *  such a read without `coverage` is not an answer for the time asked. */
  verdict?: string;
  coverage?: Coverage | null;
  recorded_at?: string | null;
  superseded_at?: string | null;
  /** When the content of the version served starts to hold; null when it held from an
   *  unknown time until `valid_to`. */
  valid_from?: string | null;
  /** Where `valid_from` comes from: `stated`, `anchor` or `first_write`. */
  valid_basis?: string | null;
  /** Why the version was redacted, as stored; served with the verdict `redacted`. */
  redaction_reason?: string | null;
  /** `current` | `changed` | `deleted`: what happened to the key after the version served. */
  since?: string | null;
  /** `refused` when the text matches a deletion and is not served. */
  withheld?: string | null;
  /** Who wrote the version served. */
  actor?: string;
  /** Who said it and its stage, as on a list entry. */
  said_by?: string;
  stage?: MemoryStage;
  /** The tags a person's edit or pin writes to decide a row that reads undecided by its
   *  tags; empty for any other row. */
  kept_tags?: string[];
}

/** One reason an answer about the past may leave something out. */
export interface CoverageGap {
  kind: string;
  reason: string;
  count?: number | null;
}

/** How well one kind of content is answered for at another time. */
export interface CoverageKind {
  kind: string;
  /** `exact`, `identified`, `today_only` or `none`. */
  level: string;
  /** The earliest record time history of the kind is held from, when the server states it. */
  retained_from?: string | null;
  /** Why the level is not exact. */
  reason?: string | null;
}

/** What an answer about the past covers (`coverage` of a read with a time field). */
export interface Coverage {
  clock: string;
  known_as_of: string;
  as_of?: string | null;
  namespace: string;
  /** True exactly when `gaps` is empty. */
  complete: boolean;
  /** The kinds the answer speaks for: memory alone on a read of content. */
  kinds?: CoverageKind[];
  /** What in the answer is today's and not of the time asked: `ranking`, `vectors` and
   *  `access` on a search. Naming them leaves `complete` as it is. */
  todays?: string[];
  gaps: CoverageGap[];
  /** The block in one line. */
  summary: string;
}

/** What a read of a namespace at another time can answer for (`namespace.history_coverage`). */
export interface HistoryCoverage {
  /** The block for the instant asked, or for the end of the period. */
  coverage: Coverage;
  /** The block for the start of the period; null for an instant. */
  coverage_start?: Coverage | null;
  /** For a period, the keys that changed in it, by kind; null for an instant. */
  changes?: Record<string, number> | null;
}

export interface CodeLink {
  code_namespace: string;
  path: string;
  symbol: string;
  /** The definition's lines at the link's last check; 0 for a file link and for code not found. */
  start_line?: number;
  end_line?: number;
  state: "fresh" | "moved" | "changed" | "unresolved" | "missing";
  changed_since: string;
  /** The `revise` policy's corrected claim for the code as it is now; "" when none. */
  suggestion?: string;
  /** The path and symbol the memory was written against, when the code is now at another; "" otherwise. */
  was_path?: string;
  was_symbol?: string;
}

/** One PR, issue or branch a memory names (`memory.get`'s `events`; the generated `EventRef`). */
export interface EventRef {
  /** "#4127", or a branch name. */
  ref: string;
  kind: "unknown" | "pr" | "issue" | "branch";
  state: "unknown" | "open" | "merged" | "closed";
  /** "not_planned" for an issue closed as not planned. */
  state_reason?: string;
  /** When the item merged or closed. */
  at?: string | null;
  cue?: string;
  /** This item makes the memory out of date now: the memory calls it unfinished, and it
   *  merged or closed after the memory was written and after its last attestation. */
  marks?: boolean;
  /** For a branch: the PR that merged it; 0 otherwise. */
  pr?: number;
}

/** One memory by its org-wide id (`memory.get_by_id`), the shape a conflict's
 *  `conflict_with` names its peer by. `found` is false when no live row carries the id
 *  or the caller cannot read its namespace. */
export interface MemoryById extends DecisionTrustFields {
  found: boolean;
  content_sha256?: string;
  memory_id: string;
  namespace: string;
  /** The identity that holds the row under its key; a read by key names all three. */
  agent?: string;
  user_id?: string;
  session_id?: string;
  memory_key: string;
  value: unknown;
  version: number | null;
  pinned: boolean;
  created_at: string | null;
  /** '' | low | medium | high; a high row is read by key in Memories, not shown here. */
  sensitivity?: string;
}

/** POST /v1/memory.apply_everywhere: whether a new version was written, and why not
 *  (`not_found`, `not_scoped`, `nothing_to_undo`, `history_behind`). */
export interface ApplyEverywhereResult {
  applied: boolean;
  reason: "" | "not_found" | "not_scoped" | "nothing_to_undo" | "history_behind";
  memory_id: string;
  memory_key: string;
  scope_before: string;
  scope_after: string;
  content_sha256: string;
}

export interface VerifyResult {
  found: boolean;
  changed: boolean;
  verified_by: string;
  verified_at: string | null;
  verification: VerificationState;
  content_sha256: string;
}

/** POST /v1/memory.move: rename `fromKey` to `toKey`. The destination is written through
 *  memory.set; the source becomes a `status='duplicate'` redirect (`keepRedirect`,
 *  default) or is tombstoned. Mirrors
 *  `server/memory/api/models_move.py::MemoryMoveOutput`. */
export interface MemoryMoveResult {
  from_key: string;
  to_key: string;
  // True when the source row now redirects to the destination; false when
  // it was tombstoned (keep_redirect: false) or nothing was written (dry run).
  redirected: boolean;
  // The destination row (empty / 0 on a dry run).
  memory_id: string;
  version: number;
  content_sha256: string;
  // memory.set's advisories on the destination write, passed through.
  advisories: string[];
  dry_run: boolean;
  // Dry-run preview of the destination: its type and the first 200 chars.
  memory_type: string;
  value_preview: string;
}

// ===== Datapacks / Grants =====

export type GrantRole = "viewer" | "writer" | "admin";

export interface GrantEntry {
  subject: string;
  role: GrantRole;
  /** 'active' = grant is in force; 'pending' = awaiting admin approval
   *  on a requires_approval namespace. */
  status: "active" | "pending";
  /** When set, the subject is queued for elevation to this role —
   *  `role` is current, `pending_role` is what an admin must approve. */
  pending_role?: GrantRole | null;
  pending_since?: string | null;
  granted_at: string;
  granted_by: string;
  /** The person's other spellings whose rows folded onto this one. */
  also?: string[];
}

/** One page of a namespace's grants, newest first; `next_cursor` reads the next. */
export interface GrantsPage {
  rows: GrantEntry[];
  next_cursor?: string | null;
}

export async function listGrants(
  id: Pick<Identity, "org" | "namespace">,
  opts: { limit?: number; cursor?: string | null } & RequestOpts = {},
): Promise<GrantsPage> {
  return post<GrantsPage>(
    "/v1/grants.list",
    {
      org: id.org,
      namespace: id.namespace,
      limit: opts.limit ?? 100,
      ...(opts.cursor ? { cursor: opts.cursor } : {}),
    },
    opts.signal,
  );
}

/** The newest pending requests in the namespaces the caller administers, org-wide, in one call
 *  — instead of a `grants.list` per administered namespace. An org admin also gets the
 *  requests on namespaces with no admin that they may decide (`has_admin: false`). */
export interface PendingApproval {
  namespace: string;
  kind?: string;
  subject: string;
  current_role: GrantRole;
  requested_role: GrantRole;
  pending_since: string | null;
  has_admin?: boolean;
}
export async function listPendingApprovals(
  org: string,
  namespace?: string,
  opts: RequestOpts = {},
): Promise<{ rows: PendingApproval[] }> {
  // A scoped token's transport gate needs a namespace in every body
  // (IDENTITY_INCOMPLETE otherwise); the handler reads org-wide regardless.
  const body: Record<string, unknown> = { org };
  if (namespace) body["namespace"] = namespace;
  return post<{ rows: PendingApproval[] }>("/v1/grants.pending_for_me", body, opts.signal);
}

// ===== Connected agents =====

export interface ConnectedAgentRow {
  agent: string;
  last_seen: string;
  /** All-time earliest sighting of this agent in agent_events — flags
   *  genuinely-new connections vs. ones merely active in the window. */
  first_seen: string;
  ops: number;
  namespaces_touched: number;
  primary_namespace: string;
  cost_usd: number;
}

/** The sidebar badge's number — agents first seen inside the window that did something — as one aggregate, no rows. */
export async function countNewAgents(
  id: Pick<Identity, "org"> & { namespace?: string; window_hours?: number },
  opts: RequestOpts = {},
): Promise<number> {
  const body: Record<string, unknown> = {
    org: id.org,
    window_hours: id.window_hours ?? 24,
    count_only: true,
  };
  if (id.namespace) body["namespace"] = id.namespace;
  const r = await post<{ new_count?: number | null }>("/v1/agents.connected", body, opts.signal);
  return Number(r.new_count ?? 0);
}

// ===== Conflicts =====

export interface ConflictRow {
  memory_id: string;
  memory_key: string;
  memory_type: string;
  value: unknown;
  version: number;
  pinned: boolean;
  created_at: string;
  conflict_with: string[];
  // The caller's read scope left out a peer the row names (absent from a server that does
  // not say).
  conflict_with_hidden?: boolean;
  content_sha256: string;
  // A high row comes without its value; the inspector reads it by key.
  sensitivity?: string;
  capture_origin?: "claude-code" | "codex" | "";
}

/** The namespace's Review queue counts from one read: `total` conflicted and `proposals`
 *  pending (absent from a server that does not count them). `fresh` counts now instead of
 *  answering from the replica's minute-long cache (the review queue, and the sidebar's read
 *  after a decision; its minute polls take the cache). */
export function countReview(
  id: Pick<Identity, "org" | "namespace">,
  opts: RequestOpts & { fresh?: boolean } = {},
): Promise<ReviewCounts> {
  return post(
    "/v1/conflicts.list",
    { org: id.org, namespace: id.namespace, count_only: true, fresh: opts.fresh },
    opts.signal,
  );
}

export interface ReviewCounts {
  total?: number | null;
  proposals?: number | null;
  backlog?: ConflictBacklog | null;
}

export interface ConflictSourceCounts {
  plugin_captured: number;
  caller_written: number;
  unknown: number;
}

export interface ConflictBacklog {
  pending_judgement: ConflictSourceCounts;
  resolver_judged: ConflictSourceCounts;
  cosine_only: ConflictSourceCounts;
}

// ===== cost.budget_status =====

export interface BudgetStatus {
  namespace: string;
  spent_24h_usd: number | null;
  cap_usd: number;
  cap_source: "namespace" | "global" | "namespace_user" | "global_user" | "uncapped" | "org";
  user_id?: string | null;
  namespace_over_cap?: boolean | null;
  over_cap: boolean;
  pct_of_cap: number | null;
  namespaces_with_spend?: number;
}

/** Current 24h LLM spend vs the effective daily cap for a namespace.
 *  Drives the Usage view's budget bar + the "extraction paused" warning. */
export async function getBudgetStatus(
  id: Pick<Identity, "org" | "namespace">,
  opts: RequestOpts = {},
): Promise<BudgetStatus> {
  return post("/v1/cost.budget_status", { org: id.org, namespace: id.namespace }, opts.signal);
}

// ============================================================
// Self-service namespace membership
// ============================================================

export type Visibility = "private" | "public";

// Admin claim-release: revoke the grants on a namespace whose owner lost their token and
// deactivate it. The name stays reserved.
export interface ClaimReleaseResponse {
  released: boolean;
  namespace: string;
  previous_owner: string;
  grants_revoked: number;
}

export interface MyNamespaceEntry {
  namespace: string;
  role: "viewer" | "writer" | "admin" | "jwt";
  status?: "active" | "pending";
  pending_role?: "viewer" | "writer" | "admin" | null;
  pending_since?: string | null;
  pending_admins?: string[];
  visibility: Visibility;
  /** A client token reads this through its creator's grant; the role is the creator's. Never true for a person's own rows. */
  inherited?: boolean;
  /** "memory" (default), "code" — a repository (the Repositories
   *  section), "qa" — a tracker read live, "bench", or "collection" / "personal" for a
   *  `col-…` collection, which the dashboard shows in the Library. Code and QA
   *  namespaces are reference data, never the landing default, but a claim on one is
   *  pickable: Patterns mode lives there. */
  kind?: "memory" | "code" | "tracker" | "qa" | "bench" | "collection" | "personal";
  /** A collection's title; "" for a namespace, an untitled collection, or a server a release behind. */
  title?: string;
  description: string;
  joined_at: string | null;
  is_new: boolean;
  /** Whether the caller took the namespace up: a session's context pack then reads a memory
   *  namespace's guide and pinned memories, and the coding plugins' file hook a
   *  collection's documents. `null`, or no field from a server a release behind, states
   *  nothing: nothing reads the row's take-up, its grant is a request, or the state could
   *  not be read. */
  in_sessions?: boolean | null;
}

/** POST /v1/namespace.mark_seen: the caller's visit to `namespace`, which takes it up:
 *  list_mine stops calling it new and answers it as in the caller's sessions. */
export async function markNamespaceSeen(org: string, namespace: string): Promise<void> {
  return post("/v1/namespace.mark_seen", { org, namespace });
}

export async function listMine(org: string, opts: RequestOpts = {}): Promise<MyNamespaceEntry[]> {
  const r = await post<{ rows: MyNamespaceEntry[] }>("/v1/namespace.list_mine", { org }, opts.signal);
  return r.rows;
}

export interface MemoryProvenanceLink {
  direction: string; // "out" = this → other; "in" = other → this
  memory_key: string;
  relation: string;
  label: string;
}

export interface MemoryProvenance {
  found: boolean;
  source_trace: string;
  source_kind: string; // conversation | learning | run | contrast | document | extracted | observed | consolidated | app | manual | other
  source_label: string;
  thread_id: string;
  thread_exists: boolean; // is the source conversation live for the caller (retained, in read scope and session reach)?
  thread_title: string;
  agent: string;
  session_id: string;
  run_id: string;
  written_at: string;
  source_resource_id: string; // primary cited source (file/doc/URL), if stamped
  links: MemoryProvenanceLink[]; // authored derived_from/etc. edges (memory.link)
}

export interface CopyToResult {
  copied: boolean;
  target_memory_id: string;
  target_namespace: string;
  target_key: string;
}

export interface SharingAgentRow {
  agent: string;
  writes: number;
  recalls: number;
  cross_namespace_recalls: number;
}
/** One agent's activity inside one namespace: the rows the Flow page filters to the namespace it is showing. */
export interface SharingAgentNamespaceRow extends SharingAgentRow {
  namespace: string;
  /** Median size, in tokens, of the context packs the agent received in the namespace;
   *  null when no pack recorded a size, absent from a server that answers none. */
  pack_tokens_p50?: number | null;
  /** Largest size, in tokens, of the pack section of guides and pinned memories of
   *  taken-up namespaces; null and absent as above. */
  other_namespaces_tokens_max?: number | null;
  /** Largest size, in tokens, of the pack section of recalled hits from taken-up
   *  namespaces; null and absent as above. */
  taken_up_memories_tokens_max?: number | null;
}
export interface SharingNamespaceRow {
  namespace: string;
  role: string;
  visibility: string;
  member_count: number;
  writes_7d: number;
  recalls_7d: number;
  /** Memories the namespace served to agents in the window, context packs included;
   *  null when the read failed, absent from a server that answers none. */
  served_7d?: number | null;
}
export interface SharingSummary {
  subject: string;
  org: string;
  window_days: number;
  totals: {
    writes: number;
    recalls: number;
    cross_namespace_recalls: number;
    namespaces: number;
    agents: number;
  };
  agents: SharingAgentRow[];
  /** Per agent × namespace. */
  agent_namespaces: SharingAgentNamespaceRow[];
  namespaces: SharingNamespaceRow[];
}

export async function getMySharingSummary(opts: RequestOpts = {}): Promise<SharingSummary> {
  return getJson<SharingSummary>("/v1/me/sharing-summary", opts);
}

export interface TokenEntry {
  name: string;
  sa_subject: string;
  namespaces: string[];
  roles: string[];
  ttl_days: number;
  created_by: string;
  created_at: string | null;
  expires_at: string | null;
  revoked_at: string | null;
  revoked_by: string;
  /** Max ts seen on agent_events for this SA's subject. Null = never
   *  used since creation. */
  last_used_at?: string | null;
  /** Made by you, under any spelling of yours (not another person's token that reaches a
   *  namespace you administer). Absent from the previous build's answer. */
  yours?: boolean;
  /** Authoritative per-namespace role map for scoped tokens
   *  (namespace -> "viewer"|"writer"|"admin"), each capped to the minter's
   *  grant. Empty for unscoped tokens (fall back to `roles`). */
  ns_roles?: Record<string, string>;
  /** Where a list token saves, as minted; "" for a `*` token, one with no default target,
   *  or one minted before tokens recorded it. Absent from the previous build's answer. */
  saves_to?: string;
}

/** One namespace of a new token: a name, `*` (every namespace you belong to, now and
 *  later), or a name with the role the token gets there. */
export type TokenNamespace = string | { namespace: string; role: "viewer" | "writer" | "admin" };

export interface TokenCreated {
  /** Shown in this answer only. */
  token: string;
  name: string;
  sa_subject: string;
  org: string;
  /** The claim as minted: `*` and what is named beside it, or the list it reads. */
  namespaces: string[];
  ns_roles: Record<string, string>;
  /** The one role of a token without `ns_roles`; [] for a list with a role each. */
  roles: string[];
  reads_everything: boolean;
  /** Where calls that name no namespace save; "" none; null not readable now. */
  saves_to: string | null;
  created_at: string;
  expires_at: string | null;
  mcp_url: string;
  capture_origin?: "claude-code" | "codex" | null;
  /** Set by `createToken` for a "My coding agent" token; the server does not send it. */
  personal?: boolean;
}

export interface BrowseEntry {
  namespace: string;
  kind?: "memory" | "code" | "tracker" | "qa" | "bench";
  description: string;
  owner_email: string;
  member_count: number;
  requires_approval?: boolean;
  created_at: string;
  /** Resolved join policy, discoverability, the caller's standing, and for a code row the repository and branch it indexes. */
  join_policy?: "open" | "approval" | "closed";
  visibility?: Visibility;
  my_status?: "none" | "pending" | "member";
  my_role?: string;
  repo?: string;
  branch?: string;
  /** The namespace's guide, on a public row or one the caller belongs to: its current revision (0 = none) and one-line summary. */
  guide_revision?: number;
  guide_summary?: string;
}

/** One saved revision of a namespace's guide: who saved it, when and why (`namespace.guide_history`). */
export interface GuideRevision {
  revision: number;
  note: string;
  updated_by: string;
  updated_at: string;
  /** Length of the revision's text; 0 for one that cleared the guide. */
  chars: number;
}

export const GUIDE_HISTORY_LIMIT = 50;

/** A namespace's guide (`namespace.guide_get`); `revision` 0 when it never had one. */
export interface NamespaceGuide {
  found: boolean;
  revision: number;
  content: string;
  summary: string;
  note: string;
  updated_by: string;
  updated_at: string | null;
  /** Of a read at a record time: `current` when the revision read is the newest,
   *  `changed` when a later one exists. */
  since?: string;
  /** Of a read at a record time: when the next revision was written. */
  superseded_at?: string | null;
  /** Of a read at a record time: what the answer covers. A read with a time whose answer
   *  has none is today's guide from a server that did not read the time. */
  coverage?: Coverage | null;
}

export interface GuideSaveResult {
  written: boolean;
  /** The guide moved past `expected_revision`: nothing was written, `current` is what is there now. */
  conflict: boolean;
  revision: number;
  current: NamespaceGuide | null;
}

export interface JoinResponse {
  joined: boolean;
  namespace: string;
  role: "viewer" | "writer" | "admin";
  status?: "active" | "pending";
  /** Set when the request landed pending — what they're queued for. */
  requested_role?: "viewer" | "writer" | "admin" | null;
  /** Subjects who can approve the pending request. */
  pending_admins?: string[];
  joined_at: string;
}

export type CodeId = { org: string; namespace: string };
// Every reader of the shared repository list — the Repositories page, its cards, the
// bell, Setup, the review brief drawer — reads these; two keys (scip_py_lag, has_maintainer) nothing reads stay on
// the server. `tier_health` and `documents` are not named: the server always sends them,
// and a replica of the build before either, during a rolling upgrade, refuses a field it
// does not have.
const CODE_REPOS_FIELDS = [
  "org",
  "namespace",
  "repo",
  "branch",
  "git_head",
  "clone_head",
  "fetch_overdue",
  "fast_tier_lag",
  "scip_lag",
  "scip_producer",
  "indexed_at",
  "last_refresh_at",
  "counts",
  "readable",
  "join_policy",
  "my_status",
  "my_role",
  "source",
  "classification",
  "unreadable_reason",
  "stage",
  "stage_detail",
  "chunks_total",
  "chunks_embedded",
  "embedding_coverage",
  "searchable",
  "docs_namespace",
  "primary_namespace",
  "bound_trackers",
];
/** `code.repos` as the Repositories page reads it: the rows, and whether the page adds and
 *  retires repositories on this deployment (`self_service`; a server before the field
 *  sends none, read as on). */
export async function codeRepos(
  org: string,
  opts: RequestOpts = {},
): Promise<{ repos: CodeRepoSummary[]; self_service?: boolean }> {
  return post<{ repos: CodeRepoSummary[]; self_service?: boolean }>(
    "/v1/code.repos",
    {
      org,
      fields: CODE_REPOS_FIELDS,
    },
    opts.signal,
  );
}

export async function listCodeRepos(org: string, opts: RequestOpts = {}): Promise<CodeRepoSummary[]> {
  return (await codeRepos(org, opts)).repos;
}

export async function codeIndexStatus(id: CodeId, opts: RequestOpts = {}): Promise<CodeIndexStatus> {
  return post<CodeIndexStatus>("/v1/code.index_status", id, opts.signal);
}

export interface TaxonomyEntry {
  value: string;
  count: number;
}
export interface TaxonomyCommunity {
  community_id: number;
  label: string;
  size: number;
  top_entities: string[];
}
export interface TaxonomyResponse {
  tags: TaxonomyEntry[];
  entities: TaxonomyEntry[];
  memory_types: TaxonomyEntry[];
  memory_count: number;
  communities: TaxonomyCommunity[];
  communities_computed_at: string;
}

export async function getTaxonomy(
  id: { org: string; namespace: string },
  opts: { top_n_tags?: number; top_n_entities?: number; top_n_communities?: number } & RequestOpts = {},
): Promise<TaxonomyResponse> {
  return post<TaxonomyResponse>(
    "/v1/namespace.taxonomy",
    {
      org: id.org,
      namespace: id.namespace,
      top_n_tags: opts.top_n_tags ?? 20,
      top_n_entities: opts.top_n_entities ?? 40,
      top_n_communities: opts.top_n_communities ?? 12,
    },
    opts.signal,
  );
}

// The planes the shell does not call live in api/*.ts; the barrel re-exports them for every importer.
export * from "./api/memory";
export * from "./api/grants";
export * from "./api/conflicts";
export * from "./api/tokens";
export * from "./api/namespaces";
export * from "./api/historyCoverage";
export * from "./api/knowledge";
export * from "./api/conversations";
export * from "./api/admin";
export * from "./api/review";
// The audit-log read the sidebar badge calls, kept apart from admin.ts so the shell carries only it.
export * from "./api/audit";
export * from "./api/autoResolve";
export * from "./api/collections";
export * from "./api/search";
export * from "./api/profile";
export * from "./api/code";
export * from "./api/runs";
export * from "./api/facts";
export * from "./api/tracker";
export * from "./api/assistant";
export * from "./api/skills";
export * from "./api/signIn";
