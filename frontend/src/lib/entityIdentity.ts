// How the dashboard words identity: which stored entity names are one entity in a namespace
// and the decisions people made about them. The Graph view's Identity section, the memory
// drawer's entity chip, the decision dialog, the name picker and Settings → Structure's
// Entity identity panel take every word they print from here, and share the list merge and
// the batch limits.
import type {
  AutomaticJoin,
  ClusterMember,
  DecideAnswer,
  DecideInput,
  DecisionKind,
  DecisionView,
  GateReason,
  PersonDecisionRef,
  PreviewCount,
  UpgradeSeparated,
} from "../api/entity";
import type { IdentityEntry } from "../api/facts";
import { parseChTime } from "./chTime";
import { ApiError } from "./errors";
import { andList, shortDay } from "./format";
import { actorName } from "./grantSubject";
import { stewardName } from "./stewardship";

// ===== Limits =====

/** Calls an entity batch keeps out at once: dry runs, then commits. */
export const BATCH_CALLS = 4;
/** Names one batch dialog lists. */
export const BATCH_NAMES = 50;
/** Members a cluster view lists; the server cuts there and counts the rest. */
export const MEMBERS_SHOWN = 50;
/** Characters the name picker and the panel's name boxes wait for. */
export const MIN_PREFIX = 2;
/** The wait after the last keystroke before a name box reads. */
export const PREFIX_WAIT_MS = 200;
/** Days the upgrade's separations stay listed after the pass. */
export const LISTED_DAYS = 90;
const DAY_MS = 86_400_000;

// ===== Who and when =====

/** A decision's author as a person reads it: `human:ana@x` is ana@x, a service account
 *  its name, an erased one "a removed account". */
export const who = (actor: string | null | undefined) => stewardName(actor ? actorName(actor) : "<erased>");

/** A decision's day, as lists print days. */
export const day = (time: string | null | undefined) => shortDay(time);

/** ": <reason>", or nothing when the reason is empty (an erasure emptied it). */
const said = (reason: string | null | undefined) => (reason?.trim() ? `: ${reason.trim()}` : "");
/** "'<reason>'" after a colon, or nothing. */
const quoted = (reason: string | null | undefined) => (reason?.trim() ? `: '${reason.trim()}'` : "");

// ===== Gate reasons and counts =====

/** Why the identifier gate keeps two names apart, in words. */
export const GATE_REASON: Record<GateReason, string> = {
  digit_runs: "different digit runs",
  file_paths: "two file paths",
  urls: "two web addresses",
  error_names: "two error names",
  identifiers: "two different identifiers",
};

/** The reason filter's order: abbreviations such as `k8s` sit under digit runs. */
export const GATE_ORDER: GateReason[] = ["digit_runs", "file_paths", "urls", "error_names", "identifiers"];

export const gateReason = (reason: string) => GATE_REASON[reason as GateReason] ?? reason.replace(/_/g, " ");

/** A name's graph degree: how often it appears beside another name, never a row count. */
export const coMentions = (n: number) => `${n.toLocaleString()} co-mention${n === 1 ? "" : "s"}`;
export const CO_MENTIONS_TIP = "times this name appears beside another name";

/** A taxonomy row's count: live memories naming it or a name joined to it. */
export const memoriesNaming = (n: number) => `${n.toLocaleString()} ${n === 1 ? "memory" : "memories"}`;
export const MEMORIES_TIP = "live memories naming this name or a name joined to it";

export const BAND: Record<string, string> = { high: "high", medium: "medium", low: "low" };

// ===== Shared lines =====

export const ROLLOUT = "Identity decisions become available when every server runs this release.";
export const UNREAD = "Identity could not be read: names show as written.";
export const PAST_TIME = "Identity decisions hold for every date.";
export const ONLY_ADMIN = "Only a namespace admin can change identity.";
export const IDENTIFIERS_DIFFER = "Two different commits (or versions) are never one entity.";
export const NOT_JOINABLE = "Two different versions (or commits) are never one entity";
export const HIDDEN = "hidden";
export const AUTOMATIC = "automatic";
export const DECIDED = "decided";
export const REVOKE = "Revoke…";
export const NOT_THE_SAME = "Not the same";
export const NOT_AN_ENTITY = "Not an entity";
export const SAME_ENTITY_AS = "Same entity as…";
export const OPEN_IDENTITY = "Open identity";
export const SHOW_MORE = "Show more";
export const RETRY = "Retry";

export const SECTION = "Identity";
export const LOADING_IDENTITY = "Loading identity";
export const THE_IDENTITY = "the identity";
export const OTHER_NAMES = "Other names of this entity";
export const DECISIONS_ON_NAME = "Decisions on this name";
export const SHOWN_AS = "Shown as";
/** A fact whose single-valued relation another name of its cluster states newer. */
export const NOT_CURRENT = "not current";

export const notTheSameName = (other: string) => `Not the same as ${other}`;
export const revokeName = (d: Pick<DecisionView, "decision" | "names">) => `Revoke: ${decisionWords(d)}`;
export const notAnEntityName = (name: string) => `Not an entity: ${name}`;
export const sameEntityAsName = (name: string) => `Same entity as… for ${name}`;

/** "and 12 more" under a cluster listed to 50 members. */
export const andMore = (total: number, shown = MEMBERS_SHOWN) => `and ${(total - shown).toLocaleString()} more`;

/** The `UNKNOWN_OP` or `SCHEMA_PENDING` of a server a release behind, or of one whose
 *  migration has not run: the decision controls wait for the rollout. */
export function rollingOut(e: unknown): boolean {
  return e instanceof ApiError && (e.code === "UNKNOWN_OP" || e.code === "SCHEMA_PENDING");
}

/** The answer read names as written: the identity could not be read in time. */
export const identityUnread = (degraded: readonly string[] | null | undefined) =>
  !!degraded?.some((d) => /: identity_unavailable\b/.test(d));
/** The answer's gather was cut: some names of a cluster may be left out. */
export const identityCapped = (degraded: readonly string[] | null | undefined) =>
  !!degraded?.some((d) => /: identity_capped\b/.test(d));

// ===== Decisions in words =====

const other = (names: readonly string[], about?: string) =>
  names.length > 1 ? (names[0] === about ? names[1] : about && names[1] === about ? names[0] : names[1]) : "";

/** What a decision says, from the side of `about` when it names it. */
export function decisionWords(d: Pick<DecisionView, "decision" | "names">, about?: string): string {
  const [first] = d.names;
  if (d.decision === "not_entity") return about === first ? NOT_AN_ENTITY : `'${first}' is not an entity`;
  const pair = about && d.names.includes(about) ? other(d.names, about) : `${first} and ${d.names[1] ?? ""}`;
  if (about && d.names.includes(about)) return d.decision === "same" ? `Same entity as ${pair}` : notTheSameName(pair);
  return d.decision === "same" ? `${pair} are the same entity` : `${pair} are not the same`;
}

/** Who made a decision in force and when, with its reason. */
export const decidedLine = (d: Pick<DecisionView, "actor" | "decided_at" | "reason">) =>
  `${capital(who(d.actor))} on ${day(d.decided_at)}${said(d.reason)}`;

/** A revoked decision: "Revoked by <who> on <date>: <reason>". */
export const revokedLine = (d: Pick<DecisionView, "revoked_by" | "revoked_at" | "revoke_reason">) =>
  `Revoked by ${who(d.revoked_by)} on ${day(d.revoked_at)}${said(d.revoke_reason)}`;

/** The kind filter of the Decisions list. */
export const KIND_LABEL: Record<DecisionKind, string> = {
  same: "Same entity",
  different: "Not the same",
  not_entity: "Not an entity",
};

/** An automatic alias's badge detail: its strategy in words and its confidence band. */
export const automaticDetail = (m: Pick<ClusterMember, "strategy_label" | "confidence_band">) =>
  [m.strategy_label, m.confidence_band ? `${BAND[m.confidence_band] ?? m.confidence_band} confidence` : ""]
    .filter(Boolean)
    .join(" · ");
/** The confidence on hover. */
export const confidenceTip = (confidence: number | null | undefined) =>
  confidence == null ? "" : `confidence ${confidence.toFixed(2)}`;

/** The entity chip's alias line. `decidedBy` is null when the decision was not among those
 *  read: the line then names no one. */
export function sameAsLine(display: string, how: { automatic: string } | { decidedBy: string | null }): string {
  if ("automatic" in how)
    return `Same entity as ${display} (${how.automatic ? `automatic, ${how.automatic}` : "automatic"})`;
  return how.decidedBy === null
    ? `Same entity as ${display} (decided)`
    : `Same entity as ${display} (decided by ${who(how.decidedBy)})`;
}

/** An automatic join a person decision applies to, in place of **Not the same**. The
 *  decision a join carries names no name, so a `not_entity` says only who made it. */
export function joinDecidedLine(pd: PersonDecisionRef): string {
  if (pd.decision === "different") return `Marked not the same by ${who(pd.actor)}`;
  if (pd.decision === "same") return `Confirmed the same by ${who(pd.actor)}`;
  return `Marked not an entity by ${who(pd.actor)}`;
}

/** An upgrade separation on a node: "Separated from <x> by the upgrade (<reason>)". */
export const separatedLine = (
  s: Pick<UpgradeSeparated, "mention" | "former_canonical" | "gate_reason">,
  about: string,
) =>
  `Separated from ${s.mention === about ? s.former_canonical : s.mention} by the upgrade (${gateReason(s.gate_reason)})`;

/** A separated pair a person joined again. */
export const restoredLine = (r: PersonDecisionRef) => `Restored by ${who(r.actor)} on ${day(r.decided_at)}`;

/** Whether an upgrade separation is still listed: 90 days after the pass. */
export function stillListed(at: string | null | undefined, now = Date.now()): boolean {
  const t = parseChTime(at);
  return !t || now - t.getTime() < LISTED_DAYS * DAY_MS;
}

/** "Listed until <day>", 90 days after the pass swept the namespace. */
export function listedUntil(sweptAt: string): string {
  const t = parseChTime(sweptAt);
  return t ? `Listed until ${shortDay(new Date(t.getTime() + LISTED_DAYS * DAY_MS).toISOString())}` : "";
}

// ===== The graph search's notices =====

/** The walk matched the asked name through other names of its cluster. */
export function matchedThrough(entry: Pick<IdentityEntry, "asked" | "members_used" | "members_total">): string | null {
  const others = entry.members_used.filter((n) => n !== entry.asked);
  if (others.length === 0) return null;
  const more = Math.max(0, (entry.members_total ?? 0) - entry.members_used.length);
  return `Matched through ${andList(more ? [...others, `${more.toLocaleString()} more`] : others)}`;
}

/** A hidden name the walk asked for: who hid it and when. */
export function hiddenNotice(name: string, by: string | null, at: string | null): string {
  return by ? `'${name}' is marked not an entity by ${who(by)} on ${day(at)}` : `'${name}' is marked not an entity`;
}

/** Several hidden names of one cluster: revoking one alone would leave the others hidden. */
export const hiddenTogether = (names: readonly string[]) =>
  `${andList(names.map((n) => `'${n}'`))} are marked not an entity`;

export const revokeAll = (k: number) => `Revoke all ${k}…`;

// ===== Panel =====

export const PANEL = "Entity identity";
export const PANEL_CAPTION = "Which stored names are one entity here, and the decisions people made about them.";
export const NAMES = "Names";
export const DECISIONS = "Decisions";
export const AUTOMATIC_JOINS = "Automatic joins";
export const SEPARATED = "Separated by the upgrade";
export const FIND_NAME = "Find a name";
export const NO_NAMES = "No names yet: they appear once memories name entities.";
export const NO_DECISIONS = "No decision recorded.";
/** The kind filter matches none of the decisions read so far; Show more reads further. */
export const NONE_OF_KIND = "None of the decisions read so far is of this kind.";
export const NO_JOINS = "No automatic join to review.";
export const NO_SEPARATED = "No pair left to review.";
export const HIDE_DECIDED = "Hide decided";
export const HIDE_RESTORED = "Hide restored";
export const REVOKE_SELECTED = "Revoke selected";
export const ALL_KINDS = "Every kind";
export const ALL_REASONS = "Every reason";
export const MEMBERS_UNREAD = "Other names joined to it could not be read; open it to see them.";
export const PASS_PENDING =
  "The upgrade has not re-decided this namespace's joins yet. Pairs it separates will show here.";
export const PASS_UNREAD = "Whether the upgrade has re-decided this namespace's joins could not be read.";
export const FULL_HISTORY = "Full history in Settings";

export const FIND_PAIR = "Find a pair by name";
export const KIND_FILTER = "Kind of decision";
export const REASON_FILTER = "Separation reason";
export const SHOW_OTHER_NAMES = "Other names";
export const JOINS_CAPPED = "These joins come from the namespace's first 100,000 joined names, by name.";
/** What each list holds, for its loading and error lines. */
export const THINGS = {
  names: "names",
  members: "the other names",
  decisions: "decisions",
  joins: "automatic joins",
  separated: "separated pairs",
} as const;

export const reasonOption = (reason: GateReason, count: number | undefined) =>
  `${GATE_REASON[reason]} (${(count ?? 0).toLocaleString()})`;

/** An automatic join's row. */
export const joinedTo = (j: Pick<AutomaticJoin, "mention" | "canonical">) => `${j.mention} joined to ${j.canonical}`;
/** Not the same on a join row, by its accessible name. */
export const notTheSamePair = (j: Pick<AutomaticJoin, "mention" | "canonical">) =>
  `Not the same: ${j.mention} and ${j.canonical}`;
/** An upgrade separation's row. */
export const separatedPair = (s: Pick<UpgradeSeparated, "mention" | "former_canonical">) =>
  `${s.mention} and ${s.former_canonical}`;

// ===== Name picker =====

export const TYPE_TWO = "Type at least 2 characters";
export const PICK_LABEL = "Stored name";
export const noStoredName = (typed: string) => `No stored name matches '${typed}'`;
export const LOADING_NAMES = "Loading names";

// ===== The decision dialog =====

export const CHECKING = "Checking what this changes…";
export const NOT_COUNTED = "Not counted in time";
/** The counts a dry run may leave unfinished, as the preview names them. */
export const COUNT_LABEL: Record<PreviewCount, string> = {
  facts_by_name: "facts per name",
  facts_no_longer_current: "facts that stop being current",
  rows_not_separated: "facts that stay joined in search",
  type_conflict: "entity types",
};
/** "Not counted in time: facts per name", one line per count the server named. */
export const notCounted = (count: PreviewCount) => `${NOT_COUNTED}: ${COUNT_LABEL[count]}`;
/** A commit that applied nothing and whose answer names no decision. */
export const NOTHING_CHANGED = "Nothing was recorded: the decision was already in force.";
export const PREVIEW_AGAIN = "Preview again";
export const TRY_AGAIN = "Try again";
export const CONFIRM = "Confirm";
export const KEEP_WHICH = "Keep which name?";
export const REASON = "Reason";
export const ONE_THING = "These look like different identifiers. They are one thing.";
export const DECIDE_UNKNOWN = "Decide before a memory names it";
export const CAPPED_WARNING =
  "This name is joined to more names than one read gathers, so the preview may leave some out.";
export const CLUSTER_TOO_LARGE =
  "This name is joined to more names than one decision can change. Mark the wrong members Not the same first, or ask an operator.";
export const UNAVAILABLE_NOTHING_RECORDED = "Identity could not be read in time, so nothing was recorded. Try again.";
export const NOT_ENTITY_LATER =
  "Spellings written later are not hidden; hide them from the Names list when they appear.";
export const TYPE_DIFFERS = "The names have different entity types";
export const NAMES_JOIN = "Names this joins";
export const NAMES_SEPARATE = "Names this separates";
export const NAMES_HIDE = "Names this hides";
export const NAMES_SHOW = "Names this shows again";

/** The dialog's title for each decision. */
export const TITLE: Record<DecideInput["decision"], string> = {
  same: "Same entity as…",
  different: "Not the same",
  not_entity: "Not an entity",
  revoke: "Revoke a decision",
};
export const BATCH_TITLE = { not_entity: "Not an entity", revoke: "Revoke decisions" } as const;

/** Where the decision lands: every date, this namespace alone. */
export const appliesTo = (namespace: string) => `The decision applies to every date and only to ${namespace}.`;

export const alreadyInForce = (d: Pick<DecisionView, "decided_at" | "actor">) =>
  `Already in force since ${day(d.decided_at)} by ${who(d.actor)}`;
export const alreadyRevoked = (d: Pick<DecisionView, "revoked_at" | "revoked_by">) =>
  `Already revoked on ${day(d.revoked_at)} by ${who(d.revoked_by)}`;

/** One name's counts in the preview. */
export const factCounts = (triples: number, rows: number) =>
  `${triples.toLocaleString()} fact${triples === 1 ? "" : "s"}, ${rows.toLocaleString()} ${rows === 1 ? "memory" : "memories"}`;

/** "`acme` stops being current for works_at; `globex` wins". */
export const stopsCurrent = (f: { losing_value: string; relation: string; winning_value: string }) =>
  `${f.losing_value} stops being current for ${f.relation}; ${f.winning_value} wins`;

export const rowsNotSeparated = (n: number) =>
  `${n.toLocaleString()} fact${n === 1 ? "" : "s"} written before this release stay joined in search's entity filter`;

export const typeConflict = (types: Record<string, string[]>) =>
  `${TYPE_DIFFERS}: ${Object.entries(types)
    .map(([type, names]) => `${type} (${names.join(", ")})`)
    .join("; ")}`;

export const unknownName = (name: string, near: readonly string[]) =>
  near.length
    ? `No memory names '${name}' yet. Nearest stored names: ${near.join(", ")}`
    : `No memory names '${name}' yet.`;

/** A batch member left out of the dialog's list. */
export const notListed = (n: number) =>
  `${n.toLocaleString()} more members are not listed; mark them from the Names list.`;

/** Which members of a cluster stay visible when some are left unticked. */
export const staysVisible = (names: readonly string[]) =>
  `${andList(names.map((n) => `'${n}'`))} ${names.length === 1 ? "stays" : "stay"} visible.`;

/** A 409 against a decision in force, by its kind. */
export function blockingLine(b: {
  decision: string;
  names: string[];
  actor: string;
  decided_at: string;
  reason?: string;
}): string {
  const by = capital(who(b.actor));
  // An erased author's reason is empty: nothing in quotes.
  const why = b.actor === "<erased>" ? "" : quoted(b.reason);
  const when = day(b.decided_at);
  if (b.decision === "different") return `${by} marked these not the same on ${when}${why}. Revoke that first.`;
  if (b.decision === "same") return `${by} recorded these as the same entity on ${when}${why}. Revoke that first.`;
  return `${by} marked '${b.names[0] ?? ""}' not an entity on ${when}${why}. Revoke that first.`;
}

/** What a committed decision did, for the live region and the toast. */
export function doneLine(input: DecideInput, answer: DecideAnswer): string {
  const a = answer.decision?.names[0] ?? input.entity ?? "";
  const b = answer.decision?.names[1] ?? input.other ?? "";
  if (input.decision === "same") return `Recorded: ${a} and ${b} are the same entity.`;
  if (input.decision === "different") return `Recorded: ${a} is not the same as ${b}.`;
  if (input.decision === "not_entity") {
    const shown = (answer.cluster_after?.members ?? []).filter((m) => !m.hidden).map((m) => m.name);
    return shown.length
      ? `'${a}' is hidden; ${andList(shown.map((n) => `'${n}'`))} still ${shown.length === 1 ? "shows" : "show"}.`
      : `'${a}' is hidden.`;
  }
  return answer.decision ? `Revoked: ${decisionWords(answer.decision)}.` : "Revoked.";
}

/** A batch's result: "3 of 4 names marked not an entity." */
export const batchDone = (kind: "not_entity" | "revoke", k: number, n: number) =>
  kind === "not_entity" ? `${k} of ${n} names marked not an entity.` : `${k} of ${n} decisions revoked.`;

/** One refusal of a batch, by name. */
export const refusedLine = (name: string, why: string) => `${name}: ${why}`;

const capital = (s: string) => s.charAt(0).toUpperCase() + s.slice(1);

// ===== A list after a decision =====

/**
 * A list read again from its first page after a decision made from it, merged into what is
 * shown by the list's order: shown rows at or before the answer's last position give way to
 * the answer's rows, rows after it stay, and an answer with no next page replaces them all.
 * The cursor kept is the one for the furthest row shown: the answer's only when it reaches
 * every row shown.
 */
export function mergeReRead<T>(
  shown: readonly T[],
  heldCursor: string | null,
  fresh: readonly T[],
  freshCursor: string | null,
  order: (a: T, b: T) => number,
): { rows: T[]; cursor: string | null } {
  const last = fresh.at(-1);
  if (!freshCursor || last === undefined) return { rows: [...fresh], cursor: freshCursor ?? null };
  const kept = shown.filter((r) => order(r, last) > 0);
  return { rows: [...fresh, ...kept], cursor: kept.length ? heldCursor : freshCursor };
}

/** The Automatic joins list's order: lowest confidence first, then by name. */
export const joinOrder = (a: AutomaticJoin, b: AutomaticJoin) =>
  a.confidence - b.confidence || compare(a.mention, b.mention);
/** The Decisions list's order: by name, then decision id. */
export const decisionOrder = (a: DecisionView, b: DecisionView) =>
  compare(a.names[0] ?? "", b.names[0] ?? "") || compare(a.decision_id, b.decision_id);
/** Whether `name` starts with `prefix`, or one of its parts between separators does: the
 *  server's name search (`entity_blocking.TOKEN_SPLIT`). */
const nameMatches = (name: string, prefix: string) =>
  name.startsWith(prefix) || name.split(/[-/._ ]+/).some((part) => part.startsWith(prefix));

/** The name a Separated by the upgrade row is listed by: its first name, or under a name
 *  search the name the search matches, the smaller one when both do. */
function separatedName(s: UpgradeSeparated, prefix: string): string {
  if (!prefix) return s.mention;
  const p = prefix.normalize("NFKC").toLowerCase();
  const [a, b] = [s.mention, s.former_canonical];
  if (nameMatches(a, p) && nameMatches(b, p)) return a < b ? a : b;
  return nameMatches(a, p) ? a : b;
}

/** The Separated by the upgrade list's order under a name search (`""` for none): by the
 *  name the row is listed by, then entry id, as the server pages it. */
export const separatedOrder = (prefix: string) => (a: UpgradeSeparated, b: UpgradeSeparated) =>
  compare(separatedName(a, prefix), separatedName(b, prefix)) || compare(a.decision_id, b.decision_id);

const compare = (a: string, b: string) => (a < b ? -1 : a > b ? 1 : 0);
