// The words of a run: its state, its checks, how its commits and decisions came, who sees
// it, and the run detail's section lines. The answered-via, link-source, pending-cause,
// unread-question and empty-summary sentences, and the plugin clients, are those of
// tests/fixtures/run_words.json, which the CLI prints too; runWords.test.ts holds each to
// the fixture.
import type { BadgeState } from "@clickhouse/click-ui/Badge";
import type {
  CheckResult,
  CheckSummary,
  LinkSource,
  PendingCause,
  QuestionStatus,
  RunStateName,
  VisibleTo,
} from "../api";
import { parseChTime } from "./chTime";
import { actorName, displaySubject } from "./grantSubject";

/** Whose run it is, as the words name them: the viewer, a person by name, or a service. */
export type Who = { kind: "you" } | { kind: "person"; name: string } | { kind: "service" };

const HUMAN = "human:";

export function whoOf(actor: string, own: boolean): Who {
  if (own) return { kind: "you" };
  if (actor.startsWith(HUMAN)) return { kind: "person", name: displaySubject(actor.slice(HUMAN.length)) };
  return { kind: "service" };
}

/** Whether `actor` is the viewer's own `human:` label, in any case. Only where the server
 *  answers no `own` or `for_me` of its own. */
export function isMyActor(actor: string, subject: string): boolean {
  return actor.toLowerCase() === (HUMAN + subject).toLowerCase();
}

/** The person a run is named by on its page; a service's run is "a service run". */
export function whoName(who: Who): string {
  return who.kind === "you" ? "you" : who.kind === "person" ? who.name : "a service run";
}

/** The facts a state is worded from: run.get's `state` beside the run's start and checks. */
export interface StateFacts {
  state: RunStateName;
  reason: string;
  client: string;
  checks: readonly CheckSummary[];
  state_since: string | null;
  last_activity_at: string | null;
  started_at: string | null;
}

/** A state as a chip reads it: "`lead`: `detail` <time>", `time` being the field a
 *  `ListTime` prints ("12m ago"), so no detail ends in "since" or "for". */
export interface StateText {
  lead: string;
  detail: string;
  tone: BadgeState;
  time: string | null;
}

// How long a run with no live signal yet reads "Starting" before "No live status".
const STARTING_MS = 60_000;

/** The clients a Loom plugin runs in: their runs report live state (an older plugin is the
 *  cause when one does not) and have their summary filled from the session's briefs. */
export const PLUGIN_CLIENTS: ReadonlySet<string> = new Set(["claude-code", "codex"]);

const WAITING_DETAIL: Record<string, string> = {
  question: "question, asked",
  task_blocked: "task blocked",
  permission: "permission prompt shown",
  asked_in_session: "question in the session, asked",
  turn_ended: "replied",
};

const CLOSED: Partial<Record<RunStateName, { lead: string; tone: BadgeState }>> = {
  completed: { lead: "Completed", tone: "success" },
  failed: { lead: "Failed", tone: "danger" },
  cancelled: { lead: "Cancelled", tone: "neutral" },
};

export function stateWords(s: StateFacts, who: Who, now: number = Date.now()): StateText {
  const closed = CLOSED[s.state];
  if (closed) return { ...closed, detail: "ended", time: s.state_since };
  switch (s.state) {
    case "working":
      return { lead: "Working", detail: "last activity", tone: "success", time: s.last_activity_at };
    case "waiting_on_person": {
      const lead = who.kind === "service" ? "Waiting on a person" : `Waiting on ${whoName(who)}`;
      return { lead, detail: WAITING_DETAIL[s.reason] ?? "", tone: "info", time: s.state_since };
    }
    case "stuck":
      if (s.reason === "idle")
        return { lead: "Stuck", detail: "last activity", tone: "warning", time: s.last_activity_at };
      if (s.reason === "repeated_failure") {
        const failing = failingCheck(s.checks);
        return { lead: "Stuck", detail: failing ? checkPhrase(failing) : "", tone: "warning", time: null };
      }
      return { lead: "Stuck", detail: "", tone: "warning", time: null };
    case "unknown": {
      const started = parseChTime(s.started_at);
      if (started && now - started.getTime() < STARTING_MS)
        return { lead: "Starting", detail: "", tone: "neutral", time: null };
      const detail = PLUGIN_CLIENTS.has(s.client)
        ? "update the Loom plugin and start a new session"
        : "this client does not report it";
      return { lead: "No live status", detail, tone: "neutral", time: null };
    }
    default: {
      // A state this build does not know: its name, read as a lead.
      const name = String(s.state).replace(/_/g, " ");
      return { lead: name.charAt(0).toUpperCase() + name.slice(1), detail: "", tone: "neutral", time: null };
    }
  }
}

const FAILED: ReadonlySet<CheckResult> = new Set(["fail", "error"]);

/** "pytest passing", "pytest failing, 3 in a row", "pytest failing", "pytest skipped". */
export function checkPhrase(c: Pick<CheckSummary, "name" | "latest" | "streak">): string {
  if (c.latest === "pass") return `${c.name} passing`;
  if (c.latest === "skipped") return `${c.name} skipped`;
  return c.streak > 1 ? `${c.name} failing, ${c.streak} in a row` : `${c.name} failing`;
}

export function checksLine(cs: readonly CheckSummary[]): string {
  return cs.map(checkPhrase).join("; ");
}

/** The failing check with the longest streak, the most recently run on a tie; null when
 *  none fails. */
export function failingCheck(cs: readonly CheckSummary[]): CheckSummary | null {
  let best: CheckSummary | null = null;
  for (const c of cs) {
    if (!FAILED.has(c.latest)) continue;
    if (
      !best ||
      c.streak > best.streak ||
      (c.streak === best.streak && ranAt(c.last_ran_at) > ranAt(best.last_ran_at))
    ) {
      best = c;
    }
  }
  return best;
}

function ranAt(time: string | null | undefined): number {
  return parseChTime(time)?.getTime() ?? 0;
}

export const LINK_SOURCE_WORDS: Record<Exclude<LinkSource, "">, string> = {
  explicit: "by PR number",
  branch: "by branch",
  trailer: "by trailer",
  sha: "by commit",
  direct: "pushed to trunk",
};

/** How a commit or pull request was linked to the run ("by branch"); "" for none, or for a
 *  source this build has no words for: the server's `source` is open. */
export function linkSourceWords(source: string): string {
  return (LINK_SOURCE_WORDS as Partial<Record<string, string>>)[source] ?? "";
}

export const PENDING_CAUSE_WORDS: Record<PendingCause, string> = {
  pr_history_off: "Waiting for PR history: an operator turns it on",
  repo_not_indexed: "Waiting for this repository to be indexed",
  not_merged: "Not merged yet",
};

// `<maker>` stands for `decisionMaker(...)`, filled by `answeredViaWords`.
const ANSWERED_VIA: Record<string, string> = {
  dashboard: "answered in the dashboard",
  in_session: "answered in session",
  cli: "answered in a terminal",
  mcp: "answered by an agent (<maker>)",
  agent_http: "answered by an agent's shell (<maker>)",
  http: "answered through the API",
};

/** Who made a decision, as `answeredViaWords` names an agent: its actor's name and, when
 *  the decision names its run, that run ("maya, run cc-1234"). An answer records its maker
 *  as an actor label (`human:maya`, `process:sa:factory-a1b2c3`); a direct record can name
 *  a bare agent (`claude-code`). */
export function decisionMaker(maker: string, runId = ""): string {
  const name = actorName(maker);
  return runId ? `${name}, run ${runId}` : name;
}

/** How a decision's answer reached Loom; "" for a value that names none. */
export function answeredViaWords(via: string, maker: string): string {
  return (ANSWERED_VIA[via] ?? "").replace("<maker>", maker);
}

export const QUESTION_STATUS_WORDS: Record<QuestionStatus, string> = {
  open: "Open",
  answered: "Answered",
  settled_by_precedent: "Settled by precedent",
  dismissed: "Dismissed",
  expired: "Expired",
};

/** "Visible to: you, readers of my-team, maintainers of acme/api"; "" for none. */
export function visibleToLine(v: readonly VisibleTo[]): string {
  if (v.length === 0) return "";
  const part = (t: VisibleTo) => {
    switch (t.kind) {
      case "you":
        return "you";
      case "namespace_readers":
        return `readers of ${t.name}`;
      case "repo_maintainers":
        return `maintainers of ${t.name}`;
      case "repo_readers":
        return `readers of ${t.name}'s code`;
    }
  };
  return `Visible to: ${v.map(part).join(", ")}`;
}

// A home directory at the start of a path: macOS, Linux, root's, Windows.
const HOME = /^(?:\/Users\/[^/]+|\/home\/[^/]+|\/root|[A-Za-z]:\\Users\\[^\\]+)(?=$|[/\\])/;

/** A worktree path with its home directory written `~`. */
export function shortHome(cwd: string): string {
  return cwd.replace(HOME, "~");
}

export const NO_RUN_HERE = "No run you can read has this id.";
export const NO_READABLE_RUN = "No run you can read is linked.";
export const RUNS_SHARED_HOW = "Runs are shared through a team namespace or a grant.";
/** The words of `RUNS_SHARED_HOW` that link to the Sharing page. */
export const RUNS_SHARED_LINK = "a team namespace or a grant";

/** The words of `detailsHidden` that link to the Sharing page. */
export const SHARE_LINK = "share a team namespace";

/** What a viewer reads of a run they see only the presence of. */
export function detailsHidden(actor: string, namespace: string): string {
  return actor.startsWith(HUMAN)
    ? `Details hidden: ask ${displaySubject(actor.slice(HUMAN.length))} for read on ${namespace}, or ${SHARE_LINK}.`
    : `Details hidden: ask an admin of ${namespace} for read, or ${SHARE_LINK}.`;
}

export const UNREAD_QUESTION = "It waits on a question in an inbox you do not read.";

export const NO_REQUIREMENTS = "No requirements declared for this run.";

export function requirementWords(covered: boolean): string {
  return covered ? "covered" : "no passing check";
}

/** The Summary section of a run with none. A coding plugin's run (`client`, its live state's
 *  or else the run's environment) has it filled from the session's briefs as it goes; any
 *  other run holds one only when its caller sent one. */
export function summaryEmpty(status: string, client: string): string {
  if (!PLUGIN_CLIENTS.has(client)) return "No summary recorded.";
  return status === "active"
    ? "Written when the run ends."
    : "Not recorded: conversation recording is off for this session.";
}

export const PERMISSION_TIP = "Clears when the approved command finishes, the prompt is denied or the turn moves on.";

// The run detail's sections and their lines.
export const SECTION = {
  summary: "Summary",
  checks: "Checks",
  requirements: "Requirements",
  code: "Commits and PRs",
  intents: "Intents",
  decisions: "Decisions",
  questions: "Questions",
} as const;
export const DROPPED = "Dropped";
export const NO_CHECKS = "No checks reported";
export const allCheckResults = (n: number) => `All check results (${n})`;
export const inARow = (n: number) => `${n} in a row`;
export const failures = (n: number) => `${n} ${n === 1 ? "failure" : "failures"}`;
export const NO_CODE = "No commits linked yet";
export const prLabel = (n: number) => `PR #${n}`;
export const PR_OPEN = "open";
export const MERGED = "merged";
/** A commit linked to its pull request: "PR #812 · by branch", or "PR #812" alone. */
export function linkedTo(pr: number, source: string): string {
  const how = linkSourceWords(source);
  return how ? `${prLabel(pr)} · ${how}` : prLabel(pr);
}
export const COPY_SHA = "Copy commit sha";
export const NO_INTENTS = "No edited or declared paths";
export const INTENT_COLUMNS = {
  name: "Path or symbol",
  source: "Source",
  first: "First seen",
  last: "Last seen",
} as const;
export const INTENTS_EXPIRED = "Edited paths are kept for 30 days.";
export const INTENT_SOURCE_WORDS: Record<string, string> = { edited: "edited", declared: "declared" };
export const NO_DECISIONS = "No decisions recorded under this run";
export const OPEN_DECISION = "Open";
export const NO_QUESTIONS = "No questions asked";
export const UNREAD_STATE = "Couldn't read this run's live state.";
/** A section whose part run.get could not read, and answered empty. */
export const UNREAD_PART = {
  checks: "Couldn't read this run's checks, or which requirements they cover.",
  code: "Couldn't read this run's commits and PRs.",
  intents: "Couldn't read this run's edited and declared paths.",
  decisions: "Couldn't read this run's decisions.",
  questions: "Couldn't read this run's questions.",
} as const;
export const ANSWER_IN_TASKS = "Answer in Tasks";
export const SETTLED_BY_PRECEDENT = "Settled by precedent";
/** Whom a question is for: "For you", "For maya", "For anyone". */
export function questionFor(addressedTo: string, subject: string): string {
  if (!addressedTo) return "For anyone";
  if (subject && isMyActor(addressedTo, subject)) return "For you";
  return `For ${actorName(addressedTo)}`;
}
export const DETAILS_LOADING = "Loading the run's details";
