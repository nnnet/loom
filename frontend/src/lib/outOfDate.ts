// How the dashboard words out-of-date memories: a memory that names a PR or issue as
// unfinished when it has since merged or closed. The Memory inspector's Events row and its
// Still true action, and the Memories page's "Out of date" chip and its tooltip.
import type { MemoryDetail } from "../api";
import type { EventCoverage, MemoryHealth } from "../api/maintenance";
import { parseChTime } from "./chTime";
import { eventPhrase, utcDate } from "./eventPhrase";
import { actorName } from "./grantSubject";

// ===== The Memory inspector =====

export const STILL_TRUE_TITLE = "Mark as still true, signed as you?";
export const STILL_TRUE_DONE = "Marked still true; the out-of-date label is cleared.";
/** Still true where sign-in is off and no single user exists (a container stack): a
 *  verify there must name an actor, which only the agent's keep does. */
export const NO_PERSON_HERE =
  "Sign-in is off on this deployment, so no one attests here as a person. Ask your coding agent to mark it still true.";
export const PERSON_ONLY = "Still true is a person's attestation, and this session is a service account.";

/** The Events row's lines: one per event that makes the memory out of date, and, when the
 *  memory's current attestation is older than such an event, who verified it and when, so
 *  "Verified by" in the drawer and "Out of date" here do not read as a contradiction. */
export function outOfDateLines(detail: MemoryDetail): { events: string[]; verifiedBefore: string | null } {
  const marking = (detail.events ?? []).filter((e) => e.marks);
  const events = marking.map((e) => `Out of date: ${eventPhrase(e)}, after this memory was written`);
  const attested = detail.verification === "human" || detail.verification === "process";
  const verifiedAt = attested ? parseChTime(detail.verified_at) : null;
  let verifiedBefore: string | null = null;
  if (verifiedAt && marking.some((e) => (parseChTime(e.at)?.getTime() ?? 0) > verifiedAt.getTime()))
    verifiedBefore = `Verified by ${actorName(detail.verified_by ?? "")} on ${utcDate(verifiedAt)}, before this event.`;
  return { events, verifiedBefore };
}

/** The Still true confirm's message. `writer` is the actor of the memory's current
 *  version and `attester` the actor the attestation records. The second sentence follows
 *  the server's rule for "verified by another person" (a person's attestation whose actor
 *  is not the writer's), so the signer knows the memory will pass that filter. */
export function stillTrueMessage(writer: string, attester: string): string {
  const signs = "This signs the memory as checked by you after the event.";
  if (!writer) return `${signs} Because no writer is recorded on it, it will count as verified by another person.`;
  if (writer !== attester)
    return `${signs} Because ${actorName(writer)} wrote it, it will count as verified by another person.`;
  return signs;
}

// ===== The Memories page's chip =====

const LABEL = "Out of date";
export const OUT_OF_DATE_UNREAD = "Out of date — could not be read; try again";
export const NO_EVENT_REFS = "No memory here names a PR or issue in a repository you may read";
/** The coverage lines a tooltip shows before "+k more". */
const TIP_LINES = 3;

/** The fix as the dashboard words it: the operator's setting, Add repository for a
 *  repository that is not indexed, or the server's action. Never an operation name. */
function dashboardFix(coverage: EventCoverage): string {
  if (coverage.setting) return `the Loom operator sets ${coverage.setting}`;
  if (coverage.cause === "repo_not_indexed") {
    const what = coverage.repo || coverage.repo_tag ? "it" : "one";
    return `add ${what} with Add repository on the Code page`;
  }
  return coverage.action;
}

/** One repository whose coverage is not on: "partial for github.com/o/r (merged PRs only):
 *  no GitHub token (the Loom operator sets …)". */
export function coverageLine(coverage: EventCoverage): string {
  const repo = coverage.repo || coverage.repo_tag;
  const where = repo ? ` for ${repo}` : "";
  const partial = coverage.state === "partial";
  const word = partial ? "partial" : "unavailable";
  return `${word}${where}${partial ? " (merged PRs only)" : ""}: ${coverage.reason} (${dashboardFix(coverage)})`;
}

/** The repositories whose out-of-date checks are off, then those that are partial, each
 *  in the server's order: three lines, then "+k more". Empty when every one is on. */
export function coverageTip(coverage: EventCoverage[]): string[] {
  const gaps = [...coverage.filter((c) => c.state === "off"), ...coverage.filter((c) => c.state === "partial")];
  const lines = gaps.slice(0, TIP_LINES).map(coverageLine);
  if (gaps.length > TIP_LINES) lines.push(`+${gaps.length - TIP_LINES} more`);
  return lines;
}

/** What the chip shows. */
export interface OutOfDateChipView {
  /** "Out of date (3+) · partial"; no count where it could not be trusted. */
  label: string;
  /** The chip cannot be pressed: its tooltip says why. */
  disabled: boolean;
  /** The tooltip's lines: why a disabled chip cannot be pressed, or the repositories an
   *  enabled chip's count does not fully cover. */
  tip: string[];
}

/** The chip for a `memory.health` answer with `events_only`, or null when the read failed.
 *  A count shows only when it covers every repository the memories name, or with marks
 *  found, beside "· partial": "(0)" never stands for checks that did not run. */
export function outOfDateChip(health: MemoryHealth | null): OutOfDateChipView {
  const unread = !health || (health.degraded ?? []).some((d) => d.startsWith("memory.health: events_unread"));
  if (unread) return { label: LABEL, disabled: true, tip: [OUT_OF_DATE_UNREAD] };
  // A server a release behind ignores `events_only` and answers with no event fields: no
  // coverage, so the chip says no memory names a PR or issue rather than "(0)".
  const staleness: Partial<MemoryHealth["staleness"]> = health.staleness ?? {};
  const coverage = staleness.event_coverage ?? [];
  if (coverage.length === 0) return { label: LABEL, disabled: true, tip: [NO_EVENT_REFS] };
  const flagged = staleness.event_flagged ?? 0;
  const gaps = coverageTip(coverage);
  if (flagged === 0 && gaps.length > 0) return { label: LABEL, disabled: true, tip: gaps };
  const count = `${flagged.toLocaleString()}${staleness.event_flagged_lower_bound ? "+" : ""}`;
  const partial = gaps.length > 0 ? " · partial" : "";
  return { label: `${LABEL} (${count})${partial}`, disabled: false, tip: gaps };
}
