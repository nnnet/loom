import type { DiscussionDocument, DiscussionHit, DiscussionTurn } from "../api";
import { displayLink } from "./displayLink";

// A meeting's or chat's turns as the Library shows them. A turn's char range counts Unicode
// code points (the server's string indices), so text is cut with `codePointSlice`: a
// `String.prototype.slice` counts UTF-16 units and drifts after the first emoji.

let memo: { text: string; points: string[] } | null = null;

/** The code points `start` to `end` (exclusive) of `text`. The split of the last text is kept,
 *  so the turns of one document split it once. */
export function codePointSlice(text: string, start: number, end: number): string {
  if (memo?.text !== text) memo = { text, points: Array.from(text) };
  return memo.points.slice(Math.max(0, start), Math.max(0, end)).join("");
}

/** `m:ss` under an hour, `h:mm:ss` from one hour. */
function clockText(ms: number): string {
  const whole = Math.floor(Math.max(0, ms) / 1000);
  const hours = Math.floor(whole / 3600);
  const minutes = Math.floor((whole % 3600) / 60);
  const seconds = String(whole % 60).padStart(2, "0");
  return hours ? `${hours}:${String(minutes).padStart(2, "0")}:${seconds}` : `${minutes}:${seconds}`;
}

/** Where a turn starts, as the server words it: "12:34 into the recording", "12:34 into the
 *  meeting" at a Meet export's time markers, or "0:05 into recording 2 of 2" for a meeting
 *  recorded in several files, where `ms` counts from that file's start. */
export function offsetText(ms: number, precision: string, file = 1, files = 1): string {
  if (precision === "marker") return `${clockText(ms)} into the meeting`;
  if (files > 1 && file >= 1) return `${clockText(ms)} into recording ${file} of ${files}`;
  return `${clockText(ms)} into the recording`;
}

/** Where a turn can be opened: a meeting's recording (which opens at its start, so `goTo` says
 *  where to go in it), a chat message's own link, or the transcript in its store; null when
 *  none is kept. */
export function turnLink(
  turn: DiscussionTurn,
  discussion: Pick<DiscussionDocument, "recording_link" | "recording_files" | "time_precision">,
  doc: { source_link?: string | null },
): { label: string; href: string; goTo: string } | null {
  if (discussion.recording_link) {
    const at = turn.offset_start_ms;
    let goTo = "";
    if (at !== null && discussion.time_precision === "turn") {
      const files = discussion.recording_files;
      goTo =
        files > 1 && turn.recording_file >= 1
          ? `then go to ${clockText(at)} in recording ${turn.recording_file} of ${files}`
          : `then go to ${clockText(at)}`;
    }
    return { label: "Open recording", href: discussion.recording_link, goTo };
  }
  if (turn.permalink) return { label: "Open in Slack", href: turn.permalink, goTo: "" };
  if (doc.source_link) return { label: "Open transcript in Drive", href: doc.source_link, goTo: "" };
  return null;
}

/** The names a cited passage shows, as the agent's `speaker=` label lists them: three, then
 *  "and N more". */
export function speakerText(speakers: string[]): string {
  const shown = speakers.slice(0, 3).join(", ");
  return speakers.length > 3 ? `${shown} and ${speakers.length - 3} more` : shown;
}

/** Where a meeting passage plays: "12:34–12:51 into the recording" from its first cited turn's
 *  start to its last one's end; the first start alone when the two are in different recording
 *  files or the last has no end ("19:58 into recording 1 of 2"), and at a Meet export's time
 *  markers ("12:34 into the meeting"). "" for a chat, a section and a turn with no offset. */
export function citedSpanText(d: Pick<DiscussionHit, "kind" | "time_precision" | "recording_files" | "turns">): string {
  const first = d.turns[0];
  const last = d.turns[d.turns.length - 1];
  if (d.kind !== "meeting" || !first || first.offset_start_ms === null) return "";
  const start = first.offset_start_ms;
  const end = last.recording_file === first.recording_file ? last.offset_end_ms : null;
  if (d.time_precision !== "turn" || end === null || end <= start) {
    return offsetText(start, d.time_precision, first.recording_file, d.recording_files);
  }
  const span = `${clockText(start)}–${clockText(end)}`;
  const files = d.recording_files;
  return files > 1 && first.recording_file >= 1
    ? `${span} into recording ${first.recording_file} of ${files}`
    : `${span} into the recording`;
}

/** Where a cited passage can be opened (`turnLink` of its first cited turn), checked as any
 *  link the dashboard shows; null when none is kept. */
export function citedLink(
  d: DiscussionHit,
  sourceLink: string | null | undefined,
): { label: string; href: string; goTo: string } | null {
  const first = d.turns[0];
  const link = first
    ? turnLink(first, d, { source_link: sourceLink })
    : d.recording_link
      ? { label: "Open recording", href: d.recording_link, goTo: "" }
      : null;
  const href = link ? displayLink(link.href) : null;
  return link && href ? { ...link, href } : null;
}
