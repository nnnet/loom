import type { DiscussionHit } from "../api";
import { citedLink, citedSpanText, speakerText } from "../lib/discussion";
import { listTimeTitle } from "../lib/format";
import { ExternalLink } from "./ui/ExternalLink";
import { ListTime } from "./ui/ListTime";

// Who said a passage of a meeting or chat and when, on a Library search row: the names the
// agent's `speaker=` label lists, then where the passage plays in the recording, or when a
// chat's first cited message was sent. A section-precision transcript names nothing more.

/** The chat time of a passage: its first cited message's. */
function chatTime(d: DiscussionHit): string | null {
  return d.kind === "chat" ? (d.turns[0]?.said_at ?? null) : null;
}

/** The line as words, for the row's accessible name: the chat time as the absolute UTC time. */
export function discussionLabel(d: DiscussionHit): string {
  const said = chatTime(d);
  const when = said ? listTimeTitle(said) : citedSpanText(d);
  return [speakerText(d.speakers), when].filter(Boolean).join(" · ");
}

/** The line itself, inside the row's open button after its section. */
export function DiscussionCitation({ discussion }: { discussion: DiscussionHit }) {
  const who = speakerText(discussion.speakers);
  const where = citedSpanText(discussion);
  const said = chatTime(discussion);
  if (!who && !where && !said) return null;
  return (
    <span className="text-text-muted">
      {who}
      {who && (where || said) ? " · " : ""}
      {where}
      {said && <ListTime time={said} quiet />}
    </span>
  );
}

/** Where the passage opens, beside the row's other links and never inside its open button. A
 *  recording opens at its start, so the time to go to follows the link as plain text, which
 *  describes it. */
export function DiscussionCitationLink({
  discussion,
  sourceLink,
  name,
  id,
}: {
  discussion: DiscussionHit;
  sourceLink?: string | null;
  /** The row's document, which tells the rows' links apart to a screen reader. */
  name: string;
  /** Unique on the page: names the "then go to" text. */
  id: string;
}) {
  const link = citedLink(discussion, sourceLink);
  if (!link) return null;
  const goToId = `${id}-go-to`;
  return (
    <span>
      <ExternalLink
        href={link.href}
        size="sm"
        className="list-row-control"
        describedBy={link.goTo ? goToId : undefined}
      >
        {link.label}
        <span className="sr-only">{`: ${name}`}</span>
      </ExternalLink>
      {link.goTo && (
        <span id={goToId} className="ml-1">
          {link.goTo}
        </span>
      )}
    </span>
  );
}
