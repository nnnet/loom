import type { DecisionOrigin } from "../api";

// The dashboard's words for a decision by where it came from. `chat` covers Slack threads
// and channel-days alike, so its words name neither.

export interface OriginWords {
  /** The badge beside the decision's type. */
  badge: string;
  /** The word before the decision's date: a meeting or chat decision is dated by when its
   *  outcome was said. */
  dated: "Said" | "Decided";
  /** What an unconfirmed decision's label says of where it came from. */
  from: string;
  /** What Confirm says: a meeting or chat confirm says the conversation decided it, as
   *  written, not that the person agrees. */
  confirmTip: string;
}

const CONFIRM_RIGHT = "Confirm this decision is right, as written.";

export const ORIGIN_WORDS: Record<DecisionOrigin, OriginWords> = {
  meeting: {
    badge: "From a meeting transcript",
    dated: "Said",
    from: "from a meeting",
    confirmTip: "Confirm the meeting decided this, as written. It doesn't mean you agree.",
  },
  chat: {
    badge: "From Slack",
    dated: "Said",
    from: "from Slack",
    confirmTip: "Confirm the Slack conversation decided this, as written. It doesn't mean you agree.",
  },
  document: { badge: "From a document", dated: "Decided", from: "from a document", confirmTip: CONFIRM_RIGHT },
  recorded: { badge: "Recorded", dated: "Decided", from: "recorded", confirmTip: CONFIRM_RIGHT },
};

/** What a review record did, as the decision's review history words it. A withdraw of a
 *  mark reads "Reopened". */
export const REVIEW_ACTION_WORDS: Record<string, string> = {
  confirm: "Confirmed",
  correct: "Corrected",
  reject: "Marked wrong",
  withdraw: "Withdrew",
  cleared: "Cleared",
  process_checked: "Checked",
  needs_evidence: "Asked for evidence",
};
export const REOPENED_WORDS = "Reopened";
/** The words of a correction's text no longer kept (deleted, or past the retention window). */
export const TEXT_NOT_KEPT = "Text no longer kept";
