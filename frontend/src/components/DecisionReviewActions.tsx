import { useState } from "react";
import { Button } from "@clickhouse/click-ui/Button";
import type { DecisionOrigin } from "../api";
import { reviewDecision, type ReviewAction } from "../api/decisionReview";
import { ORIGIN_WORDS } from "../lib/decisionWords";
import { ApiError } from "../lib/errors";
import { reviewNotice } from "./DecisionTrust";
import { toast, toastError } from "./Toast";
import { Unavailable } from "./ui";

// A person's review of a decision: Confirm, and Withdraw my confirmation. What the caller
// may do, and why an action is closed to them, is the server's (`review_actions`,
// `review_refusals`, `review_refusal_text`): the dashboard keeps no refusal sentence of its own.

const ORDER: readonly ReviewAction[] = ["confirm", "withdraw"];
const LABELS: Record<ReviewAction, string> = {
  confirm: "Confirm",
  withdraw: "Withdraw my confirmation",
};
const ICONS = { confirm: "check", withdraw: "cross" } as const;
export const CHANGED_LINE = "Someone changed this decision since you opened it. Reload it to review the current text.";
export const WITHDRAWN = "Confirmation withdrawn.";

export interface ReviewFields {
  review_actions?: string[];
  review_refusals?: Record<string, string>;
  review_refusal_text?: Record<string, string>;
  degraded?: string[];
}

/** The review actions of one decision, from a read that serves them; nothing from a server
 *  a release behind. A read that could not decide them says so in their place. `onReviewed`
 *  reads the decision again after a review, sent or refused. */
export function DecisionReviewActions({
  org,
  namespace,
  memoryId,
  origin,
  contentSha256,
  fields,
  onReviewed,
}: {
  org: string;
  namespace: string;
  memoryId: string;
  origin: DecisionOrigin;
  contentSha256: string;
  fields: ReviewFields;
  onReviewed: () => void;
}) {
  const [busy, setBusy] = useState(false);
  if (!fields.review_actions) return null;
  const notice = reviewNotice(fields.degraded);
  if (notice) return <p className="mt-2 mb-0 text-xs text-text-muted">{notice.line}</p>;
  const offered = new Set(fields.review_actions);
  const shown = ORDER.filter((a) => offered.has(a) || (fields.review_refusals?.[a] && fields.review_refusal_text?.[a]));
  if (shown.length === 0) return null;

  const run = async (action: ReviewAction) => {
    if (busy) return;
    setBusy(true);
    try {
      const r = await reviewDecision({ org, namespace }, memoryId, action, {
        ifMatch: action === "confirm" ? contentSha256 : undefined,
      });
      if (action === "withdraw") toast(WITHDRAWN, "ok");
      else if (r.actor?.startsWith("process:")) toast("Checked by a process.", "ok");
      else {
        const participant = r.confirmation.by[0]?.participant ? " (participant)" : "";
        toast(`Confirmed. Shown as confirmed by you${participant}.`, "ok", {
          action: { label: "Undo", run: () => void run("withdraw") },
        });
      }
    } catch (e) {
      if (e instanceof ApiError && e.status === 409) toast(CHANGED_LINE, "info");
      else toastError(action === "confirm" ? "Confirm failed" : "Withdraw failed", e);
    } finally {
      setBusy(false);
    }
    onReviewed();
  };

  return (
    <div className="mt-2 flex flex-wrap items-center gap-2">
      {shown.map((action) => (
        <Unavailable
          key={action}
          reason={offered.has(action) ? null : fields.review_refusal_text?.[action]}
          tip={action === "confirm" ? ORIGIN_WORDS[origin].confirmTip : undefined}
        >
          <Button
            type={action === "confirm" ? "primary" : "secondary"}
            htmlType="button"
            iconLeft={ICONS[action]}
            disabled={busy}
            onClick={() => void run(action)}
          >
            {LABELS[action]}
          </Button>
        </Unavailable>
      ))}
    </div>
  );
}
