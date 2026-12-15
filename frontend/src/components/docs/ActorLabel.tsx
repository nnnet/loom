import type { CloseOut } from "../../api/knowledge";
import { docsText } from "../../lib/docsText";
import { actorName } from "../../lib/grantSubject";

/** Who closed a mark, with what they are and the client a person used: "Dana (person)",
 *  "ci-bot (agent)", "Dana (person, via CLI, unattended)". A worker's close names it alone;
 *  a close with no writer names nobody. */
export function actorLabel(close: Pick<CloseOut, "by" | "by_kind" | "by_channel">): string {
  if (!close.by) return "";
  const name = actorName(close.by);
  if (close.by_kind === "agent") return docsText("ui.actor.agent", { name });
  if (close.by_kind !== "person") return name;
  if (close.by_channel === "cli") return docsText("ui.actor.cli", { name });
  if (close.by_channel === "cli_unattended") return docsText("ui.actor.cli_unattended", { name });
  return docsText("ui.actor.person", { name });
}

export function ActorLabel({ close }: { close: Pick<CloseOut, "by" | "by_kind" | "by_channel"> }) {
  const label = actorLabel(close);
  return label ? <span>{label}</span> : null;
}
