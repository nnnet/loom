// The small pieces every run surface draws the same way: a run's state, its checks, its
// requirements, who sees it, and the lines for a run the viewer cannot read.
import { Badge } from "@clickhouse/click-ui/Badge";
import { Link } from "@clickhouse/click-ui/Link";
import type { CheckSummary, RequirementCoverage, RunStateName, VisibleTo } from "../api";
import {
  checksLine,
  detailsHidden,
  NO_READABLE_RUN,
  NO_REQUIREMENTS,
  PERMISSION_TIP,
  requirementWords,
  RUNS_SHARED_HOW,
  RUNS_SHARED_LINK,
  SHARE_LINK,
  stateWords,
  visibleToLine,
  type Who,
} from "../lib/runWords";
import { useStore } from "../lib/state";
import { ListTime, TipTarget } from "./ui";

export interface RunStateChipProps {
  state: RunStateName;
  reason: string;
  stateSince: string | null;
  lastActivityAt: string | null;
  startedAt: string | null;
  who: Who;
  client: string;
  checks: readonly CheckSummary[];
  /** In a list row: the time takes no tab stop. */
  quiet?: boolean;
}

/** A run's state: the lead as a badge, then the detail and the time it names, so the state
 *  reads as text and not by its colour alone. */
export function RunStateChip(p: RunStateChipProps) {
  const w = stateWords(
    {
      state: p.state,
      reason: p.reason,
      client: p.client,
      checks: p.checks,
      state_since: p.stateSince,
      last_activity_at: p.lastActivityAt,
      started_at: p.startedAt,
    },
    p.who,
  );
  return (
    <span className="run-state">
      <Badge size="sm" text={w.lead} state={w.tone} />
      {w.detail && (
        <>
          {/* The colon the sentence reads with; the badge stands for it on screen. */}
          <span className="sr-only">: </span>
          {p.reason === "permission" && p.state === "waiting_on_person" ? (
            <TipTarget tip={PERMISSION_TIP} underline>
              {w.detail}
            </TipTarget>
          ) : (
            <span>{w.detail}</span>
          )}
        </>
      )}
      {w.time && <ListTime time={w.time} quiet={p.quiet} />}
    </span>
  );
}

/** Each check name's latest result in a line ("pytest failing, 3 in a row; ruff passing");
 *  nothing for a run with no checks. */
export function ChecksLine({ checks }: { checks: readonly CheckSummary[] }) {
  if (checks.length === 0) return null;
  return <span>{checksLine(checks)}</span>;
}

/** The run's requirements, each with whether a passing check covers it. */
export function RequirementList({
  requirements,
  showText,
}: {
  requirements: readonly RequirementCoverage[];
  showText: boolean;
}) {
  if (requirements.length === 0) return <p className="text-sm text-text-muted">{NO_REQUIREMENTS}</p>;
  return (
    <ul className="space-y-1 text-sm">
      {requirements.map((r) => (
        <li key={r.id} className="flex flex-wrap items-center gap-2">
          <span className="font-mono">{r.id}</span>
          {showText && r.text && <span>{r.text}</span>}
          <Badge size="sm" text={requirementWords(r.covered)} state={r.covered ? "success" : "warning"} />
        </li>
      ))}
    </ul>
  );
}

/** "Visible to: you, readers of my-team, …" on the viewer's own run; nothing without it. */
export function VisibleToLine({ visibleTo }: { visibleTo: readonly VisibleTo[] }) {
  const line = visibleToLine(visibleTo);
  return line ? <span className="text-text-muted">{line}</span> : null;
}

/** `text` with `phrase` drawn as a link to the Sharing page. */
function SharingLink({ text, phrase }: { text: string; phrase: string }) {
  const at = text.indexOf(phrase);
  if (at < 0) return <>{text}</>;
  return (
    <>
      {text.slice(0, at)}
      <Link component="button" type="button" size="sm" onClick={() => useStore.getState().navigate("sharing")}>
        {phrase}
      </Link>
      {text.slice(at + phrase.length)}
    </>
  );
}

/** A run the viewer sees the presence of only: whom to ask for its details. */
export function DetailsHidden({ actor, namespace }: { actor: string; namespace: string }) {
  return (
    <p className="text-sm text-text-muted">
      <SharingLink text={detailsHidden(actor, namespace)} phrase={SHARE_LINK} />
    </p>
  );
}

/** No run the viewer can read: the same words whether none exists or none is visible. */
export function NoReadableRun() {
  return (
    <p className="text-sm text-text-muted">
      {NO_READABLE_RUN} <SharingLink text={RUNS_SHARED_HOW} phrase={RUNS_SHARED_LINK} />
    </p>
  );
}
