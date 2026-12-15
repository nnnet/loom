import { type MouseEvent, useId, useState } from "react";
import { Link } from "@clickhouse/click-ui/Link";
import { listReports, type ReportList, type ReportRow } from "../../api/reports";
import { docsText } from "../../lib/docsText";
import { listTime } from "../../lib/format";
import { isModifiedClick } from "../../lib/graphLink";
import { useAbortableEffect } from "../../lib/hooks";
import { OPEN_STATES, stateLabel } from "../../lib/reportWords";
import { navigationHref, useStore } from "../../lib/state";
import { actorName } from "../../lib/grantSubject";
import { SectionHeading } from "../ui/SectionHeading";

/** How many open reports the panel reads. */
const REPORTS_READ = 20;

export interface ReportsPanelProps {
  place: { org: string; namespace: string };
  sourceUri: string;
  /** The caller administers the namespace: the op lists everyone's reports, not only theirs. */
  admin: boolean;
}

function ReportLink({ report, namespace }: { report: ReportRow; namespace: string }) {
  const query = { tab: "reports", report: report.report_id };
  return (
    <Link
      href={navigationHref("admin:review_queue", query, namespace)}
      // A plain click opens the report here; a modified one is the browser's.
      onClick={(e: MouseEvent) => {
        if (isModifiedClick(e)) return;
        e.preventDefault();
        useStore.getState().navigate("admin:review_queue", { query, namespace });
      }}
    >
      {docsText("ui.reports.row", {
        reporter: actorName(report.reporter),
        age: listTime(report.created_at),
        state: stateLabel(report.state),
      })}
    </Link>
  );
}

/** The document's open `outdated` reports, each linking to it in the Review queue. The op
 *  shows a caller who does not administer the namespace only the reports they filed, so the
 *  title says whose they are. Nothing is drawn when there is none, or when the read is
 *  absent or refused. */
export function ReportsPanel({ place, sourceUri, admin }: ReportsPanelProps) {
  const [read, setRead] = useState<ReportList>({});
  const heading = useId();
  useAbortableEffect(
    async (signal, live) => {
      setRead({});
      try {
        const answer = await listReports(place, {
          states: [...OPEN_STATES],
          kinds: ["outdated"],
          targetKind: "document",
          targetKey: sourceUri,
          limit: REPORTS_READ,
          signal,
        });
        if (live()) setRead(answer);
      } catch {
        // Absent, refused or failed: the panel is a pointer, never an error of the view.
      }
    },
    [place.org, place.namespace, sourceUri],
  );
  const rows = read.reports ?? [];
  if (rows.length === 0) return null;
  // More open reports match than were read: the count is a floor.
  const n = `${rows.length}${read.truncated ? "+" : ""}`;
  const title = docsText(admin ? "ui.reports.title" : "ui.reports.title_mine", { n });
  return (
    <section aria-labelledby={heading} className="border-t border-border pt-2 pb-3">
      <SectionHeading id={heading} level={3} label={title} />
      <ul className="m-0 list-none space-y-1 p-0 text-xs">
        {rows.map((r) => (
          <li key={r.report_id}>
            <ReportLink report={r} namespace={place.namespace} />
          </li>
        ))}
      </ul>
    </section>
  );
}
