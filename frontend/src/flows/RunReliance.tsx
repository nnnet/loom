import { useEffect, useMemo, useState } from "react";
import { Badge } from "@clickhouse/click-ui/Badge";
import { Button } from "@clickhouse/click-ui/Button";
import { Checkbox } from "@clickhouse/click-ui/Checkbox";
import { Table, type TableRowType } from "@clickhouse/click-ui/Table";
import {
  ApiError,
  type Coverage,
  getRequestServed,
  getRunAsServed,
  getRunReliance,
  type Identity,
  type RunRelianceItem,
  type RunRelianceResponse,
  type RunRelianceRevision,
} from "../api";
import { Alert, Chip, ListTime, Loading, Panel, SectionHeading } from "../components/ui";
import { errorLine } from "../lib/errorWords";
import { fmtInt, listTimeTitle } from "../lib/format";
import { parseChTime } from "../lib/chTime";
import { useStore } from "../lib/state";
import { isOpAbsent } from "../lib/opAbsent";
import { NOT_ANSWERED, SINCE, WITHHELD_WORDS } from "../lib/pastTimeWords";
import { MAX_RUN_NAMESPACES, runNamespaces } from "../lib/runNamespaces";
import * as words from "../lib/runsWords";
import { type ShowMoreRows, useShowMore } from "../lib/useShowMore";
import { versionTime } from "../lib/versionTime";
import { ReportProblemButton } from "./ReportProblemButton";

const TITLE = "What this run read";
/** The heading of a request's panel: a control that leaves with the page's state hands it the focus. */
export const REQUEST_HEADING_ID = "runs-request-heading";
/** Rows drawn before the first Show more. */
const FIRST_SHOWN = 10;
/** Revisions of one item drawn; the rest are counted. */
const REVISIONS_SHOWN = 5;

// What each state the server derives reads as: the recall on record, the agent's report, or
// both. The only place the dashboard spells a state; one it has no label for draws no badge.
const LABELS = new Map([
  ["returned", "Recalled"],
  ["reported_and_served", "Recalled, and reported as relied on"],
  ["reported", "Reported as relied on"],
  ["not_recorded", "Reported as relied on, recall not recorded"],
]);

const HEADERS = [{ label: "Item" }, { label: "Revision" }, { label: "Recall and report" }, { label: "Last read" }];
const ACTIONS = { label: <span className="sr-only">Actions</span> };
/** The two columns the text adds: what the run was served, and what the item says today. */
const TEXT_HEADERS = [{ label: "As served" }, { label: "Now" }];
/** The other namespaces named in the line under the list; the rest are counted. */
const NAMES_SHOWN = 5;
const NONE: readonly string[] = [];

/** An item with the namespace that holds it: the run's when the answer names none. */
type Placed = RunRelianceItem & { namespace: string };

const itemId = (item: Placed) => `${item.namespace}:${item.kind}:${item.key}`;

/** Whether a row offers a problem report: a memory or a document with a revision listed.
 *  A report names a revision of an item, and a row without one shows none that was read. */
const reportable = (item: RunRelianceItem) =>
  (item.kind === "memory" || item.kind === "document") && item.revisions.length > 0;

/** The run a report from this list names; a request's list names none. */
interface Run {
  org: string;
  id: string | undefined;
}

/** What the rows are the reads of: a run, or one request. */
interface Listing {
  /** The table's name: the panel's title. */
  title: string;
  /** A request's list: the sentences about a run are not drawn. */
  request: boolean;
}

const others = (n: number) =>
  `${fmtInt(n)} other namespace${n === 1 ? "" : "s"} you can read ${n === 1 ? "was" : "were"}`;

/** What one read covered beyond the run's namespace, for the line under the list. */
interface Reach {
  /** The run's namespace: an item of any other shows its namespace, and its report names
   *  no run. */
  home: string;
  /** The other namespaces the answer covers. */
  read: readonly string[];
  /** The server read the run's namespace alone and said so. */
  ignored: boolean;
  /** Readable namespaces the read did not name: past the bound, or after a refusal. */
  notRead: number;
  /** Whether those were left out because one read names at most a hundred. */
  capped: boolean;
}

// The form of an MCP session's run id. The server reads a run's `metadata.session_run` by
// it, and lists that session's reads only for a run whose row holds such a value.
const SESSION_RUN = /^mcp-[0-9a-f]{40}$/;

type Load =
  | { at: "loading" }
  | { at: "absent" }
  // `refused`: the server refused a read that named other namespaces.
  | { at: "failed"; line: string; refused: boolean }
  | { at: "ready"; answer: RunRelianceResponse; named: readonly string[] };

/** What a run read: each item with the revisions the run was served and what the agent
 *  reported relying on. It owns its panel, since a server that does not serve the read
 *  gets no section at all. Mount it with the run id as `key`: a late answer for another
 *  run then lands on an unmounted section. `metadata` is the run's: a run that names its
 *  MCP session's run there is said to list that session's reads too. The read names the
 *  other namespaces the signed-in person can read, so the list holds what the run was
 *  served from them; the server refuses the whole read when it may not read one.
 *  `ranAt` is the time the run completed, or started while it is open: the search
 *  page opens on it from "Search as of this run", for a run of the namespace the page
 *  reads. A memory or document row offers "Report a problem…", filed in the namespace
 *  that holds the item.
 *
 *  With `requestId` in place of a run, the panel lists what that one request served in the
 *  namespace: a read of that namespace alone, which names no run, so the sentences and the
 *  search about a run are not drawn and a row's report names none. A failed read offers
 *  Retry, and a server that does not know the read says so in the panel. */
export function RunReliance({
  identity,
  runId,
  requestId,
  metadata,
  ranAt,
}: { identity: Pick<Identity, "org" | "namespace"> } & (
  | { runId: string; requestId?: undefined; metadata?: Record<string, unknown>; ranAt?: string | null }
  | { requestId: string; runId?: undefined; metadata?: undefined; ranAt?: undefined }
)) {
  const [load, setLoad] = useState<Load>({ at: "loading" });
  // Retry reads the request once more.
  const [attempt, setAttempt] = useState(0);
  // Set by "Read this namespace alone" after a refusal: the read then names nothing.
  const [alone, setAlone] = useState(false);
  // Set by "Show as served": the read then asks for the text, in the run's namespace alone.
  const [asServed, setAsServed] = useState(false);
  const { org, namespace } = identity;
  const mine = useStore((s) => s.myNamespaces);
  const { names, leftOut } = useMemo(() => runNamespaces(mine, namespace), [mine, namespace]);
  // One read for each set of names: the rows reload with the same names more often than not.
  const sent = alone || requestId !== undefined ? "" : names.join("\n");
  const sessionRun = metadata?.session_run;
  const sessionReads = typeof sessionRun === "string" && SESSION_RUN.test(sessionRun);
  // One object for each run: the rows are built again only when it changes.
  const run = useMemo(() => ({ org, id: runId }), [org, runId]);
  const title = requestId === undefined ? TITLE : words.servedByRequest(requestId);
  const listing = useMemo(() => ({ title, request: requestId !== undefined }), [title, requestId]);
  const navigate = useStore((s) => s.navigate);
  // The instant as the search page's address takes it; none for a time that does not parse,
  // or for a run of another namespace than the page's, which the search page does not read.
  const pageNamespace = useStore((s) => s.identity?.namespace);
  const searchAt = namespace === pageNamespace ? (parseChTime(ranAt)?.toISOString() ?? null) : null;
  useEffect(() => {
    let live = true;
    setLoad({ at: "loading" });
    const named = sent && !asServed ? sent.split("\n") : NONE;
    (requestId !== undefined
      ? getRequestServed({ org, namespace }, requestId, asServed)
      : asServed
        ? getRunAsServed({ org, namespace }, runId)
        : getRunReliance({ org, namespace }, runId, named)
    )
      .then((answer) => {
        if (live) setLoad({ at: "ready", answer, named });
      })
      .catch((e: unknown) => {
        if (!live) return;
        if (isOpAbsent(e)) return setLoad({ at: "absent" });
        const refused = named.length > 0 && e instanceof ApiError && e.status === 403;
        // The server's own words for a refusal: they name the namespace it may not read.
        const line = (refused && e.serverMessage) || errorLine(e, { read: true });
        setLoad({ at: "failed", line, refused });
      });
    return () => {
      live = false;
    };
  }, [org, namespace, runId, requestId, sent, asServed, attempt]);

  // A server a release behind: the rest of the run's detail stays as it is.
  if (load.at === "absent" && requestId === undefined) return null;
  return (
    <Panel
      tone="surface-2"
      header={
        requestId === undefined ? (
          <SectionHeading label={TITLE} />
        ) : (
          <div>
            <SectionHeading label={title} level={2} focusable id={REQUEST_HEADING_ID} />
            <div className="break-all font-mono text-xs text-text-muted">{requestId}</div>
          </div>
        )
      }
    >
      {load.at === "loading" && (
        <Loading
          layout="inline"
          label={requestId === undefined ? "Loading what this run read" : words.REQUEST_LOADING}
        />
      )}
      {load.at === "absent" && <p className="m-0 text-sm">{words.REQUEST_RELEASE_BEHIND}</p>}
      {load.at === "failed" && requestId !== undefined && (
        <div className="space-y-2">
          <div role="alert" className="text-xs text-text-muted">
            {words.REQUEST_FAILED} {load.line}
          </div>
          <Button
            type="secondary"
            htmlType="button"
            onClick={() => {
              // Retry leaves with the error: focus goes to the panel's heading.
              document.getElementById(REQUEST_HEADING_ID)?.focus();
              setAttempt((n) => n + 1);
            }}
          >
            {words.RETRY}
          </Button>
        </div>
      )}
      {load.at === "failed" && requestId === undefined && (
        <div className="space-y-2">
          <div role="alert" className="text-xs text-text-muted">
            Couldn't load what this run read: {load.line}
          </div>
          {load.refused && (
            <Button type="secondary" htmlType="button" onClick={() => setAlone(true)}>
              Read this namespace alone
            </Button>
          )}
        </div>
      )}
      {load.at === "ready" && (
        <div className="space-y-2">
          <div className="flex flex-wrap items-center gap-3">
            {load.answer.found && (load.answer.items.length > 0 || asServed) && (
              <Checkbox label="Show as served" checked={asServed} onCheckedChange={(c) => setAsServed(c === true)} />
            )}
            {requestId === undefined && load.answer.found && searchAt && (
              <Button
                type="empty"
                htmlType="button"
                onClick={() => navigate("recall", { query: { known_as_of: searchAt }, back: words.BACK_TO_RUN })}
              >
                Search as of this run
              </Button>
            )}
          </div>
          {asServed && load.answer.found && !load.answer.coverage ? (
            // The text was asked of a server that did not read the field: its answer is the
            // list without the text, never drawn as a run that was served none.
            <Alert role="alert" state="danger" size="small" text={NOT_ANSWERED} />
          ) : (
            <Answer
              answer={load.answer}
              listing={listing}
              run={run}
              text={asServed}
              sessionReads={sessionReads}
              reach={reachOf(
                load.answer,
                load.named,
                namespace,
                asServed || alone ? names.length + leftOut : leftOut,
                !alone && !asServed,
              )}
            />
          )}
        </div>
      )}
    </Panel>
  );
}

function reachOf(
  answer: RunRelianceResponse,
  named: readonly string[],
  home: string,
  notRead: number,
  capped: boolean,
): Reach {
  const ignored = named.length > 0 && (answer.ignored_args ?? []).includes("namespaces");
  return { home, read: ignored ? NONE : named, ignored, notRead: ignored ? 0 : notRead, capped };
}

function Answer({
  answer,
  listing,
  run,
  text,
  sessionReads,
  reach,
}: {
  answer: RunRelianceResponse;
  listing: Listing;
  run: Run;
  text: boolean;
  sessionReads: boolean;
  reach: Reach;
}) {
  // One state for a request of another namespace, one that never was and one that served
  // nothing here: the server answers them alike.
  if (listing.request && (!answer.found || answer.items.length === 0)) {
    return (
      <div className="space-y-2">
        <p className="m-0 text-sm">{words.REQUEST_NOTHING}</p>
        <CoverageLine coverage={answer.coverage} />
      </div>
    );
  }
  if (!answer.found) return <p className="text-sm">This run was not found in this namespace.</p>;
  if (answer.items.length === 0) {
    return (
      <div className="space-y-2">
        <p className="text-sm">
          No read is on record for this run, and the agent reported no memory it relied on. A read is listed when its
          request names this run, as the coding-agent plugins and the SDK's run scope do.
        </p>
        <Covers sessionReads={sessionReads} reach={reach} />
        <CoverageLine coverage={answer.coverage} />
      </div>
    );
  }
  return (
    <div className="space-y-2">
      <Items
        items={answer.items}
        cut={answer.truncated}
        listing={listing}
        run={run}
        text={text}
        sessionReads={sessionReads}
        reach={reach}
      />
      <CoverageLine coverage={answer.coverage} />
    </div>
  );
}

/** The server's own sentence on what the answer covers, with the mark every answer about
 *  another time carries: a run with no record is then not read as a run that was served
 *  nothing. A server a release behind sends none, and nothing is drawn. */
export function CoverageLine({ coverage }: { coverage?: Coverage | null }) {
  if (!coverage) return null;
  return (
    <div className="flex flex-wrap items-center gap-2 text-xs text-text-muted">
      <Badge
        size="sm"
        state={coverage.complete ? "success" : "warning"}
        text={coverage.complete ? "complete" : "incomplete"}
        ellipsisContent={false}
      />
      <span>{coverage.summary}</span>
    </div>
  );
}

/** What the list covers, in view under it: a read that is not listed is not a read that did
 *  not happen. For a run opened in an MCP session, that the list also holds that session's reads. */
function Covers({ sessionReads, reach }: { sessionReads: boolean; reach: Reach }) {
  const rest = reach.read.length - NAMES_SHOWN;
  const named = reach.read.slice(0, NAMES_SHOWN).join(", ") + (rest > 0 ? ` and ${fmtInt(rest)} more` : "");
  return (
    <>
      <p className="text-xs text-text-muted">
        Lists the reads Loom recorded under this run for items of this namespace{named ? ` and of ${named}` : ""}. A
        read that is not listed may still have happened: its record can expire, fail to be written, be filed under
        another run, or name an item of a namespace that was not read.
      </p>
      {reach.ignored && (
        <p className="text-xs text-text-muted">
          Other namespaces were not read: this server reads the run's namespace alone.
        </p>
      )}
      {reach.notRead > 0 && (
        <p className="text-xs text-text-muted">
          {others(reach.notRead)} not read{reach.capped ? `: one read names at most ${MAX_RUN_NAMESPACES}` : ""}.
        </p>
      )}
      {sessionReads && (
        <p className="text-xs text-text-muted">
          This run was opened in an MCP session. The list also holds the reads that session made while the run was open,
          which Loom recorded under the session's run.
        </p>
      )}
    </>
  );
}

function Items({
  items: listed,
  cut,
  listing,
  run,
  text,
  sessionReads,
  reach,
}: {
  items: RunRelianceItem[];
  cut: boolean;
  listing: Listing;
  run: Run;
  text: boolean;
  sessionReads: boolean;
  reach: Reach;
}) {
  const { home } = reach;
  const items = useMemo(
    (): Placed[] => listed.map((item) => ({ ...item, namespace: item.namespace || home })),
    [listed, home],
  );
  // Drawn only when an item was read elsewhere: a run that read its own namespace keeps its columns.
  const elsewhere = items.some((item) => item.namespace !== home);
  // Drawn only when a row offers a report: a run that read skills alone keeps its columns.
  const reports = items.some(reportable);
  const headers = useMemo(
    () => [
      ...(elsewhere ? [HEADERS[0], { label: "Namespace" }, ...HEADERS.slice(1)] : HEADERS),
      ...(text ? TEXT_HEADERS : []),
      ...(reports ? [ACTIONS] : []),
    ],
    [elsewhere, text, reports],
  );
  const how: ShowMoreRows<Placed, HTMLTableElement> = {
    key: itemId,
    // The rows are the table's, not a list's: each drawn item with the chip that opens it.
    rows: (table) =>
      [...(table?.querySelectorAll<HTMLElement>("[data-reliance-item]") ?? [])].flatMap(
        (cell): Array<[string, HTMLElement]> => {
          const button = cell.querySelector<HTMLElement>("button");
          return button ? [[cell.dataset.relianceItem ?? "", button]] : [];
        },
      ),
  };
  const more = useShowMore(items, FIRST_SHOWN, how);
  const drawn = more.shown.length;
  const back = listing.request ? words.BACK_TO_REQUEST : words.BACK_TO_RUN;
  // Click UI's Badge measures its text on every render: the rows change only with the items drawn.
  const rows = useMemo(
    () => items.slice(0, drawn).map((item) => itemRow(item, home, elsewhere, text, reports ? run : null, back)),
    [items, drawn, home, elsewhere, text, reports, run, back],
  );
  return (
    <div className="space-y-2">
      <Table ref={more.list} aria-label={listing.title} size="sm" headers={headers} rows={rows} />
      {more.moreLabel && (
        <div className="flex flex-wrap items-center gap-2">
          <Button type="empty" htmlType="button" onClick={more.showMore}>
            {more.moreLabel}
          </Button>
          <span className="text-xs text-text-muted">{`Showing ${fmtInt(drawn)} of ${fmtInt(items.length)}`}</span>
        </div>
      )}
      {!listing.request && <Covers sessionReads={sessionReads} reach={reach} />}
      {items.some((item) => item.state === "reported" && !item.reported_version) && (
        <p className="text-xs text-text-muted">
          A report names no revision, so for a reported memory the revisions shown are what this run was served, not
          which one the agent relied on.
        </p>
      )}
      {cut && (
        <p className="text-xs text-text-muted">
          This list is cut: it keeps every reported item, the items read most recently, and the newest revisions of
          each.
        </p>
      )}
    </div>
  );
}

function itemRow(
  item: Placed,
  home: string,
  elsewhere: boolean,
  text: boolean,
  run: Run | null,
  back: string,
): TableRowType {
  const label = LABELS.get(item.state);
  return {
    id: itemId(item),
    items: [
      { label: <ItemChip item={item} back={back} /> },
      ...(elsewhere ? [{ label: <span className="font-mono">{item.namespace}</span> }] : []),
      { label: <Revisions item={item} /> },
      { label: label ? <Badge text={label} state="neutral" size="sm" ellipsisContent={false} /> : null },
      { label: <ListTime time={item.last_served_at} quiet className="text-text-muted" /> },
      ...(text ? [{ label: <AsServed item={item} /> }, { label: <Now item={item} /> }] : []),
      ...(run ? [{ label: reportable(item) ? <ReportItem item={item} home={home} run={run} /> : null }] : []),
    ],
  };
}

/** "Report a problem…" on a row. The list holds what the run read, not what the item holds
 *  now, so the write it hands over names no revision: the dialog reads the item and files
 *  the revision it has now, with the revisions the run read of a document. A memory is
 *  read under every agent, as its chip opens it. */
function ReportItem({ item, home, run }: { item: Placed; home: string; run: Run }) {
  // A memory's recorded version can be its search document's or a shared copy's, which
  // memory.get never serves: only a document's revision shows a change. A revision on
  // record without its number may be the one the document has now: the list then hands
  // over no revisions, and the dialog does not say that the item changed.
  const read =
    item.kind !== "document" || item.revisions.some((revision) => revision.versions.length === 0)
      ? null
      : item.revisions.flatMap((revision) => revision.versions);
  return (
    <ReportProblemButton
      place={{ org: run.org, namespace: item.namespace }}
      target={
        item.kind === "document" ? { kind: "document", uri: item.key } : { kind: "memory", key: item.key, agent: "*" }
      }
      read={{
        write: item.kind === "document" ? { kind: "document", docId: "", revision: 0 } : { kind: "memory", sha256: "" },
      }}
      // A report names a run of its own namespace: the server refuses another's as not found.
      run={{ id: item.namespace === home ? run.id : undefined, read }}
    />
  );
}

/** The item as the chip that opens it: a memory in the inspector, in the namespace that
 *  holds it; a document in the Library, which opens the namespace the page reads, so a
 *  document of any other opens nothing; a skill on its page of Skills, with its kind beside
 *  its name. A skill's address names its namespace, so it opens from any. A kind this build
 *  does not know opens nothing and is named beside its key. `back` is what Back names on
 *  the skill's page. */
function ItemChip({ item, back }: { item: Placed; back: string }) {
  const inspect = useStore((s) => s.inspect);
  const openDocument = useStore((s) => s.openDocument);
  const navigate = useStore((s) => s.navigate);
  const pageNamespace = useStore((s) => s.identity?.namespace);
  return (
    <div className="flex min-w-0 items-center gap-2" data-reliance-item={itemId(item)}>
      {item.kind === "memory" ? (
        <Chip
          label={item.key}
          mono
          tip="Open this memory"
          onClick={() => inspect(item.key, { agent: "*", namespace: item.namespace })}
        />
      ) : item.kind === "document" && item.namespace !== pageNamespace ? (
        <Chip label={item.key} mono />
      ) : item.kind === "document" ? (
        <Chip label={item.key} mono tip="Open this document in the Library" onClick={() => openDocument(item.key)} />
      ) : (
        <>
          {item.kind === "skill" ? (
            <Chip
              label={item.key}
              mono
              tip={words.OPEN_SKILL}
              onClick={() => navigate("skills", { query: { skill: `${item.namespace}/${item.key}` }, back })}
            />
          ) : (
            <Chip label={item.key} mono />
          )}
          <span className="shrink-0 text-xs text-text-muted">{item.kind}</span>
        </>
      )}
    </div>
  );
}

/** The revisions the run was served, highest first. A report with no record shows none:
 *  never the item's latest. */
function Revisions({ item }: { item: RunRelianceItem }) {
  if (item.revisions.length === 0) {
    if (!item.last_served_at) return null;
    return (
      <>
        <span className="text-text-muted">Revision not recorded</span>
        <ReportedVersion item={item} />
      </>
    );
  }
  const rest = item.revisions.length - REVISIONS_SHOWN;
  return (
    <div className="space-y-0.5">
      {item.revisions.slice(0, REVISIONS_SHOWN).map((revision, i) => (
        // The list never reorders: a revision has no id of its own on the wire.
        <div key={i} className="flex flex-wrap items-center gap-2">
          <span>
            <RevisionName kind={item.kind} versions={revision.versions} />
          </span>
          {revision.past_time && (
            <Badge text="Read as of an earlier time" state="info" size="sm" ellipsisContent={false} />
          )}
        </div>
      ))}
      {rest > 0 && <div className="text-text-muted">{`and ${rest} earlier revision${rest === 1 ? "" : "s"}`}</div>}
      <ReportedVersion item={item} />
    </div>
  );
}

/** The version the agent's report named, under the revisions of an item the run was not
 *  served at that version: its digits, after the time its row was written when the digits
 *  are a write time. A time is printed to the minute, so alone it would show a version
 *  written in the minute of a served one, or one a client rounded, as the served one. Only
 *  a memory reads `reported`. An item served at the version it reports draws none: its
 *  label says so. */
function ReportedVersion({ item }: { item: RunRelianceItem }) {
  const version = item.reported_version;
  if (item.state !== "reported" || !version) return null;
  const written = versionTime(version);
  return (
    <div className="text-text-muted">
      Reported version{" "}
      {written ? (
        <>
          written <time dateTime={written}>{listTimeTitle(written)}</time> (<span className="font-mono">{version}</span>
          )
        </>
      ) : (
        <span className="font-mono">{version}</span>
      )}
      , not among the versions served
    </div>
  );
}

/** A value as text: a string as it is, anything else as JSON. */
const shown = (value: unknown) => (typeof value === "string" ? value : JSON.stringify(value));

/** What the history holds of one revision: its text, or why there is none to show. */
function ServedText({ revision }: { revision: RunRelianceRevision }) {
  const served = revision.served;
  if (!served) return <span className="text-text-muted">Not retained</span>;
  const since = served.since ? SINCE[served.since] : undefined;
  const passages = served.passages ?? [];
  return (
    <div className="space-y-0.5">
      {/* The receipt's version is gone: the text is the newest retained one at or below it. */}
      {revision.match === "nearest_version" && (
        <Badge text="Nearest retained version" state="warning" size="sm" ellipsisContent={false} />
      )}
      {served.redacted_at ? (
        <span className="text-text-muted">Redacted</span>
      ) : served.withheld === "refused" ? (
        <span className="text-text-muted">{WITHHELD_WORDS}</span>
      ) : served.withheld ? (
        <span className="text-text-muted">Withheld: open the memory to read it</span>
      ) : passages.length > 0 ? (
        passages.map((passage) => (
          <p key={passage.chunk_idx} className="whitespace-pre-wrap break-words">
            {passage.text}
          </p>
        ))
      ) : served.whole_document ? (
        <span className="text-text-muted">The whole document</span>
      ) : (
        <p className="whitespace-pre-wrap break-words">{shown(served.value)}</p>
      )}
      {since && <Badge text={since.text} state={since.state} size="sm" ellipsisContent={false} />}
    </div>
  );
}

/** The text of each revision drawn, in the order of the Revision column. */
function AsServed({ item }: { item: RunRelianceItem }) {
  return (
    <div className="space-y-1">
      {item.revisions.slice(0, REVISIONS_SHOWN).map((revision, i) => (
        // The list never reorders: a revision has no id of its own on the wire.
        <ServedText key={i} revision={revision} />
      ))}
    </div>
  );
}

/** What the item says today: its value when it changed since, else that it is as served. */
function Now({ item }: { item: RunRelianceItem }) {
  const now = item.now;
  if (!now) return null;
  if (!now.found) return <span className="text-text-muted">Not served today</span>;
  if (now.withheld) return <span className="text-text-muted">Withheld: open the memory to read it</span>;
  // An item with no served text (its receipts name no revision, or none is retained) has
  // nothing today's can be the same as.
  const served = item.revisions.find((r) => r.served)?.served;
  if (!served) return <span className="text-text-muted">Served today: open the item to read it</span>;
  if (now.value === null || now.value === undefined) {
    // A document's and a skill's text of today is not in the answer: the newest revision
    // the history holds says whether the item changed since.
    const changed = served.since === "changed";
    return <span className="text-text-muted">{changed ? "Changed: open the item to read it" : "Same as served"}</span>;
  }
  return <p className="whitespace-pre-wrap break-words">{shown(now.value)}</p>;
}

/** One revision by what a person can read: a memory's by the time its stored row was
 *  written (an absolute time, so two written within a day read differently), a document's by
 *  its number. `versions` are ascending; the lowest is the content's first write. */
function RevisionName({ kind, versions }: { kind: string; versions: string[] }) {
  const lowest = versions[0];
  if (lowest === undefined) return <span className="text-text-muted">Version not recorded</span>;
  const written = kind === "memory" ? versionTime(lowest) : null;
  if (written) {
    return (
      <>
        Written <time dateTime={written}>{listTimeTitle(written)}</time>
      </>
    );
  }
  return (
    <>
      {kind === "memory" ? "Version" : "Revision"} <span className="font-mono">{lowest}</span>
    </>
  );
}
