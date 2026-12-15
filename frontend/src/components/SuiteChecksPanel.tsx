// The Suite checks panel: how the regression suite that covers a key or a document went
// for one exact text, case by case, against the published state. A proposal's review draws
// it for the text under review, and a hold of a required suite draws it for the text the
// suite refused. Every state, count and change shown is the server's; the panel decides
// nothing.
import { useId, useRef, useState } from "react";
import { Badge, type BadgeState } from "@clickhouse/click-ui/Badge";
import { Button } from "@clickhouse/click-ui/Button";
import { Link } from "@clickhouse/click-ui/Link";
import { Table } from "@clickhouse/click-ui/Table";
import type { Scope, SuiteChecks } from "../api";
import {
  getSuiteAt,
  readSuiteResults,
  type SuiteCaseResult,
  type SuiteResults,
  type SuiteTarget,
} from "../api/suiteResults";
import type { SuiteCase } from "../api/suites";
import { docsUrl } from "../lib/docsLinks";
import { errorLine } from "../lib/errorWords";
import { fmtInt } from "../lib/format";
import { useAbortableEffect } from "../lib/hooks";
import { isOpAbsent } from "../lib/opAbsent";
import { useStore } from "../lib/state";
import {
  CASES_NOT_SERVED,
  CONFIG_WORDS,
  KINDS,
  kindLabel,
  NO_RESULTS_FOR_HASH,
  NO_SUITE_COVERS_DOCUMENT,
  RESULTS_UNREAD,
} from "../lib/suiteCaseWords";
import { actorName } from "../lib/grantSubject";
import { useOpReason } from "../lib/useOpReason";
import { type ShowMoreRows, useShowMore } from "../lib/useShowMore";
import { checksWords } from "../views/admin/ProposalChecksCell";
import { CaseDetail, CaseToggle, useOpenCases } from "../views/admin/SuiteCaseDetail";
import { NameBadge } from "./AgentBadge";
import { ExternalLink } from "./ui/ExternalLink";
import { ListTime } from "./ui/ListTime";
import { Loading } from "./ui/Loading";
import { SectionHeading } from "./ui/SectionHeading";

/** The cases drawn before Show more. */
const FIRST_SHOWN = 20;

/** How one arm of a case went; a word this build does not hold shows as the server sent it. */
const OUTCOMES: Record<string, string> = { pass: "Passed", fail: "Failed", unavailable: "Could not run" };

const MUTED_LINE = "m-0 text-xs text-text-muted";
const DASH = <span className="text-text-muted">—</span>;
const NO_SUITE_COVERS_KEY = "No regression suite covers this key.";
const LOADING = "Loading suite checks";

/** What the panel's reads answered: the results and the text of their cases, or the failure. */
interface Read {
  results: SuiteResults | null;
  cases: SuiteCase[];
  error: unknown;
}

/** A state's words and the badge state that carries them. */
type Words = { text: string; state: BadgeState };

/** A case of the deciding set with its text, when the suite's revision holds it. */
interface Row {
  result: SuiteCaseResult;
  text: SuiteCase | undefined;
}

/** Where a case sits in the table: regressed, failed, could not run, fixed, unchanged. */
function rank({ change, candidate }: SuiteCaseResult): number {
  if (change === "regressed") return 0;
  if (candidate === "fail") return 1;
  if (candidate === "unavailable" || change === "unavailable") return 2;
  return change === "fixed" ? 3 : 4;
}

/** What holds an accept of the content `r` answers for: the panel's headline when the
 *  suite is required and its checks are not satisfied, else null. */
export const requiredHold = (r: SuiteResults | null): string | null =>
  r?.covered && r.required && r.state !== "satisfied" ? headline(r).text : null;

/** The state in one badge: the list's words for it, with the revision a pass is of and
 *  what an outdated result is for. */
function headline(r: SuiteResults): Words {
  const words = checksWords(r);
  if (r.state === "satisfied") return { ...words, text: `${words.text} · revision ${fmtInt(r.revision)}` };
  if (r.state === "outdated") return { ...words, text: "Results are for other content or an earlier revision" };
  return words;
}

/** The panel's reads for the content `contentSha256` names: the results of the suite that
 *  covers `target`, then the cases of the revision they answer for. The read is null while
 *  it is out, and `enabled` false sends nothing. The function reads again. `onResults` is
 *  told what the results read answered for the hash: null until it answers and when it
 *  fails. */
function useSuiteChecks(
  scope: Scope,
  target: SuiteTarget,
  contentSha256: string,
  enabled: boolean,
  onResults?: (results: SuiteResults | null, contentSha256: string) => void,
): [Read | null, () => void] {
  const [read, setRead] = useState<Read | null>(null);
  const [attempt, setAttempt] = useState(0);
  // The newest callback, kept out of the read's dependencies.
  const report = useRef(onResults);
  report.current = onResults;
  const byAddress = "sourceUri" in target;
  const named = byAddress ? target.sourceUri : target.memoryKey;

  useAbortableEffect(
    async (signal, live) => {
      setRead(null);
      report.current?.(null, contentSha256);
      if (!enabled) return;
      try {
        const asked: SuiteTarget = byAddress ? { sourceUri: named } : { memoryKey: named };
        const results = await readSuiteResults(scope, asked, contentSha256, { signal });
        if (live()) report.current?.(results, contentSha256);
        // The answer holds case ids and no case text: one read of the revision it names.
        const suite =
          results.covered && (results.cases ?? []).length > 0
            ? await getSuiteAt(scope, results.suite, results.revision, { signal })
            : null;
        if (live()) setRead({ results, cases: suite?.cases ?? [], error: null });
      } catch (e) {
        if (live()) setRead({ results: null, cases: [], error: e });
      }
    },
    [scope.org, scope.namespace, byAddress, named, contentSha256, enabled, attempt],
  );
  return [read, () => setAttempt((n) => n + 1)];
}

/** How the regression suite that covers `memoryKey` went for the content `contentSha256`
 *  names: the hash the review read with the text it shows, which an accept sends. A role
 *  below admin sends no call: it reads `checks`, the state the list served on the row. A
 *  server that does not serve the results draws no panel. */
export function ProposalChecks({
  scope,
  memoryKey,
  contentSha256,
  checks,
  onResults,
}: {
  scope: Scope;
  memoryKey: string;
  contentSha256: string;
  checks: SuiteChecks;
  /** Told what the results read answered for `contentSha256`: null until it answers and
   *  when it fails. */
  onResults?: (results: SuiteResults | null, contentSha256: string) => void;
}) {
  const reason = useOpReason("knowledge.suites.results", scope.namespace);
  const [read] = useSuiteChecks(scope, { memoryKey }, contentSha256, !reason, onResults);
  const heading = useId();

  // The comparison is an administrator's read; the state is every reader's, from the row.
  if (reason)
    return (
      <section aria-labelledby={heading} className="mt-4">
        <SectionHeading id={heading} level={3} label="Suite checks" />
        <div className="flex flex-wrap items-center gap-x-2 gap-y-1 text-sm">
          <Headline words={checksWords(checks)} suite={checks.suite} revision={checks.revision} />
        </div>
      </section>
    );
  // A server a build behind does not serve the results: the review is as it was there.
  if (read?.error != null && isOpAbsent(read.error)) return null;
  const results = read?.results ?? null;
  return (
    // The heading and the section's space come with the answer. Until then only the
    // loader shows, 300 ms into the wait: a server without the read that takes longer to
    // refuse shows the loader and then nothing.
    <section aria-labelledby={read ? heading : undefined} className={read ? "mt-4" : undefined}>
      {read && <SectionHeading id={heading} level={3} label="Suite checks" />}
      {/* Mounted before the read answers, so the state is announced when it does. */}
      <div role="status" className="flex flex-wrap items-center gap-x-2 gap-y-1 text-sm">
        {results && !results.covered && (
          <>
            <span>{NO_SUITE_COVERS_KEY}</span>
            <SuitesLink />
          </>
        )}
        {results?.covered && <Headline words={headline(results)} suite={results.suite} revision={results.revision} />}
      </div>
      {/* The loader takes its space when it shows, 300 ms into the wait. */}
      {read === null && <Loading layout="inline" label={LOADING} className="mt-4 empty:mt-0" />}
      {read?.error != null && (
        <p role="alert" className="m-0 text-sm">
          Couldn't load the suite checks: {errorLine(read.error, { read: true })}
        </p>
      )}
      {results?.covered && <Checks results={results} cases={read?.cases ?? []} />}
    </section>
  );
}

/** The cases of the text a required suite holds, under the hold's notice: the suite's state
 *  for the hash the refusal served, its deciding set and its cases, as a review draws them.
 *  The read can answer for a newer revision or result set than the refusal named, and the
 *  headline says which. It holds no role check: its callers mount it for an administrator,
 *  and the server decides the read. `refocus` puts the focus back on the control that
 *  opened the cases, where Retry leaves with its block. */
export function HeldSuiteCases({
  scope,
  target,
  contentSha256,
  id,
  refocus,
}: {
  scope: Scope;
  target: SuiteTarget;
  contentSha256: string;
  id: string;
  refocus: () => void;
}) {
  const [read, again] = useSuiteChecks(scope, target, contentSha256, true);
  const results = read?.results ?? null;
  return (
    <div id={id}>
      {/* Mounted before the read answers, so the state is announced when it does. */}
      <div role="status" className="flex flex-wrap items-center gap-x-2 gap-y-1 text-sm">
        {results && !results.covered && (
          <span>{"sourceUri" in target ? NO_SUITE_COVERS_DOCUMENT : NO_SUITE_COVERS_KEY}</span>
        )}
        {results?.covered && <Headline words={headline(results)} suite={results.suite} revision={results.revision} />}
      </div>
      {read === null && <Loading layout="inline" label={LOADING} />}
      {read?.error != null && (
        <div role="alert" className="space-y-2 text-sm">
          <p className="m-0">
            {isOpAbsent(read.error) ? CASES_NOT_SERVED : `${RESULTS_UNREAD} ${errorLine(read.error, { read: true })}`}
          </p>
          <Button
            type="secondary"
            htmlType="button"
            onClick={() => {
              // Retry leaves with this block.
              refocus();
              again();
            }}
          >
            Retry
          </Button>
        </div>
      )}
      {results?.covered && <Checks results={results} cases={read?.cases ?? []} held />}
    </div>
  );
}

/** The state's badge, then the suite and the revision the state is of. */
function Headline({ words, suite, revision }: { words: Words; suite: string; revision: number }) {
  return (
    <>
      <Badge text={words.text} state={words.state} size="sm" ellipsisContent={false} />
      <span className="min-w-0 text-xs text-text-muted">
        Suite <span className="break-all font-mono text-text">{suite}</span>, revision {fmtInt(revision)}
      </span>
    </>
  );
}

/** Opens the Regression suites page, where a suite that covers the key is published. */
function SuitesLink() {
  const navigate = useStore((s) => s.navigate);
  return (
    <Link component="button" type="button" size="sm" onClick={() => navigate("admin:suites", { query: {} })}>
      Open Regression suites
    </Link>
  );
}

const HEADERS = [
  { label: "Case" },
  { label: "Kind", width: "130px" },
  { label: "Baseline", width: "110px" },
  { label: "Candidate", width: "110px" },
  { label: "Change", width: "130px" },
];

/** How the table's rows are told apart, and each one's toggle found. */
const ROWS: ShowMoreRows<Row, HTMLDivElement> = {
  key: (row) => row.result.case_id,
  rows: (box) =>
    [...(box?.querySelectorAll<HTMLElement>("[data-case]") ?? [])].map((el) => [el.dataset.case ?? "", el]),
};

/** A result set's config as pairs: the keys that have a word first, in the words' order,
 *  then every other key in code-unit order, so the line reads the same on every read. */
function configPairs(config: Record<string, string>): Array<{ key: string; word: string | null }> {
  const keys = Object.keys(config);
  const worded = CONFIG_WORDS.filter(([key]) => keys.includes(key)).map(([key, word]) => ({ key, word }));
  const others = keys.filter((key) => !CONFIG_WORDS.some(([known]) => known === key)).sort();
  return [...worded, ...others.map((key) => ({ key, word: null }))];
}

/** Under the headline of a covered key or document: who recorded the deciding set and what
 *  it said produced the outcomes, its cases, and what the suite does not check. Without a
 *  deciding set, who records one; under a hold (`held`), that the hash has none. */
function Checks({ results, cases, held = false }: { results: SuiteResults; cases: SuiteCase[]; held?: boolean }) {
  const ids = useId();
  const [open, toggle] = useOpenCases();
  const text = new Map(cases.map((c) => [c.case_id, c]));
  // A stable sort: cases of one rank keep the server's order, by id.
  const rows: Row[] = [...(results.cases ?? [])]
    .sort((a, b) => rank(a) - rank(b))
    .map((result) => ({ result, text: text.get(result.case_id) }));
  const { shown, list, moreLabel, showMore } = useShowMore<Row, HTMLDivElement>(rows, FIRST_SHOWN, ROWS);
  const kinds = results.kinds ?? {};
  const config = results.config ?? {};
  const pairs = configPairs(config);

  return (
    <div className="mt-2 space-y-2">
      {rows.length === 0 && held ? (
        <p className={MUTED_LINE}>{NO_RESULTS_FOR_HASH}</p>
      ) : rows.length === 0 ? (
        // A div: Click UI draws the link's icon as one.
        <div className={MUTED_LINE}>
          <span>A runner records results.</span>{" "}
          <ExternalLink href={docsUrl("features/regression-suites.md", "record-results-from-a-runner")} size="sm">
            How a runner records results
          </ExternalLink>
        </div>
      ) : (
        <>
          <div className={`${MUTED_LINE} flex flex-wrap items-center gap-x-1.5 gap-y-1`}>
            {results.runner && (
              <>
                <span>Recorded by</span>
                <NameBadge name={actorName(results.runner)} quiet />
              </>
            )}
            <ListTime time={results.recorded_at} />
            {pairs.length > 0 && (
              <dl className="m-0 flex min-w-0 flex-wrap gap-x-3 gap-y-1">
                {pairs.map(({ key, word }) => (
                  <div key={key} className="flex min-w-0 gap-x-1">
                    <dt className={word === null ? "break-all font-mono" : undefined}>{word ?? key}</dt>
                    <dd className="m-0 break-all font-mono text-text">{config[key]}</dd>
                  </div>
                ))}
              </dl>
            )}
          </div>
          {results.earlier > 0 && (
            <p className={MUTED_LINE}>
              {fmtInt(results.earlier)} earlier result {results.earlier === 1 ? "set" : "sets"},{" "}
              {fmtInt(results.earlier_failed)} failed
            </p>
          )}
          <div ref={list}>
            <Table
              aria-label="Case results"
              size="sm"
              headers={HEADERS}
              rows={shown.map(({ result, text: c }, i) => {
                const isOpen = open.has(result.case_id);
                const panel = `${ids}case-${i}`;
                return {
                  id: result.case_id,
                  items: [
                    {
                      label: (
                        <div className="min-w-0">
                          {c ? (
                            <CaseToggle caseId={result.case_id} open={isOpen} panel={panel} onToggle={toggle} />
                          ) : (
                            <span className="break-all font-mono text-xs">{result.case_id}</span>
                          )}
                          {c && (
                            <p
                              className={`m-0 whitespace-pre-wrap text-xs text-text-muted wrap-anywhere ${isOpen ? "" : "line-clamp-2"}`}
                            >
                              {c.prompt}
                            </p>
                          )}
                          {c && isOpen && <CaseDetail id={panel} suiteCase={c} />}
                        </div>
                      ),
                      overflowMode: "wrap" as const,
                    },
                    { label: kindLabel(result.kind) },
                    { label: result.baseline ? (OUTCOMES[result.baseline] ?? result.baseline) : DASH },
                    { label: OUTCOMES[result.candidate] ?? result.candidate },
                    { label: <Change change={result.change} />, overflowMode: "wrap" as const },
                  ],
                };
              })}
            />
          </div>
          {moreLabel && (
            <Button type="secondary" htmlType="button" onClick={showMore}>
              {moreLabel}
            </Button>
          )}
        </>
      )}
      {KINDS.filter(([kind]) => kinds[kind] === 0).map(([kind, label]) => (
        <p key={kind} className={MUTED_LINE}>
          This suite holds no “{label}” case.
        </p>
      ))}
      <p className={MUTED_LINE}>
        A pass says the candidate did not break these cases, and nothing about other questions.
      </p>
    </div>
  );
}

/** How the candidate's outcome differs from the baseline's. Only a regression is a danger,
 *  and a case that could not run on either arm is neither fixed nor regressed. */
function Change({ change }: { change: string }) {
  if (change === "regressed") return <Badge text="Regressed" state="danger" size="sm" />;
  if (change === "fixed") return <Badge text="Fixed" state="neutral" size="sm" />;
  if (change === "unavailable") return <>Could not run</>;
  if (change === "no_baseline") return <>No baseline</>;
  if (change !== "same") return <>{change}</>;
  return (
    <span>
      Unchanged
      <span className="block text-xs text-text-muted">does not tell the two apart</span>
    </span>
  );
}
