// A run's detail in its replay: the head (its state, person, client, branch, worktree and
// who sees it) and the sections run.get answers: summary, checks and requirements, commits
// and PRs, intents, decisions, questions. A section is drawn only when its field is in the
// answer: a server a release behind sends none of them, and an empty section would deny
// what it holds.
import { type ReactNode, useId, useState } from "react";
import { Badge, type BadgeState } from "@clickhouse/click-ui/Badge";
import { Button } from "@clickhouse/click-ui/Button";
import { Link } from "@clickhouse/click-ui/Link";
import { Table } from "@clickhouse/click-ui/Table";
import type {
  CheckResult,
  CheckRow,
  CheckSummary,
  QuestionSummary,
  RequirementCoverage,
  RunCode,
  RunDecision,
  RunGetResponse,
  RunIntent,
  RunStatus,
  RunSummaryWire,
} from "../../api";
import { CopyButton } from "../../components/CopyButton";
import { RequirementList, RunStateChip, VisibleToLine } from "../../components/RunBits";
import { ListTime, Panel, SectionHeading } from "../../components/ui";
import { canReadNamespace } from "../../lib/namespace";
import * as words from "../../lib/runWords";
import { BACK_TO_RUN } from "../../lib/runsWords";
import { savePick, useStore } from "../../lib/state";

const RESULT_STATE: Record<CheckResult, BadgeState> = {
  pass: "success",
  fail: "danger",
  error: "danger",
  skipped: "neutral",
};

// A question still waits on a person while open, also past its deadline.
const WAITING: ReadonlySet<string> = new Set(["open", "expired"]);
const isWaiting = (q: QuestionSummary) => WAITING.has(q.status);

/** The question that has waited longest; undefined when none waits. Times are ISO UTC, so
 *  they compare as text. */
function oldestWaiting(questions: readonly QuestionSummary[]): QuestionSummary | undefined {
  return questions
    .filter(isWaiting)
    .reduce<QuestionSummary | undefined>(
      (oldest, q) => (!oldest || q.asked_at < oldest.asked_at ? q : oldest),
      undefined,
    );
}

/** Opens a question on the Tasks page, in its inbox's namespace: a switch first when that is
 *  not the page's, as the namespace picker switches. */
function answerInTasks(q: QuestionSummary): void {
  const { identity, setIdentity, navigate } = useStore.getState();
  const elsewhere = !!identity && !!q.inbox_namespace && q.inbox_namespace !== identity.namespace;
  if (elsewhere) {
    setIdentity({ ...identity, namespace: q.inbox_namespace });
    savePick(q.inbox_namespace);
  }
  // Back reopens the run only from the namespace it was opened in: a switch dropped it.
  navigate("tasks", { query: { inbox: q.inbox, task: q.question_id }, ...(elsewhere ? {} : { back: BACK_TO_RUN }) });
}

function AnswerInTasks({ question }: { question: QuestionSummary }) {
  return (
    <Link component="button" type="button" size="sm" onClick={() => answerInTasks(question)}>
      {words.ANSWER_IN_TASKS}
    </Link>
  );
}

/** The head of a run's detail: its state, and whose run it is where. Nothing for a run with
 *  no live state (an MCP session's, a curator's, or a server a release behind); a line that
 *  says so for one whose live state run.get could not read. A run whose state names no actor
 *  (it reported none, or its state row expired and run.get read the run row alone) names no
 *  person rather than calling it a service's. */
export function RunDetailHead({ detail }: { detail: RunGetResponse }) {
  const state = detail.state;
  if (!state) {
    return unreadParts(detail.degraded).has("state") ? (
      <p className="mb-3 text-xs text-text-muted">{words.UNREAD_STATE}</p>
    ) : null;
  }
  const own = detail.own === true;
  const who = words.whoOf(state.actor, own);
  // A run waiting on a question links its oldest, unless every one waits where the viewer
  // cannot read (run.get leaves those out): then the chip stands alone.
  const oldest = state.reason === "question" ? oldestWaiting(detail.questions ?? []) : undefined;
  return (
    <div className="mb-3 flex flex-wrap items-center gap-x-2 gap-y-1 text-xs">
      <RunStateChip
        state={state.state}
        reason={state.reason}
        stateSince={state.state_since}
        lastActivityAt={state.last_activity_at}
        startedAt={detail.run?.started_at ?? null}
        who={who}
        client={state.client}
        checks={detail.checks ?? []}
      />
      {oldest && <AnswerInTasks question={oldest} />}
      {(own || !!state.actor) && <span>{words.whoName(who)}</span>}
      {state.client && <Badge size="sm" text={state.client} state="neutral" />}
      {state.branch && <span className="font-mono">{state.branch}</span>}
      {detail.cwd && <span className="font-mono break-all">{words.shortHome(detail.cwd)}</span>}
      {detail.visible_to && <VisibleToLine visibleTo={detail.visible_to} />}
    </div>
  );
}

/** A section of a run's replay: a panel under its heading. A control that leaves while it
 *  has the focus hands it to the heading `headingId` names. */
export function Section({ title, headingId, children }: { title: string; headingId?: string; children: ReactNode }) {
  return (
    <Panel
      tone="surface-2"
      header={<SectionHeading label={title} id={headingId} focusable={headingId !== undefined} />}
    >
      {children}
    </Panel>
  );
}

function Empty({ children }: { children: ReactNode }) {
  return <p className="text-sm text-text-muted">{children}</p>;
}

type UnreadPart = keyof typeof words.UNREAD_PART;

/** The parts run.get could not read: it answers each empty and names it
 *  `run_get: <part>_failed` in `degraded`. The intents are read with the live state, so a
 *  state that could not be read leaves them unread too. */
function unreadParts(degraded: readonly string[] = []): ReadonlySet<string> {
  const parts = new Set<string>();
  for (const note of degraded) {
    const part = /^run_get: (\w+)_failed\b/.exec(note)?.[1];
    if (!part) continue;
    parts.add(part);
    if (part === "state") parts.add("intents");
  }
  return parts;
}

/** A section whose part run.get could not read: it says so, where its empty line would
 *  deny what the run holds. */
function UnreadSection({ part }: { part: UnreadPart }) {
  return (
    <Section title={words.SECTION[part]}>
      <Empty>{words.UNREAD_PART[part]}</Empty>
    </Section>
  );
}

function SummarySection({
  summary,
  status,
  client,
}: {
  summary: RunSummaryWire | null;
  status: RunStatus;
  client: string;
}) {
  const done = summary?.done ?? "";
  const dropped = summary?.dropped ?? [];
  return (
    <Section title={words.SECTION.summary}>
      {!done && dropped.length === 0 && <Empty>{words.summaryEmpty(status, client)}</Empty>}
      {done && <p className="text-sm whitespace-pre-wrap">{done}</p>}
      {dropped.length > 0 && (
        <div className="mt-2">
          <div className="text-xs text-text-muted">{words.DROPPED}</div>
          <ul className="list-disc pl-5 text-sm">
            {dropped.map((d, i) => (
              // Two dropped items may read alike: the place keeps them apart.
              <li key={i}>{d}</li>
            ))}
          </ul>
        </div>
      )}
    </Section>
  );
}

function CheckLine({ c }: { c: CheckSummary }) {
  return (
    <li className="flex flex-wrap items-center gap-2 text-sm">
      <span className="font-mono">{c.name}</span>
      <Badge size="sm" text={c.latest} state={RESULT_STATE[c.latest] ?? "neutral"} />
      {c.streak > 1 && <span className="text-text-muted">{words.inARow(c.streak)}</span>}
      {(c.failures ?? 0) > 0 && <span className="text-text-muted">{words.failures(c.failures ?? 0)}</span>}
      <ListTime time={c.last_ran_at} />
    </li>
  );
}

function CheckRunRow({ r }: { r: CheckRow }) {
  return (
    <li className="text-xs space-y-0.5">
      <div className="flex flex-wrap items-center gap-2">
        <span className="font-mono">{r.name}</span>
        <Badge size="sm" text={r.result} state={RESULT_STATE[r.result] ?? "neutral"} />
        {r.source && <span className="text-text-muted">{r.source}</span>}
        {r.requirement && <span className="font-mono text-text-muted">{r.requirement}</span>}
        <ListTime time={r.ran_at} />
      </div>
      {r.command && <div className="font-mono break-all">{r.command}</div>}
      {r.summary && <div className="text-text-muted">{r.summary}</div>}
    </li>
  );
}

function ChecksSection({
  checks,
  runs,
  requirements,
}: {
  checks: readonly CheckSummary[];
  runs: readonly CheckRow[];
  requirements: readonly RequirementCoverage[] | undefined;
}) {
  const [all, setAll] = useState(false);
  const listId = useId();
  return (
    <Section title={words.SECTION.checks}>
      {checks.length === 0 ? (
        <Empty>{words.NO_CHECKS}</Empty>
      ) : (
        <ul className="space-y-1">
          {checks.map((c) => (
            <CheckLine key={c.name} c={c} />
          ))}
        </ul>
      )}
      {runs.length > 0 && (
        <div className="mt-2">
          <Button
            type="empty"
            htmlType="button"
            iconLeft={all ? "chevron-down" : "chevron-right"}
            aria-expanded={all}
            aria-controls={listId}
            onClick={() => setAll((v) => !v)}
          >
            {words.allCheckResults(runs.length)}
          </Button>
          {all && (
            <ul id={listId} className="mt-1 space-y-2">
              {runs.map((r) => (
                <CheckRunRow key={r.check_id} r={r} />
              ))}
            </ul>
          )}
        </div>
      )}
      {requirements && (
        <div className="mt-3">
          <SectionHeading label={words.SECTION.requirements} level={4} />
          <RequirementList requirements={requirements} showText />
        </div>
      )}
    </Section>
  );
}

function CodeSection({ code }: { code: RunCode }) {
  const pending = new Map(code.pending.map((p) => [`${p.repo_id}\n${p.sha}`, p.cause]));
  if (code.prs.length === 0 && code.commits.length === 0) {
    return (
      <Section title={words.SECTION.code}>
        <Empty>{words.NO_CODE}</Empty>
      </Section>
    );
  }
  return (
    <Section title={words.SECTION.code}>
      {code.prs.length > 0 && (
        <ul className="space-y-1 text-sm">
          {code.prs.map((p) => {
            const how = words.linkSourceWords(p.source);
            return (
              <li key={`${p.repo_id}\n${p.pr_number}`} className="flex flex-wrap items-center gap-2">
                <span>{words.prLabel(p.pr_number)}</span>
                {p.merged ? (
                  <span className="text-text-muted">
                    {words.MERGED} <ListTime time={p.merged_at} />
                  </span>
                ) : (
                  <span className="text-text-muted">{words.PR_OPEN}</span>
                )}
                {how && <span className="text-text-muted">{how}</span>}
              </li>
            );
          })}
        </ul>
      )}
      {code.commits.length > 0 && (
        <ul className={`space-y-1 text-sm ${code.prs.length > 0 ? "mt-2" : ""}`}>
          {code.commits.map((c) => {
            const cause = c.state === "pending" ? pending.get(`${c.repo_id}\n${c.sha}`) : undefined;
            return (
              <li key={`${c.repo_id}\n${c.sha}`} className="flex flex-wrap items-center gap-2">
                <span className="font-mono">{c.sha.slice(0, 7)}</span>
                <CopyButton text={c.sha} label={words.COPY_SHA} className="shrink-0" />
                {c.subject && <span className="min-w-0 break-words">{c.subject}</span>}
                {c.branch && <span className="font-mono text-text-muted">{c.branch}</span>}
                <ListTime time={c.committed_at} />
                <span className="text-text-muted">
                  {c.state === "linked"
                    ? words.linkedTo(c.pr_number, c.source)
                    : c.state === "direct"
                      ? words.LINK_SOURCE_WORDS.direct
                      : cause
                        ? words.PENDING_CAUSE_WORDS[cause]
                        : ""}
                </span>
              </li>
            );
          })}
        </ul>
      )}
    </Section>
  );
}

const INTENT_HEADERS = [
  { label: words.INTENT_COLUMNS.name },
  { label: words.INTENT_COLUMNS.source, width: "110px" },
  { label: words.INTENT_COLUMNS.first, width: "110px" },
  { label: words.INTENT_COLUMNS.last, width: "110px" },
];

function IntentsSection({ intents, expired }: { intents: readonly RunIntent[]; expired: boolean }) {
  // A radius row is another file, one that calls a symbol the run changes: not the run's own.
  const own = intents.filter((r) => r.kind !== "radius");
  return (
    <Section title={words.SECTION.intents}>
      {own.length > 0 ? (
        <Table
          aria-label={words.SECTION.intents}
          size="sm"
          headers={INTENT_HEADERS}
          rows={own.map((r) => ({
            id: `${r.repo_id}\n${r.path}\n${r.symbol}\n${r.source}\n${r.kind}`,
            items: [
              { label: <span className="font-mono text-xs break-all">{r.symbol || r.path}</span> },
              { label: words.INTENT_SOURCE_WORDS[r.source] ?? r.source },
              { label: <ListTime time={r.first_seen} quiet /> },
              { label: <ListTime time={r.last_seen} quiet /> },
            ],
          }))}
        />
      ) : (
        <Empty>{expired ? words.INTENTS_EXPIRED : words.NO_INTENTS}</Empty>
      )}
    </Section>
  );
}

function DecisionsSection({ decisions, namespace }: { decisions: readonly RunDecision[]; namespace: string }) {
  return (
    <Section title={words.SECTION.decisions}>
      {decisions.length === 0 ? (
        <Empty>{words.NO_DECISIONS}</Empty>
      ) : (
        <ul className="space-y-3">
          {decisions.map((d) => {
            const via = words.answeredViaWords(d.answered_via ?? "", words.decisionMaker(d.decision_maker, d.run_id));
            return (
              <li key={d.memory_key} className="text-sm space-y-0.5">
                <div className="font-semibold">{d.outcome}</div>
                {d.scenario && <div>{d.scenario}</div>}
                {d.alternatives.length > 0 && (
                  <ul className="list-disc pl-5 text-text-muted">
                    {d.alternatives.map((a, i) => (
                      // Two alternatives may read alike: the place keeps them apart.
                      <li key={i}>{a}</li>
                    ))}
                  </ul>
                )}
                <div className="flex flex-wrap items-center gap-2 text-xs text-text-muted">
                  {via && <span>{via}</span>}
                  <ListTime time={d.made_at} />
                  <Link
                    component="button"
                    type="button"
                    size="sm"
                    onClick={() =>
                      useStore.getState().inspect(d.memory_key, { agent: "*", namespace: d.namespace || namespace })
                    }
                  >
                    {words.OPEN_DECISION}
                  </Link>
                </div>
              </li>
            );
          })}
        </ul>
      )}
    </Section>
  );
}

/** One question the run asked. `readsPrecedent`: whether the viewer reads the namespace a
 *  settled question's precedent is in, where its link opens. */
function QuestionLine({
  q,
  subject,
  readsPrecedent,
}: {
  q: QuestionSummary;
  subject: string;
  readsPrecedent: boolean;
}) {
  const a = q.answer;
  return (
    <li className="text-sm space-y-0.5">
      <div className="flex flex-wrap items-center gap-2">
        <span>{q.title}</span>
        <Badge size="sm" text={words.QUESTION_STATUS_WORDS[q.status] ?? q.status} state="neutral" />
      </div>
      <div className="flex flex-wrap items-center gap-2 text-xs text-text-muted">
        <span>{words.questionFor(q.addressed_to, subject)}</span>
        <ListTime time={q.asked_at} />
        {isWaiting(q) && <AnswerInTasks question={q} />}
      </div>
      {a && q.status === "answered" && (
        <div className="text-xs">
          {a.label}
          {a.answered_via && (
            <span className="text-text-muted">
              {" · "}
              {words.answeredViaWords(a.answered_via, words.decisionMaker(a.answered_by))}
            </span>
          )}
        </div>
      )}
      {a && q.status === "settled_by_precedent" && (
        <div className="flex flex-wrap items-center gap-2 text-xs">
          <span>{a.label}</span>
          {a.decision_key && readsPrecedent && (
            <Link
              component="button"
              type="button"
              size="sm"
              onClick={() =>
                useStore.getState().inspect(a.decision_key, { agent: "*", namespace: a.decision_namespace })
              }
            >
              {words.SETTLED_BY_PRECEDENT}
            </Link>
          )}
        </div>
      )}
    </li>
  );
}

function QuestionsSection({
  questions,
  onQuestion,
  namespace,
}: {
  questions: readonly QuestionSummary[];
  onQuestion: boolean;
  namespace: string;
}) {
  const subject = useStore((s) => s.whoami?.subject ?? "");
  const claims = useStore((s) => s.whoami?.namespaces);
  const mine = useStore((s) => s.myNamespaces);
  // run.get lists a question only from a namespace the viewer reads, but sends a settled
  // one's precedent namespace whether or not they read it.
  const reads = (q: QuestionSummary, ns: string) =>
    ns === namespace || ns === q.inbox_namespace || canReadNamespace(ns, claims ?? [], mine);
  // Waiting on a question, and none listed still waits: every one waits in an inbox the
  // viewer does not read. The section says so rather than "No questions asked".
  const unread = onQuestion && !questions.some(isWaiting);
  return (
    <Section title={words.SECTION.questions}>
      {unread && <Empty>{words.UNREAD_QUESTION}</Empty>}
      {!unread && questions.length === 0 && <Empty>{words.NO_QUESTIONS}</Empty>}
      {questions.length > 0 && (
        <ul className={`space-y-3 ${unread ? "mt-2" : ""}`}>
          {questions.map((q) => (
            <QuestionLine
              key={q.question_id}
              q={q}
              subject={subject}
              readsPrecedent={!!q.answer && reads(q, q.answer.decision_namespace)}
            />
          ))}
        </ul>
      )}
    </Section>
  );
}

/** The run's sections, in the order a person reads a run: what it did, how it checked it,
 *  what it produced, what it touched, what it decided and what it asked. A section whose
 *  part run.get could not read says so. `namespace` is the run's, where its decisions open
 *  and which the viewer reads. */
export function RunDetailSections({
  detail,
  namespace,
  status,
}: {
  detail: RunGetResponse;
  namespace: string;
  status: RunStatus;
}) {
  const unread = unreadParts(detail.degraded);
  const orUnread = (part: UnreadPart, section: ReactNode) =>
    unread.has(part) ? <UnreadSection part={part} /> : section;
  return (
    <>
      {/* A run whose live state run.get could not read is still a plugin's by its environment. */}
      {detail.summary !== undefined && (
        <SummarySection
          summary={detail.summary}
          status={status}
          client={detail.state?.client || detail.run?.environment || ""}
        />
      )}
      {/* The requirements' coverage is read from the checks: unread with them. */}
      {detail.checks !== undefined &&
        orUnread(
          "checks",
          <ChecksSection checks={detail.checks} runs={detail.check_runs ?? []} requirements={detail.requirements} />,
        )}
      {detail.code !== undefined && orUnread("code", <CodeSection code={detail.code} />)}
      {detail.intents !== undefined &&
        orUnread("intents", <IntentsSection intents={detail.intents} expired={detail.intents_expired === true} />)}
      {detail.decisions !== undefined &&
        orUnread("decisions", <DecisionsSection decisions={detail.decisions} namespace={namespace} />)}
      {detail.questions !== undefined &&
        orUnread(
          "questions",
          <QuestionsSection
            questions={detail.questions}
            onQuestion={detail.state?.reason === "question"}
            namespace={namespace}
          />,
        )}
    </>
  );
}
