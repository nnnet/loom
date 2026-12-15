import { useEffect, useRef, useState, type ReactNode } from "react";
import { Button } from "@clickhouse/click-ui/Button";
import { Link } from "@clickhouse/click-ui/Link";
import {
  linkEdge,
  listUpstreamChanges,
  type UpstreamChange,
  type UpstreamEntry,
  type UpstreamList,
} from "../../api/upstream";
import { confirmAction } from "../../components/ConfirmDialog";
import { TableSkeleton } from "../../components/Skeleton";
import { otherSuccessors, RepointNotice, type Notice } from "../../components/UpstreamChangesSection";
import { UpstreamCompare } from "../../components/UpstreamCompare";
import { Unavailable } from "../../components/ui";
import { ListState } from "../../components/ui/ListState";
import { useAbortableEffect } from "../../lib/hooks";
import { setViewParam, useIdentity, useStore } from "../../lib/state";
import * as U from "../../lib/upstream";
import { useOpReason } from "../../lib/useOpReason";
import { useUrlParam } from "../../lib/useUrlParam";

/** Where focus goes once a settle's rows leave: the row now at `row` in group `group`, else
 *  the group now at `index`, else the empty line. */
type FocusAt = { group: string; index: number; row: number };

const rowsOf = (g: U.Group) => g.steps.flatMap((s) => s.entries);

/**
 * The Review queue's Upstream changes tab: the memories that rest on a memory that changed,
 * one group per changed upstream with its version steps, each row settled by edge
 * (`memory.link`). A viewer lists them and compares; every settle needs a writer.
 */
export function UpstreamChangesPanel() {
  const { org, namespace } = useIdentity();
  const inspect = useStore((s) => s.inspect);
  // A save or a delete elsewhere (the drawer) can settle a row here.
  const memoriesVersion = useStore((s) => s.memoriesVersion);
  const linkReason = useOpReason("memory.link", namespace);
  const editReason = useOpReason("memory.set", namespace);
  U.useSettleMemory();
  const asked = useUrlParam("upstream");
  const [one, setOne] = useState(asked);
  useEffect(() => setOne(asked), [asked]);
  const [list, setList] = useState<UpstreamList | null>(null);
  const [error, setError] = useState<unknown>(null);
  const [reads, setReads] = useState(0);
  // The view the held list answers: a new view shows the skeleton, a re-list keeps the list.
  const listed = useRef<string | null | undefined>(undefined);
  useAbortableEffect(
    (signal, live) => {
      if (listed.current !== one) {
        setList(null);
        setError(null);
      }
      listUpstreamChanges({ org, namespace }, { upstreamKey: one, signal })
        .then((r) => {
          if (!live()) return;
          listed.current = one;
          setList(r);
        })
        .catch((e: unknown) => {
          // A background re-list that fails keeps the list it would have replaced.
          if (live() && listed.current !== one) setError(e);
        });
    },
    [org, namespace, one, reads, memoriesVersion],
  );
  // Re-lists asked within 1 s of each other run as one.
  const relistTimer = useRef<number | null>(null);
  const relist = () => {
    if (relistTimer.current !== null) return;
    relistTimer.current = window.setTimeout(() => {
      relistTimer.current = null;
      setReads((n) => n + 1);
    }, 1000);
  };
  useEffect(
    () => () => {
      if (relistTimer.current !== null) window.clearTimeout(relistTimer.current);
    },
    [],
  );

  const [running, setRunning] = useState(false);
  const [said, setSaid] = useState("");
  const [refusals, setRefusals] = useState<{ key: string; reason: string }[]>([]);
  const [notices, setNotices] = useState<Notice[]>([]);
  const box = useRef<HTMLDivElement>(null);
  const focusAt = useRef<FocusAt | null>(null);

  // The rows a settle here cleared leave at once, through the settle memory, until the
  // re-list drops them.
  const all = list?.entries ?? [];
  const entries = all.filter((e) => !U.settledHere(e.ref, e.upstream));
  const groups = U.groupEntries(entries);
  const left = new Map<string, number>();
  for (const e of all) if (!entries.includes(e)) left.set(e.upstream.key, (left.get(e.upstream.key) ?? 0) + 1);
  const groupsGone = new Set(all.map((e) => e.upstream.key)).size - groups.length;
  const capped = list?.capped === true;
  const restingOn = (g: U.Group) =>
    Math.max(g.head.upstream_dependents_flagged - (left.get(g.key) ?? 0), g.entries.length);

  useEffect(() => {
    const at = focusAt.current;
    if (!at || running) return;
    focusAt.current = null;
    const g = groups.find((x) => x.key === at.group);
    const rows = g ? rowsOf(g) : [];
    const target = rows.length
      ? `open:${U.entryId(rows[Math.min(at.row, rows.length - 1)])}`
      : groups.length
        ? `group:${groups[Math.min(at.index, groups.length - 1)].key}`
        : "empty";
    for (const el of box.current?.querySelectorAll<HTMLElement>("[data-focus-target]") ?? [])
      if (el.dataset.focusTarget === target) return el.focus();
  });

  const announce = (line: string) => setSaid((prev) => (prev === line ? `${line} ` : line));

  const open = (r: { key: string; agent: string; user_id: string; session_id: string }, versions?: [string, string]) =>
    inspect(r.key, { agent: r.agent, userId: r.user_id, sessionId: r.session_id, ...(versions ? { versions } : {}) });
  const openRow = (e: UpstreamEntry, edit = false) => {
    // Edit opens the editor, which names the other upstreams the row rests on.
    if (edit) useStore.setState({ inspectedSection: { editFrom: e.upstream.key } });
    open({ key: e.target_key, agent: e.agent, user_id: e.user_id, session_id: e.session_id });
  };
  const openUpstream = (c: UpstreamChange) =>
    open(c, c.change === "revised" && c.version_then && c.version_now ? [c.version_then, c.version_now] : undefined);
  const showOne = (key: string | null) => {
    setViewParam("upstream", key);
    setOne(key);
  };

  /** Settle `rows`, which rest on one upstream change, by `kind`. One row with no other
   *  writers' rows settles at once; a removal and anything wider asks first. */
  const settle = async (kind: U.SettleKind, rows: UpstreamEntry[], at: FocusAt) => {
    if (running || linkReason) return;
    const c = rows[0].upstream;
    const reach = U.reachOf(rows);
    if (kind === "remove" || rows.length > 1 || reach.others > 0) {
      const ok = await confirmAction({ ...U.confirmOf(kind, c, rows.length, reach), danger: kind === "remove" });
      if (!ok) return;
    }
    setRunning(true);
    setRefusals([]);
    setNotices([]);
    const done = new Set<string>();
    announce(U.progressLine(0, rows.length));
    const outcomes = await U.runSettles(
      rows.map((e) => U.callFor(kind, e.upstream, e.target_key, namespace)),
      (call) => linkEdge(org, call),
      (o) => {
        if (!("result" in o)) return;
        // A server a release behind names no rows: the call's own rows are settled.
        const named = o.result.notes_settled?.flatMap((n) => n.rows.map((r) => r.memory_id));
        for (const e of rows) if (named ? named.includes(e.ref) : e.target_key === o.call.from_key) done.add(e.ref);
        announce(U.progressLine(done.size, rows.length));
      },
    );
    const refused = outcomes.flatMap((o) =>
      "error" in o ? [{ key: o.call.from_key, reason: U.refusalLine(o.error, c.key) }] : [],
    );
    setRefusals(refused);
    setNotices(
      outcomes.flatMap((o) => {
        if (!("result" in o)) return [];
        const line = U.behindLine(o.result, c.key) ?? U.repointLine(o.result, c.key);
        if (!line) return [];
        const change = rows.find((e) => e.target_key === o.call.from_key)?.upstream ?? c;
        return [{ from: o.call.from_key, line, also: otherSuccessors(o.result), change }];
      }),
    );
    announce(U.resultLine(kind, done.size, refused.length));
    focusAt.current = at;
    setRunning(false);
    relist();
  };

  if (error !== null)
    return <ListState kind="error" things={U.THINGS} error={error} onRetry={() => setReads((n) => n + 1)} />;
  if (list === null) return <TableSkeleton label={U.LOADING} />;
  if (list.unknownKind) return <p className="m-0 text-sm text-text-muted">{U.UNKNOWN_KIND}</p>;
  if (list.failed)
    return <ListState kind="error" things={U.THINGS} error={U.NOT_READ} onRetry={() => setReads((n) => n + 1)} />;

  /** One settle button, gated on memory.link. */
  const act = (label: string, name: string, kind: U.SettleKind, rows: UpstreamEntry[], at: FocusAt, title?: string) => (
    <Unavailable reason={linkReason} tip={title}>
      <Button
        type="secondary"
        htmlType="button"
        disabled={running}
        aria-label={name}
        onClick={() => void settle(kind, rows, at)}
      >
        {label}
      </Button>
    </Unavailable>
  );

  /** The actions one change offers, as `label` and `name` print them. */
  const actionsOf = (
    c: UpstreamChange,
    rows: UpstreamEntry[],
    at: FocusAt,
    names: (kind: U.SettleKind) => string,
    label: (text: string) => string = (t) => t,
  ) => (
    <>
      {U.replacedElsewhere(c) ? (
        <>
          {act(label(U.restOnInstead(c.successor.key)), names("repoint"), "repoint", rows, at, c.successor.key)}
          {act(label(U.keepResting(c.key)), names("keep"), "keep", rows, at, c.key)}
        </>
      ) : (
        act(label(U.STILL_HOLDS), names("still"), "still", rows, at)
      )}
      {(c.change === "retired" || c.change === "expired") &&
        act(label(U.noLongerRestsOn(c.key)), names("remove"), "remove", rows, at, c.key)}
    </>
  );

  const oneGroup = one !== null ? groups.find((g) => g.key === one) : undefined;
  return (
    <div ref={box} className="space-y-4">
      <p className="m-0 max-w-2xl text-sm text-text-muted">
        {U.INTRO_LEAD} <strong>{U.STILL_HOLDS}</strong> {U.INTRO_TAIL}
      </p>
      <p className="sr-only" aria-live="polite">
        {said}
      </p>
      {running && (
        <p aria-hidden="true" className="m-0 text-sm">
          {said}
        </p>
      )}
      {refusals.length > 0 && (
        <ul className="m-0 list-none space-y-1 p-0 text-sm text-danger">
          {refusals.map((r, i) => (
            <li key={`${i}:${r.key}`} className="[overflow-wrap:anywhere]">
              {r.key}: {r.reason}
            </li>
          ))}
        </ul>
      )}
      {notices.map((n, i) => (
        <RepointNotice key={`${i}:${n.from}`} scope={{ org, namespace }} notice={n} linkReason={linkReason}>
          {n.from}: {n.line}
        </RepointNotice>
      ))}
      {one !== null ? (
        <div className="flex flex-wrap items-center gap-2">
          <p className="m-0 text-sm [overflow-wrap:anywhere]">
            <span className="font-mono">{one}</span>
            {oneGroup && U.oneUpstreamLine(oneGroup.entries.length, restingOn(oneGroup), capped)}
          </p>
          <Link component="button" type="button" size="sm" onClick={() => showOne(null)}>
            {U.BACK_TO_ALL}
          </Link>
        </div>
      ) : (
        groups.length > 0 && (
          <p className="m-0 text-sm">
            {U.firstLine(groups.length, Math.max(list.groups - groupsGone, groups.length), capped)}
            {groups.length < list.groups - groupsGone && ` ${U.OLDER_LATER}`}
          </p>
        )
      )}
      {groups.length === 0 && (
        <p tabIndex={-1} data-focus-target="empty" className="m-0 text-sm text-text-muted">
          {U.EMPTY}
        </p>
      )}
      {groups.map((g, index) => {
        const c = g.head.upstream;
        const n = restingOn(g);
        const needTime = U.stepsNeedTime(g.steps);
        const groupRows = rowsOf(g);
        const at = (e: UpstreamEntry): FocusAt => ({ group: g.key, index, row: groupRows.indexOf(e) });
        return (
          <section
            key={g.key}
            aria-labelledby={`upstream-${index}`}
            className="space-y-3 rounded-md border border-border p-3"
          >
            <h2
              id={`upstream-${index}`}
              tabIndex={-1}
              data-focus-target={`group:${g.key}`}
              className="m-0 text-sm font-medium break-all"
            >
              {g.key}
              {U.changePhrase(c)}
              {U.restsOnIt(n, capped)}
              {c.successor && c.change !== "revised" && (
                <>
                  {U.REPLACED_BY}
                  <Link component="button" type="button" size="sm" onClick={() => c.successor && open(c.successor)}>
                    {c.successor.key}
                  </Link>
                </>
              )}
              {g.head.upstream_changed_rows > 1 && U.rowsChanged(g.head.upstream_changed_rows)}
            </h2>
            {one === null && g.entries.length < Math.min(n, 100) && (
              <Link component="button" type="button" size="sm" onClick={() => showOne(g.key)}>
                {U.showOnly(Math.min(n, 100), n, capped)}
              </Link>
            )}
            {g.steps.map((step) => (
              <Step
                key={step.versionThen ?? ""}
                step={step}
                needTime={needTime}
                org={org}
                namespace={namespace}
                onOpenUpstream={openUpstream}
                onOpen={open}
                stepActions={
                  step.entries.length > 1
                    ? actionsOf(
                        step.entries[0].upstream,
                        step.entries,
                        at(step.entries[0]),
                        (kind) =>
                          U.rowNames.step(stepActionLabel(kind, step.entries[0].upstream), step.entries.length, g.key),
                        (t) => U.forThese(t, step.entries.length),
                      )
                    : null
                }
              >
                {step.entries.map((e) => {
                  const id = U.entryId(e);
                  return (
                    <li key={id} className="flex flex-wrap items-center gap-2 text-sm">
                      <span className="font-mono [overflow-wrap:anywhere]">{e.target_key}</span>
                      <span className="text-text-muted">{U.rowWriter(e.agent, e.user_id)}</span>
                      {e.upstream.also_settles_other_writers > 0 && (
                        <span className="text-text-muted">{U.otherRows(e.upstream.also_settles_other_writers)}</span>
                      )}
                      {actionsOf(e.upstream, [e], at(e), (kind) => rowName(kind, e))}
                      <Unavailable reason={editReason}>
                        <Button
                          type="secondary"
                          htmlType="button"
                          aria-label={U.rowNames.edit(e.target_key)}
                          onClick={() => openRow(e, true)}
                        >
                          {U.EDIT}
                        </Button>
                      </Unavailable>
                      <Button
                        type="secondary"
                        htmlType="button"
                        aria-label={U.rowNames.open(e.target_key)}
                        data-focus-target={`open:${id}`}
                        onClick={() => openRow(e)}
                      >
                        {U.OPEN}
                      </Button>
                    </li>
                  );
                })}
              </Step>
            ))}
          </section>
        );
      })}
    </div>
  );
}

/** A per-row action's accessible name: the action, the row's key and the upstream. */
function rowName(kind: U.SettleKind, e: UpstreamEntry): string {
  const c = e.upstream;
  if (kind === "repoint") return U.rowNames.restOnInstead(e.target_key, c.successor?.key ?? c.key);
  if (kind === "keep") return U.rowNames.keepResting(e.target_key, c.key);
  if (kind === "remove") return U.rowNames.noLongerRestsOn(e.target_key, c.key);
  return U.rowNames.stillHolds(e.target_key, c.key);
}

/** A step action's label, which its accessible name repeats with the count and upstream. */
function stepActionLabel(kind: U.SettleKind, c: UpstreamChange): string {
  if (kind === "repoint") return U.restOnInstead(c.successor?.key ?? c.key);
  if (kind === "keep") return U.keepResting(c.key);
  if (kind === "remove") return U.noLongerRestsOn(c.key);
  return U.STILL_HOLDS;
}

/** One version step: its label, Compare, Open upstream, the step's actions, then its rows. */
function Step({
  step,
  needTime,
  org,
  namespace,
  onOpenUpstream,
  onOpen,
  stepActions,
  children,
}: {
  step: U.Step;
  needTime: boolean;
  org: string;
  namespace: string;
  onOpenUpstream: (c: UpstreamChange) => void;
  onOpen: (r: { key: string; agent: string; user_id: string; session_id: string }) => void;
  stepActions: ReactNode;
  children: ReactNode;
}) {
  const [comparing, setComparing] = useState(false);
  const c = step.entries[0].upstream;
  return (
    <div className="space-y-2">
      <div className="flex flex-wrap items-center gap-2">
        <span className="text-sm text-text-muted">{U.stepLabel(step, needTime)}</span>
        {c.change !== "expired" && (
          <Button
            type="secondary"
            htmlType="button"
            aria-expanded={comparing}
            aria-label={U.lineNames.compare(c.key)}
            onClick={() => setComparing((v) => !v)}
          >
            {U.COMPARE}
          </Button>
        )}
        <Button
          type="secondary"
          htmlType="button"
          aria-label={U.lineNames.openUpstream(c.key)}
          onClick={() => onOpenUpstream(c)}
        >
          {U.OPEN_UPSTREAM}
        </Button>
        {stepActions}
      </div>
      {c.change === "expired" && <p className="m-0 text-sm">{U.expiredLine(c)}</p>}
      {comparing && (
        <UpstreamCompare
          change={c}
          org={org}
          namespace={namespace}
          onOpenSuccessor={() => c.successor && onOpen(c.successor)}
        />
      )}
      <ul className="m-0 list-none space-y-2 p-0">{children}</ul>
    </div>
  );
}
