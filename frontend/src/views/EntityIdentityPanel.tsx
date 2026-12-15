import { useEffect, useRef, useState, type ReactNode } from "react";
import { Badge } from "@clickhouse/click-ui/Badge";
import { Button } from "@clickhouse/click-ui/Button";
import { Checkbox } from "@clickhouse/click-ui/Checkbox";
import { Select } from "@clickhouse/click-ui/Select";
import { getTaxonomy } from "../api";
import {
  entityHistory,
  readIdentityPass,
  type AutomaticJoin,
  type DecisionKind,
  type DecisionView,
  type GateReason,
  type HistoryAnswer,
  type IdentityPass,
  type PersonDecisionRef,
  type UpgradeSeparated,
} from "../api/entity";
import { DecisionHost, openDecision } from "../components/entityDecisions";
import { DraftSearch } from "../components/ui/DraftSearch";
import { ListState } from "../components/ui/ListState";
import { Loading, Panel, SectionHeading, TipTarget, Unavailable } from "../components/ui";
import * as E from "../lib/entityIdentity";
import { useAbortableEffect } from "../lib/hooks";
import { useIdentity } from "../lib/state";

type Reason = string | null;
type Scope = { org: string; namespace: string };
type Page<T> = { rows: T[]; cursor: string | null; answer?: HistoryAnswer };

/**
 * Settings → Structure's Entity identity panel: which stored names are one entity in the
 * namespace and the decisions people made about them, in four lists. Names finds a name (or,
 * with the box under 2 characters, lists the most-written ones) and marks ticked names not an
 * entity; Decisions lists every person decision, revoked ones included, with Revoke…;
 * Automatic joins lists the alias map's joins lowest confidence first, with Not the same; and
 * Separated by the upgrade lists, for 90 days after the upgrade's pass, the joins it took
 * apart, with Same entity as…. Each list reads, pages, filters and fails alone; a decision
 * made from a list patches its rows from the answer and reads the list again behind them.
 */
export function EntityIdentityPanel({ readReason, decideReason }: { readReason: Reason; decideReason: Reason }) {
  const identity = useIdentity();
  const scope = { org: identity.org, namespace: identity.namespace };
  // A server a release behind answers UNKNOWN_OP: every list waits for the rollout.
  const [rollout, setRollout] = useState(false);
  // A commit hosted here for another surface (a toast's Revoke… whose surface is gone) moves
  // every list: each reads its first page again behind its rows.
  const [outside, setOutside] = useState(0);
  const lists = { scope, decideReason, onRollout: () => setRollout(true), outside };
  return (
    <Panel>
      <SectionHeading label={E.PANEL} level={2} caption={E.PANEL_CAPTION} />
      <DecisionHost onOther={() => setOutside((n) => n + 1)} />
      {readReason || rollout ? (
        <p className="mt-2 text-sm text-text-muted">{readReason ?? E.ROLLOUT}</p>
      ) : (
        <div className="mt-2 space-y-6">
          <Names {...lists} />
          <Decisions {...lists} />
          <AutomaticJoins {...lists} />
          <Separated {...lists} />
        </div>
      )}
    </Panel>
  );
}

type ListProps = { scope: Scope; decideReason: Reason; onRollout: () => void; outside: number };

/**
 * One list's pages. `key` names what the list holds (its filters): a change drops the rows,
 * the cursor and every answer still in flight, and reads the first page. `reread` reads the
 * first page again behind the rows shown and merges it by the list's order (`mergeReRead`), as
 * a move of `outside` does.
 */
function usePaged<T>(
  key: string,
  read: (cursor: string | undefined, signal?: AbortSignal) => Promise<Page<T>>,
  order: (a: T, b: T) => number,
  onRollout: () => void,
  outside: number,
) {
  const [s, setS] = useState<{ rows: T[] | null; cursor: string | null; answer: HistoryAnswer | null; error: unknown }>(
    { rows: null, cursor: null, answer: null, error: null },
  );
  const [more, setMore] = useState<{ busy: boolean; error: unknown }>({ busy: false, error: null });
  const [reload, setReload] = useState(0);
  // Moves with each first-page read and on unmount: an answer read under another turn is dropped.
  const turn = useRef(0);
  useEffect(() => () => void turn.current++, []);
  // A toast's Revoke… can call `reread` after the filters moved: it reads the list shown now.
  const latestRead = useRef(read);
  latestRead.current = read;
  useAbortableEffect(
    (signal) => {
      const t = ++turn.current;
      setS({ rows: null, cursor: null, answer: null, error: null });
      setMore({ busy: false, error: null });
      read(undefined, signal)
        .then(
          (p) => t === turn.current && setS({ rows: p.rows, cursor: p.cursor, answer: p.answer ?? null, error: null }),
        )
        .catch((error: unknown) => {
          if (t !== turn.current) return;
          if (E.rollingOut(error)) onRollout();
          setS({ rows: null, cursor: null, answer: null, error });
        });
    },
    [key, reload],
  );
  const showMore = () => {
    const t = turn.current;
    if (!s.cursor) return;
    setMore({ busy: true, error: null });
    read(s.cursor)
      .then((p) => {
        if (t !== turn.current) return;
        setS((v) => ({ ...v, rows: [...(v.rows ?? []), ...p.rows], cursor: p.cursor }));
        setMore({ busy: false, error: null });
      })
      .catch((error: unknown) => t === turn.current && setMore({ busy: false, error }));
  };
  const reread = () => {
    const t = turn.current;
    latestRead
      .current(undefined)
      .then(
        (p) =>
          t === turn.current &&
          setS((v) => ({
            ...v,
            ...E.mergeReRead(v.rows ?? [], v.cursor, p.rows, p.cursor, order),
            answer: p.answer ?? v.answer,
          })),
      )
      // The rows the decision's answer patched stay; the next read of the list catches up.
      .catch(() => undefined);
  };
  useEffect(() => {
    if (outside) reread();
  }, [outside]);
  const patch = (f: (rows: T[]) => T[]) => setS((v) => (v.rows ? { ...v, rows: f(v.rows) } : v));
  return { ...s, more, showMore, reread, patch, retry: () => setReload((n) => n + 1) };
}

/** After a decision takes a row out of a list, the focus goes to the row now in its place, or
 *  to the list's empty line after the last. It runs after the dialog's own close placed it. */
function useRowFocus(rows: unknown) {
  const box = useRef<HTMLDivElement>(null);
  const at = useRef<number | null>(null);
  useEffect(() => {
    const i = at.current;
    if (i === null) return;
    at.current = null;
    setTimeout(() => {
      const items = box.current?.querySelectorAll("li") ?? [];
      const row = items[Math.min(i, items.length - 1)];
      (row?.querySelector<HTMLElement>("button") ?? box.current?.querySelector<HTMLElement>("[data-empty]"))?.focus();
    }, 0);
  }, [rows]);
  // A row a re-read already took out (-1) leaves the focus where it is.
  return { box, leave: (i: number) => void (at.current = i < 0 ? null : i) };
}

/** A list's heading, controls, state lines, rows and Show more. */
function ListShell<T>({
  label,
  things,
  empty,
  list,
  controls,
  notes,
  box,
  children,
}: {
  label: string;
  things: string;
  empty: string;
  list: ReturnType<typeof usePaged<T>>;
  controls?: ReactNode;
  notes?: ReactNode;
  box?: React.Ref<HTMLDivElement>;
  children: (rows: T[]) => ReactNode;
}) {
  return (
    <section aria-label={label}>
      <SectionHeading label={label} level={3} />
      {controls && <div className="mt-1 flex flex-wrap items-end gap-2">{controls}</div>}
      {notes}
      <div ref={box} className="mt-2">
        {list.error ? (
          <ListState kind="error" things={things} error={list.error} onRetry={list.retry} />
        ) : list.rows === null ? (
          <Loading layout="inline" label={`Loading ${things}`} />
        ) : list.rows.length === 0 ? (
          <p data-empty tabIndex={-1} className="m-0 text-sm text-text-muted outline-none">
            {empty}
          </p>
        ) : (
          <ul className="m-0 list-none divide-y divide-border p-0">{children(list.rows)}</ul>
        )}
      </div>
      {list.cursor && (
        <div className="mt-2 flex items-center gap-2">
          <Button type="secondary" htmlType="button" loading={list.more.busy} onClick={list.showMore}>
            {E.SHOW_MORE}
          </Button>
          {!!list.more.error && (
            <ListState kind="error" things={things} error={list.more.error} onRetry={list.showMore} />
          )}
        </div>
      )}
    </section>
  );
}

/** The decision a commit made, as a list row carries it. */
const asRef = (d: DecisionView): PersonDecisionRef => ({
  decision_id: d.decision_id,
  decision: d.decision,
  actor: d.actor,
  decided_at: d.decided_at,
});

// ─── Names ─────────────────────────────────────────────────────────────

type Member = { name: string; hidden: boolean };
/** A taxonomy row's cluster as its member read answered. */
type Cluster = { members: Member[]; total: number };
interface NameRow {
  name: string;
  display: string;
  count: number;
  /** A taxonomy row counts memories; a name match, co-mentions. */
  counts: "memories" | "co-mentions";
  hidden: boolean;
  /** Every stored name of its cluster, the row's own first; null when they could not be
   *  read, and absent on a taxonomy row until it is opened or ticked. */
  members?: Member[] | null;
  /** How many stored names the cluster holds. */
  total?: number | null;
}

const TAXONOMY_NAMES = 50;
const noOrder = () => 0;

function Names({ scope, decideReason, onRollout, outside }: ListProps) {
  const [prefix, setPrefix] = useState("");
  const list = usePaged<NameRow>(
    `${scope.namespace}|${prefix}`,
    async (_cursor, signal): Promise<Page<NameRow>> => {
      if (!prefix) {
        const t = await getTaxonomy(scope, {
          top_n_entities: TAXONOMY_NAMES,
          top_n_tags: 1,
          top_n_communities: 0,
          signal,
        });
        return {
          rows: t.entities.map((e) => ({
            name: e.value,
            display: e.value,
            count: e.count,
            counts: "memories",
            hidden: false,
          })),
          cursor: null,
        };
      }
      const answer = await entityHistory(scope, { prefix, only: "matches" }, { signal });
      const rows = (answer.matches ?? []).map<NameRow>((m) => ({
        name: m.name,
        display: m.display_name,
        count: m.degree ?? 0,
        counts: "co-mentions",
        hidden: !!m.hidden,
        members: m.members
          ? [{ name: m.name, hidden: !!m.hidden }, ...m.members.map((x) => ({ name: x.name, hidden: !!x.hidden }))]
          : null,
        total: m.members_total,
      }));
      return { rows, cursor: null, answer };
    },
    noOrder,
    onRollout,
    outside,
  );
  // A taxonomy row's members and how many names its cluster holds, read when it is opened or
  // ticked.
  const [clusters, setClusters] = useState<Record<string, Cluster | null | "loading">>({});
  const [open, setOpen] = useState<Set<string>>(new Set());
  const [ticked, setTicked] = useState<Set<string>>(new Set());
  useEffect(() => {
    setClusters({});
    setOpen(new Set());
    setTicked(new Set());
  }, [prefix, scope.namespace]);

  // A row's members: undefined until read, "loading", null when the read failed.
  const membersOf = (r: NameRow) => {
    if (r.members !== undefined) return r.members;
    const c = clusters[r.name];
    return c && c !== "loading" ? c.members : c;
  };
  const totalOf = (r: NameRow) => {
    const c = clusters[r.name];
    return r.total ?? (c && c !== "loading" ? c.total : 0);
  };
  const readMembers = (name: string): Promise<Member[] | null> => {
    setClusters((c) => ({ ...c, [name]: "loading" }));
    return entityHistory(scope, { entity: name, decided_by: "person", limit: E.MEMBERS_SHOWN })
      .then((a): Cluster | null => {
        const view = a.entity;
        if (!view?.members) return null;
        const ms = view.members.map((m) => ({ name: m.name, hidden: !!m.hidden }));
        const members = ms.some((m) => m.name === name) ? ms : [{ name, hidden: !!view.hidden }, ...ms];
        return { members, total: view.members_total ?? members.length };
      })
      .catch(() => null)
      .then((c) => {
        setClusters((cs) => ({ ...cs, [name]: c }));
        return c?.members ?? null;
      });
  };
  // The names a row's checkbox covers: its visible members, or the name alone.
  const covers = (r: NameRow) => {
    const ms = membersOf(r);
    return Array.isArray(ms) ? ms.filter((m) => !m.hidden).map((m) => m.name) : r.hidden ? [] : [r.name];
  };
  const tickRow = (r: NameRow, on: boolean) => {
    const names = covers(r);
    setTicked((t) => {
      const next = new Set(t);
      names.forEach((n) => (on ? next.add(n) : next.delete(n)));
      return next;
    });
    // Ticking reads and lists the members as opening does; they join the ticks if the row
    // still is ticked.
    if (on && membersOf(r) === undefined) setOpen((o) => new Set(o).add(r.name));
    if (on && membersOf(r) === undefined)
      void readMembers(r.name).then((ms) =>
        setTicked((t) =>
          t.has(r.name) && ms ? new Set([...t, ...ms.filter((m) => !m.hidden).map((m) => m.name)]) : t,
        ),
      );
  };
  const tick = (name: string, on: boolean) =>
    setTicked((t) => {
      const next = new Set(t);
      if (on) next.add(name);
      else next.delete(name);
      return next;
    });

  const rows = list.rows ?? [];
  const waiting = rows.some((r) => membersOf(r) === "loading" && ticked.has(r.name));
  const chosen = [...ticked];
  const markNotEntity = () => {
    const unlisted = rows.reduce((n, r) => {
      const ms = membersOf(r);
      return Array.isArray(ms) && covers(r).some((x) => ticked.has(x)) ? n + Math.max(0, totalOf(r) - ms.length) : n;
    }, 0);
    openDecision({
      scope,
      batch: "not_entity",
      items: chosen.slice(0, E.BATCH_NAMES).map((n) => ({ label: n, input: { decision: "not_entity", entity: n } })),
      notListed: unlisted + Math.max(0, chosen.length - E.BATCH_NAMES),
      // Also told when the toast's Revoke all undoes the batch: a revoke shows its name again.
      onDone: (done) => {
        const hidden = new Map(
          done.map((d) =>
            d.input.decision === "revoke" ? [d.answer.decision?.names[0] ?? "", false] : [d.input.entity ?? "", true],
          ),
        );
        const mark = <M extends Member>(m: M): M => ({ ...m, hidden: hidden.get(m.name) ?? m.hidden });
        list.patch((rs) => rs.map((r) => ({ ...mark(r), members: r.members?.map(mark) ?? r.members })));
        setClusters((c) =>
          Object.fromEntries(
            Object.entries(c).map(([k, v]) => [k, v && v !== "loading" ? { ...v, members: v.members.map(mark) } : v]),
          ),
        );
        setTicked(new Set());
        list.reread();
      },
    });
  };

  return (
    <ListShell
      label={E.NAMES}
      things={E.THINGS.names}
      empty={prefix ? E.noStoredName(prefix) : E.NO_NAMES}
      list={list}
      controls={
        <>
          <div className="w-72">
            <DraftSearch
              settle={{ debounceMs: E.PREFIX_WAIT_MS }}
              onSearch={(text) => setPrefix(text.trim().length >= E.MIN_PREFIX ? text.trim() : "")}
              placeholder={E.FIND_NAME}
              aria-label={E.FIND_NAME}
            />
          </div>
          <Unavailable reason={decideReason}>
            <Button
              type="secondary"
              htmlType="button"
              disabled={!decideReason && (chosen.length === 0 || waiting)}
              onClick={markNotEntity}
            >
              {E.NOT_AN_ENTITY}
            </Button>
          </Unavailable>
        </>
      }
      notes={E.identityUnread(list.answer?.degraded) && <p className="m-0 mt-1 text-xs text-text-muted">{E.UNREAD}</p>}
    >
      {(rs) =>
        rs.map((r) => {
          const ms = membersOf(r);
          const names = covers(r);
          const on = names.filter((n) => ticked.has(n)).length;
          const others = Array.isArray(ms) ? ms.filter((m) => m.name !== r.name) : [];
          const listed = r.members !== undefined || open.has(r.name);
          return (
            <li key={r.name} className="py-1.5 text-sm">
              <div className="flex flex-wrap items-center gap-2">
                <Checkbox
                  aria-label={r.name}
                  disabled={names.length === 0}
                  checked={on === 0 ? false : on === names.length ? true : "indeterminate"}
                  onCheckedChange={() => tickRow(r, on < names.length)}
                />
                <span className="min-w-0 flex-1 break-words font-mono">{r.name}</span>
                {r.display !== r.name && (
                  <span className="text-xs text-text-muted">
                    {E.SHOWN_AS} <span className="font-mono">{r.display}</span>
                  </span>
                )}
                {r.hidden && <Badge text={E.HIDDEN} state="neutral" size="sm" />}
                <TipTarget tip={r.counts === "memories" ? E.MEMORIES_TIP : E.CO_MENTIONS_TIP}>
                  <span className="tabular text-xs text-text-muted">
                    {r.counts === "memories" ? E.memoriesNaming(r.count) : E.coMentions(r.count)}
                  </span>
                </TipTarget>
                {r.members === undefined && (
                  <Button
                    type="empty"
                    htmlType="button"
                    aria-expanded={open.has(r.name)}
                    onClick={() => {
                      const next = new Set(open);
                      if (next.has(r.name)) next.delete(r.name);
                      else next.add(r.name);
                      setOpen(next);
                      if (ms === undefined) void readMembers(r.name);
                    }}
                  >
                    {E.SHOW_OTHER_NAMES}
                  </Button>
                )}
              </div>
              {ms === "loading" && listed && <Loading layout="inline" label={`Loading ${E.THINGS.members}`} />}
              {ms === null && (listed || ticked.has(r.name)) && (
                <p className="m-0 ml-7 text-xs text-text-muted">{E.MEMBERS_UNREAD}</p>
              )}
              {listed && others.length > 0 && (
                <ul className="m-0 ml-7 list-none space-y-0.5 p-0" aria-label={E.OTHER_NAMES}>
                  {others.map((m) => (
                    <li key={m.name} className="flex items-center gap-2">
                      <Checkbox
                        label={<span className="font-mono text-xs">{m.name}</span>}
                        aria-label={m.name}
                        disabled={m.hidden}
                        checked={ticked.has(m.name)}
                        onCheckedChange={(c) => tick(m.name, c === true)}
                      />
                      {m.hidden && <Badge text={E.HIDDEN} state="neutral" size="sm" />}
                    </li>
                  ))}
                </ul>
              )}
              {listed && Array.isArray(ms) && totalOf(r) > ms.length && (
                <p className="m-0 ml-7 text-xs text-text-muted">{E.andMore(totalOf(r), ms.length)}</p>
              )}
            </li>
          );
        })
      }
    </ListShell>
  );
}

// ─── Decisions ─────────────────────────────────────────────────────────

const KINDS = Object.keys(E.KIND_LABEL) as DecisionKind[];

function Decisions({ scope, decideReason, onRollout, outside }: ListProps) {
  const list = usePaged<DecisionView>(
    scope.namespace,
    async (cursor, signal) => {
      const answer = await entityHistory(scope, { only: "decisions", limit: 50, cursor }, { signal });
      return { rows: answer.decisions ?? [], cursor: answer.next_cursor ?? null, answer };
    },
    E.decisionOrder,
    onRollout,
    outside,
  );
  // The server lists every kind: the filter narrows the rows read, and Revoke selected takes
  // only the ticked rows it shows.
  const [kind, setKind] = useState<DecisionKind | "">("");
  const [ticked, setTicked] = useState<Set<string>>(new Set());
  const shown = list.rows && list.rows.filter((d) => !kind || d.decision === kind);
  const chosen = (shown ?? []).filter((d) => ticked.has(d.decision_id) && !d.revoked_at);
  const replace = (made: DecisionView[]) => {
    const byId = new Map(made.map((d) => [d.decision_id, d]));
    list.patch((rs) => rs.map((r) => byId.get(r.decision_id) ?? r));
    list.reread();
  };
  const revokeSelected = () => {
    openDecision({
      scope,
      batch: "revoke",
      items: chosen.slice(0, E.BATCH_NAMES).map((d) => ({
        label: E.decisionWords(d),
        input: { decision: "revoke", decision_id: d.decision_id },
      })),
      onDone: (done) => {
        setTicked(new Set());
        replace(done.flatMap((d) => (d.answer.decision ? [d.answer.decision] : [])));
      },
    });
  };
  return (
    <ListShell
      label={E.DECISIONS}
      things={E.THINGS.decisions}
      empty={kind && list.rows?.length ? E.NONE_OF_KIND : E.NO_DECISIONS}
      list={{ ...list, rows: shown }}
      controls={
        <>
          <div className="w-48">
            <Select
              value={kind || "all"}
              onSelect={(v) => setKind(v === "all" ? "" : (v as DecisionKind))}
              triggerProps={{ "aria-label": E.KIND_FILTER }}
            >
              <Select.Item value="all">{E.ALL_KINDS}</Select.Item>
              {KINDS.map((k) => (
                <Select.Item key={k} value={k}>
                  {E.KIND_LABEL[k]}
                </Select.Item>
              ))}
            </Select>
          </div>
          <Unavailable reason={decideReason}>
            <Button
              type="secondary"
              htmlType="button"
              disabled={!decideReason && chosen.length === 0}
              onClick={revokeSelected}
            >
              {E.REVOKE_SELECTED}
            </Button>
          </Unavailable>
        </>
      }
    >
      {(rs) =>
        rs.map((d) => (
          <li key={d.decision_id} className="flex flex-wrap items-center gap-2 py-1.5 text-sm">
            {!d.revoked_at && (
              <Checkbox
                aria-label={E.decisionWords(d)}
                checked={ticked.has(d.decision_id)}
                onCheckedChange={(c) =>
                  setTicked((t) => {
                    const next = new Set(t);
                    if (c === true) next.add(d.decision_id);
                    else next.delete(d.decision_id);
                    return next;
                  })
                }
              />
            )}
            <span className="min-w-0 flex-1">
              {E.decisionWords(d)}
              <span className="block text-xs text-text-muted">
                {d.revoked_at ? E.revokedLine(d) : E.decidedLine(d)}
              </span>
            </span>
            {!d.revoked_at && (
              <Unavailable reason={decideReason}>
                <Button
                  type="secondary"
                  htmlType="button"
                  aria-label={E.revokeName(d)}
                  onClick={() =>
                    openDecision({
                      scope,
                      input: { decision: "revoke", decision_id: d.decision_id },
                      onDone: (_input, answer) => answer.decision && replace([answer.decision]),
                    })
                  }
                >
                  {E.REVOKE}
                </Button>
              </Unavailable>
            )}
          </li>
        ))
      }
    </ListShell>
  );
}

// ─── Automatic joins ───────────────────────────────────────────────────

function AutomaticJoins({ scope, decideReason, onRollout, outside }: ListProps) {
  const [hideDecided, setHideDecided] = useState(true);
  const list = usePaged<AutomaticJoin>(
    `${scope.namespace}|${hideDecided}`,
    async (cursor, signal) => {
      const answer = await entityHistory(
        scope,
        { only: "automatic_joins", exclude_decided: hideDecided, limit: 50, cursor },
        { signal },
      );
      return { rows: answer.automatic_joins ?? [], cursor: answer.next_cursor ?? null, answer };
    },
    E.joinOrder,
    onRollout,
    outside,
  );
  const { box, leave } = useRowFocus(list.rows);
  // A decision on a join: the row carries it, or leaves under Hide decided. Rows are found by
  // their pair, since a background re-read may have replaced them while the dialog was open.
  const decided = (j: AutomaticJoin, made: PersonDecisionRef | null) => {
    const same = (r: AutomaticJoin) => r.mention === j.mention && r.canonical === j.canonical;
    if (made && hideDecided) {
      leave((list.rows ?? []).findIndex(same));
      list.patch((rs) => rs.filter((r) => !same(r)));
    } else list.patch((rs) => rs.map((r) => (same(r) ? { ...r, person_decision: made } : r)));
    list.reread();
  };
  return (
    <ListShell
      label={E.AUTOMATIC_JOINS}
      things={E.THINGS.joins}
      empty={E.NO_JOINS}
      list={list}
      box={box}
      controls={
        <Checkbox label={E.HIDE_DECIDED} checked={hideDecided} onCheckedChange={(c) => setHideDecided(c === true)} />
      }
      notes={
        list.answer?.automatic_joins_capped && <p className="m-0 mt-1 text-xs text-text-muted">{E.JOINS_CAPPED}</p>
      }
    >
      {(rs) =>
        rs.map((j) => {
          const pd = j.person_decision;
          return (
            <li key={`${j.mention}|${j.canonical}`} className="flex flex-wrap items-center gap-2 py-1.5 text-sm">
              <span className="min-w-0 flex-1">
                <span className="break-words font-mono">{E.joinedTo(j)}</span>
                <TipTarget tip={E.confidenceTip(j.confidence)} className="block w-fit text-xs text-text-muted">
                  {E.automaticDetail(j)}
                </TipTarget>
              </span>
              {pd ? (
                <>
                  <span className="text-xs text-text-muted">{E.joinDecidedLine(pd)}</span>
                  <Unavailable reason={decideReason}>
                    <Button
                      type="secondary"
                      htmlType="button"
                      onClick={() =>
                        openDecision({
                          scope,
                          input: { decision: "revoke", decision_id: pd.decision_id },
                          onDone: () => decided(j, null),
                        })
                      }
                    >
                      {E.REVOKE}
                    </Button>
                  </Unavailable>
                </>
              ) : (
                <Unavailable reason={decideReason}>
                  <Button
                    type="secondary"
                    htmlType="button"
                    aria-label={E.notTheSamePair(j)}
                    onClick={() =>
                      openDecision({
                        scope,
                        input: { decision: "different", entity: j.mention, other: j.canonical },
                        onDone: (_input, answer) => answer.decision && decided(j, asRef(answer.decision)),
                      })
                    }
                  >
                    {E.NOT_THE_SAME}
                  </Button>
                </Unavailable>
              )}
            </li>
          );
        })
      }
    </ListShell>
  );
}

// ─── Separated by the upgrade ──────────────────────────────────────────

type PassRead = { state: "loading" } | { state: "read"; pass: IdentityPass | null };

function Separated(props: ListProps) {
  const [pass, setPass] = useState<PassRead>({ state: "loading" });
  const [retries, setRetries] = useState(0);
  useAbortableEffect(
    (signal, live) => {
      setPass({ state: "loading" });
      readIdentityPass(props.scope, { signal })
        .then((p) => live() && setPass({ state: "read", pass: p }))
        .catch(() => live() && setPass({ state: "read", pass: null }));
    },
    [props.scope.namespace, retries],
  );
  if (pass.state === "loading") return null;
  const p = pass.pass;
  // The upgrade never visited this namespace, or its 90 days are over: nothing to list.
  if (p?.pass_state === "not_needed" || (p?.pass_state === "swept" && !E.stillListed(p.swept_at))) return null;
  const line =
    p === null ? (
      <p className="m-0 mt-1 flex flex-wrap items-center gap-2 text-xs text-text-muted">
        {E.PASS_UNREAD}
        <Button type="secondary" htmlType="button" onClick={() => setRetries((n) => n + 1)}>
          {E.RETRY}
        </Button>
      </p>
    ) : (
      <p className="m-0 mt-1 text-xs text-text-muted">
        {p.pass_state === "pending" ? E.PASS_PENDING : p.swept_at ? E.listedUntil(p.swept_at) : ""}
      </p>
    );
  return <SeparatedList {...props} passLine={line} />;
}

function SeparatedList({ scope, decideReason, onRollout, outside, passLine }: ListProps & { passLine: ReactNode }) {
  const [hideRestored, setHideRestored] = useState(true);
  const [reason, setReason] = useState<GateReason | "">("");
  const [prefix, setPrefix] = useState("");
  const list = usePaged<UpgradeSeparated>(
    `${scope.namespace}|${hideRestored}|${reason}|${prefix}`,
    async (cursor, signal) => {
      const answer = await entityHistory(
        scope,
        {
          only: "upgrade_separated",
          exclude_restored: hideRestored,
          gate_reason: reason || undefined,
          prefix: prefix || undefined,
          limit: 50,
          cursor,
        },
        { signal },
      );
      return { rows: answer.upgrade_separated ?? [], cursor: answer.next_cursor ?? null, answer };
    },
    E.separatedOrder(prefix),
    onRollout,
    outside,
  );
  const { box, leave } = useRowFocus(list.rows);
  const counts = list.answer?.upgrade_separated_counts ?? {};
  // Found by id, since a background re-read may have replaced the rows meanwhile.
  const restored = (s: UpgradeSeparated, by: PersonDecisionRef) => {
    const same = (r: UpgradeSeparated) => r.decision_id === s.decision_id;
    if (hideRestored) {
      leave((list.rows ?? []).findIndex(same));
      list.patch((rs) => rs.filter((r) => !same(r)));
    } else list.patch((rs) => rs.map((r) => (same(r) ? { ...r, restored: by } : r)));
    list.reread();
  };
  return (
    <ListShell
      label={E.SEPARATED}
      things={E.THINGS.separated}
      empty={E.NO_SEPARATED}
      list={list}
      box={box}
      notes={passLine}
      controls={
        <>
          <div className="w-64">
            <DraftSearch
              settle={{ debounceMs: E.PREFIX_WAIT_MS }}
              onSearch={(text) => setPrefix(text.trim().length >= E.MIN_PREFIX ? text.trim() : "")}
              placeholder={E.FIND_PAIR}
              aria-label={E.FIND_PAIR}
            />
          </div>
          <div className="w-56">
            <Select
              value={reason || "all"}
              onSelect={(v) => setReason(v === "all" ? "" : (v as GateReason))}
              triggerProps={{ "aria-label": E.REASON_FILTER }}
            >
              <Select.Item value="all">{E.ALL_REASONS}</Select.Item>
              {E.GATE_ORDER.map((g) => (
                <Select.Item key={g} value={g}>
                  {E.reasonOption(g, counts[g])}
                </Select.Item>
              ))}
            </Select>
          </div>
          <Checkbox
            label={E.HIDE_RESTORED}
            checked={hideRestored}
            onCheckedChange={(c) => setHideRestored(c === true)}
          />
        </>
      }
    >
      {(rs) =>
        rs.map((s) => (
          <li key={s.decision_id} className="flex flex-wrap items-center gap-2 py-1.5 text-sm">
            <span className="min-w-0 flex-1">
              <span className="break-words font-mono">{E.separatedPair(s)}</span>
              <span className="block text-xs text-text-muted">{E.gateReason(s.gate_reason)}</span>
            </span>
            {s.restored ? (
              <span className="text-xs text-text-muted">{E.restoredLine(s.restored)}</span>
            ) : s.joinable ? (
              <Unavailable reason={decideReason}>
                <Button
                  type="secondary"
                  htmlType="button"
                  aria-label={E.sameEntityAsName(s.mention)}
                  onClick={() =>
                    openDecision({
                      scope,
                      input: { decision: "same", entity: s.mention, other: s.former_canonical },
                      acknowledge: true,
                      onDone: (_input, answer) => answer.decision && restored(s, asRef(answer.decision)),
                    })
                  }
                >
                  {E.SAME_ENTITY_AS}
                </Button>
              </Unavailable>
            ) : (
              <span className="text-xs text-text-muted">{E.NOT_JOINABLE}</span>
            )}
          </li>
        ))
      }
    </ListShell>
  );
}
