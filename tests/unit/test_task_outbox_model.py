"""Exhaustive model: the task events' outbox under the Postgres authority
(server/tasks/store/pg_task_outbox.py, the `task_event_send` worker in
server/tasks/workers/task_event_send.py, the erasure step `pg_task_outbox.delete` and the
cursor read `repo.events_since`).

The mechanism modelled, each step one statement, atomic as the stores run it. Two events
of one task, seq 1 and 2, each committed with its outbox row by its own writer, in
either order. Send passes, two at once at most (a workers-lease handover), each run one
round: a claim that leases every row no send can still land (never claimed, or its lease
ended BOUND ticks ago) under a lease of its own, a send of the claimed rows that starts
by the lease's deadline and lands within BOUND ticks of its start, or fails, and a
delete of the claimed rows guarded by the lease it took. A pass may die at any step and
leave its rows leased; a send in flight lands or fails on its own. A lease lasts LEASE
ticks. A pass whose send is in flight may read ClickHouse's answer as a refusal (a
dropped connection ClickHouse answers the probe after) and park its rows, guarded by its
claim, while the send can still land: a parked row keeps the tick its send started by
(`fenced_until`), and no pass claims it. An operator may retry a parked row
(`lease_until` NULL), which a claim takes once its fence is BOUND ticks past. A refusal
below the attempt limit keeps the claim's lease, as a pass that dies does.

A namespace erasure deletes the outbox rows nobody can still send (never claimed, or
their lease or fence BOUND ticks past), as often as it likes, and once no row of its
namespace is left deletes the events in ClickHouse. No writer commits after it starts:
`pg_tasks.delete` ran before it. It keeps nothing between its statements, so its death,
which runs it again from its start, changes nothing. A cursor reads its scope's bound,
the oldest outbox row past its position, in a statement that also reads the clock; then
the ClickHouse page past its position, below the bound and below the first event not yet
committed when the bound was read (an event whose seq is the cursor lag behind that
clock committed before it: the stamp-age check, test_task_stamp_model), and moves to the
last event it served.

Guarantees: no event lands after the erasure's ClickHouse delete (LATE); a cursor never
passes an event it did not serve (SKIPPED), a parked one excepted, which holds no cursor
by design; a committed event is in ClickHouse or in the outbox (LOST). Variants that
must fail: a pass that sends rows it did not claim (`send_unclaimed`), a send that
starts after its claim's deadline (`late_send`), an erasure that deletes leased rows and
does not wait them out (`no_wait`), one that deletes them first and waits after, a wait
its death loses (`delete_first`), a pass delete that is not guarded by its claim, which
removes rows another pass holds (`unguarded_delete`), a claim that takes a row as soon
as its lease ends, while the earlier claim's send may still land, whose delete then
removes the row an erasure would wait on (`reclaim_early`), parking that keeps no fence,
which an erasure deletes at once (`park_unfenced`), a claim that takes a retried row
before its fence is BOUND ticks past (`claim_unfenced`), and a cursor that reads its
page before its bound (`page_first`).

Runs under `python3 -I tests/unit/test_task_outbox_model.py` as well as under pytest.
"""

from __future__ import annotations

from typing import NamedTuple

EVENTS = (1, 2)
LEASE = 2
BOUND = 1
MAX_CLOCK = 5
PASSES = 2
PASS_DEATHS = 1
ERASURE_DEATHS = 1
PARKED = 1_000  # lease_until 'infinity'

LATE = "an event landed after the erasure's ClickHouse delete"
SKIPPED = "a cursor passed an event it never served"
LOST = "a committed event is neither in ClickHouse nor in the outbox"

# Each broken variant, and the guarantee it must break.
BROKEN = {
    "send_unclaimed": LATE,
    "late_send": LATE,
    "no_wait": LATE,
    "delete_first": LATE,
    "unguarded_delete": LATE,
    "reclaim_early": LATE,
    "park_unfenced": LATE,
    "claim_unfenced": LATE,
    "page_first": SKIPPED,
}


class Row(NamedTuple):
    seq: int
    lease: int | None  # lease_until; None: never claimed or retried; PARKED
    token: int  # the claim that leased it; 0 for none
    fence: int | None = None  # fenced_until: parking's, a send starts before it


class Pass(NamedTuple):
    token: int
    pc: str  # claim, send, sending, delete
    rows: tuple[tuple[int, int], ...]  # (seq, token) it claimed
    deadline: int


class Send(NamedTuple):
    seqs: tuple[int, ...]
    start: int
    owner: int  # its pass's token


class State(NamedTuple):
    clock: int
    committed: frozenset[int]
    outbox: tuple[Row, ...]
    ch: frozenset[int]  # landed seqs; a reader drops a second copy
    sends: tuple[Send, ...]
    passes: tuple[Pass, ...]
    started: int
    deaths: int
    parked: frozenset[int]  # seqs ever parked
    erasure: str  # off, none, deleting, done
    erasure_wait: int  # `delete_first`: the clock its wait ends at
    erasure_deaths: int
    since: int
    cursor: str  # off, bound, page
    bound: int | None
    page: tuple[int, ...]  # `page_first`: the page read before the bound
    served: frozenset[int]


def _without(passes: tuple[Pass, ...], token: int) -> tuple[Pass, ...]:
    return tuple(p for p in passes if p.token != token)


def _moved(passes: tuple[Pass, ...], p: Pass) -> tuple[Pass, ...]:
    return tuple(p if q.token == p.token else q for q in passes)


def _done_sending(r: Row, clock: int) -> bool:
    """No send of the row can still land: never claimed, or its lease or its fence, the
    time every send of it started before, ended BOUND ago."""
    ends = [t for t in (r.lease, r.fence) if t is not None and t != PARKED]
    return not ends or max(ends) + BOUND <= clock


def _claimable(r: Row, clock: int, variant: str | None) -> bool:
    """Not parked, and no send of an earlier claim can still land; `reclaim_early` takes
    a row as soon as its lease ends, `claim_unfenced` a retried one at once."""
    if r.lease == PARKED:
        return False
    if variant == "reclaim_early":
        return r.lease is None or r.lease <= clock
    if variant == "claim_unfenced":
        return r.lease is None or r.lease + BOUND <= clock
    return _done_sending(r, clock)


def _park(r: Row, clock: int, variant: str | None) -> Row:
    """`r` parked by its claim at `clock`. The send started at or before this tick and
    before the lease's end: the fence is the first tick past both."""
    assert r.lease is not None
    fence = None if variant == "park_unfenced" else min(r.lease, clock + 1)
    return Row(r.seq, PARKED, r.token, fence)


def _clock_step(s: State) -> list[State]:
    if s.clock >= MAX_CLOCK:
        return []
    clock = s.clock + 1
    # A send past its bound has ended without landing: its pass stops there.
    ended = {x.owner for x in s.sends if x.start + BOUND < clock}
    return [
        s._replace(
            clock=clock,
            sends=tuple(x for x in s.sends if x.start + BOUND >= clock),
            passes=tuple(p for p in s.passes if p.token not in ended),
        )
    ]


def _writer_steps(s: State) -> list[State]:
    if s.erasure not in ("off", "none"):
        return []
    return [
        s._replace(
            committed=s.committed | {e},
            outbox=tuple(sorted((*s.outbox, Row(e, None, 0)))),
        )
        for e in EVENTS
        if e not in s.committed
    ]


def _pass_steps(s: State, variant: str | None) -> list[tuple[State, str | None]]:
    out: list[tuple[State, str | None]] = []
    if s.started < PASSES and len(s.passes) < 2:
        token = s.started + 1
        out.append(
            (s._replace(started=token, passes=(*s.passes, Pass(token, "claim", (), 0))), None)
        )
    for p in s.passes:
        if s.deaths < PASS_DEATHS:
            out.append((s._replace(passes=_without(s.passes, p.token), deaths=s.deaths + 1), None))
        if p.pc == "claim":
            if variant == "send_unclaimed":
                rows = tuple((r.seq, r.token) for r in s.outbox)
                outbox = s.outbox
            else:
                free = {r.seq for r in s.outbox if _claimable(r, s.clock, variant)}
                rows = tuple((seq, p.token) for seq in sorted(free))
                outbox = tuple(
                    Row(r.seq, s.clock + LEASE, p.token) if r.seq in free else r for r in s.outbox
                )
            if not rows:
                out.append((s._replace(passes=_without(s.passes, p.token)), None))
            else:
                claimed = p._replace(pc="send", rows=rows, deadline=s.clock + LEASE - 1)
                out.append((s._replace(outbox=outbox, passes=_moved(s.passes, claimed)), None))
        elif p.pc == "sending":
            # The answer reads as a refusal while the send may still land.
            held = [r for r in s.outbox if (r.seq, r.token) in p.rows]
            outbox = tuple(_park(r, s.clock, variant) if r in held else r for r in s.outbox)
            parked = s.parked | {r.seq for r in held}
            moved = s._replace(outbox=outbox, parked=parked, passes=_without(s.passes, p.token))
            out.append((moved, None))
        elif p.pc == "send" and (s.clock <= p.deadline or variant == "late_send"):
            send = Send(tuple(seq for seq, _ in p.rows), s.clock, p.token)
            out.append(
                (
                    s._replace(
                        sends=(*s.sends, send), passes=_moved(s.passes, p._replace(pc="sending"))
                    ),
                    None,
                )
            )
        elif p.pc == "delete":
            if variant == "unguarded_delete":
                mine = {seq for seq, _ in p.rows}
                outbox = tuple(r for r in s.outbox if r.seq not in mine)
            else:
                outbox = tuple(r for r in s.outbox if (r.seq, r.token) not in p.rows)
            out.append((s._replace(outbox=outbox, passes=_without(s.passes, p.token)), None))
    for x in s.sends:
        rest = tuple(y for y in s.sends if y != x)
        owner = next((p for p in s.passes if p.token == x.owner), None)
        landed = _moved(s.passes, owner._replace(pc="delete")) if owner else s.passes
        late = LATE if s.erasure == "done" else None
        out.append((s._replace(ch=s.ch | set(x.seqs), sends=rest, passes=landed), late))
        out.append((s._replace(sends=rest, passes=_without(s.passes, x.owner)), None))
    for r in s.outbox:
        if r.lease == PARKED:
            # An operator's retry: claimable again, its fence kept.
            retried = tuple(Row(r.seq, None, 0, r.fence) if q == r else q for q in s.outbox)
            out.append((s._replace(outbox=retried), None))
    return out


def _erasure_steps(s: State, variant: str | None) -> list[State]:
    if s.erasure in ("off", "done"):
        return []
    out = []
    if variant in ("no_wait", "delete_first"):
        gone = s.outbox
    else:
        gone = tuple(r for r in s.outbox if _done_sending(r, s.clock))
    wait = s.erasure_wait
    if variant == "delete_first":
        ends = (t for r in gone for t in (r.lease, r.fence) if t is not None and t != PARKED)
        wait = max([wait, *(t + BOUND for t in ends)])
    out.append(
        s._replace(
            erasure="deleting",
            outbox=tuple(r for r in s.outbox if r not in gone),
            erasure_wait=wait,
        )
    )
    if s.erasure == "deleting":
        ready = s.clock >= s.erasure_wait if variant == "delete_first" else not s.outbox
        if ready:
            out.append(s._replace(erasure="done", ch=frozenset()))
        if s.erasure_deaths < ERASURE_DEATHS:
            # Run again from its start: what it kept in memory is gone.
            out.append(s._replace(erasure_wait=0, erasure_deaths=s.erasure_deaths + 1))
    return out


def _cursor_steps(s: State, variant: str | None) -> list[State]:
    if s.cursor == "off":
        return []
    lag = min((e for e in EVENTS if e not in s.committed), default=max(EVENTS) + 1)

    def serve(page: list[int], bound: int | None) -> State:
        page = [e for e in page if bound is None or e < bound]
        return s._replace(
            since=page[-1] if page else s.since,
            served=s.served | set(page),
            cursor="page" if variant == "page_first" else "bound",
            bound=None,
            page=(),
        )

    # The scope's bound: its oldest outbox row past the cursor, not parked.
    oldest = min((r.seq for r in s.outbox if r.seq > s.since and r.lease != PARKED), default=None)
    if variant == "page_first":
        if s.cursor == "page":
            page = tuple(e for e in sorted(s.ch) if s.since < e < lag)
            return [s._replace(cursor="bound", page=page)]
        return [serve(list(s.page), oldest)]
    if s.cursor == "bound":
        # The bound's statement also reads the clock: the page serves no event past the
        # lag behind it, so an event that commits after the bound was read is above it.
        return [s._replace(cursor="page", bound=lag if oldest is None else min(lag, oldest))]
    return [serve([e for e in sorted(s.ch) if s.since < e < (s.bound or 0)], None)]


def _broken(s: State) -> set[str]:
    out = set()
    if any(e <= s.since and e not in s.served and e not in s.parked for e in EVENTS):
        out.add(SKIPPED)
    held = {r.seq for r in s.outbox}
    if s.erasure == "off" and any(e not in s.ch and e not in held for e in s.committed):
        out.add(LOST)
    return out


def _start(erasure: bool, cursor: bool, variant: str | None) -> State:
    return State(
        clock=0,
        committed=frozenset(),
        outbox=(),
        ch=frozenset(),
        sends=(),
        passes=(),
        started=0,
        deaths=0,
        parked=frozenset(),
        erasure="none" if erasure else "off",
        erasure_wait=0,
        erasure_deaths=0,
        since=0,
        cursor=("page" if variant == "page_first" else "bound") if cursor else "off",
        bound=None,
        page=(),
        served=frozenset(),
    )


def explore(variant: str | None, until: str | None = None) -> tuple[set[str], int]:
    """Every guarantee some interleaving breaks, and the states reached: one run with a
    namespace erasure, one with a cursor (a cursor's variant runs the second alone)."""
    broken: set[str] = set()
    states = 0
    runs = [(True, False), (False, True)]
    for erasure, cursor in runs[1:] if variant == "page_first" else runs:
        start = _start(erasure, cursor, variant)
        seen = {start}
        stack = [start]
        while stack:
            s = stack.pop()
            broken |= _broken(s)
            steps: list[tuple[State, str | None]] = [(n, None) for n in _clock_step(s)]
            steps += [(n, None) for n in _writer_steps(s)]
            steps += _pass_steps(s, variant)
            steps += [(n, None) for n in _erasure_steps(s, variant)]
            steps += [(n, None) for n in _cursor_steps(s, variant)]
            if until in broken:
                return broken, states + len(seen)
            for nxt, bad in steps:
                if bad:
                    broken.add(bad)
                if nxt not in seen:
                    seen.add(nxt)
                    stack.append(nxt)
        states += len(seen)
    return broken, states


def test_the_outbox_keeps_its_guarantees() -> None:
    broken, states = explore(None)
    assert broken == set()
    assert states > 10_000


def test_each_broken_variant_breaks_its_guarantee() -> None:
    for variant, guarantee in BROKEN.items():
        assert guarantee in explore(variant, until=guarantee)[0], variant


if __name__ == "__main__":
    test_the_outbox_keeps_its_guarantees()
    test_each_broken_variant_breaks_its_guarantee()
    print(f"task outbox model: the guarantees hold over {explore(None)[1]} states, and each")
    print("broken variant fails")
