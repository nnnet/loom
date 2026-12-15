"""Exhaustive model: a task's claims, leases and guarded writes under the Postgres
authority (server/tasks/store/pg_tasks.py), each step one statement, atomic as Postgres
runs it. One task.

The mechanism modelled. Claimant A reads the task and claims it at the fence it read
(`claim`); puller B claims it with a pull, which takes a todo row whatever its fence
(`pull`). The two share one agent, as the workers of an inbox's owner do, so only the
fence tells them apart. Each owner renews its lease once (`heartbeat`) and completes
(`owner_write`), both guarded on the task in progress at the owner's fence. The clock
may end a lease at any time; the sweep S reads a lease past its end and returns the task
to todo (`expire`), guarded on the fence it read and the lease still past its end. A
person H completes the task at the version they read (`transition`), and reads it again
after a write landed in between. R reassigns it: the cancel at the version it read and
the replacement's insert, in one transaction (`reassign`). Creators C1 and C2 insert a
task under one idempotency key. Any one process may stop at any step; a transaction it
stops in rolls back.

Guarantees: no two claims hold one fence (two owners); an owner's write lands only at
the row's fence; the sweep never ends a lease renewed since it read it; a guarded write
never overwrites a version it did not read; one key holds one task; a reassigned task
always has its replacement. Variants that must fail: a claim without its fence guard
(`claim_no_fence`, the new fence then the one its handler read plus one), a heartbeat
without its fence guard (`beat_no_fence`), an expiry without `lease_until < now()`
(`expire_no_clock`), a transition without its version guard (`no_version`), a create
without the unique index (`no_unique`) and a reassign in two transactions
(`reassign_split`).

A second model: two reassigns in opposite directions whose counter rows share a shard.
Each statement's trigger locks the counter rows it changes, so each transaction holds
its own inbox's row and waits for the other's; Postgres ends one of them with 40P01.
With `retry_deadlocks` the ended one runs again and both complete; without it
(`no_retry`) one fails.

Runs under `python3 -I tests/unit/test_task_claims_model.py` as well as under pytest.
"""

from __future__ import annotations

from typing import NamedTuple

STOPS = 1
SWEEP_PASSES = 2
# pg_tasks.DEADLOCK_RETRIES
DEADLOCK_RETRIES = 3

TWO_OWNERS = "two claims hold one fence: two owners"
STALE_WRITE = "an owner's write landed at a fence the row no longer holds"
RENEWED_EXPIRED = "the sweep ended a lease renewed since it read it"
LOST_UPDATE = "a guarded write overwrote a version it did not read"
TWO_TASKS = "one idempotency key holds two tasks"
ORPHAN = "a reassigned task was cancelled with no replacement"
FAILED = "a reassign failed"

BROKEN = {
    "claim_no_fence": TWO_OWNERS,
    "beat_no_fence": STALE_WRITE,
    "expire_no_clock": RENEWED_EXPIRED,
    "no_version": LOST_UPDATE,
    "no_unique": TWO_TASKS,
    "reassign_split": ORPHAN,
}


class Row(NamedTuple):
    status: str  # todo, in_progress, done, cancelled
    fence: int
    lease: bool  # lease_until is after the clock
    version: int


class Proc(NamedTuple):
    pc: str
    seen: int  # the fence or version its next statement is guarded on
    held: int | None  # an owner's fence
    beats: int


class State(NamedTuple):
    row: Row
    replaced: bool  # the reassign's replacement exists
    keyed: int  # tasks under the creators' key
    names: tuple[str, ...]
    procs: tuple[Proc, ...]
    passes: int
    stops: int


# The processes run in three groups, apart since none of them sees the others' steps:
# the claims and the sweep; the guarded writes beside a pull; the creators.
SCENARIOS = (("A", "B", "S"), ("B", "S", "H", "R"), ("C1", "C2"))
FIRST = {
    "A": "read",
    "B": "pull",
    "S": "due",
    "H": "read",
    "R": "read",
    "C1": "create",
    "C2": "create",
}
OPEN = ("todo", "in_progress")


def _put(s: State, i: int, p: Proc, **changes: object) -> State:
    return s._replace(procs=s.procs[:i] + (p,) + s.procs[i + 1 :], **changes)


def _owner_steps(s: State, i: int, p: Proc, variant: str | None) -> list[tuple[State, str]]:
    """A claimed owner's heartbeat, then its complete."""
    row = s.row
    guarded = row.status == "in_progress" and (variant == "beat_no_fence" or row.fence == p.held)
    bad = STALE_WRITE if guarded and row.fence != p.held else ""
    if p.beats:
        if not guarded:
            return [(_put(s, i, p._replace(beats=0, pc="done")), "")]
        renewed = row._replace(lease=True, version=row.version + 1)
        return [(_put(s, i, p._replace(beats=0), row=renewed), bad)]
    if not guarded:
        return [(_put(s, i, p._replace(pc="done")), "")]
    ended = row._replace(status="done", lease=False, version=row.version + 1)
    return [(_put(s, i, p._replace(pc="done"), row=ended), bad)]


def _claimed(s: State, fence: int) -> str:
    held = [p.held for p in s.procs if p.held is not None]
    return TWO_OWNERS if fence in held else ""


def _steps(s: State, i: int, variant: str | None) -> list[tuple[State, str]]:
    name, p, row = s.names[i], s.procs[i], s.row
    if p.pc in ("done", "stopped"):
        return []
    out: list[tuple[State, str]] = []
    if s.stops:
        out.append((_put(s, i, p._replace(pc="stopped"), stops=s.stops - 1), ""))
    if p.pc == "owner":
        return out + _owner_steps(s, i, p, variant)
    if name == "A" and p.pc == "read":
        out.append((_put(s, i, p._replace(pc="claim", seen=row.fence)), ""))
    elif name == "A":
        guard = variant == "claim_no_fence" or row.fence == p.seen
        if row.status == "todo" and guard:
            # The statement's `fence = t.fence + 1`: under the guard, the fence it read.
            fence = p.seen + 1
            claimed = Row("in_progress", fence, True, row.version + 1)
            nxt = p._replace(pc="owner", held=fence)
            out.append((_put(s, i, nxt, row=claimed), _claimed(s, fence)))
        else:
            out.append((_put(s, i, p._replace(pc="done")), ""))
    elif name == "B":
        if row.status == "todo":
            fence = row.fence + 1
            claimed = Row("in_progress", fence, True, row.version + 1)
            nxt = p._replace(pc="owner", held=fence)
            out.append((_put(s, i, nxt, row=claimed), _claimed(s, fence)))
        else:
            out.append((_put(s, i, p._replace(pc="done")), ""))
    elif name == "S" and p.pc == "due":
        if row.status == "in_progress" and not row.lease:
            out.append((_put(s, i, p._replace(pc="expire", seen=row.fence)), ""))
        elif s.passes:
            out.append((_put(s, i, p, passes=s.passes - 1), ""))
        else:
            out.append((_put(s, i, p._replace(pc="done")), ""))
    elif name == "S":
        clock = variant == "expire_no_clock" or not row.lease
        if row.status == "in_progress" and row.fence == p.seen and clock:
            bad = RENEWED_EXPIRED if row.lease else ""
            back = row._replace(status="todo", lease=False, version=row.version + 1)
            out.append((_put(s, i, p._replace(pc="due"), row=back), bad))
        else:
            out.append((_put(s, i, p._replace(pc="due")), ""))
    elif name in ("H", "R") and p.pc == "read":
        if row.status in OPEN:
            out.append((_put(s, i, p._replace(pc="write", seen=row.version)), ""))
        else:
            out.append((_put(s, i, p._replace(pc="done")), ""))
    elif name in ("H", "R") and p.pc == "write":
        if variant != "no_version" and row.version != p.seen:
            out.append((_put(s, i, p._replace(pc="read")), ""))  # read again
        else:
            bad = LOST_UPDATE if row.version != p.seen else ""
            status = "done" if name == "H" else "cancelled"
            ended = Row(status, row.fence, False, row.version + 1)
            if name == "H":
                out.append((_put(s, i, p._replace(pc="done"), row=ended), bad))
            elif variant == "reassign_split":
                out.append((_put(s, i, p._replace(pc="replace"), row=ended), bad))
            else:
                done = _put(s, i, p._replace(pc="done"), row=ended, replaced=True)
                out.append((done, bad))
    elif name == "R":  # the split reassign's second transaction
        out.append((_put(s, i, p._replace(pc="done"), replaced=True), ""))
    else:  # a creator
        keyed = s.keyed + 1 if variant == "no_unique" or s.keyed == 0 else s.keyed
        out.append((_put(s, i, p._replace(pc="done"), keyed=keyed), ""))
    return out


def _clock(s: State) -> list[State]:
    """The clock passes a lease's end."""
    if s.row.status == "in_progress" and s.row.lease:
        return [s._replace(row=s.row._replace(lease=False))]
    return []


def _start(names: tuple[str, ...]) -> State:
    return State(
        row=Row("todo", 0, False, 0),
        replaced=False,
        keyed=0,
        names=names,
        procs=tuple(Proc(FIRST[n], 0, None, 1) for n in names),
        passes=SWEEP_PASSES,
        stops=STOPS,
    )


def _final(s: State) -> set[str]:
    broken = set()
    if s.keyed > 1:
        broken.add(TWO_TASKS)
    if s.row.status == "cancelled" and not s.replaced:
        broken.add(ORPHAN)
    return broken


def explore(variant: str | None) -> tuple[set[str], int]:
    """Every guarantee some interleaving breaks, and the states reached."""
    broken: set[str] = set()
    states = 0
    for names in SCENARIOS:
        start = _start(names)
        seen = {start}
        stack = [start]
        while stack:
            s = stack.pop()
            steps = [(n, "") for n in _clock(s)]
            for i in range(len(names)):
                steps += _steps(s, i, variant)
            if not steps:
                broken |= _final(s)
            for nxt, bad in steps:
                if bad:
                    broken.add(bad)
                if nxt not in seen:
                    seen.add(nxt)
                    stack.append(nxt)
        states += len(seen)
    return broken, states


class Txn(NamedTuple):
    pc: int  # statements run: 0, 1 (holds its own row), 2 (holds both), 3 committed
    attempts: int
    failed: bool


def _deadlock_steps(txns: tuple[Txn, Txn], retry: bool) -> list[tuple[Txn, Txn]]:
    """T0 takes counter row 0 then row 1, T1 row 1 then row 0. A transaction that has
    run statement k holds the rows of statements 1..k until it ends."""

    def ended(t: Txn) -> bool:
        return t.pc == 3 or t.failed

    def holds(t: Txn, row: int, me: int) -> bool:
        if ended(t):
            return False
        return (t.pc >= 1 and row == me) or (t.pc >= 2 and row != me)

    out = []
    for me in (0, 1):
        t, other = txns[me], txns[1 - me]
        if ended(t):
            continue
        want = me if t.pc == 0 else 1 - me
        if t.pc == 2:
            nt, no = t._replace(pc=3), other
        elif not holds(other, want, 1 - me):
            nt, no = t._replace(pc=t.pc + 1), other
        elif other.pc == 1 and t.pc == 1:
            # Each holds its own row and waits for the other's: Postgres ends this one
            # with 40P01 (either may be chosen; both are tried), and the other, first in
            # the row's queue, takes the row it released.
            no = other._replace(pc=2)
            if retry and t.attempts < DEADLOCK_RETRIES:
                nt = Txn(0, t.attempts + 1, False)
            else:
                nt = t._replace(pc=0, failed=True)
        else:
            continue  # waits for the other to commit
        out.append((nt, no) if me == 0 else (no, nt))
    return out


def explore_deadlocks(retry: bool) -> tuple[set[str], int]:
    start = (Txn(0, 0, False), Txn(0, 0, False))
    seen = {start}
    stack = [start]
    broken: set[str] = set()
    deadlocked = False
    while stack:
        s = stack.pop()
        steps = _deadlock_steps(s, retry)
        if any(n[0].attempts or n[1].attempts or n[0].failed or n[1].failed for n in steps):
            deadlocked = True
        if not steps and any(t.failed for t in s):
            broken.add(FAILED)
        for nxt in steps:
            if nxt not in seen:
                seen.add(nxt)
                stack.append(nxt)
    assert deadlocked, "no interleaving deadlocks: the model checks nothing"
    return broken, len(seen)


def test_the_claims_and_writes_keep_their_guarantees() -> None:
    broken, states = explore(None)
    assert broken == set()
    assert states > 1000


def test_each_broken_variant_breaks_its_guarantee() -> None:
    for variant, guarantee in BROKEN.items():
        assert guarantee in explore(variant)[0], variant


def test_opposite_reassigns_complete_with_the_retry_alone() -> None:
    assert explore_deadlocks(retry=True)[0] == set()
    assert explore_deadlocks(retry=False)[0] == {FAILED}


if __name__ == "__main__":
    test_the_claims_and_writes_keep_their_guarantees()
    test_each_broken_variant_breaks_its_guarantee()
    test_opposite_reassigns_complete_with_the_retry_alone()
    print(f"task claims model: the guarantees hold over {explore(None)[1]} states, each")
    print("broken variant fails, and opposite reassigns complete with the deadlock retry")
