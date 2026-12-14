"""Exhaustive model: the claim, the token fence and dedup of server/core/jobs.py never let
two runners both win a job, never land a write under a stale token, and never fold new work
into a run that already read its inputs.

The mechanism modelled, each step one statement, atomic as Postgres runs it. A row holds a
job's state (ready, running, done), token and attempts, whether a run's lease holds it, and
the transaction holding its row lock; a row an uncommitted enqueue inserted is invisible to
everyone else. A runner claims in two statements, as `claim` does: `_PICK` reads a due row
and takes no lock, then `_TAKE` takes it only if it is still due, skipping a row another
transaction locked, raising its token and leasing it. The runner then reads the inputs
committed so far, saves and completes under its token; a write waits for another
transaction's row lock. A running job's lease may end at any step, and a claim may then take
it again. The enqueuer writes an input, enqueues a job of one dedup key in the same
transaction, then commits; `jobs_dedup` holds ready jobs no run has started, and a fold
locks the job it folds into to the commit (ON CONFLICT DO UPDATE). An uploader records a
part of a job in whatever state it is in (an upload kind's record step, under the row lock)
and sets its own upload lease, which only an erasure reads: a running job keeps its run's
lease as its due time.

Guarantees: no claim takes a job while a run's lease holds it (two runners never both win);
a save lands only from the run of the job's latest claim (a stale token is refused); once
every job is done, a run read the last committed input (no work folded into a run that read
before it). Variants that must fail: a take that does not check the row again
(`take_unchecked`), a save that checks the state but not the token (`save_untokened`), a
dedup index that holds running jobs (`fold_into_running`), and a fold that leaves the job
unlocked (`fold_unlocked`, ON CONFLICT DO NOTHING), and an upload that sets a running job's
due time to now (`upload_sets_due`).

Runs under `python3 -I tests/unit/test_jobs_model.py` as well as under pytest.
"""

from __future__ import annotations

from typing import NamedTuple

RUNNERS = 2
ENQUEUER = RUNNERS  # the enqueuer's transaction, after the runners'
CLAIMS = 2  # each runner's claims
EXPIRIES = 1  # leases that end early
UPLOADS = 1  # parts the uploader records

TWO_WINNERS = "a claim took a job a live lease held"
STALE_SAVE = "a save landed from a run that is not the latest claim's"
LOST_WORK = "every job is done, and no run read the last committed input"

# Each broken variant, and the guarantee it must break.
BROKEN = {
    "take_unchecked": TWO_WINNERS,
    "save_untokened": STALE_SAVE,
    "fold_into_running": LOST_WORK,
    "fold_unlocked": LOST_WORK,
    "upload_sets_due": TWO_WINNERS,
}


class Row(NamedTuple):
    state: str  # ready, running or done
    token: int
    attempts: int
    live: bool  # a run's lease holds it
    locked: int | None  # the transaction holding its row lock
    visible: bool  # committed
    holder: int | None  # the runner of its latest claim
    due_now: bool = False  # running, with its due time set to now while its lease holds


class Runner(NamedTuple):
    pc: str  # idle, picked, held, read, saved
    row: int
    token: int
    read: int
    claims: int


class State(NamedTuple):
    rows: tuple[Row, ...]
    runners: tuple[Runner, ...]
    enqueuer: str  # write, enqueue, commit, done
    committed: int  # the inputs committed so far
    expiries: int
    done_reads: tuple[int, ...]  # the input each completed run read
    uploads: int = UPLOADS


def _due(row: Row) -> bool:
    lapsed = not row.live or row.due_now
    return row.visible and (row.state == "ready" or (row.state == "running" and lapsed))


def _set[T](items: tuple[T, ...], i: int, item: T) -> tuple[T, ...]:
    return items[:i] + (item,) + items[i + 1 :]


def _in_dedup_index(row: Row, variant: str | None) -> bool:
    unstarted = row.state == "ready" and row.attempts == 0
    if variant == "fold_into_running":
        return unstarted or row.state == "running"
    return unstarted


def _runner_steps(s: State, me: int, variant: str | None) -> list[tuple[State, str | None]]:
    r = s.runners[me]
    idle = r._replace(pc="idle")
    out: list[tuple[State, str | None]] = []
    if r.pc == "idle" and r.claims:
        for i, row in enumerate(s.rows):
            if _due(row):
                picked = Runner("picked", i, 0, -1, r.claims - 1)
                out.append((s._replace(runners=_set(s.runners, me, picked)), None))
        return out
    if r.pc == "picked":
        row = s.rows[r.row]
        free = row.locked in (None, me)
        if not (variant == "take_unchecked" or (_due(row) and free)):
            return [(s._replace(runners=_set(s.runners, me, idle)), None)]
        bad = TWO_WINNERS if row.state == "running" and row.live else None
        taken = row._replace(
            state="running",
            token=row.token + 1,
            attempts=row.attempts + 1,
            live=True,
            holder=me,
            due_now=False,
        )
        held = r._replace(pc="held", token=taken.token)
        return [
            (s._replace(rows=_set(s.rows, r.row, taken), runners=_set(s.runners, me, held)), bad)
        ]
    if r.pc == "held":
        return [
            (s._replace(runners=_set(s.runners, me, r._replace(pc="read", read=s.committed))), None)
        ]
    if r.pc in ("read", "saved"):
        row = s.rows[r.row]
        if row.locked not in (None, me):
            return []  # the write waits for the lock
        holds = row.state == "running" and (row.token == r.token or variant == "save_untokened")
        if r.pc == "read":
            if not holds:
                return [(s._replace(runners=_set(s.runners, me, idle)), None)]
            bad = STALE_SAVE if row.holder != me else None
            return [(s._replace(runners=_set(s.runners, me, r._replace(pc="saved"))), bad)]
        if row.state != "running" or row.token != r.token:
            return [(s._replace(runners=_set(s.runners, me, idle)), None)]
        done = row._replace(state="done", live=False)
        return [
            (
                s._replace(
                    rows=_set(s.rows, r.row, done),
                    runners=_set(s.runners, me, idle),
                    done_reads=(*s.done_reads, r.read),
                ),
                None,
            )
        ]
    return out


def _enqueuer_steps(s: State, variant: str | None) -> list[State]:
    if s.enqueuer == "write":
        return [s._replace(enqueuer="enqueue")]
    if s.enqueuer == "enqueue":
        for i, row in enumerate(s.rows):
            if row.visible and _in_dedup_index(row, variant):
                if row.locked not in (None, ENQUEUER):
                    return []  # waits for the lock
                locked = row if variant == "fold_unlocked" else row._replace(locked=ENQUEUER)
                return [s._replace(rows=_set(s.rows, i, locked), enqueuer="commit")]
        new = Row("ready", 0, 0, False, ENQUEUER, False, None)
        return [s._replace(rows=(*s.rows, new), enqueuer="commit")]
    if s.enqueuer == "commit":
        rows = tuple(
            r._replace(locked=None, visible=True) if r.locked == ENQUEUER or not r.visible else r
            for r in s.rows
        )
        return [s._replace(rows=rows, enqueuer="done", committed=s.committed + 1)]
    return []


def _upload_steps(s: State, variant: str | None) -> list[State]:
    """A part recorded under the job's row lock, in any state: the upload lease leaves the
    due time alone, but in `upload_sets_due` a running job falls due now."""
    if not s.uploads:
        return []
    out = []
    for i, row in enumerate(s.rows):
        if row.visible and row.locked is None:
            due_now = variant == "upload_sets_due" and row.state == "running"
            recorded = row._replace(due_now=row.due_now or due_now)
            out.append(s._replace(rows=_set(s.rows, i, recorded), uploads=s.uploads - 1))
    return out


def _steps(s: State, variant: str | None) -> list[tuple[State, str | None]]:
    out = [step for me in range(RUNNERS) for step in _runner_steps(s, me, variant)]
    out += [(n, None) for n in _enqueuer_steps(s, variant)]
    out += [(n, None) for n in _upload_steps(s, variant)]
    if s.expiries:
        for i, row in enumerate(s.rows):
            if row.state == "running" and row.live:
                ended = s._replace(rows=_set(s.rows, i, row._replace(live=False)))
                out.append((ended._replace(expiries=s.expiries - 1), None))
    return out


def explore(variant: str | None) -> set[str]:
    """Every guarantee some interleaving breaks."""
    start = State(
        rows=(Row("ready", 0, 0, False, None, True, None),),
        runners=tuple(Runner("idle", 0, 0, -1, CLAIMS) for _ in range(RUNNERS)),
        enqueuer="write",
        committed=0,
        expiries=EXPIRIES,
        done_reads=(),
    )
    broken: set[str] = set()
    seen = {start}
    stack = [start]
    while stack:
        s = stack.pop()
        steps = _steps(s, variant)
        if not steps and all(r.state == "done" for r in s.rows):
            if max(s.done_reads, default=-1) < s.committed:
                broken.add(LOST_WORK)
        for nxt, bad in steps:
            if bad:
                broken.add(bad)
            if nxt not in seen:
                seen.add(nxt)
                stack.append(nxt)
    return broken


def test_the_claim_the_fence_and_dedup_keep_their_guarantees() -> None:
    assert explore(None) == set()


def test_each_broken_variant_breaks_its_guarantee() -> None:
    for variant, guarantee in BROKEN.items():
        assert guarantee in explore(variant), variant


if __name__ == "__main__":
    test_the_claim_the_fence_and_dedup_keep_their_guarantees()
    test_each_broken_variant_breaks_its_guarantee()
    print("jobs model: the guarantees hold, and each broken variant fails")
