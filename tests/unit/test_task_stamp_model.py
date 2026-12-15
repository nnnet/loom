"""Exhaustive models of the task stamp (schemas/pg_migrations/053_tasks.sql
`loom.task_stamp()`, server/tasks/store/pg_tasks.py `writing`).

The draws. Each line of the function is one atomic step: `nextval`; a read of the clock,
returning the value unless it is more than MARGIN behind; `pg_try_advisory_lock`,
returning the value when another session holds the lock; a second `nextval` under the
lock; a second read of the clock; and `setval` to that clock reading. The lock is the
session's and is released as the draw returns. Three transactions run beside a clock
that moves: a holder H draws a stamp in its first statement and then waits on a row its
second statement updates; a pull P takes that row and another (FOR UPDATE SKIP LOCKED,
skipping the row when H holds it already) and draws a stamp for each in its UPDATE's SET
list; a writer W draws one stamp. No value is returned twice, the sequence is never set
at or below a value already drawn, no draw waits on the advisory lock, and a draw misses
the lock only while its holder is catching up. Variants that must fail: a catch-up
without the advisory lock (`no_lock`: two catch-ups move the sequence back), a catch-up
with no margin (`no_margin`: a setval at a value already drawn), a blocking
`pg_advisory_lock` (`blocking`: a draw waits), the lock held to the transaction's end
(`xact`: H holds it while it waits on its row, and a draw that missed it stays behind
the clock that long, so its write rolls back at the stamp-age check), the blocking
`pg_advisory_xact_lock` (`xact_blocking`: H holds the lock and waits on P's row while P
waits on the lock, a deadlock), and a stamp of greatest(nextval, the clock)
(`greatest`: two rows of one pull share a seq, and a cursor page that ends between them
skips the second). The margin's bound: fewer draws than MARGIN run while one catch-up
reads the clock and sets the sequence, as 100 ms is to the draws a cell makes in that
time.

The commits, in seconds. A transaction draws a stamp, may draw a second one later,
stays open (a lock wait, a slow handler), checks its oldest stamp's age before COMMIT,
and its COMMIT takes some time (a standby's acknowledgement) before the rows are
visible. A cursor serves events from LAG_SECONDS behind the clock: it passes a seq once
the clock is LAG_SECONDS past it, so an event visible later is never served. Without the
check (`no_check`) a transaction kept open lets a cursor pass its seq with a COMMIT that
takes no time; checking the newest stamp instead of the oldest (`newest`) does too. With
the check, a cursor passes a seq only when the COMMIT outlasts the second between
STAMP_AGE_S and LAG_SECONDS, and every such event is counted as a late commit.

Runs under `python3 -I tests/unit/test_task_stamp_model.py` as well as under pytest.
"""

from __future__ import annotations

from typing import NamedTuple

MARGIN = 4
TICKS = 2
GAPS = (3, 8)  # how far the sequence starts behind the clock

DUPLICATE = "two draws returned one value"
BELOW = "a catch-up set the sequence at or below a value already drawn"
WAITED = "a draw waited on the advisory lock"
HELD = "a draw missed the advisory lock while its holder was past its catch-up"
DEADLOCK = "a draw waited on the advisory lock behind a holder waiting on its row"

DRAW_BROKEN = {
    "no_lock": BELOW,
    "no_margin": BELOW,
    "blocking": WAITED,
    "xact": HELD,
    "xact_blocking": DEADLOCK,
    "greatest": DUPLICATE,
}
# The steps of a draw that holds the lock.
CATCHING_UP = ("again", "recheck", "setval")


class Txn(NamedTuple):
    pc: str
    draws: int  # stamps still to draw
    v: int  # the value the draw in progress holds
    read: int  # the clock its catch-up read
    row: bool  # holds the row H and P share


class Draws(NamedTuple):
    seq: int  # the sequence's last value
    clock: int
    ticks: int
    lock: str | None  # the advisory lock's holder
    returned: frozenset[int]
    txns: tuple[Txn, Txn, Txn]  # H, P, W


NAMES = ("H", "P", "W")


def _draw_steps(s: Draws, i: int, variant: str | None) -> list[tuple[Draws, str]]:
    """The next step of transaction i's draw in progress."""
    t, me = s.txns[i], NAMES[i]
    margin = 0 if variant == "no_margin" else MARGIN
    xact = variant in ("xact", "xact_blocking")

    def put(nt: Txn, **changes: object) -> Draws:
        return s._replace(txns=s.txns[:i] + (nt,) + s.txns[i + 1 :], **changes)

    def give(x: int, **changes: object) -> tuple[Draws, str]:
        if s.lock == me and not xact:
            changes["lock"] = None  # the session's lock, released as the draw returns
        bad = DUPLICATE if x in s.returned else ""
        returned = s.returned | {x}
        nt = t._replace(pc="next", draws=t.draws - 1)
        return put(nt, returned=returned, **changes), bad

    if t.pc == "nextval":
        if variant == "greatest":
            return [give(max(s.seq + 1, s.clock), seq=s.seq + 1)]
        return [(put(t._replace(pc="check", v=s.seq + 1), seq=s.seq + 1), "")]
    if t.pc == "check":
        if t.v >= s.clock - margin:
            return [give(t.v)]
        return [(put(t._replace(pc="lock")), "")]
    if t.pc == "lock":
        if variant == "no_lock" or s.lock in (None, me):
            return [(put(t._replace(pc="again"), lock=me if variant != "no_lock" else None), "")]
        if variant in ("blocking", "xact_blocking"):
            return [(s, WAITED)]  # waits for the holder to release it
        holder = s.txns[NAMES.index(s.lock)]
        state, dup = give(t.v)
        return [(state, dup or ("" if holder.pc in CATCHING_UP else HELD))]
    if t.pc == "again":
        return [(put(t._replace(pc="recheck", v=s.seq + 1), seq=s.seq + 1), "")]
    if t.pc == "recheck":
        if t.v >= s.clock - margin:
            return [give(t.v)]
        return [(put(t._replace(pc="setval", read=s.clock)), "")]
    # setval
    bad = BELOW if t.read <= s.seq else ""
    state, dup = give(t.read, seq=t.read)
    return [(state, bad or dup)]


def _txn_steps(s: Draws, i: int, variant: str | None) -> list[tuple[Draws, str]]:
    t, me = s.txns[i], NAMES[i]
    if t.pc == "done":
        return []
    if t.pc not in ("next", "start", "row", "commit"):
        return _draw_steps(s, i, variant)

    def put(nt: Txn, **changes: object) -> Draws:
        return s._replace(txns=s.txns[:i] + (nt,) + s.txns[i + 1 :], **changes)

    if t.pc == "start":  # P's pull takes the shared row unless H holds it
        took = not s.txns[0].row
        return [(put(t._replace(pc="next", row=took, draws=2 if took else 1)), "")]
    if t.pc == "row":  # H's second statement waits for the row
        if s.txns[1].row:
            return []
        return [(put(t._replace(pc="commit", row=True)), "")]
    if t.pc == "commit":  # a transaction's lock goes with it
        lock = None if s.lock == me else s.lock
        return [(put(t._replace(pc="done", row=False), lock=lock), "")]
    if t.draws:
        return [(put(t._replace(pc="nextval")), "")]
    return [(put(t._replace(pc="row" if me == "H" else "commit")), "")]


def _draws_start(gap: int) -> Draws:
    return Draws(
        seq=0,
        clock=gap,
        ticks=TICKS,
        lock=None,
        returned=frozenset(),
        txns=(
            Txn("next", 1, 0, 0, False),
            Txn("start", 2, 0, 0, False),
            Txn("next", 1, 0, 0, False),
        ),
    )


def explore_draws(variant: str | None) -> tuple[set[str], int]:
    """Every guarantee some interleaving breaks, and the states reached."""
    broken: set[str] = set()
    states = 0
    for gap in GAPS:
        start = _draws_start(gap)
        seen = {start}
        stack = [start]
        while stack:
            s = stack.pop()
            steps: list[tuple[Draws, str]] = []
            if s.ticks:
                steps.append((s._replace(clock=s.clock + 1, ticks=s.ticks - 1), ""))
            for i in range(len(NAMES)):
                steps += _txn_steps(s, i, variant)
            if not any(n.txns != s.txns for n, _ in steps) and any(t.pc != "done" for t in s.txns):
                broken.add(DEADLOCK)
            for nxt, bad in steps:
                if bad:
                    broken.add(bad)
                if nxt not in seen:
                    seen.add(nxt)
                    stack.append(nxt)
        states += len(seen)
    return broken, states


# The commits, in whole seconds.
LAG_SECONDS = 3  # server/tasks/domain/cursors.py
STAMP_AGE_S = LAG_SECONDS - 1  # pg_tasks.STAMP_AGE_S
OPEN_S = 4  # the longest a transaction stays open after its first stamp
COMMIT_S = 3  # the longest a COMMIT takes to return

SKIPPED = "a cursor passed an event's seq before its commit made it visible"
UNCOUNTED = "an event a cursor may have passed was not counted as a late commit"
EARLY = "a cursor passed an event whose COMMIT took no more than the second the check leaves"

COMMIT_BROKEN = {"no_check": EARLY, "newest": EARLY}


def commit_outcomes(variant: str | None) -> set[str]:
    """Every transaction: stamps drawn at 0 and at `second` (or one stamp), open for
    `open_s`, then the check, and a COMMIT returning after `commit_s`."""
    broken: set[str] = set()
    for second in (None, 0, 1, 2, 3, 4):
        for open_s in range(OPEN_S + 1):
            if second is not None and second > open_s:
                continue
            stamps = [0] if second is None else [0, second]
            for commit_s in range(COMMIT_S + 1):
                checked = min(stamps) if variant != "newest" else max(stamps)
                if variant != "no_check" and open_s - checked > STAMP_AGE_S:
                    continue  # rolled back with a 503: no event
                visible = open_s + commit_s
                # A cursor serving at second t has passed every seq up to t - LAG_SECONDS.
                for seq in stamps:
                    passed = visible - LAG_SECONDS > seq
                    counted = visible - seq > LAG_SECONDS  # `_count_late`
                    if passed:
                        broken.add(SKIPPED)
                        if not counted:
                            broken.add(UNCOUNTED)
                        if commit_s <= LAG_SECONDS - STAMP_AGE_S:
                            broken.add(EARLY)
    return broken


def test_draws_return_distinct_values_and_never_wait() -> None:
    broken, states = explore_draws(None)
    assert broken == set()
    assert states > 1000


def test_each_broken_draw_variant_breaks_its_guarantee() -> None:
    for variant, guarantee in DRAW_BROKEN.items():
        assert guarantee in explore_draws(variant)[0], variant


def test_the_check_leaves_only_slow_commits_and_counts_each() -> None:
    # The residual: a COMMIT that outlasts the remaining second lets a cursor pass.
    assert commit_outcomes(None) == {SKIPPED}
    for variant, guarantee in COMMIT_BROKEN.items():
        assert guarantee in commit_outcomes(variant), variant


if __name__ == "__main__":
    test_draws_return_distinct_values_and_never_wait()
    test_each_broken_draw_variant_breaks_its_guarantee()
    test_the_check_leaves_only_slow_commits_and_counts_each()
    print(f"task stamp model: draws are distinct over {explore_draws(None)[1]} states, each")
    print("broken variant fails, and only a slow COMMIT passes the check, always counted")
