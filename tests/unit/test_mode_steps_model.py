"""Exhaustive model: a one-time step of the first boot under the Postgres authority
(server/core/mode_steps.py `run_once`, server/boot.py `carry_moved_queues`, the CLI's
`check_mode_steps`) copies every owed row once, brings back no erased row, and no process
serves before it passed.

The mechanism modelled, each step one statement or one transaction, atomic as Postgres
runs it. A ClickHouse table holds three rows, read a page of one row at a time in key
order: one owed, one of a user whose saga the erasure ledger has not completed at boot,
and one of a user a CLI saga erases. Two booting processes each take the step's lock,
read the record, and copy from its cursor: a page is read from ClickHouse, then one
transaction inserts it and advances the cursor; a page past the last row submits the
clear, which empties the table, and then records the pass with the cursor cleared. A
process holding the lock may stop once, which releases the lock and loses its page. The
CLI saga checks the record, then deletes its user's rows in Postgres, then in ClickHouse.

Guarantees: no process serves before the pass is recorded; no page inserts a row of a
user whose saga already ran its Postgres step, nor of a saga the ledger has not
completed; the pass is recorded only after the owed row was copied and the clear
submitted; no row is inserted twice, and once every process serves the owed row is in
Postgres; a passed record keeps no cursor. Variants that must fail: a process that
serves before it records the pass (`serve_before_record`), a CLI saga that does not
check the record (`no_gate`), a page that keeps an unfinished saga's rows (`no_skip`), a
pass recorded before the copy (`record_first`) or before the clear
(`record_before_clear`), a cursor advanced before its page's insert commits
(`cursor_first`) or after it (`insert_then_cursor`), and a pass that keeps the cursor
(`keep_cursor`).

Runs under `python3 -I tests/unit/test_mode_steps_model.py` as well as under pytest.
"""

from __future__ import annotations

from typing import NamedTuple

PROCESSES = 2
STOPS = 1  # processes stopped mid-step
OWED, UNFINISHED, ERASED = 0, 1, 2  # the rows' keys, one of each kind
KEYS = (OWED, UNFINISHED, ERASED)

SERVED_EARLY = "a process served before the step's pass was recorded"
ERASED_BACK = "a page inserted a row of a user whose saga had run its Postgres step"
UNFINISHED_COPIED = "a page inserted a row of a saga the ledger has not completed"
RECORD_EARLY = "the pass was recorded before the owed row was copied or the clear sent"
REPEATED = "a row was inserted twice"
LOST = "every process serves, and the owed row was never copied"
CURSOR_KEPT = "a passed record keeps a cursor"

# Each broken variant, and the guarantee it must break.
BROKEN = {
    "serve_before_record": SERVED_EARLY,
    "no_gate": ERASED_BACK,
    "no_skip": UNFINISHED_COPIED,
    "record_first": RECORD_EARLY,
    "record_before_clear": RECORD_EARLY,
    "cursor_first": LOST,
    "insert_then_cursor": REPEATED,
    "keep_cursor": CURSOR_KEPT,
}


class Proc(NamedTuple):
    pc: str  # boot, locked, read, insert, insert2, end, record, clear, serve
    after: int | None  # the key the next page reads past
    page: int | None  # the key of the page read and not yet inserted


class State(NamedTuple):
    ch: frozenset[int]
    copied: tuple[int, ...]  # inserts per key
    cursor: int | None
    passed: bool
    cleared: bool
    lock: int | None
    procs: tuple[Proc, ...]
    stops: int
    cli: str  # check, pg_delete, ch_delete, done


def _set[T](items: tuple[T, ...], i: int, item: T) -> tuple[T, ...]:
    return items[:i] + (item,) + items[i + 1 :]


def _insert(s: State, key: int, variant: str | None) -> tuple[State, str | None]:
    """The page's row inserted, unless the step leaves it out."""
    if key == UNFINISHED and variant != "no_skip":
        return s, None
    bad = None
    if key == UNFINISHED:
        bad = UNFINISHED_COPIED
    elif key == ERASED and s.cli in ("ch_delete", "done"):
        bad = ERASED_BACK
    elif s.copied[key]:
        bad = REPEATED
    return s._replace(copied=_set(s.copied, key, s.copied[key] + 1)), bad


def _record(s: State, variant: str | None) -> tuple[State, str | None]:
    bad = RECORD_EARLY if not (s.copied[OWED] and s.cleared) else None
    cursor = s.cursor if variant == "keep_cursor" else None
    if cursor is not None:
        bad = bad or CURSOR_KEPT
    return s._replace(passed=True, cursor=cursor), bad


def _clear(s: State) -> State:
    return s._replace(ch=frozenset(), cleared=True)


def _proc_steps(s: State, me: int, variant: str | None) -> list[tuple[State, str | None]]:
    p = s.procs[me]

    def go(state: State, pc: str, after: int | None = p.after, page: int | None = p.page) -> State:
        return state._replace(procs=_set(state.procs, me, Proc(pc, after, page)))

    def serve(state: State) -> tuple[State, str | None]:
        return go(state._replace(lock=None), "serve"), None if state.passed else SERVED_EARLY

    out: list[tuple[State, str | None]] = []
    if p.pc == "boot":
        if s.lock is None:
            out.append((go(s._replace(lock=me), "locked"), None))
        return out
    if p.pc == "serve":
        return out
    if s.stops:
        # Stopped: the session's lock goes with it, and so does the page it read.
        out.append((go(s._replace(lock=None, stops=s.stops - 1), "boot", None, None), None))
    if p.pc == "locked":
        if s.passed:
            out.append(serve(s))
        elif variant == "record_first":
            recorded, bad = _record(s, variant)
            out.append((go(recorded, "read", s.cursor), bad))
        else:
            out.append((go(s, "read", s.cursor), None))
    elif p.pc == "read":
        later = sorted(k for k in s.ch if p.after is None or k > p.after)
        out.append((go(s, "insert", page=later[0]) if later else go(s, "end"), None))
    elif p.pc in ("insert", "insert2") and p.page is not None:
        key = p.page
        if (variant, p.pc) == ("cursor_first", "insert"):
            out.append((go(s._replace(cursor=key), "insert2"), None))
        elif (variant, p.pc) == ("insert_then_cursor", "insert"):
            inserted, bad = _insert(s, key, variant)
            out.append((go(inserted, "insert2"), bad))
        elif variant == "insert_then_cursor":
            out.append((go(s._replace(cursor=key), "read", key, None), None))
        else:
            inserted, bad = _insert(s, key, variant)
            moved = inserted if variant == "cursor_first" else inserted._replace(cursor=key)
            out.append((go(moved, "read", key, None), bad))
    elif p.pc == "end":
        if variant == "record_before_clear":
            recorded, bad = _record(s, variant)
            out.append((go(recorded, "clear"), bad))
        elif variant == "serve_before_record":
            served, bad = serve(_clear(s))
            recorded, _ = _record(served, variant)
            out.append((recorded, bad))
        else:
            out.append((go(_clear(s), "record"), None))
    elif p.pc == "record":
        recorded, bad = _record(s, variant)
        served, early = serve(recorded)
        out.append((served, bad or early))
    elif p.pc == "clear":
        out.append(serve(_clear(s)))
    return out


def _cli_steps(s: State, variant: str | None) -> list[State]:
    if s.cli == "check" and (s.passed or variant == "no_gate"):
        return [s._replace(cli="pg_delete")]
    if s.cli == "pg_delete":
        return [s._replace(cli="ch_delete", copied=_set(s.copied, ERASED, 0))]
    if s.cli == "ch_delete":
        return [s._replace(cli="done", ch=s.ch - {ERASED})]
    return []


def _steps(s: State, variant: str | None) -> list[tuple[State, str | None]]:
    out = [step for me in range(PROCESSES) for step in _proc_steps(s, me, variant)]
    return out + [(n, None) for n in _cli_steps(s, variant)]


def explore(variant: str | None) -> set[str]:
    """Every guarantee some interleaving breaks."""
    start = State(
        ch=frozenset(KEYS),
        copied=(0,) * len(KEYS),
        cursor=None,
        passed=False,
        cleared=False,
        lock=None,
        procs=(Proc("boot", None, None),) * PROCESSES,
        stops=STOPS,
        cli="check",
    )
    broken: set[str] = set()
    seen = {start}
    stack = [start]
    while stack:
        s = stack.pop()
        steps = _steps(s, variant)
        if all(p.pc == "serve" for p in s.procs) and not s.copied[OWED]:
            broken.add(LOST)
        for nxt, bad in steps:
            if bad:
                broken.add(bad)
            if nxt not in seen:
                seen.add(nxt)
                stack.append(nxt)
    return broken


def test_the_step_keeps_its_guarantees() -> None:
    assert explore(None) == set()


def test_each_broken_variant_breaks_its_guarantee() -> None:
    for variant, guarantee in BROKEN.items():
        assert guarantee in explore(variant), variant


if __name__ == "__main__":
    test_the_step_keeps_its_guarantees()
    test_each_broken_variant_breaks_its_guarantee()
    print("mode steps model: the guarantees hold, and each broken variant fails")
