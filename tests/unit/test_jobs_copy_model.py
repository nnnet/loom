"""Exhaustive model: `jobs.copy` (server/core/jobs.py) carries a moved queue's open rows
into `loom.jobs` at the first boot under the Postgres authority, and every boot passes the
step, no row Postgres holds is changed by a copy, and the carried jobs then run one at a
time a serial key, each of them.

The mechanism modelled, each step one statement or one transaction, atomic as Postgres
runs it. The source holds, in key order, three rows of one webhook (serial key): two a
pass of the build before had leased, one pending, and the first row again, as a MergeTree
holds a row a retried insert repeated. A booting process copies one row a page: the page's
insert and the cursor's advance commit together, and an insert that raises rolls both
back, so its boot fails and the next one tries the page again. Past the last row the step
passes and the process serves: its worker claims a due job of the key while none of the
key runs, then completes it. A process may stop once, losing its page and its run.

Guarantees: no insert raises, so every boot passes the step (a copy that keeps the source's
`running` rows meets `jobs_serial`, and an insert without `ON CONFLICT` meets the primary
key, on every boot); no copy changes a row Postgres holds; once the worker is done every
carried job ran. Variants that must fail: a copy that
keeps the leased rows running (`copy_running`), an insert with no conflict clause
(`plain_insert`), and one that replaces the row it meets (`replace`).

Runs under `python3 -I tests/unit/test_jobs_copy_model.py` as well as under pytest.
"""

from __future__ import annotations

from typing import NamedTuple

# The source rows in key order: (job id, the state the build before left it in).
SOURCE = (("e1", "leased"), ("e2", "leased"), ("e3", "pending"), ("e1", "pending"))
STOPS = 1

STUCK = "an insert raised, so no boot passes the step"
REPLACED = "a copy changed a row Postgres holds"
LOST = "the worker is done and a carried job never ran"

BROKEN = {"copy_running": STUCK, "plain_insert": STUCK, "replace": REPLACED}


class State(NamedTuple):
    jobs: tuple[tuple[str, str, int], ...]  # (id, state, the source row that wrote it)
    cursor: int  # the source rows copied so far
    passed: bool
    pc: str  # copy, serve, stopped
    stops: int


Row = tuple[str, str, int]


def _put(jobs: tuple[Row, ...], job: Row) -> tuple[Row, ...]:
    return tuple(sorted([j for j in jobs if j[0] != job[0]] + [job]))


def _copy(s: State, variant: str | None) -> tuple[State, str | None]:
    """The next page's insert and the cursor's advance, or the step's pass past the last."""
    if s.cursor == len(SOURCE):
        return s._replace(passed=True, pc="serve"), None
    job_id, source_state = SOURCE[s.cursor]
    state = "running" if variant == "copy_running" and source_state == "leased" else "ready"
    held = {j[0]: j for j in s.jobs}
    if state == "running" and any(j[1] == "running" for j in s.jobs):
        return s._replace(pc="stopped"), STUCK  # jobs_serial: the transaction rolls back
    if job_id in held:
        if variant == "plain_insert":
            return s._replace(pc="stopped"), STUCK  # the primary key
        if variant == "replace":
            jobs = _put(s.jobs, (job_id, state, s.cursor))
            return s._replace(jobs=jobs, cursor=s.cursor + 1), REPLACED
        return s._replace(cursor=s.cursor + 1), None  # ON CONFLICT DO NOTHING
    jobs = _put(s.jobs, (job_id, state, s.cursor))
    return s._replace(jobs=jobs, cursor=s.cursor + 1), None


def _work(s: State) -> list[tuple[State, str | None]]:
    """The served worker's claim of a due job of the key, or its run's end."""
    running = [j for j in s.jobs if j[1] == "running"]
    out: list[tuple[State, str | None]] = []
    for job in running:
        out.append((s._replace(jobs=_put(s.jobs, (job[0], "done", job[2]))), None))
    if not running:  # one job of the key at a time
        for job in s.jobs:
            if job[1] == "ready":
                out.append((s._replace(jobs=_put(s.jobs, (job[0], "running", job[2]))), None))
    return out


def _steps(s: State, variant: str | None) -> list[tuple[State, str | None]]:
    out: list[tuple[State, str | None]] = []
    if s.pc == "stopped":
        out.append((s._replace(pc="copy"), None))  # the next boot, from the cursor
    elif s.pc == "copy":
        out.append(_copy(s, variant))
        if s.stops:
            out.append((s._replace(pc="stopped", stops=s.stops - 1), None))
    else:
        out.extend(_work(s))
    return out


def explore(variant: str | None) -> set[str]:
    """Every guarantee some interleaving breaks."""
    start = State(jobs=(), cursor=0, passed=False, pc="copy", stops=STOPS)
    broken: set[str] = set()
    seen = {start}
    stack = [start]
    while stack:
        s = stack.pop()
        steps = _steps(s, variant)
        if s.pc == "serve" and not [j for j in s.jobs if j[1] in ("ready", "running")]:
            if {j[0] for j in s.jobs if j[1] == "done"} != {row[0] for row in SOURCE}:
                broken.add(LOST)
        for nxt, bad in steps:
            if bad:
                broken.add(bad)
            if nxt not in seen:
                seen.add(nxt)
                stack.append(nxt)
    return broken


def test_the_copy_keeps_its_guarantees() -> None:
    assert explore(None) == set()


def test_each_broken_variant_breaks_its_guarantee() -> None:
    for variant, guarantee in BROKEN.items():
        assert guarantee in explore(variant), variant


if __name__ == "__main__":
    test_the_copy_keeps_its_guarantees()
    test_each_broken_variant_breaks_its_guarantee()
    print("jobs copy model: the guarantees hold, and each broken variant fails")
