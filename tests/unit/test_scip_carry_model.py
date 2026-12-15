"""Exhaustive model: the first Postgres-mode boot carries the compiler-tier batches a
ClickHouse-only build staged into `code_scip` jobs (server/code/app/scip_boot.py, run by
server/core/mode_steps.py `run_once`), and build N then uploads, applies and retries them
(server/code/app/ingest.py, server/code/workers/scip_apply.py,
server/code/store/index/pg_scip_jobs.py). Each step is one statement or one transaction,
atomic as Postgres runs it. Two explorations.

The walk. code_scip_batches holds two batches, one page each in key order: one of a
namespace an erasure saga reaches, then one of a namespace it does not. Two processes boot
after the full stop. Each reads the step's record, then the erasure ledger, whose read may
fail once and then fails the boot; takes the step's lock; reads the record again; and walks
from its cursor. A page is read from ClickHouse, then one transaction inserts its job and
advances the cursor; a page past the last batch records the pass. A process may be stopped
once, losing its lock and the page it read. The saga is recorded before the stop or started
by a serving process. Once a process serves, the saga deletes the namespace's jobs, then its
ClickHouse rows, then takes the census, which reopens the delete when a job is left.

The batch. v1.4.2 uploads any subset of a two-part batch's parts, each in one or both of two
contents, in either order, and leaves the batch pending, applied or failed; a failed one may
have been created more than the parts' 7 days before the stop. The carry makes its job as
the walk does. Then N alone uploads the parts it chooses, each one landing in the part store
and then recorded; it applies a complete job, and retries a failed batch when an operator
asks.

Guarantees: once every part is uploaded, a pending batch applies; no apply misses a part or
reads a part other than the recorded one; a failed batch carried can be retried; a second
step, or a step resumed after a stop, inserts nothing twice and loses no batch; a step with
passed_at set reads no ClickHouse; no job of an erased namespace exists after its erasure's
census. Variants that must fail: a carry without the received parts (`no_parts`), new parts
of a carried batch written outside its part store (`wrong_store`), a part recorded before
its bytes land (`record_first`), an apply that reads the newest stored part (`newest`), a
failed batch chosen by its creation time (`failed_by_age`), a cursor advanced before its
page's insert commits (`cursor_first`), passed_at set before the last page (`pass_early`), a
walk two processes share without the step's lock (`no_lock`), and a page that leaves out
every namespace when the ledger cannot be read (`skip_unread`).

Runs under `python3 -I tests/unit/test_scip_carry_model.py` as well as under pytest.
"""

from __future__ import annotations

import itertools
from collections.abc import Callable, Iterable
from typing import NamedTuple

UNAPPLIED = "every part was uploaded, and the pending or retried batch never applied"
MISSED = "an apply read a recorded part the part store does not hold"
WRONG_PART = "an apply read a part other than the recorded one"
RETRY_LOST = "a retry of a failed batch found no job"
REPEATED = "a page inserted a job it had already carried"
LOST = "every process serves, and the kept batch was never carried"
READ_AFTER_PASS = "a step with passed_at set read ClickHouse"
ERASED_BACK = "a job of the erased namespace exists after its erasure's census"

# Each broken variant, and the guarantee it must break.
BROKEN = {
    "no_parts": UNAPPLIED,
    "wrong_store": MISSED,
    "record_first": MISSED,
    "newest": WRONG_PART,
    "failed_by_age": RETRY_LOST,
    "cursor_first": LOST,
    "pass_early": LOST,
    "no_lock": ERASED_BACK,
    "skip_unread": LOST,
}


def _set[T](items: tuple[T, ...], i: int, item: T) -> tuple[T, ...]:
    return items[:i] + (item,) + items[i + 1 :]


def _explore[S](
    starts: Iterable[S],
    steps: Callable[[S], list[tuple[S, frozenset[str]]]],
    check: Callable[[S, bool], set[str]],
) -> set[str]:
    """Every guarantee some interleaving from `starts` breaks; `check` sees each state and
    whether no step is left from it."""
    broken: set[str] = set()
    seen = set(starts)
    stack = list(seen)
    while stack:
        s = stack.pop()
        nexts = steps(s)
        broken |= check(s, not nexts)
        for nxt, bad in nexts:
            broken |= bad
            if nxt not in seen:
                seen.add(nxt)
                stack.append(nxt)
    return broken


# The walk.

ERASED, KEPT = "erased", "kept"  # a batch per namespace, named by it, in key order
BATCHES = (ERASED, KEPT)
PROCESSES = 2
NONE: frozenset[str] = frozenset()


class Proc(NamedTuple):
    pc: str  # boot, ledger, lock, record, read, insert, insert2, serve
    after: str | None  # the batch the next page reads past
    page: str | None  # the batch read and not inserted yet
    left_out: frozenset[str]  # the namespaces of the sagas the ledger had not completed


class Walk(NamedTuple):
    ch: frozenset[str]  # the batches code_scip_batches holds
    jobs: frozenset[str]  # the batches whose job loom.jobs holds
    carried: frozenset[str]  # the batches a page ever inserted
    cursor: str | None
    passed: bool
    lock: int | None
    procs: tuple[Proc, ...]
    stops: int
    unread: int  # ledger reads still to fail
    saga: str  # none, recorded, deleted, purged, done


def _insert(w: Walk, batch: str, left_out: frozenset[str]) -> tuple[Walk, frozenset[str]]:
    if batch in left_out:
        return w, NONE
    bad = {REPEATED} if batch in w.carried else set()
    return w._replace(jobs=w.jobs | {batch}, carried=w.carried | {batch}), frozenset(bad)


def _proc_steps(w: Walk, me: int, variant: str | None) -> list[tuple[Walk, frozenset[str]]]:
    p = w.procs[me]

    def go(
        state: Walk,
        pc: str,
        after: str | None = p.after,
        page: str | None = p.page,
        left_out: frozenset[str] = p.left_out,
    ) -> Walk:
        return state._replace(procs=_set(state.procs, me, Proc(pc, after, page, left_out)))

    def serve(state: Walk) -> Walk:
        return go(state._replace(lock=None if state.lock == me else state.lock), "serve")

    out: list[tuple[Walk, frozenset[str]]] = []
    if p.pc == "serve":
        return out
    if p.pc != "boot" and w.stops:
        # Stopped: its session's lock goes, and so does the page it read.
        lock = None if w.lock == me else w.lock
        restart = Proc("boot", None, None, NONE)
        out.append(
            (w._replace(lock=lock, stops=w.stops - 1, procs=_set(w.procs, me, restart)), NONE)
        )
    if p.pc == "boot":
        out.append((serve(w) if w.passed else go(w, "ledger"), NONE))
    elif p.pc == "ledger":
        unfinished = frozenset({ERASED}) if w.saga not in ("none", "done") else NONE
        out.append((go(w, "lock", left_out=unfinished), NONE))
        if w.unread:
            failed = w._replace(unread=w.unread - 1)
            if variant == "skip_unread":
                out.append((go(failed, "lock", left_out=frozenset(BATCHES)), NONE))
            else:
                out.append((go(failed, "boot"), NONE))  # the boot fails and starts again
    elif p.pc == "lock":
        if variant == "no_lock":
            out.append((go(w, "record"), NONE))
        elif w.lock is None:
            out.append((go(w._replace(lock=me), "record"), NONE))
    elif p.pc == "record":
        out.append((serve(w) if w.passed else go(w, "read", after=w.cursor), NONE))
    elif p.pc == "read":
        bad = frozenset({READ_AFTER_PASS}) if w.passed else NONE
        later = [b for b in BATCHES if b in w.ch and (p.after is None or b > p.after)]
        if not later:
            out.append((serve(w._replace(passed=True, cursor=None)), bad))
        else:
            early = variant == "pass_early" and len(later) == 1
            out.append((go(w._replace(passed=w.passed or early), "insert", page=later[0]), bad))
    elif p.pc == "insert" and p.page is not None:
        if variant == "cursor_first":
            out.append((go(w._replace(cursor=p.page), "insert2"), NONE))
        else:
            inserted, bad = _insert(w._replace(cursor=p.page), p.page, p.left_out)
            out.append((go(inserted, "read", after=p.page, page=None), bad))
    elif p.pc == "insert2" and p.page is not None:
        inserted, bad = _insert(w, p.page, p.left_out)
        out.append((go(inserted, "read", after=p.page, page=None), bad))
    return out


def _saga_steps(w: Walk) -> list[Walk]:
    """The erasure of the namespace ERASED, run only once a process serves: no process
    serves before the step passed, and the CLI runs no saga until then."""
    if not any(p.pc == "serve" for p in w.procs):
        return []
    if w.saga == "none":
        return [w._replace(saga="recorded")]
    if w.saga == "recorded":
        return [w._replace(saga="deleted", jobs=w.jobs - {ERASED})]
    if w.saga == "deleted":
        return [w._replace(saga="purged", ch=w.ch - {ERASED})]
    if w.saga == "purged":
        return [w._replace(saga="recorded" if ERASED in w.jobs else "done")]
    return []


def _walk_steps(w: Walk, variant: str | None) -> list[tuple[Walk, frozenset[str]]]:
    out = [step for me in range(PROCESSES) for step in _proc_steps(w, me, variant)]
    return out + [(n, NONE) for n in _saga_steps(w)]


def _walk_check(w: Walk, _end: bool) -> set[str]:
    broken = set()
    if all(p.pc == "serve" for p in w.procs) and KEPT not in w.carried:
        broken.add(LOST)
    if w.saga == "done" and ERASED in w.jobs:
        broken.add(ERASED_BACK)
    return broken


def explore_walk(variant: str | None) -> set[str]:
    starts = [
        Walk(
            ch=frozenset(BATCHES),
            jobs=NONE,
            carried=NONE,
            cursor=None,
            passed=False,
            lock=None,
            procs=(Proc("boot", None, None, NONE),) * PROCESSES,
            stops=1,
            unread=1,
            saga=saga,
        )
        for saga in ("none", "recorded")  # recorded: a saga left unfinished at the stop
    ]
    return _explore(starts, lambda w: _walk_steps(w, variant), _walk_check)


# The batch.

SEQS = (0, 1)
OLD_UPLOADS = ((), ("a",), ("b",), ("a", "b"), ("b", "a"))  # each seq's, oldest first


class Batch(NamedTuple):
    status: str  # what v1.4.2 left: pending, applied, failed
    old: bool  # created more than the parts' 7 days before the stop
    stored: tuple[tuple[str, ...], ...]  # code_scip_parts: each seq's contents, newest last
    elsewhere: tuple[tuple[str, ...], ...]  # parts written outside the job's part store
    carried: bool
    job: str | None  # ready, failed, done; None when there is none
    hashes: tuple[str | None, ...]  # the job's recorded hash of each seq
    uploads: tuple[str, ...]  # N's upload of each seq: "-" not chosen, todo, half, done
    retry: str  # "-" not asked, todo, done
    applied: int


def _carry(b: Batch, variant: str | None) -> Batch:
    if b.status == "applied" or (variant == "failed_by_age" and b.old):
        return b._replace(carried=True)
    newest = tuple(parts[-1] if parts else None for parts in b.stored)
    hashes = (None,) * len(SEQS) if variant == "no_parts" else newest
    job = "ready" if b.status == "pending" else "failed"
    return b._replace(carried=True, job=job, hashes=hashes)


def _land(b: Batch, seq: int, variant: str | None) -> Batch:
    if variant == "wrong_store":
        return b._replace(elsewhere=_set(b.elsewhere, seq, (*b.elsewhere[seq], "n")))
    return b._replace(stored=_set(b.stored, seq, (*b.stored[seq], "n")))


def _record(b: Batch, seq: int) -> Batch:
    return b._replace(hashes=_set(b.hashes, seq, "n"))


def _apply(b: Batch, variant: str | None) -> tuple[Batch, frozenset[str]]:
    bad = set()
    for seq in SEQS:
        held = b.stored[seq]
        if b.hashes[seq] not in held:
            bad.add(MISSED)
        elif variant == "newest" and held[-1] != b.hashes[seq]:
            bad.add(WRONG_PART)
    return b._replace(job="done", applied=b.applied + 1), frozenset(bad)


def _batch_steps(b: Batch, variant: str | None) -> list[tuple[Batch, frozenset[str]]]:
    if not b.carried:
        return [(_carry(b, variant), NONE)]  # the full stop: N serves after the step
    out: list[tuple[Batch, frozenset[str]]] = []
    for seq in SEQS:
        upload = b.uploads[seq]
        if upload in ("todo", "half"):
            # The upload's first statement creates the job when there is none.
            begun = b if b.job is not None else b._replace(job="ready", hashes=(None, None))
            lands = (upload == "todo") != (variant == "record_first")
            moved = _land(begun, seq, variant) if lands else _record(begun, seq)
            then = "half" if upload == "todo" else "done"
            out.append((moved._replace(uploads=_set(b.uploads, seq, then)), NONE))
    if b.job == "ready" and None not in b.hashes:
        out.append(_apply(b, variant))
    if b.retry == "todo":
        retried = b._replace(retry="done")
        if b.job is None:
            out.append((retried, frozenset({RETRY_LOST})))
        else:
            out.append((retried._replace(job="ready"), NONE))
    return out


def _batch_check(b: Batch, end: bool) -> set[str]:
    if not end or b.status == "applied" or (b.status == "failed" and b.retry != "done"):
        return set()
    every_part = all(b.stored[seq] or b.uploads[seq] != "-" for seq in SEQS)
    return {UNAPPLIED} if every_part and not b.applied else set()


def explore_batch(variant: str | None) -> set[str]:
    starts = []
    for stored, status, old, chosen, asked in itertools.product(
        itertools.product(OLD_UPLOADS, repeat=len(SEQS)),
        ("pending", "applied", "failed"),
        (False, True),
        itertools.product(("-", "todo"), repeat=len(SEQS)),
        ("-", "todo"),
    ):
        if status != "failed" and (old or asked != "-"):
            continue  # only a failed batch's age matters, and only it is retried
        starts.append(
            Batch(
                status=status,
                old=old,
                stored=stored,
                elsewhere=((),) * len(SEQS),
                carried=False,
                job=None,
                hashes=(None,) * len(SEQS),
                uploads=chosen,
                retry=asked,
                applied=0,
            )
        )
    return _explore(starts, lambda b: _batch_steps(b, variant), _batch_check)


def explore(variant: str | None) -> set[str]:
    return explore_walk(variant) | explore_batch(variant)


def test_the_carry_keeps_its_guarantees() -> None:
    assert explore(None) == set()


def test_each_broken_variant_breaks_its_guarantee() -> None:
    for variant, guarantee in BROKEN.items():
        assert guarantee in explore(variant), variant


if __name__ == "__main__":
    test_the_carry_keeps_its_guarantees()
    test_each_broken_variant_breaks_its_guarantee()
    print("scip carry model: the guarantees hold, and each broken variant fails")
