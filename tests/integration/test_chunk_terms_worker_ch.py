"""The worker `knowledge_chunk_terms` on a real ClickHouse: an erased user's postings
stay gone through a reset and the fill that follows it, an erasure waits out a fill
statement that read the user's chunks, the postings of chunks a build without the table
deleted leave at the check that follows its beat, two processes that sweep one namespace
at once leave each posting once, and a process stopped between a reset's delete and its
sweep fills the namespace again.

A defect these fail on: a fill that writes the postings of a chunk an erasure deleted,
an erasure step that deletes before a running fill's rows land, a check that never runs
because the last one is recent, an orphan removed without its second read, postings
stored twice under two keys, and a reset that leaves a namespace without postings.

Each test writes an org of its own and steps its own namespace, with the time each hold
waits given as the age of the state the step reads. Skips without LOOM_CH_HOST.
"""

from __future__ import annotations

import asyncio
import contextlib
import uuid
from collections import Counter
from collections.abc import Iterator
from typing import Any

import pytest

from server.core import instances
from server.core.ch import CHClient
from server.core.vectors.index import pg_state
from server.erasure.app import saga_steps
from server.erasure.app.saga_steps import USER_STEPS
from server.erasure.store import census, steps_memory
from server.knowledge.domain import chunk_terms as terms
from server.knowledge.store import chunk_terms as store
from server.knowledge.store import chunks as chunks_repo
from server.knowledge.workers import chunk_terms as worker
from tests.integration._resources import unique_org
from tests.integration.test_chunk_terms_ch import (
    _POSTINGS,
    MODEL,
    Posting,
    _erase,
    _expected,
    _postings,
    _rows,
    _settled,
    ch,  # noqa: F401 — the fixture
)

pytestmark = [pytest.mark.oldest_clickhouse, pytest.mark.usefixtures("ch_target_required")]

NS = "team"
# A beat of a process below the migration that is older than any check.
NO_OLDER_BUILD = 10**13


class _Later:
    """The process's client, answering the read of a namespace's state as the store
    that holds it would `seconds` from now: every age is that much older. ClickHouse's
    read computes the ages; Postgres's answers its clock, which `aged` moves on."""

    def __init__(self, ch: CHClient, seconds: int = 0) -> None:  # noqa: F811
        self._ch, self.seconds = ch, seconds

    def __getattr__(self, name: str) -> Any:
        return getattr(self._ch, name)

    async def query_all(self, sql: str, params: Any = None, **kw: Any) -> list[dict[str, Any]]:
        rows = await self._ch.query_all(sql, params, **kw)
        if sql != store.STATE:
            return rows
        ms = self.seconds * 1000
        return [
            {k: int(v) + ms if k.endswith("age_ms") and v is not None else v for k, v in r.items()}
            for r in rows
        ]

    @contextlib.contextmanager
    def aged(self) -> Iterator[None]:
        """Postgres's reads of the state, answered `seconds` later."""
        read_slots = pg_state.read_slots

        async def later(*args: Any, **kw: Any) -> tuple[list[dict[str, Any]], int]:
            rows, now_ms = await read_slots(*args, **kw)
            return rows, now_ms + self.seconds * 1000

        pg_state.read_slots = later  # type: ignore[assignment]
        try:
            yield
        finally:
            pg_state.read_slots = read_slots  # type: ignore[assignment]


def _run(below_age_ms: int = NO_OLDER_BUILD) -> worker.Pass:
    return worker.Pass(model=MODEL, below_age_ms=below_age_ms)


async def _state(ch: Any, org: str) -> terms.TermsState:  # noqa: F811
    return await store.state(org, NS, model=MODEL, ch=ch)


async def _step(
    ch: Any,  # noqa: F811
    org: str,
    *,
    later_s: int = 0,
    run: worker.Pass | None = None,
) -> str:
    """What one pass does for the org's namespace `later_s` seconds from now. A step
    that holds for another test's unfinished mutation of the postings table is taken
    again, for a minute at most."""
    client = ch if isinstance(ch, _Later) else _Later(ch)
    client.seconds = later_s
    with client.aged():
        for _ in range(240):
            did = await worker.advance(await _state(client, org), run or _run(), ch=client)
            if did != "held" or not await store.unfinished_mutations(ch=client):
                break
            await asyncio.sleep(0.25)
    return did


async def _stored_before_the_view(ch: CHClient, org: str) -> None:  # noqa: F811
    """Leave the namespace as one written before the view: its chunks, and no posting."""
    await steps_memory.delete_chunk_terms_by_namespace(org, NS, ch=ch)
    assert await _postings(ch, org) == Counter()


async def _residue(ch: CHClient, org: str) -> tuple[int, int]:  # noqa: F811
    """What the census counts for alice in the postings and in the chunks."""
    found = await census.table_residue(org, "user_id", "alice", ch=ch, spellings=["alice"])
    return int(found["loom.chunk_terms"]), int(found["loom.chunks"])


ALICE = ["alpha private note", "second private note"]
BOB = ["beta note"]
GUIDE = ["shared guide text"]


async def _team(ch: CHClient, org: str) -> Counter[Posting]:  # noqa: F811
    """A namespace with two chunks of alice, one of bob and a shared one; the postings
    of the chunks that are not alice's."""
    await chunks_repo.insert_chunks(_rows(org, NS, "notes/alice", ALICE, user_id="alice"), ch=ch)
    await chunks_repo.insert_chunks(_rows(org, NS, "notes/bob", BOB, user_id="bob"), ch=ch)
    await chunks_repo.insert_chunks(_rows(org, NS, "guide", GUIDE), ch=ch)
    return _expected(NS, "notes/bob", 1, BOB) + _expected(NS, "guide", 1, GUIDE)


@pytest.mark.destructive
async def test_erase_a_user_then_reset_and_refill_leaves_a_zero_census(
    ch: CHClient,  # noqa: F811
) -> None:
    """After a user's erasure, a reset deletes the namespace's postings and the sweep
    writes them again from loom.chunks: the other writers' come back and the user's do
    not, and the census counts none. Fails when the fill reads a chunk of the user the
    erasure left stored, or when a reset leaves the namespace without the postings of
    the chunks that stay."""
    org = unique_org("fill-reset")
    kept = await _team(ch, org)
    assert await _step(ch, org) == "complete"
    assert await _erase(USER_STEPS, org, "alice") == 2
    assert await _postings(ch, org) == kept

    await store.request_terms_reset(org, NS, actor="test", ch=ch)
    assert await _step(ch, org) == "reset"
    assert await _postings(ch, org) == kept  # the row says `filling`; nothing is deleted yet
    assert await _step(ch, org, later_s=terms.RESET_HOLD_SECONDS) == "filled"
    assert await _postings(ch, org) == kept
    assert await _residue(ch, org) == (0, 0)
    assert await _step(ch, org, later_s=terms.COMPLETE_HOLD_SECONDS) == "complete"
    state = await _state(ch, org)
    assert (state.value, state.detail["reset"]) == (terms.COMPLETE, state.reset)
    assert await _postings(ch, org) == kept


class _FillHeld:
    """The process's client, sending a fill statement's rows to `table` and not to the
    postings: the statement has read its chunks, and its rows are still to land."""

    def __init__(self, ch: CHClient, table: str) -> None:  # noqa: F811
        self._ch, self.table = ch, table

    def __getattr__(self, name: str) -> Any:
        return getattr(self._ch, name)

    async def execute(self, sql: str, params: Any = None, **kw: Any) -> Any:
        if sql == store.FILL:
            sql = sql.replace("INSERT INTO loom.chunk_terms ", f"INSERT INTO {self.table} ", 1)
        return await self._ch.execute(sql, params, **kw)


@pytest.mark.destructive
async def test_an_erasure_during_a_fill_batch_leaves_no_posting(
    ch: CHClient,  # noqa: F811
) -> None:
    """A fill statement reads the user's chunks, the chunk step of the user's erasure
    ends, and the statement's rows land after it. The postings step finds the fill's
    start in the `terms` row and waits out the fence, so the rows land inside its wait
    and its delete removes them. Fails when the step deletes at once: the user's
    postings land after its delete and the census counts them."""
    org = unique_org("fill-fence")
    kept = await _team(ch, org)
    await _stored_before_the_view(ch, org)
    # The name is the test's own; a table name binds no parameter.
    held = f"loom.chunk_terms_held_{uuid.uuid4().hex[:12]}"
    await ch.execute(f"CREATE TABLE {held} AS loom.chunk_terms ENGINE = Memory")
    slept: list[float] = []

    async def land() -> None:
        await ch.execute(f"INSERT INTO loom.chunk_terms SELECT * FROM {held}")

    async def sleep(seconds: float) -> None:
        slept.append(seconds)
        await land()  # the fill's rows land while the step waits

    try:
        assert await _step(_Later(_FillHeld(ch, held)), org) == "filled"  # type: ignore[arg-type]
        assert await _postings(ch, org) == Counter()
        await dict(USER_STEPS)["chunks.supersede"](org, "alice")
        erased = await saga_steps._step_erase_chunk_terms_by_user(org, "alice", sleep=sleep)
        if not slept:
            await land()  # a step that did not wait: the rows land after its delete
    finally:
        await ch.execute(f"DROP TABLE IF EXISTS {held}")
    assert await _postings(ch, org) == kept
    assert await _residue(ch, org) == (0, 0)
    assert erased == 2
    [waited] = slept
    assert terms.FENCE_SECONDS - 60 <= waited <= terms.FENCE_SECONDS


_VERSION_ID = f"SELECT {terms.version_id_sql('{ns:String}', '{uri:String}', '{v:UInt64}')} AS id"


@pytest.mark.destructive
async def test_postings_of_a_delete_by_a_build_without_the_table_are_removed_at_the_next_check(
    ch: CHClient,  # noqa: F811
) -> None:
    """A build that predates the table deletes a version's chunks and no posting. The
    namespace's last check is seconds old, so nothing asks for one until that build
    beats; then the check reads the version without a chunk, and the read after it,
    `ORPHAN_CONFIRM_SECONDS` later, removes its postings and no other. Fails when the
    check waits for its hour, when one read deletes, or when the delete reaches a
    version that holds chunks."""
    org = unique_org("fill-older-build")
    kept = await _team(ch, org)
    stored = kept + _expected(NS, "notes/alice", 1, ALICE)
    assert await _step(ch, org) == "complete"
    await ch.execute(
        "DELETE FROM loom.chunks WHERE org = {org:String} AND namespace = {ns:String} "
        "AND source_uri = 'notes/alice' SETTINGS lightweight_deletes_sync = 2",
        params={"org": org, "ns": NS},
    )
    assert await _step(ch, org) == "idle"
    assert await _postings(ch, org) == stored

    # the older build beat after the last check
    assert await _step(ch, org, run=_run(below_age_ms=0)) == "complete"
    row = await ch.query_one(_VERSION_ID, {"ns": NS, "uri": "notes/alice", "v": 1})
    assert row is not None
    assert (await _state(ch, org)).suspects() == [int(row["id"])]
    assert await _postings(ch, org) == stored  # one read deletes nothing
    assert await _step(ch, org, later_s=terms.ORPHAN_CONFIRM_SECONDS - 60) == "idle"

    for _ in range(240):  # the second read waits for another test's unfinished mutation
        assert await _step(ch, org, later_s=terms.ORPHAN_CONFIRM_SECONDS) == "orphans"
        if await _settled(ch, org, kept) == kept:
            break
    assert await _postings(ch, org) == kept
    # The age of the newest beat below the migration, as a pass reads it.
    below_age_ms, live = await instances.read_below(ch, terms.MIGRATION)
    assert below_age_ms >= 0 and live in (True, False)


_FINAL = _POSTINGS.replace("FROM loom.chunk_terms", "FROM loom.chunk_terms FINAL")


@pytest.mark.destructive
async def test_two_workers_at_once_leave_one_posting_per_term(ch: CHClient) -> None:  # noqa: F811
    """Two processes sweep one namespace from the same state at once. Each posting is
    stored under one key whichever process wrote it, so a read of the merged rows holds
    each once, and the namespace is complete once a later sweep finds nothing to write.
    A process that read the namespace before either fill and finds nothing left to write
    does not call it complete inside the hold of their fills. Fails when a fill's rows
    depend on the process that wrote them (a ranking would count a term twice), or when
    `complete` is decided from the state a pass read before its sweep."""
    org = unique_org("fill-twice")
    kept = await _team(ch, org)
    stored = kept + _expected(NS, "notes/alice", 1, ALICE)
    await _stored_before_the_view(ch, org)
    state = await _state(ch, org)

    did = await asyncio.gather(
        worker.advance(state, _run(), ch=ch), worker.advance(state, _run(), ch=ch)
    )
    assert set(did) <= {"filled", "settling"} and "filled" in did
    # a third, which read the same state: nothing is left to write, and a fill is recent
    assert await worker.advance(state, _run(), ch=ch) == "settling"
    assert (await _state(ch, org)).value == terms.FILLING
    rows = await ch.query_all(_FINAL, params={"org": org})
    merged = Counter(
        (
            str(r["namespace"]),
            str(r["uri"]),
            int(r["version"]),
            int(r["chunk_idx"]),
            str(r["term"]),
            int(r["term_count"]),
        )
        for r in rows
    )
    assert merged == stored
    assert await _step(ch, org, later_s=terms.COMPLETE_HOLD_SECONDS) == "complete"
    assert set((await _postings(ch, org)).elements()) == set(stored.elements())


class _StoppedAfterDelete:
    """The process's client, stopping at the first `terms` row it is asked to write
    once a delete of postings went through it: a process that ended between a reset's
    delete and its sweep. Under the Postgres authority the row is `pg_state`'s write,
    which `stopping` stops the same way."""

    def __init__(self, ch: CHClient) -> None:  # noqa: F811
        self._ch, self.deleted = ch, False

    def __getattr__(self, name: str) -> Any:
        return getattr(self._ch, name)

    async def execute(self, sql: str, params: Any = None, **kw: Any) -> Any:
        if self.deleted and sql == store.WRITE_TERMS:
            raise ConnectionError("the process stopped here")
        self.deleted = self.deleted or "DELETE FROM loom.chunk_terms" in sql
        return await self._ch.execute(sql, params, **kw)

    @contextlib.contextmanager
    def stopping(self) -> Iterator[None]:
        write = pg_state.write_terms

        async def stopped(*args: Any, **kw: Any) -> None:
            if self.deleted:
                raise ConnectionError("the process stopped here")
            await write(*args, **kw)

        pg_state.write_terms = stopped  # type: ignore[assignment]
        try:
            yield
        finally:
            pg_state.write_terms = write  # type: ignore[assignment]


@pytest.mark.destructive
async def test_a_worker_killed_between_the_reset_s_delete_and_the_walk_refills(
    ch: CHClient,  # noqa: F811
) -> None:
    """A process deletes a namespace's postings for a reset and stops before it writes
    the row that starts the sweep. The row still asks for the delete, so the next pass
    deletes again, which removes nothing, and fills the namespace. Fails when the state
    moves on before the delete (a stop would leave postings the reset asked to
    remove), or when the next pass reads the namespace as filled and leaves it empty."""
    org = unique_org("fill-killed")
    stored = await _team(ch, org) + _expected(NS, "notes/alice", 1, ALICE)
    assert await _step(ch, org) == "complete"
    await store.request_terms_reset(org, NS, actor="test", ch=ch)
    assert await _step(ch, org) == "reset"

    stopping = _StoppedAfterDelete(ch)
    stopped = _Later(stopping)  # type: ignore[arg-type]
    with stopping.stopping(), pytest.raises(ConnectionError):
        await _step(stopped, org, later_s=terms.RESET_HOLD_SECONDS)
    assert await _postings(ch, org) == Counter()
    state = await _state(ch, org)
    assert (state.value, state.detail["phase"]) == (terms.FILLING, terms.PHASE_RESET)

    assert await _step(ch, org, later_s=terms.RESET_HOLD_SECONDS) == "filled"
    assert await _postings(ch, org) == stored
    assert await _step(ch, org, later_s=terms.COMPLETE_HOLD_SECONDS) == "complete"
