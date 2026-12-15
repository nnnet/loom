"""`loom reconcile` and the document vector index under the Postgres authority, on a
database of the test's own (LOOM_PG_DSN) beside the test's ClickHouse: the index's state is
in Postgres and its partitions in ClickHouse, so a restore of Postgres rewinds the state
alone.

A defect these fail on: a Postgres restore between a user erasure's `drop: pending` and
`drop: done` resets that leaves the pending one, on which the build waits for good, because
the replay does not run the user's `chunk_vectors.drop` again; a reconcile that leaves a
restored `ready` row vouching for partitions it no longer describes; and a namespace
erasure's state rows the restore brought back.
"""

from __future__ import annotations

import functools
import json
import uuid
from collections.abc import AsyncIterator
from datetime import UTC, datetime
from typing import Any

import pytest

from server.core import pg
from server.core.ch import get_client
from server.core.vectors.index import domain as vi
from server.core.vectors.index import state as index_state
from server.erasure.app import replay
from server.erasure.app.saga_steps import NAMESPACE_STEPS, USER_STEPS
from server.knowledge.app import restore_reconcile
from server.knowledge.domain.vector_index import DOCUMENT_INDEX
from server.settings import settings
from tests.integration import _vector_index
from tests.integration._pg_database import own_database
from tests.integration._resources import unique_org

pytestmark = pytest.mark.asyncio

MODEL = "idx-restore-model"
# `n` chunks of one namespace written by user u-1, ten to a document, with no index row.
_CHUNKS = (
    "INSERT INTO loom.chunks (org, namespace, source_uri, chunk_idx, content, "
    "embedding_model, embedding_dim, embedding, doc_version, agent, user_id, session_id) "
    "SELECT {org:String}, {ns:String}, concat('doc://', toString(intDiv(number, 10))), "
    "number % 10, concat('chunk ', toString(number)), {model:String}, {dim:UInt16}, "
    "arrayMap(i -> toFloat32(cityHash64(number, i) % 2000) / 1000 - 1, range({dim:UInt16})), "
    "1, 'writer', 'u-1', '-' FROM numbers({n:UInt32})"
)


@pytest.fixture
async def dsn(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[str]:
    async with own_database() as target:
        monkeypatch.setattr(settings, "pg_dsn", target)
        monkeypatch.setattr(settings, "storage_authority", "postgres")
        try:
            yield target
        finally:
            await pg.close_pool()


@pytest.fixture
async def ch() -> AsyncIterator[Any]:
    client = get_client()
    await client.connect()
    try:
        yield client
    finally:
        await client.disconnect()


@pytest.fixture
def no_waits(monkeypatch: pytest.MonkeyPatch) -> list[float]:
    """The replayed index drop without its waits for a fill and a search: nothing fills or
    searches here but the test. The seconds it was asked to wait."""
    asked: list[float] = []

    async def sleep(seconds: float) -> None:
        asked.append(seconds)

    def unslept(steps: Any) -> tuple[Any, ...]:
        return tuple(
            (n, functools.partial(step, sleep=sleep) if n == "chunk_vectors.drop" else step)
            for n, step in steps
        )

    monkeypatch.setattr(replay, "USER_STEPS", unslept(USER_STEPS))
    monkeypatch.setattr(replay, "NAMESPACE_STEPS", unslept(NAMESPACE_STEPS))
    return asked


async def _indexed(ch: Any, org: str, ns: str) -> None:
    """A namespace of 300 chunks of user u-1 whose index is `ready`, its last fill two
    hours back: no fill statement can still commit, so neither an erasure's drop nor the
    next build waits for one."""
    width = await index_state.declared_width(DOCUMENT_INDEX)
    assert width, "the index table declares no vector index"
    await ch.execute(_CHUNKS, {"org": org, "ns": ns, "model": MODEL, "dim": width, "n": 300})
    await _vector_index.set_method(org, ns)
    state = await _vector_index.build_until_ready(org, ns, model=MODEL)
    old = _vector_index.stamp(await _vector_index.store_now_ms() - 2 * 3600 * 1000)
    detail = json.dumps({**state.detail, vi.FILL_STARTED_AT: old})
    await index_state.write_build(DOCUMENT_INDEX, org, ns, vi.READY, detail=detail, actor="test")


async def _backup(org: str) -> str:
    """The restore point's copy of the org's state rows; the table that holds it."""
    table = f"public.backup_{uuid.uuid4().hex[:8]}"
    await pg.execute(
        f"CREATE TABLE {table} AS SELECT * FROM loom.chunk_vector_state WHERE org = $1", org
    )
    return table


async def _restore(org: str, table: str) -> None:
    """The org's state rows as the copy holds them, as a restore to its point leaves
    them."""
    await pg.execute("DELETE FROM loom.chunk_vector_state WHERE org = $1", org)
    await pg.execute(f"INSERT INTO loom.chunk_vector_state SELECT * FROM {table}")


def _completed(org: str, scope_type: str, scope_value: str) -> dict[str, Any]:
    """An erasure as ClickHouse's ledger lists it after the point."""
    return {
        "id": str(uuid.uuid4()),
        "org": org,
        "scope_type": scope_type,
        "scope_value": scope_value,
        "requester": "test",
        "requested_at": datetime.now(UTC),
        "completed_at": datetime.now(UTC),
    }


async def _turn(org: str, ns: str) -> str:
    """What the build's next turn of the namespace would start from."""
    state = await index_state.build_state(DOCUMENT_INDEX, org, ns)
    if state.reset_pending:
        return "waiting"
    return "begins" if state.detail.get("reset") != state.reset else state.build


async def test_a_postgres_restore_between_a_user_erasures_two_resets_builds_to_ready_again(
    dsn: str, ch: Any, no_waits: list[float]
) -> None:
    org = unique_org("idx-restore")
    await _indexed(ch, org, "docs")

    # The user's erasure, with the restore point between its two resets.
    point: list[str] = []

    async def hold(seconds: float) -> None:
        if seconds == vi.SEARCH_HOLD_SECONDS:
            point.append(await _backup(org))

    entry = _completed(org, "user_id", "u-1")
    (drop,) = [step for name, step in USER_STEPS if name == "chunk_vectors.drop"]
    assert await drop(org, "u-1", sleep=hold) == 300
    assert await _turn(org, "docs") == "begins"
    await _restore(org, point[0])
    assert await _turn(org, "docs") == "waiting"  # the pending drop is back

    assert await replay.replay(entry, "postgres", datetime.now(UTC)) == "completed"
    await restore_reconcile.reset_document_indexes()

    # The replayed step ran, its hold included, and wrote its `done` reset, which the
    # restore reset then replaced.
    assert vi.SEARCH_HOLD_SECONDS in no_waits
    state = await index_state.build_state(DOCUMENT_INDEX, org, "docs")
    assert state.reset_reason == vi.RESET_RESTORE and not state.reset_pending
    ready = await _vector_index.build_until_ready(org, "docs", model=MODEL)
    assert ready.detail["reset"] == state.reset and ready.detail["rows"] == 300


async def test_a_reconcile_resets_a_restored_ready_index_and_erases_a_namespace_again(
    dsn: str, ch: Any, no_waits: list[float]
) -> None:
    org = unique_org("idx-restore")
    await _indexed(ch, org, "kept")
    await _vector_index.set_method(org, "gone")
    point = await _backup(org)
    # After the point: the namespace erasure deletes the state of "gone".
    (delete,) = [step for name, step in NAMESPACE_STEPS if name == "pg_vector_state.delete"]
    assert await delete(org, "gone") == 1
    await _restore(org, point)
    rows = await _vector_index.state_rows(org)
    assert ("gone", vi.METHOD) in {(r["namespace"], r["slot"]) for r in rows}
    assert await _turn(org, "kept") == vi.READY

    entry = _completed(org, "namespace", "gone")
    assert await replay.replay(entry, "postgres", datetime.now(UTC)) == "completed"
    await restore_reconcile.reset_document_indexes()

    rows = await _vector_index.state_rows(org)
    assert {r["namespace"] for r in rows} == {"kept"}
    reset = next(r for r in rows if r["slot"] == vi.RESET)
    assert reset["detail"] == {"reason": vi.RESET_RESTORE}
    assert await _turn(org, "kept") == "begins"
