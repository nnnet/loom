"""A namespace's document vector index for an integration test: its method row, written
through the state module for a test that needs an index on a namespace below the size
`knowledge.vector_search_set` offers one from; the raw state rows of an org and the
clock of the store that holds them (ClickHouse's, or Postgres's under the Postgres
authority); and the build's turns for that one namespace, run in the test's process
against the test's stores. Each is called inside `tests.integration._in_process`, which
connects the client and closes the Postgres pool. `audit_due` makes the ready index's
hourly audit due at its next turn.
"""

from __future__ import annotations

import json
from typing import Any

from server.core import instances, pg
from server.core.ch import get_client
from server.core.vectors.index import build as engine
from server.core.vectors.index import domain as vi
from server.core.vectors.index import pg_state
from server.core.vectors.index import state as index_state
from server.knowledge.app import vector_index_build as build
from server.knowledge.domain.chunk_terms import TERMS, TERMS_RESET
from server.knowledge.domain.vector_index import DOCUMENT_INDEX

_SLOTS = (vi.METHOD, vi.RESET, vi.BUILD, vi.PURGE, vi.PURGE_DUE, TERMS, TERMS_RESET)
_ROWS = (
    "SELECT namespace, slot, value, detail, toUnixTimestamp64Milli(written_at) AS written_ms "
    "FROM loom.chunk_vector_state FINAL WHERE org = {org:String} ORDER BY namespace, slot"
)
_CH_NOW = "SELECT toUnixTimestamp64Milli(now64(3)) AS now_ms"
_PG_NOW = "SELECT floor(extract(epoch FROM clock_timestamp()) * 1000)::bigint AS now_ms"


async def set_method(org: str, namespace: str, value: str = vi.HNSW) -> None:
    """Write the namespace's `method` row."""
    await index_state.write_method(DOCUMENT_INDEX, org, namespace, value, actor="test")


async def state_rows(org: str) -> list[dict[str, Any]]:
    """Every state row of the org's namespaces, in the store that holds them: its
    namespace, slot, value, parsed detail and version in epoch milliseconds."""
    if index_state.in_postgres(DOCUMENT_INDEX):
        rows, _now_ms = await pg_state.read_slots(_SLOTS, org=org)
    else:
        rows = await get_client().query_all(_ROWS, {"org": org})
    return [
        {
            "namespace": str(r["namespace"]),
            "slot": str(r["slot"]),
            "value": str(r["value"]),
            "detail": r["detail"]
            if isinstance(r["detail"], dict)
            else json.loads(r["detail"] or "{}"),
            "written_ms": int(r["written_ms"]),
        }
        for r in rows
    ]


async def store_now_ms() -> int:
    """The clock of the store that holds the state, in epoch milliseconds: what a
    stamp the state module writes is."""
    if index_state.in_postgres(DOCUMENT_INDEX):
        return int(await pg.fetchval(_PG_NOW))
    row = await get_client().query_one(_CH_NOW)
    return int(row["now_ms"])


def stamp(ms: int) -> str:
    """A time as a writer stamps it in a detail (`YYYY-MM-DD HH:MM:SS.mmm`, UTC)."""
    return vi.from_epoch_ms(ms).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]


async def build_until_ready(org: str, namespace: str, *, model: str) -> vi.IndexState:
    """The build's turns for the namespace until its index is `ready`: one that begins
    and one that builds an index of this size, and a few more for a merge or a second
    catch-up walk. The test is the namespace's only writer and no search holds an
    older state, so neither the drop nor the catch-up waits."""
    ch = get_client()
    whole_after_ms, engine.whole_after_ms = engine.whole_after_ms, lambda: 0
    unread_after_ms, engine.unread_after_ms = engine.unread_after_ms, lambda: 0
    try:
        outcomes: list[str] = []
        while vi.READY not in outcomes[-1:] and len(outcomes) < 8:
            below_age_ms, below_live = await instances.read_below(ch, DOCUMENT_INDEX.migration)
            env = engine.Pass(
                plane=build.DOCUMENTS,
                model=model,
                width=await index_state.declared_width(DOCUMENT_INDEX),
                below_age_ms=below_age_ms,
                below_live=below_live,
            )
            state = await index_state.build_state(DOCUMENT_INDEX, org, namespace)
            outcomes.append(await engine.advance(state, env))
        assert outcomes[-1] == vi.READY, outcomes
        return await index_state.build_state(DOCUMENT_INDEX, org, namespace)
    finally:
        engine.whole_after_ms = whole_after_ms
        engine.unread_after_ms = unread_after_ms


async def audit_due(org: str, namespace: str) -> None:
    """Write the namespace's ready row again as it reads two hours on: its audit is due,
    and no fill statement of the build can still commit."""
    state = await index_state.build_state(DOCUMENT_INDEX, org, namespace)
    assert state.build == vi.READY
    old = stamp(await store_now_ms() - 2 * 3600 * 1000)
    await index_state.write_build(
        DOCUMENT_INDEX,
        org,
        namespace,
        vi.READY,
        detail=json.dumps({**state.detail, vi.AUDITED_AT: old, vi.FILL_STARTED_AT: old}),
        actor="test",
    )
