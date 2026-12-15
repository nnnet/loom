"""The erasure step of loom.chunk_vectors on a real ClickHouse, through the server's
client: a scope's partitions are found by their ids and dropped, a neighbour's stay,
and the residue census counts what is left.

A defect these fail on: a drop that reaches another namespace or org, a partition
addressed by a name instead of its id, a user erasure that leaves a namespace holding
the user's vectors, a drop ClickHouse refuses above its size limit, and the index rows
of a write an erasure overtook left in a namespace that has no index.
"""

from __future__ import annotations

import json
import re
from typing import Any

import pytest

from server.core import pg
from server.core.ch import get_client
from server.core.ch_errors import error_code
from server.core.vectors.index import state as index_state
from server.core.vectors.index.domain import (
    DROP_PENDING,
    FILL_STARTED_AT,
    RESET_ERASURE,
    SEARCH_HOLD_SECONDS,
)
from server.erasure.app import saga_steps
from server.erasure.store import census, steps_pg
from server.erasure.store import steps_index_vectors as steps
from server.erasure.store import steps_ledgers as ledger_steps
from server.knowledge.app import chunk_writes
from server.knowledge.domain.vector_index import DOCUMENT_INDEX
from tests.integration import _in_process, _vector_index
from tests.integration._chunk_vectors import COUNT_BY_NAMESPACE_AND_USER, INSERT_VECTORS, vectors
from tests.integration._resources import unique_org

TABLE_OR_PARTITION_SIZE_EXCEEDS_MAX_DROP_SIZE_LIMIT = 359


@pytest.fixture(autouse=True)
async def _stores_connected():
    async with _in_process.stores():
        yield


async def _fill(org: str, namespace: str, user_id: str, n: int, model: str = "m") -> None:
    await get_client().execute(INSERT_VECTORS, vectors(org, namespace, user_id, n, model))


def _recorder() -> tuple[list[float], Any]:
    """A stand-in for a step's sleep, and the seconds each call of it was asked for."""
    slept: list[float] = []

    async def sleep(seconds: float) -> None:
        slept.append(seconds)

    return slept, sleep


async def _held(org: str) -> dict[tuple[str, str], int]:
    rows = await get_client().query_all(COUNT_BY_NAMESPACE_AND_USER, {"org": org})
    return {(str(r["namespace"]), str(r["user_id"])): int(r["n"]) for r in rows}


_PENDING = {"drop": "pending", "reason": "erasure"}
_DONE = {"drop": "done", "reason": "erasure"}


async def _methods(org: str, namespaces: list[str]) -> None:
    for namespace in namespaces:
        await _vector_index.set_method(org, namespace)


async def _build_filling(org: str, namespace: str, ago: int) -> None:
    """A build row whose last fill statement started `ago` seconds before now, by the
    clock of the store that holds it."""
    started = _vector_index.stamp(await _vector_index.store_now_ms() - ago * 1000)
    await index_state.write_build(
        DOCUMENT_INDEX,
        org,
        namespace,
        "building",
        detail=json.dumps({FILL_STARTED_AT: started}),
        actor="test",
    )


async def _state(org: str, slot: str = "") -> dict[tuple[str, str], dict[str, Any]]:
    """The `detail` of the newest row of each slot of the org's namespaces."""
    rows = await _vector_index.state_rows(org)
    return {(r["namespace"], r["slot"]): r["detail"] for r in rows if not slot or r["slot"] == slot}


async def _written(org: str) -> dict[tuple[str, str], int]:
    rows = await _vector_index.state_rows(org)
    return {(r["namespace"], r["slot"]): r["written_ms"] for r in rows}


async def _partitions(org: str) -> dict[tuple[str, str], str]:
    rows = await get_client().query_all(
        "SELECT namespace, embedding_model, any(_partition_id) AS id, uniqExact(_partition_id) AS n "
        "FROM loom.chunk_vectors WHERE org = {org:String} GROUP BY namespace, embedding_model",
        {"org": org},
    )
    assert all(int(r["n"]) == 1 for r in rows)  # one partition per (org, namespace, model)
    return {(str(r["namespace"]), str(r["embedding_model"])): str(r["id"]) for r in rows}


async def test_a_namespace_erasure_drops_its_partitions_and_no_other() -> None:
    org, other_org = unique_org("idx-ns"), unique_org("idx-ns-other")
    await _fill(org, "team", "alice", 3)
    await _fill(org, "team", "bob", 2, model="m2")  # a second model: a second partition
    await _fill(org, "kept", "alice", 4)
    await _fill(other_org, "team", "alice", 1)  # the same namespace name in another org
    before = await census.table_residue(org, "namespace", "team")
    assert before["loom.chunk_vectors"] == 5

    assert await steps.drop_partitions_by_namespace(org, "team") == 5

    assert await _held(org) == {("kept", "alice"): 4}
    assert await _held(other_org) == {("team", "alice"): 1}
    after = await census.table_residue(org, "namespace", "team")
    assert after["loom.chunk_vectors"] == 0
    kept = await census.table_residue(org, "namespace", "kept")
    assert kept["loom.chunk_vectors"] == 4
    # run again, as a resumed saga does: nothing in scope, nothing dropped
    assert await steps.drop_partitions_by_namespace(org, "team") == 0
    assert await _held(org) == {("kept", "alice"): 4}


async def test_a_namespace_list_erasure_drops_each_listed_namespace() -> None:
    org = unique_org("idx-list")
    for namespace in ("a", "b", "kept"):
        await _fill(org, namespace, "-", 2)
    assert await steps.drop_partitions_by_namespace(org, ["a", "b"]) == 4
    assert await _held(org) == {("kept", "-"): 2}
    listed = await census.table_residue(org, "namespace", ["a", "b"])
    assert listed["loom.chunk_vectors"] == 0


async def test_a_user_erasure_drops_every_namespace_that_holds_the_user() -> None:
    """The whole index of a namespace that holds a row of the user leaves, another
    user's rows of it included; a namespace without the user keeps its index."""
    org, other_org = unique_org("idx-user"), unique_org("idx-user-other")
    await _fill(org, "shared", "alice", 3)
    await _fill(org, "shared", "bob", 2)
    await _fill(org, "alices", "alice", 1)
    await _fill(org, "bobs", "bob", 4)
    await _fill(other_org, "shared", "alice", 1)  # the same user id in another org

    slept, sleep = _recorder()
    assert await saga_steps._step_drop_chunk_vectors_by_user(org, "alice", sleep=sleep) == 6

    assert await _held(org) == {("bobs", "bob"): 4}
    assert await _held(other_org) == {("shared", "alice"): 1}
    # each dropped namespace was asked to build its index again, and the newest
    # request says the drop is done; no build filled, so the step waited only for
    # the searches that may still read the index
    assert await _state(org) == {("alices", "reset"): _DONE, ("shared", "reset"): _DONE}
    assert await _state(other_org) == {}
    assert slept == [SEARCH_HOLD_SECONDS]
    # run again, as a resumed saga does: nothing in scope, nothing dropped or written
    written = await _written(org)
    assert await saga_steps._step_drop_chunk_vectors_by_user(org, "alice", sleep=sleep) == 0
    assert await _written(org) == written and slept == [SEARCH_HOLD_SECONDS]


async def test_a_resumed_user_erasure_finishes_a_drop_it_had_announced() -> None:
    """A saga that stopped after its first reset finds no row of the user once the
    partitions are gone; the namespace still marked as waiting for its drop is dropped
    and gets the second reset."""
    org = unique_org("idx-resume")
    await _fill(org, "shared", "bob", 2)  # the user's own rows left with an earlier drop
    await _fill(org, "bobs", "bob", 1)
    await index_state.request_reset(
        DOCUMENT_INDEX, org, ["shared"], RESET_ERASURE, actor="process:erasure", drop=DROP_PENDING
    )
    assert await _state(org) == {("shared", "reset"): _PENDING}

    _slept, sleep = _recorder()
    assert await saga_steps._step_drop_chunk_vectors_by_user(org, "alice", sleep=sleep) == 2

    assert await _held(org) == {("bobs", "bob"): 1}
    assert await _state(org) == {("shared", "reset"): _DONE}


async def test_the_drop_waits_what_is_left_of_a_fill_that_started_80_seconds_ago() -> None:
    """The wait is read from the build row on ClickHouse's clock: a fill statement may
    run 120 s, so one that started 80 s ago can commit for 40 s more. The step waits
    it out once, before it reads which namespaces hold the user, with no reset
    written. Its other wait, between the first reset and the drop, is for the searches
    that may still read the index."""
    org = unique_org("idx-wait")
    await _fill(org, "team", "alice", 2)
    await _build_filling(org, "team", 80)

    slept: list[float] = []
    resets: list[dict[Any, Any]] = []

    async def sleep(seconds: float) -> None:
        # the partitions are still there
        assert await _held(org) == {("team", "alice"): 2}
        resets.append(await _state(org, "reset"))
        slept.append(seconds)

    assert await saga_steps._step_drop_chunk_vectors_by_user(org, "alice", sleep=sleep) == 2
    assert len(slept) == 2 and 30.0 <= slept[0] <= 40.0 and slept[1] == SEARCH_HOLD_SECONDS
    assert resets == [{}, {("team", "reset"): _PENDING}]
    assert await _held(org) == {}
    assert await _state(org, "reset") == {("team", "reset"): _DONE}


@pytest.mark.skipif(pg.enabled(), reason="the ClickHouse authority's state; Postgres's below")
async def test_a_namespace_erasure_deletes_its_index_state_and_no_other() -> None:
    org, other_org = unique_org("idx-state"), unique_org("idx-state-other")
    for o, namespaces in ((org, ["team", "kept"]), (other_org, ["team"])):
        await _methods(o, namespaces)
        await index_state.request_reset(DOCUMENT_INDEX, o, namespaces, "reembed", actor="test")
    await _fill(org, "team", "alice", 3)
    await _fill(org, "kept", "alice", 1)

    slept: list[float] = []
    assert await saga_steps._step_drop_chunk_vectors_by_ns(org, "team", sleep=slept.append) == 3

    assert await _held(org) == {("kept", "alice"): 1}
    assert set(await _state(org)) == {("kept", "method"), ("kept", "reset")}
    assert set(await _state(other_org)) == {("team", "method"), ("team", "reset")}
    assert slept == []
    # the namespace's method is set again later: the new row is read
    await _methods(org, ["team"])
    assert ("team", "method") in await _state(org)
    # run again, as a resumed saga does
    await steps.drop_partitions_by_namespace(org, "team")
    assert await ledger_steps.delete_index_state_by_namespace(org, "team") == 1
    assert await ledger_steps.delete_index_state_by_namespace(org, ["team", "gone"]) == 0


# A state row a ClickHouse-only deployment left in the ClickHouse table.
_LEFT_IN_CLICKHOUSE = (
    "INSERT INTO loom.chunk_vector_state (org, namespace, slot, value, actor, written_at) "
    "SELECT {org:String}, {ns:String}, 'method', 'hnsw', 'test', now64(3)"
)
_HELD_IN_CLICKHOUSE = (
    "SELECT namespace, slot FROM loom.chunk_vector_state FINAL WHERE org = {org:String} "
    "ORDER BY namespace, slot"
)


@pytest.mark.skipif(not pg.enabled(), reason="the Postgres authority's state")
async def test_a_namespace_erasure_deletes_its_index_state_in_both_stores() -> None:
    """Under the Postgres authority the index step drops the partitions and deletes the
    rows left in the ClickHouse table, and the Postgres step after it deletes the
    namespace's state in Postgres; no other namespace's or org's row of either goes."""
    org, other_org = unique_org("idx-state-pg"), unique_org("idx-state-pg-other")
    for o, namespaces in ((org, ["team", "kept"]), (other_org, ["team"])):
        await _methods(o, namespaces)
        await index_state.request_reset(DOCUMENT_INDEX, o, namespaces, "reembed", actor="test")
        for namespace in namespaces:
            await get_client().execute(_LEFT_IN_CLICKHOUSE, {"org": o, "ns": namespace})
    await _fill(org, "team", "alice", 3)
    await _fill(org, "kept", "alice", 1)

    slept: list[float] = []
    assert await saga_steps._step_drop_chunk_vectors_by_ns(org, "team", sleep=slept.append) == 3
    left = await get_client().query_all(_HELD_IN_CLICKHOUSE, {"org": org})
    assert [(r["namespace"], r["slot"]) for r in left] == [("kept", "method")]
    # the ClickHouse step leaves Postgres's state to the Postgres step
    assert set(await _state(org)) == {
        ("kept", "method"),
        ("kept", "reset"),
        ("team", "method"),
        ("team", "reset"),
    }
    assert await steps_pg.delete_pg_vector_state_by_namespace(org, "team") == 2

    assert await _held(org) == {("kept", "alice"): 1}
    assert set(await _state(org)) == {("kept", "method"), ("kept", "reset")}
    assert set(await _state(other_org)) == {("team", "method"), ("team", "reset")}
    other = await get_client().query_all(_HELD_IN_CLICKHOUSE, {"org": other_org})
    assert [(r["namespace"], r["slot"]) for r in other] == [("team", "method")]
    assert slept == []
    # run again, as a resumed saga does: nothing left in either store
    assert await ledger_steps.delete_index_state_by_namespace(org, "team") == 0
    assert await steps_pg.delete_pg_vector_state_by_namespace(org, ["team", "gone"]) == 0


async def test_a_write_an_erasure_overtook_empties_a_namespace_that_has_no_index() -> None:
    """The index rows such a write put in first: a namespace with no method row loses
    its partitions, since no build would empty them, and a namespace whose method is
    `hnsw` keeps its rows and is asked to build its index again."""
    org, other_org = unique_org("idx-raced"), unique_org("idx-raced-other")
    await _methods(org, ["indexed"])
    for namespace in ("erased", "indexed"):
        await _fill(org, namespace, "alice", 2)
    await _fill(other_org, "erased", "alice", 1)  # the same namespace name in another org

    await chunk_writes.reset_after_erasure(org, "erased")
    await chunk_writes.reset_after_erasure(org, "indexed")

    assert await _held(org) == {("indexed", "alice"): 2}
    assert await _held(other_org) == {("erased", "alice"): 1}
    assert await _state(org, "reset") == {("indexed", "reset"): {"reason": "erasure"}}
    assert await _state(other_org) == {}


async def test_a_partition_id_is_a_hash_whatever_the_names_hold() -> None:
    """Quotes, slashes, a backslash and other scripts in an org or namespace name never
    reach a statement: the partition is found under the bound predicate and addressed by
    an id that is a hash of the tuple."""
    tail = unique_org("idx-odd").removeprefix("it-idx-odd-")
    org = f"o'rg\"/../\\{tail}-é漢字 ;--"
    odd = 'n\'s "quoted"/../\\x-é漢字 ; DROP TABLE loom.chunks --'
    near = odd.replace("'", "")  # differs by one quote
    try:
        await _fill(org, odd, "u'ser", 2)
        await _fill(org, near, "u'ser", 3)
        ids = await _partitions(org)
        assert set(ids) == {(odd, "m"), (near, "m")}
        assert all(re.fullmatch(r"[0-9a-f]{32}", pid) for pid in ids.values()), ids
        assert len(set(ids.values())) == 2

        assert await steps.drop_partitions_by_namespace(org, odd) == 2
        assert await _held(org) == {(near, "u'ser"): 3}
    finally:
        # The org is not one the session purge knows: its own step removes what is left.
        await steps.drop_partitions_by_namespace(org, [odd, near])
    assert await _held(org) == {}


class _OneByteLimit:
    """The server's client with a partition drop limit of one byte on every statement
    it sends, as a server configured with `max_partition_size_to_drop = 1` applies it."""

    limit = {"max_partition_size_to_drop": 1}

    async def query_all(self, sql: str, params: Any = None) -> list[dict[str, Any]]:
        return await get_client().query_all(sql, params)

    async def execute(self, sql: str, params: Any = None) -> None:
        await get_client().execute(sql, params, settings=self.limit)


async def test_the_drop_passes_a_one_byte_partition_size_limit() -> None:
    """Under a one-byte limit ClickHouse refuses a plain drop of the partition; the
    step's statement lifts the limit for itself and the erasure needs no operator."""
    org = unique_org("idx-limit")
    await _fill(org, "big", "alice", 8)
    ((_, partition_id),) = (await _partitions(org)).items()
    with pytest.raises(Exception) as refused:  # the driver's error, told by its code
        await get_client().execute(
            "ALTER TABLE loom.chunk_vectors DROP PARTITION ID {partition_id:String}",
            {"partition_id": partition_id},
            settings=_OneByteLimit.limit,
        )
    assert error_code(refused.value) == TABLE_OR_PARTITION_SIZE_EXCEEDS_MAX_DROP_SIZE_LIMIT
    assert await _held(org) == {("big", "alice"): 8}

    assert await steps.drop_partitions_by_namespace(org, "big", ch=_OneByteLimit()) == 8
    assert await _held(org) == {}
