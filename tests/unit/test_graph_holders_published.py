"""The graph fences. A fence on named values (`versions_held`, `edge_holders`) reads the
heads of the storage authority: under Postgres `memory_current`, current at the last
commit, so it reads at once and sends ClickHouse nothing. The reads that join rows to
their triple links read `loom.memory`: under the Postgres authority, where a write answers
at its commit, a fence in that write's request reads once its publication has landed, so
the write is not judged to have lost its value before its publication, and that write's entity
projection inserts its edges only after the same wait. No other wait."""

from __future__ import annotations

import asyncio
import itertools
import time
from datetime import timedelta
from functools import partial
from typing import Any, NamedTuple

import pytest

from server.core import pg
from server.core.datetimes import naive_utc_now
from server.memory.app import graph_holders
from server.memory.domain import triples_follow_rows as tfr
from server.memory.store import pg_memory, pg_publish
from tests.unit import clickhouse_local

_TRIPLE: tfr.Triple = ("alice", "meet", "bob")
_MID = "00000000-0000-0000-0000-000000000001"
_SHA = "a" * 64
# A day either side of now, as `loom.memory` and the heads write a time.
_PAST, _FUTURE = (
    (naive_utc_now() + timedelta(days=d)).strftime("%Y-%m-%d %H:%M:%S") for d in (-1, 1)
)


class _CH:
    def __init__(self, order: list[str]) -> None:
        self.order = order

    async def query_all(self, sql: str, params: Any = None) -> list[dict[str, Any]]:
        self.order.append("read")
        return []


_JOINS = [
    lambda ch: graph_holders.live_holders("o", "n", [_TRIPLE], ch=ch),
    lambda ch: graph_holders.held_by_unlinked_rows("o", "n", [_TRIPLE], ch=ch),
]
_JOIN_IDS = ["live_holders", "held_by_unlinked_rows"]


_SEQS = [("o", "n", 1)]


class _Owed:
    """`pg_memory.owing` as a writer's wait reads it: its deliveries owe their targets
    until `landed`."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self.landed = False

        async def owing(seqs: Any, owed: int) -> bool:
            return not self.landed

        monkeypatch.setattr(pg_memory, "owing", owing)
        monkeypatch.setattr(pg_publish, "POLL_S", 0.001)

    def answered_at_commit(self, lease_s: float = 30) -> None:
        """A write of this task that answered at its commit, its lease `lease_s` long."""
        pg_publish._own_write.set((_SEQS, time.monotonic() + lease_s))


@pytest.fixture
def owed(monkeypatch: pytest.MonkeyPatch) -> _Owed:
    return _Owed(monkeypatch)


@pytest.mark.parametrize("read", _JOINS, ids=_JOIN_IDS)
async def test_a_fence_reads_once_its_writes_publication_lands(read: Any, owed: _Owed) -> None:
    order: list[str] = []
    owed.answered_at_commit()
    fence = asyncio.ensure_future(read(_CH(order)))
    await asyncio.sleep(0.02)
    assert order == []
    owed.landed = True
    await fence
    assert order and set(order) == {"read"}


@pytest.mark.parametrize("read", _JOINS, ids=_JOIN_IDS)
async def test_a_fence_with_no_write_of_its_own_pending_reads_at_once(read: Any) -> None:
    order: list[str] = []
    await read(_CH(order))
    assert order and set(order) == {"read"}


async def test_a_fence_waits_no_longer_than_its_writes_lease(owed: _Owed) -> None:
    """A publication that has not landed by its lease's end is left to the lanes: the
    fence then reads what ClickHouse holds, as on a write whose publication is pending."""
    order: list[str] = []
    owed.answered_at_commit(lease_s=0.01)
    assert await graph_holders.held_by_unlinked_rows("o", "n", [_TRIPLE], ch=_CH(order)) == set()
    assert order == ["read"]


async def test_a_write_handed_off_holds_its_fences_until_its_publication_lands(
    owed: _Owed,
) -> None:
    """The real path: a write published without waiting records itself for its request,
    and a fence awaited in that task, or in a task it schedules, reads only once the
    lanes have landed it."""
    committed = pg_memory.Committed(
        rows=[], audits=[], seqs=list(_SEQS), targets=[3], deadline=time.monotonic() + 30
    )
    await pg_publish.publish(committed, wait=False)
    order: list[str] = []
    scheduled = asyncio.get_running_loop().create_task(
        graph_holders.held_by_unlinked_rows("o", "n", [_TRIPLE], ch=_CH(order))
    )
    await asyncio.sleep(0.02)
    assert order == []
    asyncio.get_running_loop().call_later(0.01, setattr, owed, "landed", True)
    # In the very task that published it.
    await graph_holders.held_by_unlinked_rows("o", "n", [_TRIPLE], ch=_CH(order))
    await scheduled
    assert order == ["read", "read"]


def _head(**fields: Any) -> dict[str, Any]:
    head = {
        "memory_id": _MID,
        "content_sha256": _SHA,
        "status": "active",
        "tombstoned_at": None,
        "expires_at": None,
        "valid_to": None,
        "sensitivity": "",
        "entities": [],
    }
    return head | fields


class _NoCH:
    async def query_all(self, sql: str, params: Any = None) -> list[dict[str, Any]]:
        raise AssertionError(f"a fence on named values read ClickHouse: {sql}")


class _PgHeads(NamedTuple):
    heads: list[dict[str, Any]]
    calls: list[Any]


@pytest.fixture
def pg_heads(monkeypatch: pytest.MonkeyPatch) -> _PgHeads:
    """Under the Postgres authority, the heads `heads_at_values` answers, and the calls
    it took."""
    monkeypatch.setattr(pg, "enabled", lambda: True)
    calls: list[Any] = []
    heads: list[dict[str, Any]] = []

    async def heads_at_values(org: str, namespace: str, versions: Any, *, key: Any = None):
        calls.append((org, namespace, list(versions), key))
        return heads

    monkeypatch.setattr(pg_memory, "heads_at_values", heads_at_values)
    return _PgHeads(heads, calls)


async def test_under_postgres_a_fence_on_named_values_reads_the_heads_at_once(
    pg_heads: _PgHeads, owed: _Owed
) -> None:
    """No ClickHouse statement and no wait for the request's own publication: the head
    is current at its commit."""
    heads, calls = pg_heads
    heads.append(_head())
    owed.answered_at_commit()
    key = ("a", "u", "s", "k")
    # A fence that waited for `never` would time out here instead of after its lease.
    versions = graph_holders.versions_held("o", "n", [(_MID, _SHA)], ch=_NoCH(), key=key)
    held = await asyncio.wait_for(versions, timeout=1)
    assert held == {(_MID, _SHA)}
    holders = graph_holders.edge_holders("o", "n", [(_MID, _SHA)], ch=_NoCH())
    edges = await asyncio.wait_for(holders, timeout=1)
    assert edges == {(_MID, _SHA): ("", set())}
    assert calls == [("o", "n", [(_MID, _SHA)], key), ("o", "n", [(_MID, _SHA)], None)]


async def _project_write(
    monkeypatch: pytest.MonkeyPatch, inserted: list[str], *, answered_at_commit: bool = True
) -> None:
    """A write's entity projection, its edge insert recorded and its fences read from the
    Postgres heads; by default a first write's, which answered at its commit."""
    from server.memory.api.models_crud import MemorySetInput
    from server.memory.app import edge_links, projections, set_commit

    async def write_entity_edges(*_: Any, **__: Any) -> None:
        inserted.append("edges")

    def failed(msg: str, *args: Any) -> None:
        raise AssertionError(msg % args)

    real = edge_links.project_memory_set_entities
    monkeypatch.setattr(edge_links, "project_memory_set_entities", partial(real, ch=_NoCH()))
    monkeypatch.setattr(projections, "write_entity_edges", write_entity_edges)
    # The projection fails open: a fence that read ClickHouse fails the test instead.
    monkeypatch.setattr(set_commit.log, "warning", failed)
    write = MemorySetInput(org="o", namespace="n", agent="a", memory_key="k", value="v")
    await set_commit._project_set_entities_fail_open(
        write,
        memory_id=_MID,
        ents=["alice", "bob"],
        content_sha256=_SHA,
        answered_at_commit=answered_at_commit,
    )


async def test_a_first_writes_edges_go_in_once_its_publication_lands(
    pg_heads: _PgHeads, monkeypatch: pytest.MonkeyPatch, owed: _Owed
) -> None:
    """Another row's edge close judges a pair by the rows in `loom.memory`: edges inserted
    before their row would read as held by nobody and be ended."""
    pg_heads.heads.append(_head())
    owed.answered_at_commit()
    inserted: list[str] = []
    projection = asyncio.ensure_future(_project_write(monkeypatch, inserted))
    await asyncio.sleep(0.02)
    assert inserted == [] and pg_heads.calls == []
    owed.landed = True
    await projection
    assert inserted == ["edges"]


async def test_a_first_write_whose_publication_does_not_land_projects_its_edges(
    pg_heads: _PgHeads, monkeypatch: pytest.MonkeyPatch, owed: _Owed
) -> None:
    """Past its lease the row is left to the lanes; the edges go in all the same, as a
    `memory.bulk_set`'s do."""
    pg_heads.heads.append(_head())
    owed.answered_at_commit(lease_s=0.01)
    inserted: list[str] = []
    await _project_write(monkeypatch, inserted)
    assert inserted == ["edges"]


async def test_under_postgres_a_first_write_states_its_relations_from_its_head(
    pg_heads: _PgHeads, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The fence on a first write's relations reads its head on the authority, so they
    are stated before its row is in `loom.memory`, and when its publication misses its
    lease."""
    from server.memory.app import triple_projections

    pg_heads.heads.append(_head())
    stated: list[tfr.Triple] = []

    async def write_stated_relations(_row: Any, _value: Any, relations: Any, **_: Any) -> None:
        stated.extend(relations)

    monkeypatch.setattr(triple_projections, "_write_stated_relations", write_stated_relations)
    row = _head(org="o", namespace="n", agent="a", user_id="u", session_id="s", memory_key="k")
    await triple_projections.project_stated_relations(
        row, "Alice met Bob", [_TRIPLE], revised=False, op="memory.set", ch=_NoCH()
    )
    assert stated == [_TRIPLE]
    # Fenced before and after the write, both times on the head.
    key = ("a", "u", "s", "k")
    assert pg_heads.calls == [("o", "n", [(_MID, _SHA)], key)] * 2


@pytest.mark.parametrize("held", [True, False])
async def test_a_bulk_revision_whose_publication_is_pending_keeps_its_edges(
    pg_heads: _PgHeads, monkeypatch: pytest.MonkeyPatch, held: bool
) -> None:
    """`memory.bulk_set` projects a revision's edges whatever its publication did, then ends
    those of a version its row no longer holds. The new head is on the authority before
    its row is in `loom.memory`, so the version is held and its edges stay open; they end
    only once another write revised the row again."""
    from server.core.hashing import sha256_value
    from server.memory.api.models_bulk import MemoryBulkSetInput, _BulkSetResult
    from server.memory.app import bulk_set

    value = "Alice met Bob"
    sha = sha256_value(value)
    if held:
        pg_heads.heads.append(_head(content_sha256=sha))
    ended: list[Any] = []

    async def end_overtaken_edges(_input: Any, versions: list[Any], **_: Any) -> None:
        ended.extend(versions)

    monkeypatch.setattr(bulk_set, "end_overtaken_edges", end_overtaken_edges)
    entry = {"memory_key": "k", "value": value, "entities": ["alice", "bob"]}
    write = MemoryBulkSetInput(org="o", namespace="n", agent="a", entries=[entry])
    results = [_BulkSetResult(memory_key="k", version=2, memory_id=_MID)]
    await bulk_set._close_overtaken_edges(write, results, {_MID}, high=set(), ch=_NoCH())
    assert ended == ([] if held else [(_MID, "k", sha)])


@pytest.mark.parametrize("earlier", ["waited_out", "in_flight"])
async def test_a_revision_projects_its_edges_whatever_an_earlier_writes_publication_did(
    pg_heads: _PgHeads, monkeypatch: pytest.MonkeyPatch, owed: _Owed, earlier: str
) -> None:
    """One task can make several writes (an import calls memory.set per section): a first
    write's publication stays in its context. A later revision waited for its own, so its
    projection neither waits for the earlier one nor drops its edges when that one is
    pending."""
    if earlier == "waited_out":
        owed.answered_at_commit(lease_s=0.01)
        await pg_publish.own_write_published()
    else:
        owed.answered_at_commit()
    pg_heads.heads.append(_head())
    inserted: list[str] = []
    # A projection that waited for the earlier write would time out here, not at its lease.
    projection = _project_write(monkeypatch, inserted, answered_at_commit=False)
    await asyncio.wait_for(projection, timeout=1)
    assert inserted == ["edges"]


@pytest.mark.parametrize(
    "head,graph,value,edge,listed",
    [
        (_head(), True, True, True, True),
        (_head(status="superseded"), False, False, False, False),
        (_head(tombstoned_at=_PAST), False, False, False, False),
        (_head(status="proposed"), False, True, True, True),
        (_head(expires_at=_PAST), False, True, True, True),
        (_head(sensitivity="high", entities=["alice", "bob"]), False, False, True, True),
        (_head(sensitivity="high", entities=["alice"]), False, False, False, True),
    ],
)
async def test_under_postgres_each_fence_tests_the_head_it_read(
    pg_heads: _PgHeads,
    head: dict[str, Any],
    graph: bool,
    value: bool,
    edge: bool,
    listed: bool,
) -> None:
    """`listed`: whether `edge_holders` answers the version."""
    pg_heads.heads.append(head)
    versions = [(_MID, _SHA)]

    async def held(holder: graph_holders.HolderTest) -> bool:
        found = await graph_holders.versions_held("o", "n", versions, ch=_NoCH(), holder=holder)
        return found == {(_MID, _SHA)}

    assert await held(graph_holders.GRAPH_FACTS) is graph
    assert await held(graph_holders.HOLDS_VALUE) is value
    assert await held(graph_holders.edge_holder(["alice", "bob"])) is edge
    edges = await graph_holders.edge_holders("o", "n", versions, ch=_NoCH())
    assert bool(edges) is listed


_STATUSES = ["active", "duplicate", "conflicted", "superseded", "rejected", "proposed"]


def _rows() -> list[dict[str, Any]]:
    """A row for every mix of what the holder tests read."""
    rows = []
    shapes = itertools.product(
        _STATUSES,
        [None, _PAST],  # tombstoned_at
        [None, _PAST, _FUTURE],  # expires_at
        [None, _PAST, _FUTURE],  # valid_to
        ["", "high"],
        [[], ["alice"], ["alice", "bob", "carol"]],
    )
    for i, (status, tomb, expires, valid_to, sensitivity, entities) in enumerate(shapes):
        rows.append(
            {
                "memory_key": f"k{i}",
                "status": status,
                "tombstoned_at": tomb,
                "expires_at": expires,
                "valid_to": valid_to,
                "sensitivity": sensitivity,
                "entities": entities,
            }
        )
    return rows


def _literal(v: Any) -> str:
    if v is None:
        return "NULL"
    if isinstance(v, list):
        return "[" + ", ".join(_literal(e) for e in v) + "]"
    return f"'{v}'"


@pytest.mark.skipif(clickhouse_local.CLICKHOUSE is None, reason="clickhouse binary not installed")
@pytest.mark.parametrize(
    "holder",
    [
        graph_holders.GRAPH_FACTS,
        graph_holders.HOLDS_VALUE,
        graph_holders.edge_holder(["alice", "bob"]),
        graph_holders.edge_holder([]),
    ],
    ids=["graph_facts", "holds_value", "edge_of_two", "edge_of_none"],
)
def test_each_holder_test_answers_in_python_as_its_sql_does(
    holder: graph_holders.HolderTest,
) -> None:
    """The same rows, judged by the SQL a ClickHouse fence sends and by the Python a
    Postgres fence runs over the head it read."""
    rows = _rows()
    values = ", ".join("(" + ", ".join(_literal(v) for v in r.values()) + ")" for r in rows)
    insert = f"INSERT INTO loom.memory ({', '.join(rows[0])}) VALUES {values}"
    found = clickhouse_local.run(
        [clickhouse_local.ddl("memory"), insert],
        f"SELECT memory_key FROM loom.memory WHERE {holder.sql} ORDER BY memory_key",
        holder.params,
    )

    # Each row as `heads_at_values` hands it to the twin: only the fence fields, the nulls
    # stripped as its SQL strips them, so a twin that reads another field fails here.
    def held(row: dict[str, Any]) -> bool:
        return holder.holds(
            pg_memory.fence_head({k: v for k, v in row.items() if v is not None}, None)
        )

    assert sorted(r["memory_key"] for r in found) == sorted(
        r["memory_key"] for r in rows if held(r)
    )
