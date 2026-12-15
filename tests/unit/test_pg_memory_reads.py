"""The authority's head reads and the usage fold's counter upsert
(`server.memory.store.pg_memory`): the statement each builds for its filters, every
`$n` bound to an argument, and text Postgres cannot store never sent."""

from __future__ import annotations

import contextlib
import re
import uuid
from collections.abc import AsyncIterator
from datetime import datetime
from operator import itemgetter
from typing import Any

import pytest

from server.core import pg
from server.identity.domain.read_scope import WHOLE_NAMESPACE, ReadFilters
from server.memory.domain.head_row import TYPED_HEAD_FIELDS
from server.memory.domain.search_types import RowKey
from server.memory.store import pg_memory

NUL = "a\x00b"
OWN_SESSION = ReadFilters(scope="own_session", user_id="u", session_id="s")
OWN_USER = ReadFilters(scope="own_user", user_id="u", session_id=None)


class _PG:
    """Records each statement and answers it with `rows`."""

    def __init__(self, rows: list[dict[str, Any]] | None = None) -> None:
        self.rows = rows or []
        self.calls: list[tuple[str, tuple[Any, ...]]] = []
        self.status = "INSERT 0 0"

    async def fetch(self, sql: str, *args: Any) -> list[dict[str, Any]]:
        self.calls.append((sql, args))
        return self.rows

    async def fetchrow(self, sql: str, *args: Any) -> dict[str, Any] | None:
        self.calls.append((sql, args))
        return self.rows[0] if self.rows else None

    async def execute(self, sql: str, *args: Any) -> str:
        self.calls.append((sql, args))
        return self.status

    async def fetchval(self, sql: str, *args: Any) -> Any:
        self.calls.append((sql, args))
        return next(iter(self.rows[0].values())) if self.rows else None

    def only(self) -> tuple[str, tuple[Any, ...]]:
        (call,) = self.calls
        sql, args = call
        # Every placeholder names an argument, and every argument is used.
        assert {int(n) for n in re.findall(r"\$(\d+)", sql)} == set(range(1, len(args) + 1))
        return call


@pytest.fixture
def fake(monkeypatch: pytest.MonkeyPatch) -> _PG:
    store = _PG()
    monkeypatch.setattr(pg, "fetch", store.fetch)
    monkeypatch.setattr(pg, "fetchrow", store.fetchrow)
    monkeypatch.setattr(pg, "execute", store.execute)
    monkeypatch.setattr(pg, "fetchval", store.fetchval)
    return store


def _head(**over: Any) -> dict[str, Any]:
    row = {"org": "o", "namespace": "n", "agent": "a", "user_id": "u", "session_id": "s"}
    return {**row, "memory_key": "k", "memory_id": str(uuid.uuid4()), "version": 1, **over}


def _record(
    row: dict[str, Any], evidence: Any = None, recall: Any = None, recalled_at: Any = None
) -> dict[str, Any]:
    """A head read's record (`pg_memory._COUNTED_ROW`): the head's typed columns (the row's
    own, else `_head`'s), the stored row and its counters."""
    typed = {**_head(), **row}
    return {
        **{col: typed.get(col, "") for col in TYPED_HEAD_FIELDS},
        "row": pg_memory.encode_row(row),
        "folded_evidence": evidence,
        "folded_recall": recall,
        "folded_recalled_at": recalled_at,
    }


@pytest.mark.asyncio
async def test_heads_for_identity_opens_the_wildcard_axes(fake: _PG) -> None:
    fake.rows = [{"memory_key": "k", **_record(_head())}]
    heads = await pg_memory.heads_for_identity(
        ("o", "n", "*", "-", "-"), ["k", NUL], scope=OWN_SESSION, exclude_high_sensitivity=True
    )
    assert list(heads) == ["k"]
    sql, args = fake.only()
    assert args[2] == ["k"]  # a key with a NUL is in no head
    assert "agent =" not in sql and "AND user_id = $4 AND session_id = $5" in sql
    assert "IS DISTINCT FROM 'high'" in sql and "tombstoned_at' IS NULL" in sql


@pytest.mark.asyncio
async def test_heads_for_identity_narrows_each_named_axis(fake: _PG) -> None:
    await pg_memory.heads_for_identity(
        ("o", "n", "a", "u", "s"), ["k"], scope=WHOLE_NAMESPACE, retained_only=True
    )
    sql, args = fake.only()
    assert args[3:] == ("a", "u", "s")
    assert "AND agent = $4 AND user_id = $5 AND session_id = $6" in sql
    assert "NOT (row->>'sensitivity' IS NOT DISTINCT FROM 'high'" in sql


@pytest.mark.asyncio
async def test_heads_for_identity_reads_nothing_for_unstorable_text(fake: _PG) -> None:
    assert (
        await pg_memory.heads_for_identity(("o", "n", "a", "u", "s"), [NUL], scope=OWN_USER) == {}
    )
    assert (
        await pg_memory.heads_for_identity((NUL, "n", "a", "u", "s"), ["k"], scope=OWN_USER) == {}
    )
    assert fake.calls == []


@pytest.mark.asyncio
async def test_a_page_of_live_heads_narrows_and_continues_after_a_key(fake: _PG) -> None:
    fake.rows = [_record(_head())]
    after = ("o", "n", "a", "u", "s", "k0")
    page = await pg_memory.live_heads_in("o", "n", user_id="u", agent="a", after=after, limit=5)
    assert [h["memory_key"] for h in page] == ["k"]
    sql, args = fake.only()
    assert args == ("o", "n", 5, "u", "a", "a", "u", "s", "k0")
    assert "(agent, user_id, session_id, memory_key) > ($6, $7, $8, $9)" in sql


@pytest.mark.asyncio
async def test_a_first_page_of_live_heads_reads_the_whole_namespace(fake: _PG) -> None:
    await pg_memory.live_heads_in("o", "n")
    sql, args = fake.only()
    assert args == ("o", "n", 1000) and "user_id =" not in sql and ") >" not in sql


@pytest.mark.asyncio
@pytest.mark.parametrize("servable", [True, False])
async def test_chunk_heads_group_each_writers_values(fake: _PG, servable: bool) -> None:
    ident = {"namespace": "n", "agent": "a", "user_id": "u", "memory_key": "k"}
    fake.rows = [
        {**ident, "content": {"value": '{"x": 1}'}, "content_key": None, "memory_type": "semantic"},
        {**ident, "content": {"value": "plain text"}, "content_key": None, "memory_type": None},
    ]
    out = await pg_memory.chunk_heads("o", [("n", "a", "u", "k")], servable=servable)
    assert out == {("n", "a", "u", "k"): [({"x": 1}, "semantic"), ("plain text", "")]}
    sql, _ = fake.only()
    # Search serves only unexpired heads it may show; the check of a writer reads them all.
    assert ("rejected" in sql) is servable
    # Each writer's heads by index, in a probe the planner cannot flatten into a join.
    assert "CROSS JOIN LATERAL (" in sql and sql.endswith(" OFFSET 0) head")
    assert await pg_memory.chunk_heads("o", []) == {}


_DUP_ROWS = [
    RowKey("n", "a", "u", "s", "k2"),
    RowKey("n", "a", "u", "s2", "k1"),
    RowKey("n", "a", "v", "s", "k1"),
    RowKey("n", "a", "u", "s", "k2"),
]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "scope, narrowed",
    [
        (WHOLE_NAMESPACE, ""),
        (OWN_USER, " AND user_id = $7"),
        (OWN_SESSION, " AND user_id = $7 AND session_id = $8"),
    ],
)
async def test_duplicate_status_reads_each_row_once_on_its_exact_key(
    fake: _PG, scope: ReadFilters, narrowed: str
) -> None:
    fake.rows = [
        {**dict(zip(RowKey._fields, _DUP_ROWS[0], strict=True)), "row_status": "duplicate"},
        {**dict(zip(RowKey._fields, _DUP_ROWS[1], strict=True)), "row_status": "active"},
    ]
    found = await pg_memory.duplicate_status("o", _DUP_ROWS, scope=scope)
    assert [(f.memory_key, f.status) for f in found] == [("k2", "duplicate"), ("k1", "active")]
    sql, args = fake.only()
    assert list(zip(*args[:6], strict=True)) == [("o", *r) for r in sorted(set(_DUP_ROWS))]
    assert pg_memory._EXACT_KEYS in sql
    assert sql.endswith("WHERE c.row->>'tombstoned_at' IS NULL" + narrowed)


@pytest.mark.asyncio
async def test_duplicate_status_sends_nothing_for_rows_it_cannot_hold(fake: _PG) -> None:
    rows = [RowKey("n", "a", "u", "s", ""), RowKey("n", NUL, "u", "s", "k")]
    assert await pg_memory.duplicate_status("o", rows, scope=OWN_USER) == []
    assert await pg_memory.duplicate_status(NUL, [_DUP_ROWS[0]], scope=OWN_USER) == []
    assert await pg_memory.duplicate_status("o", [], scope=WHOLE_NAMESPACE) == []
    assert fake.calls == []


@pytest.mark.asyncio
async def test_parked_heads_page_by_namespace_and_seq(fake: _PG) -> None:
    mid = uuid.uuid4()
    fake.rows = [
        {
            "namespace": "n",
            "seq": 7,
            "memory_id": mid,
            "content": {"value": "v"},
            "content_key": None,
        }
    ]
    heads = await pg_memory.parked_heads("o", "n", after=("n", 3), limit=10)
    assert heads == [pg_memory.ParkedHead("n", 7, str(mid), "v")]
    sql, args = fake.only()
    assert args == ("o", 10, "n", "n", 3)
    assert "d.namespace = $3" in sql and "(d.namespace, d.seq) > ($4, $5::bigint)" in sql


@pytest.mark.asyncio
async def test_parked_heads_of_an_org_read_every_namespace(fake: _PG) -> None:
    await pg_memory.parked_heads("o", None, after=None, limit=10)
    sql, args = fake.only()
    assert args == ("o", 10) and "d.namespace =" not in sql
    assert await pg_memory.parked_heads("o", NUL, after=None, limit=10) == []
    assert await pg_memory.parked_heads(NUL, None, after=None, limit=10) == []


@pytest.mark.asyncio
async def test_head_by_key_under_the_wildcard_agent_reads_any_agent(fake: _PG) -> None:
    assert await pg_memory.head_by_key(("o", "n", "*", "u", "s", "k"), scope=OWN_USER) is None
    sql, args = fake.only()
    assert args == ("o", "n", "k", "u") and "agent =" not in sql and "user_id = $4" in sql


@pytest.mark.asyncio
async def test_head_by_key_of_one_identity(fake: _PG) -> None:
    fake.rows = [_record(_head())]
    head = await pg_memory.head_by_key(
        ("o", "n", "a", "u", "s", "k"),
        scope=WHOLE_NAMESPACE,
        include_tombstoned=True,
        include_expired=False,
    )
    assert head is not None and head["memory_key"] == "k"
    sql, args = fake.only()
    assert args == ("o", "n", "k", "a", "u", "s")
    assert "tombstoned_at' IS NULL" not in sql and "AND NOT" in sql  # expired heads left out
    assert await pg_memory.head_by_key(("o", "n", "a", "u", "s", NUL), scope=OWN_USER) is None


@pytest.mark.asyncio
async def test_the_search_barrier_reads_the_namespaces_asked_for(fake: _PG) -> None:
    fake.rows = [{"kind": "behind", "scope": "n", "generation": 4}]
    seen = await pg_memory.barrier("o", ["n", NUL], pg_memory.SEARCHED, 0.0)
    assert seen == pg_memory.Barrier({"n": 4}, False)
    sql, args = fake.only()
    assert args[2] == ["n"] and "g.scope = ANY($3::text[])" in sql
    assert "namespace_write_stamps" not in sql  # no window, no stamps
    fake.calls.clear()
    await pg_memory.barrier("o", None, pg_memory.SEARCHED, 0.0)
    sql, args = fake.only()
    assert len(args) == 2 and "ANY(" not in sql
    # A search's parked probe, with the stamps: the whole org's parked deliveries of live
    # heads, or for a history search any revision's but one with its payload cleared.
    # Whether a parked one is a live head's is read from the journal, which every
    # partition of plans, only once the first statement found one parked.
    fake.calls.clear()
    fake.rows = [{"kind": "parked", "scope": None, "generation": None}]
    seen = await pg_memory.barrier("o", None, pg_memory.SEARCHED, 20.0, parked="heads")
    assert seen == pg_memory.Barrier({}, False, parked=True)
    (sql, args), (live, live_args) = fake.calls
    assert "ANY(" not in sql and len(args) == 3
    assert "memory_journal" not in sql and "memory_current" not in sql
    assert pg_memory.PAYLOAD_CLEARED not in sql
    assert live_args == ("o", pg_memory.SEARCHED)
    assert "JOIN loom.memory_journal j ON" in live and "JOIN loom.memory_current c" in live
    fake.calls.clear()
    fake.rows = []
    seen = await pg_memory.barrier("o", ["n"], pg_memory.SEARCHED, 0.0, parked="heads")
    assert seen == pg_memory.Barrier({}, False)
    sql, args = fake.only()  # none parked: the journal is not read
    assert "memory_journal" not in sql
    fake.calls.clear()
    await pg_memory.barrier("o", ["n"], pg_memory.MEMORY_ROW, 0.0, parked="history")
    sql, args = fake.only()
    assert args == ("o", pg_memory.MEMORY_ROW, ["n"]) and "d.namespace = ANY($3" in sql
    assert "memory_current" not in sql and f"<> '{pg_memory.PAYLOAD_CLEARED}'" in sql
    assert await pg_memory.barrier(NUL, None, pg_memory.SEARCHED, 20.0) == pg_memory.Barrier(
        {}, False
    )
    assert len(fake.calls) == 1  # Postgres holds no such org: nothing sent


@pytest.mark.asyncio
async def test_head_by_id_answers_none_for_an_id_it_cannot_hold(fake: _PG) -> None:
    assert await pg_memory.head_by_id("not-a-uuid", scope=OWN_USER, org="o", namespace="n") is None
    mid = str(uuid.uuid4())
    assert await pg_memory.head_by_id(mid, scope=OWN_USER, org=NUL, namespace="n") is None
    assert fake.calls == []
    fake.rows = [_record(_head(memory_id=mid))]
    head = await pg_memory.head_by_id(mid, scope=OWN_USER, org="o", namespace="n")
    assert head is not None and str(head["memory_id"]) == mid
    _, args = fake.only()
    assert args == (uuid.UUID(mid), "o", "n", "u")


def _whole_head(mid: str) -> dict[str, Any]:
    """A head with every column a `MemoryRow` needs."""
    return _head(
        memory_id=mid,
        memory_type="semantic",
        value="v",
        confidence=1.0,
        pinned=False,
        created_at=datetime(2026, 1, 1),
    )


@pytest.mark.asyncio
async def test_heads_by_ids_reads_every_id_in_one_statement(
    fake: _PG, monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.memory.store import reads

    a, b = str(uuid.uuid4()), str(uuid.uuid4())
    assert await pg_memory.heads_by_ids(NUL, "n", [a]) == {}
    assert await pg_memory.heads_by_ids("o", NUL, [a]) == {}
    assert fake.calls == []
    monkeypatch.setattr(pg, "enabled", lambda: True)
    fake.rows = [{"memory_id": uuid.UUID(a), **_record(_whole_head(a))}]
    heads = await reads.heads_by_ids("o", "n", [a.upper(), b, "not-a-uuid", a])
    assert list(heads) == [a.upper(), a] and heads[a.upper()] is heads[a]
    assert heads[a].memory_id == a
    sql, args = fake.only()
    assert args == ([uuid.UUID(x) for x in sorted([a, b])], "o", "n")
    assert "DISTINCT ON (memory_id)" in sql and "ORDER BY memory_id, version DESC" in sql
    assert "WHERE memory_id = ANY($1::uuid[]) AND org = $2 AND namespace = $3" in sql
    assert "tombstoned_at' IS NULL" in sql and "expires_at" not in sql


@pytest.mark.asyncio
async def test_keys_by_ids_filter_every_namespace_before_the_pick(fake: _PG) -> None:
    a = str(uuid.uuid4())
    fake.rows = [{"namespace": "m", "memory_id": uuid.UUID(a), "memory_key": "k"}]
    found = await pg_memory.keys_by_ids("o", ["n", NUL, "m"], [a], scope=OWN_SESSION)
    assert found == {("m", a): "k"}
    sql, args = fake.only()
    assert args == ([uuid.UUID(a)], "o", ["n", "m"], "u", "s")
    # The scope and the tombstone filter run before DISTINCT ON picks a copy of the id.
    assert sql == (
        "SELECT DISTINCT ON (namespace, memory_id) namespace, memory_id, memory_key "
        "FROM loom.memory_current c WHERE memory_id = ANY($1::uuid[]) AND org = $2 "
        "AND namespace = ANY($3::text[]) AND user_id = $4 AND session_id = $5 "
        "AND row->>'tombstoned_at' IS NULL ORDER BY namespace, memory_id, version DESC"
    )


@pytest.mark.asyncio
async def test_active_heads_by_ids_pick_among_the_active_copies(fake: _PG) -> None:
    a = str(uuid.uuid4())
    fake.rows = [_record(_whole_head(a))]
    heads = await pg_memory.active_heads_by_ids("o", ["n"], [a], scope=WHOLE_NAMESPACE)
    assert [(h["memory_id"], h["created_at"]) for h in heads] == [(a, datetime(2026, 1, 1))]
    sql, args = fake.only()
    assert args == ([uuid.UUID(a)], "o", ["n"])
    head = pg_memory.HEAD_COLUMNS
    assert sql.startswith(f"SELECT DISTINCT ON (namespace, memory_id) {head} FROM")
    assert "IS NULL AND coalesce(row->>'status', 'active') = 'active' ORDER BY" in sql
    assert "JOIN" not in sql  # no usage counters: a canonical serves none


@pytest.mark.asyncio
async def test_heads_by_ids_in_scope_send_nothing_they_cannot_store(fake: _PG) -> None:
    mid = str(uuid.uuid4())
    assert await pg_memory.keys_by_ids(NUL, ["n"], [mid], scope=WHOLE_NAMESPACE) == {}
    assert await pg_memory.keys_by_ids("o", [NUL], [mid], scope=WHOLE_NAMESPACE) == {}
    assert await pg_memory.active_heads_by_ids("o", ["n"], [], scope=WHOLE_NAMESPACE) == []
    assert await pg_memory.high_entities_by_ids(NUL, "n", [mid]) == {}
    assert await pg_memory.head_sensitivities([("o", "n", "a", "u", "s", NUL)]) == {}
    assert (
        await pg_memory.superseded_heads("o", [RowKey("n", NUL, "u", "s", "k")], scope=OWN_USER)
        == []
    )
    assert fake.calls == []


@pytest.mark.asyncio
async def test_superseded_heads_read_each_row_on_its_exact_key(fake: _PG) -> None:
    fake.rows = [
        {**dict(zip(RowKey._fields, _DUP_ROWS[0], strict=True)), "superseded_by": _MID,
         "superseded_at": "2026-03-01T12:00:00"},
    ]  # fmt: skip
    found = await pg_memory.superseded_heads("o", _DUP_ROWS, scope=OWN_USER)
    assert [(h["memory_key"], h["superseded_at"]) for h in found] == [
        ("k2", datetime(2026, 3, 1, 12))
    ]
    sql, args = fake.only()
    assert list(zip(*args[:6], strict=True)) == [("o", *r) for r in sorted(set(_DUP_ROWS))]
    assert pg_memory._EXACT_KEYS in sql
    assert sql.endswith(
        "WHERE c.row->>'tombstoned_at' IS NULL AND c.row->>'status' = 'superseded' AND user_id = $7"
    )


@pytest.mark.asyncio
async def test_high_entities_by_ids_keep_a_deleted_high_head(
    fake: _PG, monkeypatch: pytest.MonkeyPatch
) -> None:
    @contextlib.asynccontextmanager
    async def durable_transaction() -> AsyncIterator[_PG]:
        yield fake

    monkeypatch.setattr(pg, "durable_transaction", durable_transaction)
    a = str(uuid.uuid4())
    fake.rows = [{"memory_id": uuid.UUID(a), "content": {}, "content_key": None}]
    assert await pg_memory.high_entities_by_ids("o", "n", [a]) == {a: []}
    sql, args = fake.only()
    assert args == ([uuid.UUID(a)], "o", "n")
    # Picked among the 'high' copies, with no tombstone filter, as ClickHouse reads it.
    assert "AND row->>'sensitivity' = 'high' ORDER BY memory_id, version DESC" in sql
    assert "tombstoned_at" not in sql


@pytest.mark.asyncio
async def test_live_versions_by_ids_reads_the_scoped_live_heads(fake: _PG) -> None:
    a, b = str(uuid.uuid4()), str(uuid.uuid4())
    fake.rows = [
        {"memory_id": uuid.UUID(a), "version": 7, "lapsed": False},
        {"memory_id": uuid.UUID(b), "version": 4, "lapsed": True},
    ]
    found = await pg_memory.live_versions_by_ids("o", "n", [a, b], scope=OWN_SESSION)
    # A lapsed `high` head is absent, as a read by id serves it to nobody.
    assert found == {a: 7}
    sql, args = fake.only()
    assert args == ([uuid.UUID(a), uuid.UUID(b)], "o", "n", "u", "s")
    assert "SELECT DISTINCT ON (memory_id) memory_id, version," in sql
    assert "WHERE memory_id = ANY($1::uuid[]) AND org = $2 AND namespace = $3" in sql
    assert "AND user_id = $4 AND session_id = $5" in sql
    assert "tombstoned_at' IS NULL" in sql and "ORDER BY memory_id, version DESC" in sql
    assert "JOIN" not in sql  # only the version is read: no counter row


@pytest.mark.asyncio
async def test_live_versions_by_ids_sends_nothing_it_cannot_store(fake: _PG) -> None:
    mid = str(uuid.uuid4())
    assert await pg_memory.live_versions_by_ids("o", "n", [], scope=WHOLE_NAMESPACE) == {}
    assert await pg_memory.live_versions_by_ids(NUL, "n", [mid], scope=WHOLE_NAMESPACE) == {}
    assert await pg_memory.live_versions_by_ids("o", NUL, [mid], scope=WHOLE_NAMESPACE) == {}
    assert fake.calls == []


@pytest.mark.asyncio
async def test_erased_ids_and_decision_writers_skip_what_cannot_be_stored(fake: _PG) -> None:
    mid = uuid.uuid4()
    assert await pg_memory.erased_ids("o", NUL, [str(mid)]) == set()
    assert await pg_memory.erased_ids("o", "n", []) == set()
    assert await pg_memory.live_decision_writers("o", "n", [NUL]) == []
    assert fake.calls == []
    fake.rows = [{"memory_id": mid}]
    assert await pg_memory.erased_ids("o", "n", [str(mid)]) == {str(mid)}
    fake.calls.clear()
    fake.rows = [{"memory_key": "k", "agent": "a", "user_id": "u", "session_id": "s"}]
    assert await pg_memory.live_decision_writers("o", "n", ["k", NUL]) == [("k", "a", "u", "s")]
    _, args = fake.only()
    assert args == ("o", "n", ["k"])


@pytest.mark.asyncio
async def test_the_namespaces_of_an_id_are_read_only_for_a_real_id(fake: _PG) -> None:
    assert await pg_memory.namespaces_of_id("o", "not-a-uuid") == []
    assert await pg_memory.namespaces_of_id(NUL, str(uuid.uuid4())) == []
    assert fake.calls == []
    mid = uuid.uuid4()
    fake.rows = [
        _id_head("n2", mid),
        _id_head("n1", mid),
        _id_head("n1", mid),  # a second key of n1
        _id_head("n3", mid, deleted_at="2026-02-03T04:05:06"),
        _id_head("n4", mid, head_status="rejected", redacted=True),
    ]
    assert await pg_memory.namespaces_of_id("o", str(mid)) == ["n1", "n2", "n4"]
    sql, args = fake.only()
    assert args == ("o", [mid])
    assert "FROM loom.memory_current WHERE org = $1 AND memory_id = ANY($2::uuid[])" in sql


def _id_head(namespace: str, memory_id: uuid.UUID, **over: Any) -> dict[str, Any]:
    """One row of the head statement of `pg_memory.live_heads`."""
    row = {
        "namespace": namespace,
        "memory_id": memory_id,
        "deleted_at": None,
        "head_status": "active",
        "redacted": False,
    }
    return {**row, **over}


@pytest.mark.asyncio
async def test_live_heads_reads_only_real_ids_and_storable_names(fake: _PG) -> None:
    """An id that is no UUID is dropped before the statement; an org or a namespace
    Postgres cannot store, and no id at all, answer nothing with no statement. The
    tombstone time is the ISO text the row holds, to the second."""
    from server.memory.store import LIVE_HEADS_IDS_MAX, IdHead

    a, b = sorted([uuid.uuid4(), uuid.uuid4()])
    assert await pg_memory.live_heads("o", []) == []
    assert await pg_memory.live_heads("o", ["not-a-uuid"]) == []
    assert await pg_memory.live_heads(NUL, [str(a)]) == []
    assert await pg_memory.live_heads("o", [str(a)], [NUL]) == []
    assert await pg_memory.live_heads("o", [str(a)], []) == []  # no namespace, not every one
    with pytest.raises(ValueError, match="at most 1000 ids"):
        await pg_memory.live_heads("o", [str(a)] * (LIVE_HEADS_IDS_MAX + 1))
    assert fake.calls == []

    fake.rows = [
        _id_head("n", a, deleted_at="2026-02-03T04:05:06"),
        _id_head("n", b, head_status="rejected", redacted=True),
    ]
    heads = await pg_memory.live_heads("o", [str(b), "not-a-uuid", str(a).upper(), str(a)])
    assert heads == [
        IdHead("n", str(a), datetime(2026, 2, 3, 4, 5, 6), "active", False),
        IdHead("n", str(b), None, "rejected", True),
    ]
    sql, args = fake.only()
    assert args == ("o", [a, b])
    assert "namespace = ANY" not in sql
    assert sql.endswith("ORDER BY namespace, memory_id")
    assert "row->>'tombstoned_at' AS deleted_at" in sql
    assert "coalesce(row->>'status', 'active') AS head_status" in sql
    assert "row->>'redacted_at' IS NOT NULL AS redacted" in sql

    fake.calls.clear()
    await pg_memory.live_heads("o", [str(a)], ["n2", NUL, "n1", "n1"])
    sql, args = fake.only()
    assert args == ("o", [a], ["n1", "n2"])
    assert "AND namespace = ANY($3::text[]) ORDER BY namespace, memory_id" in sql


@pytest.mark.asyncio
async def test_key_heads_across_sessions_read_each_key_once(fake: _PG) -> None:
    assert (
        await pg_memory.key_heads_across_sessions("o", "n", "a", "u", [NUL], scope=OWN_USER) == []
    )
    assert fake.calls == []
    fake.rows = [{"memory_key": "k", "deleted": False}]
    rows = await pg_memory.key_heads_across_sessions(
        "o", "n", "a", "u", ["k", "k"], scope=OWN_SESSION
    )
    assert rows == [{"memory_key": "k", "deleted": False}]
    sql, args = fake.only()
    assert args[4] == ["k"] and "user_id = $6 AND session_id = $7" in sql


@pytest.mark.asyncio
async def test_live_key_heads_keep_one_status_in_the_statement(fake: _PG) -> None:
    """A same-key read that wants one status binds it, so Postgres returns no head of
    another; a row stored without a status is an active one. With no status named the
    statement filters none."""
    await pg_memory.live_key_heads("o", "n", ["k2", "k1"], scope=OWN_SESSION, status="proposed")
    sql, args = fake.only()
    assert args == ("o", "n", ["k1", "k2"], "proposed", "u", "s")
    assert "coalesce(row->>'status', 'active') = $4" in sql
    fake.calls.clear()
    await pg_memory.live_key_heads("o", "n", ["k"], scope=WHOLE_NAMESPACE)
    sql, args = fake.only()
    assert args == ("o", "n", ["k"]) and "status" not in sql


async def test_live_sibling_heads_bind_the_suffix_and_each_base_once(fake: _PG) -> None:
    """The held-key read's sibling leg: the suffix and the sorted base keys bound, the
    heads of every identity read without their rows, and a base Postgres cannot store
    never sent."""
    await pg_memory.live_sibling_heads("o", "n", ["b2", "b1", NUL, "b1"], r"_r[0-9a-f]{6}$")
    sql, args = fake.only()
    assert args == ("o", "n", r"_r[0-9a-f]{6}$", ["b1", "b2"])
    assert "memory_key ~ $3 AND regexp_replace(memory_key, $3, '') = ANY($4::text[])" in sql
    assert "user_id" not in sql and "c.row" not in sql
    fake.calls.clear()
    assert await pg_memory.live_sibling_heads("o", "n", [NUL], "x") == []
    assert fake.calls == []


async def test_newest_live_ids_bind_each_pair_once_and_never_an_unstorable_one(fake: _PG) -> None:
    """One statement over the exact pairs, inside the scope; that it picks the newest live
    head through the live-head index is proven against a real Postgres."""
    assert await pg_memory.newest_live_ids("o", [("n", NUL)], scope=WHOLE_NAMESPACE) == []
    assert await pg_memory.newest_live_ids(NUL, [("n", "k")], scope=WHOLE_NAMESPACE) == []
    assert fake.calls == []
    fake.rows = [{"memory_id": "m", "namespace": "n", "memory_key": "k"}]
    rows = await pg_memory.newest_live_ids(
        "o", [("n", "k"), ("n", "k"), ("n", NUL)], scope=OWN_SESSION
    )
    assert rows == [{"memory_id": "m", "namespace": "n", "memory_key": "k"}]
    sql, args = fake.only()
    assert args[:3] == ("o", ["n"], ["k"]) and "user_id = $4 AND session_id = $5" in sql


@pytest.mark.asyncio
async def test_head_versions_answer_by_identity_and_never_bind_an_unstorable_key(
    fake: _PG,
) -> None:
    """Each head's version comes back keyed by identity; a key Postgres cannot store is
    never sent. That a deleted head is read too is proven against a real Postgres."""
    fake.rows = [_head(version=7)]
    assert await pg_memory.head_versions(
        [("o", "n", "a", "u", "s", "k"), ("o", "n", "a", "u", "s", NUL)]
    ) == {("o", "n", "a", "u", "s", "k"): 7}
    _, args = fake.only()
    assert args[5] == ["k"]
    fake.calls.clear()
    assert await pg_memory.head_versions([("o", "n", "a", "u", "s", NUL)]) == {}
    assert fake.calls == []


@pytest.mark.asyncio
async def test_heads_by_keys_key_each_head_by_identity(fake: _PG) -> None:
    """Each head comes back decoded and keyed by identity; that a deleted head is left
    out unless asked is proven against a real Postgres."""
    created = datetime(2026, 1, 1, 12)
    fake.rows = [_record(_head(version=3, created_at=created))]
    heads = await pg_memory.heads_by_keys(
        [("o", "n", "a", "u", "s", "k"), ("o", "n", "a", "u", "s", NUL)]
    )
    assert heads[("o", "n", "a", "u", "s", "k")]["created_at"] == created
    _, args = fake.only()
    assert args[5] == ["k"]  # a key Postgres cannot store is never sent


@pytest.mark.asyncio
async def test_the_pair_check_reads_both_keys_heads_and_never_unstorable_text(
    fake: _PG, monkeypatch: pytest.MonkeyPatch
) -> None:
    """That it answers as ClickHouse's statement does is proven against a real Postgres."""

    @contextlib.asynccontextmanager
    async def durable_transaction() -> AsyncIterator[_PG]:
        yield fake

    monkeypatch.setattr(pg, "durable_transaction", durable_transaction)
    one, two = "1" * 64, "2" * 64
    assert not await pg_memory.pair_still_held("o", "n", "a", one, "b", two)
    fake.calls.clear()
    fake.rows = [{"?column?": 1}]
    assert await pg_memory.pair_still_held("o", "n", "a", one, "b", two)
    sql, args = fake.only()
    assert args == ("o", "n", "a", "b", one, two)
    assert "FROM loom.memory_current WHERE org = $1 AND namespace = $2" in sql
    assert "GROUP BY agent, user_id, session_id" in sql
    assert "AND content_sha256 IN ($5, $6)" in sql  # no other head's row is read
    fake.calls.clear()
    assert not await pg_memory.pair_still_held("o", "n", NUL, one, "b", two)
    assert fake.calls == []


@pytest.mark.asyncio
async def test_the_usage_fold_skips_an_org_or_namespace_postgres_cannot_store(fake: _PG) -> None:
    """A NUL or a lone surrogate in a row's org or namespace would fail the whole batch,
    and the fold would stall on it each pass; such a row holds no head, so it is left
    out."""
    mid = str(uuid.uuid4())
    lone = "a\ud800"
    await pg_memory.fold_usage(
        [(NUL, "n", mid, 1, 1, None), ("o", NUL, mid, 1, 1, None), ("o", lone, mid, 1, 1, None)]
    )
    assert fake.calls == []
    fake.status = "INSERT 0 1"
    assert (
        await pg_memory.fold_usage([(NUL, "n", mid, 1, 1, None), ("o", "n", mid, 2, 3, None)]) == 1
    )
    _, args = fake.only()
    assert args[:3] == (["o"], ["n"], [uuid.UUID(mid)])


def test_a_head_read_takes_the_greater_of_each_counter() -> None:
    """Each counter is the greater of the row's and the counter row's; a missing counter
    row or recall time leaves the row's own."""
    early, late = datetime(2026, 1, 1), datetime(2026, 2, 1)
    row = {"evidence_count": 4, "recall_count": 1, "last_recalled_at": early}
    counted = pg_memory._counted(_record(row, 2, 5, late))
    assert (counted["evidence_count"], counted["recall_count"]) == (4, 5)
    assert counted["last_recalled_at"] == late
    assert pg_memory._counted(_record(row, 2, 5, None))["last_recalled_at"] == early
    assert pg_memory._counted(_record(row))["recall_count"] == 1
    never = pg_memory._counted(_record({}, 3, 2, late))
    assert (never["evidence_count"], never["recall_count"], never["last_recalled_at"]) == (
        3,
        2,
        late,
    )


_KEY = ("o", "n", "a", "u", "s", "k")
_MID = str(uuid.uuid4())


def _itself(head: Any) -> Any:
    return head


def _owing_head(heads: Any) -> Any:
    head, _owed = heads[_KEY]
    return head


# Each head read, given the fake, and how to take out the one head the fake answers it with.
_COUNTED_READS = [
    pytest.param(
        lambda _fake: pg_memory.head_by_key(_KEY, scope=WHOLE_NAMESPACE), _itself, id="head_by_key"
    ),
    pytest.param(
        lambda _fake: pg_memory.head_by_id(_MID, scope=WHOLE_NAMESPACE, org="o", namespace="n"),
        _itself,
        id="head_by_id",
    ),
    pytest.param(
        lambda _fake: pg_memory.heads_by_ids("o", "n", [_MID]), itemgetter(_MID), id="heads_by_ids"
    ),
    pytest.param(
        lambda _fake: pg_memory.heads_for_identity(_KEY[:5], ["k"], scope=WHOLE_NAMESPACE),
        itemgetter("k"),
        id="heads_for_identity",
    ),
    pytest.param(
        lambda _fake: pg_memory.heads_by_keys([_KEY]), itemgetter(_KEY), id="heads_by_keys"
    ),
    pytest.param(
        lambda fake: pg_memory.heads_on_connection(fake, [_KEY]),
        itemgetter(_KEY),
        id="heads_on_connection",
    ),
    pytest.param(lambda _fake: pg_memory.heads_owing([_KEY]), _owing_head, id="heads_owing"),
    pytest.param(
        lambda _fake: pg_memory.live_heads_in("o", "n"), itemgetter(0), id="live_heads_in"
    ),
    pytest.param(
        lambda _fake: pg_memory.live_heads_of("o", "n", "a", "u", "k"),
        itemgetter(0),
        id="live_heads_of",
    ),
    pytest.param(
        lambda _fake: pg_memory.live_key_heads("o", "n", ["k"], scope=WHOLE_NAMESPACE),
        itemgetter(0),
        id="live_key_heads",
    ),
]


@pytest.mark.asyncio
@pytest.mark.parametrize(("read", "pick"), _COUNTED_READS)
async def test_each_head_read_serves_the_counter_row(fake: _PG, read: Any, pick: Any) -> None:
    """A head read answers with the counter row's counts, not the stored row's."""
    late = datetime(2026, 2, 1)
    record = _record(_head(memory_id=_MID), 2, 5, late)
    fake.rows = [{**record, "memory_key": "k", "memory_id": uuid.UUID(_MID), "owed": 0}]
    head = pick(await read(fake))
    assert (head["evidence_count"], head["recall_count"], head["last_recalled_at"]) == (2, 5, late)
    # The fake answers any statement, so pin the join as well as the overlay.
    assert any("loom.memory_usage_counters" in sql for sql, _ in fake.calls)


async def test_heads_at_values_reads_the_named_values(fake: _PG) -> None:
    """A graph fence's head read: the (id, hash) pairs in one plain statement, narrowed to
    the one key when given, with only the fields a fence tests; text Postgres cannot store
    reads no head and sends nothing."""
    mid = str(uuid.uuid4())
    fake.rows = [
        {
            "memory_id": uuid.UUID(mid),
            "content_sha256": "h",
            "head": {"status": "active"},
            "content_key": None,
        }
    ]
    key = ("a", "u", "s", "k")
    (head,) = await pg_memory.heads_at_values("o", "n", [(mid, "h")], key=key)
    assert (head["memory_id"], head["content_sha256"], head["status"]) == (mid, "h", "active")
    assert head["sensitivity"] == "" and head["entities"] == []  # stored sparse: defaults
    assert set(head) == {*pg_memory._FENCE_FIELDS, "memory_id", "content_sha256"}
    sql, args = fake.only()
    assert "memory_current" in sql
    assert args == ("o", "n", [uuid.UUID(mid)], ["h"], *key)
    fake.calls.clear()
    await pg_memory.heads_at_values("o", "n", [(mid, "h")])
    sql, args = fake.only()
    assert "c.agent" not in sql and len(args) == 4
    fake.calls.clear()
    assert await pg_memory.heads_at_values(NUL, "n", [(mid, "h")]) == []
    assert await pg_memory.heads_at_values("o", "n", [(mid, "h")], key=("a", NUL, "s", "k")) == []
    assert await pg_memory.heads_at_values("o", "n", []) == []
    assert fake.calls == []


async def test_held_revisions_names_the_versions_the_journal_holds_under_the_key(fake: _PG) -> None:
    """A history page's versions in one statement, each matched by id, version and the
    key's whole identity: a version ClickHouse alone holds comes back in no row."""
    held, lost = str(uuid.uuid4()), str(uuid.uuid4())
    fake.rows = [{"memory_id": held, "version": 7}]
    found = await pg_memory.held_revisions(
        "o",
        "n",
        "k",
        [(held, "a", "u", "s", 7), (lost, "a", "u", "s", 9), ("no-uuid", "a", "u", "s", 3)],
    )
    assert found == {(held, 7)}
    sql, args = fake.only()
    assert args == (
        "o",
        "n",
        "k",
        [uuid.UUID(held), uuid.UUID(lost)],
        ["a", "a"],
        ["u", "u"],
        ["s", "s"],
        [7, 9],
    )
    assert "memory_revisions" not in sql
    # Held when the journal holds it under the key's whole identity: the id may sit under
    # another key, so the key, its agent and its session are tested. The memory's journal
    # rows are read once for the page, not once for each version.
    assert (
        "held AS MATERIALIZED (SELECT j.memory_id, j.version, j.agent, j.user_id, "
        "j.session_id FROM loom.memory_journal j WHERE j.org = $1 "
        "AND j.memory_id = ANY($4::uuid[]) AND j.namespace = $2 AND j.memory_key = $3)"
    ) in sql
    assert (
        "OR (w.memory_id, w.version, w.agent, w.user_id, w.session_id) IN (SELECT * FROM held)"
    ) in sql
    # Lost only when newer than the key's head or than a revision above the journal's
    # floor: an older one may be a version the journal dropped past its horizon. Read once
    # for each memory and identity of the page.
    assert "FROM (SELECT DISTINCT memory_id, agent, user_id, session_id FROM w) k)" in sql
    dropped = pg_memory._dropped_through(
        "$1", "$2", "k.memory_id", "k.agent", "k.user_id", "k.session_id", "$3"
    )
    assert dropped in sql
    assert "WHERE w.version <= keys.dropped" in sql


def test_a_version_is_dropped_through_the_head_and_the_lowest_revision_above_the_floor() -> None:
    """The newest version a drop can have taken: at or below the key's head and below the
    lowest revision of the memory under the key above the namespace's floor, read by the
    memory's id, either one alone when the other is missing (`least` passes over a NULL)."""
    sql = pg_memory._dropped_through(
        "$1", "$2", "w.memory_id", "w.agent", "w.user_id", "w.session_id", "$3"
    )
    assert sql.startswith(
        "least(coalesce((SELECT c.version FROM loom.memory_current c "
        "WHERE c.org = $1 AND c.namespace = $2 "
        "AND (c.agent, c.user_id, c.session_id, c.memory_key) = "
        "(w.agent, w.user_id, w.session_id, $3)), 0), "
        "(SELECT min(j.version) FROM loom.memory_journal j WHERE j.org = $1 "
        "AND j.memory_id = w.memory_id AND j.namespace = $2 AND j.user_id = w.user_id "
        "AND j.agent = w.agent AND j.session_id = w.session_id AND j.memory_key = $3 "
        "AND j.seq > coalesce((SELECT f.through_seq FROM loom.memory_journal_floor f "
    )


async def test_held_revisions_sends_nothing_it_cannot_store(fake: _PG) -> None:
    mid = str(uuid.uuid4())
    assert await pg_memory.held_revisions("o", "n", "k", []) == set()
    assert await pg_memory.held_revisions(NUL, "n", "k", [(mid, "a", "u", "s", 1)]) == set()
    assert await pg_memory.held_revisions("o", "n", NUL, [(mid, "a", "u", "s", 1)]) == set()
    assert await pg_memory.held_revisions("o", "n", "k", [(mid, NUL, "u", "s", 1)]) == set()
    assert await pg_memory.held_revisions("o", "n", "k", [("no-uuid", "a", "u", "s", 1)]) == set()
    assert fake.calls == []


async def test_live_versions_judge_a_document_by_the_content_hash_it_carries(
    fake: _PG, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A search document that carries its row's content hash is live only while the head
    holds that content: the document of a commit a failover lost carries another hash
    than the head the authority kept. A document at or above its head is live; one below
    it with no hash is judged by the journal's newest revision at or below its version,
    read in a second statement for those alone."""
    sha, head_sha = "ab" * 32, "cd" * 32
    hashed = ("n", "a", "u", "s", "k", "semantic", 7, sha)
    above = ("n", "a", "u", "s", "k1", "", 9, "")
    bare = ("n", "a", "u", "s", "k2", "", 3, "")
    names = "namespace agent user_id session_id memory_key memory_type version content_sha256"
    mid = uuid.uuid4()

    def found(doc: tuple[Any, ...], head_version: int) -> dict[str, Any]:
        heads = {"memory_id": mid, "head_version": head_version, "head_sha": head_sha}
        return {**dict(zip(names.split(), doc, strict=True)), **heads}

    answers = [[found(hashed, 8), found(above, 9), found(bare, 5)], [{"i": 1}]]

    async def fetch(sql: str, *args: Any) -> list[dict[str, Any]]:
        fake.calls.append((sql, args))
        return answers.pop(0)

    monkeypatch.setattr(pg, "fetch", fetch)
    assert await pg_memory.live_versions("o", [hashed, above, bare]) == {hashed, above, bare}
    (heads, heads_args), (journal, journal_args) = fake.calls
    assert heads_args == (
        "o",
        ["n", "n", "n"],
        ["a", "a", "a"],
        ["u", "u", "u"],
        ["s", "s", "s"],
        ["k", "k1", "k2"],
        ["semantic", "", ""],
        [7, 9, 3],
        [sha, "", ""],
    )
    assert "AND (h.content_sha256 = '' OR c.content_sha256 = h.content_sha256)" in heads
    assert "memory_journal" not in heads
    # One head a document, by index, in a probe the planner cannot flatten into a join.
    assert "CROSS JOIN LATERAL (SELECT c.memory_id, c.version, c.content_sha256" in heads
    assert heads.endswith(" LIMIT 1) head WHERE h.version > 0")
    # Only the document below its head reads the journal, above its namespace's floor.
    assert journal_args == ("o", ["n"], ["a"], ["u"], ["s"], ["k2"], [mid], [3], [head_sha])
    assert "AND j.version <= w.version" in journal and "memory_journal_floor" in journal
    fake.calls.clear()
    answers[:] = [[found(bare, 5)], []]
    assert await pg_memory.live_versions("o", [bare]) == set()
    fake.calls.clear()
    assert await pg_memory.live_versions("o", []) == set()
    assert fake.calls == []


@pytest.mark.parametrize(
    ("deleted", "test"),
    [(False, " AND c.row->>'tombstoned_at' IS NULL"), (True, "")],
)
async def test_live_keys_stop_at_the_first_head_of_each_key(
    fake: _PG, deleted: bool, test: str
) -> None:
    """One probe per key that ends at its first head, live by default and of any kind
    when a deleted head counts: a key every identity of the namespace holds costs one
    index entry, not one head per identity."""
    fake.rows = [{"memory_key": "a"}]
    assert await pg_memory.live_keys("o", "n", ["a", "b", NUL], deleted=deleted) == {"a"}
    sql, args = fake.only()
    assert args == ("o", "n", ["a", "b"])
    assert sql == (
        "SELECT w.memory_key FROM unnest($3::text[]) AS w(memory_key) WHERE EXISTS ("
        "SELECT 1 FROM loom.memory_current c WHERE c.org = $1 AND c.namespace = $2 "
        f"AND c.memory_key = w.memory_key{test})"
    )
    fake.calls.clear()
    assert await pg_memory.live_keys("o", "n", [NUL], deleted=deleted) == set()
    assert await pg_memory.live_keys(NUL, "n", ["a"], deleted=deleted) == set()
    assert fake.calls == []
