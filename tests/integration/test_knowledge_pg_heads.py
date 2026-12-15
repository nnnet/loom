"""Knowledge document heads under the Postgres authority, against a server run with
LOOM_STORAGE_AUTHORITY=postgres.

Each test reads Postgres directly (LOOM_PG_DSN) beside the API: the head a read serves
and the deliveries still owed to ClickHouse's loom.documents. Skipped against a server
of the ClickHouse authority.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import os
import time
import uuid
from collections.abc import AsyncIterator
from types import SimpleNamespace
from typing import Any

import httpx
import pytest

from tests.integration._resources import unique_org
from tests.unit.document_admission import admitting

pytestmark = pytest.mark.asyncio


@pytest.fixture
async def pg_conn(control_plane_url: str) -> AsyncIterator[Any]:
    """A connection to the Postgres authority the server under test runs on; skips
    otherwise."""
    import asyncpg

    from server.core import pg

    dsn = os.environ.get("LOOM_PG_DSN") or pytest.skip("LOOM_PG_DSN not set")
    async with httpx.AsyncClient(base_url=control_plane_url, timeout=10) as c:
        health = (await c.get("/v1/health")).json()
    if health.get("storage_authority") != "postgres":
        pytest.skip("the server under test is not of the Postgres authority")
    # Some tests run the authority's code in this process, which reads its own settings.
    assert pg.enabled(), "the pytest process needs LOOM_STORAGE_AUTHORITY=postgres too"
    from server.core.ch import get_client

    conn = await asyncpg.connect(dsn)
    await pg.init_connection(conn)  # jsonb as Python values, as the server's pool reads it
    ch = get_client()
    await ch.connect()
    try:
        yield conn
    finally:
        await ch.disconnect()
        await pg.close_pool()  # the pool the authority's code opened in this process
        await conn.close()


@pytest.fixture
def org() -> str:
    return unique_org("pgdocs")


@pytest.fixture
def ns() -> str:
    return f"kb-{uuid.uuid4().hex[:8]}"


@pytest.fixture
def call(control_plane_url: str, mint_test_token: Any, org: str, ns: str) -> Any:
    token = mint_test_token(org=org, namespaces=["*"], roles=["writer", "admin", "org_admin"])

    async def _call(op: str, body: dict[str, Any]) -> dict[str, Any]:
        async with httpx.AsyncClient(base_url=control_plane_url, timeout=120) as c:
            r = await c.post(
                f"/v1/{op}",
                json={"org": org, "namespace": ns, **body},
                headers={"Authorization": f"Bearer {token}"},
            )
        assert r.status_code == 200, (op, r.text[:400])
        return r.json()

    return _call


async def _head(pg_conn: Any, org: str, ns: str, uri: str) -> dict[str, Any] | None:
    """The head, its row's text opened from under its source's content key."""
    from server.knowledge.domain.sealed_documents import key_sql, open_document

    got = await pg_conn.fetchrow(
        f"SELECT h.version, h.revision, h.deleted, h.row, {key_sql('h')} AS content_key "
        "FROM loom.knowledge_heads h WHERE h.org = $1 AND h.namespace = $2 AND h.source_uri = $3",
        org,
        ns,
        uri,
    )
    if got is None:
        return None
    head = dict(got)
    head["row"] = open_document(head["row"], head.pop("content_key"))
    return head


async def _owed(pg_conn: Any, org: str, ns: str) -> int:
    return int(
        await pg_conn.fetchval(
            # Settled deliveries are published; they wait out the request they replaced.
            "SELECT count(*) FROM loom.knowledge_deliveries "
            "WHERE org = $1 AND namespace = $2 AND NOT settled",
            org,
            ns,
        )
    )


async def _ch_document(org: str, ns: str, uri: str) -> dict[str, Any] | None:
    from server.core.ch import get_client

    return await get_client().query_one(
        "SELECT version, revision, superseded_at, content FROM loom.documents FINAL "
        "WHERE org = {org:String} AND namespace = {ns:String} AND source_uri = {uri:String} "
        "SETTINGS select_sequential_consistency = 1",  # the replica that has the write
        params={"org": org, "ns": ns, "uri": uri},
    )


async def _ch_published(org: str, ns: str, uri: str, columns: list[str]) -> dict[str, Any]:
    from server.core.ch import get_client
    from server.knowledge.store.documents import DOCUMENT_COLUMNS

    assert set(columns) <= set(DOCUMENT_COLUMNS)
    row = await get_client().query_one(
        f"SELECT {', '.join(columns)} FROM loom.documents FINAL "
        "WHERE org = {org:String} AND namespace = {ns:String} AND source_uri = {uri:String} "
        "SETTINGS select_sequential_consistency = 1",
        params={"org": org, "ns": ns, "uri": uri},
    )
    assert row is not None
    return {**row, "doc_id": str(row["doc_id"])}  # a UUID column; the row carries its text


async def test_each_upsert_is_the_head_and_its_clickhouse_row(
    call: Any, pg_conn: Any, org: str, ns: str
) -> None:
    uri = "docs/guide.md"
    await call("knowledge.upsert", {"source_uri": uri, "content": "# Intro\nOld text."})
    out = await call("knowledge.upsert", {"source_uri": uri, "content": "# Intro\nNew text."})
    assert out["chunks_superseded"] >= 1

    head = await _head(pg_conn, org, ns, uri)
    assert head is not None and head["revision"] == 2 and not head["deleted"]
    assert head["row"]["content"] == "# Intro\nNew text."
    from server.knowledge.store.pg_documents import decode_row

    stored = decode_row(head["row"])
    published = await _ch_published(org, ns, uri, list(stored))
    assert published == stored, "the head holds every column of the published row"
    assert stored["version"] == head["version"] and stored["revision"] == 2
    assert await _owed(pg_conn, org, ns) == 0  # each publication finished in its request

    got = await call("knowledge.get", {"source_uri": uri})
    assert got["found"] and got["content"] == "# Intro\nNew text."
    hits = await call("knowledge.search", {"query": "Old text", "top_k": 10})
    assert all("Old text" not in h["content"] for h in hits["results"])


async def test_a_delete_is_a_deleted_head_and_the_get_finds_nothing(
    call: Any, pg_conn: Any, org: str, ns: str
) -> None:
    uri = "docs/gone.md"
    await call("knowledge.add", {"source_uri": uri, "content": "Soon gone."})
    out = await call("knowledge.delete", {"source_uri": uri})
    assert out["deleted"] and out["chunks_tombstoned"] >= 1

    head = await _head(pg_conn, org, ns, uri)
    assert head is not None and head["deleted"]
    ch_row = await _ch_document(org, ns, uri)
    assert ch_row is not None and ch_row["superseded_at"] is not None
    assert int(ch_row["version"]) == head["version"]
    assert not (await call("knowledge.get", {"source_uri": uri}))["found"]
    again = await call("knowledge.delete", {"source_uri": uri})
    assert not again["deleted"]


async def test_the_head_lists_answer_each_live_head_s_permission_list(
    call: Any, pg_conn: Any, org: str, ns: str
) -> None:
    from server.knowledge.domain import access_list
    from server.knowledge.store import documents, pg_documents

    await call("knowledge.add", {"source_uri": "docs/kept.md", "content": "Kept."})
    await call("knowledge.add", {"source_uri": "docs/listed.md", "content": "Listed."})
    await call("knowledge.add", {"source_uri": "docs/gone.md", "content": "Soon gone."})
    await call("knowledge.delete", {"source_uri": "docs/gone.md"})
    # A row whose list a mirrored source's turn wrote, as that turn writes it.
    listed = access_list.to_json(access_list.AccessList(emails=("ann@example.com",)))
    doc = await documents.get_one(org, ns, "docs/listed.md")
    assert doc is not None
    row = documents.build_document_row(
        doc, version=documents.version_past(doc.version), access_json=listed
    )
    await documents.insert_one(row, admission=admitting(row), over=doc.version)
    uris = ["docs/kept.md", "docs/listed.md", "docs/gone.md", "docs/none.md"]
    lists = await pg_documents.head_lists(org, ns, uris)
    assert lists == {"docs/kept.md": "", "docs/listed.md": listed}
    # The rewrite carried the row's chunks: the document is still found by its text.
    head = await _head(pg_conn, org, ns, "docs/listed.md")
    assert head["revision"] == doc.revision
    hits = await call("knowledge.search", {"query": "Listed", "top_k": 5})
    assert any(h["source_uri"] == "docs/listed.md" for h in hits["results"])


async def _seed_head(
    pg_conn: Any, org: str, ns: str, uri: str, version: int, *, deleted: bool, actor: str
) -> None:
    await pg_conn.execute(
        "INSERT INTO loom.knowledge_heads "
        "(org, namespace, source_uri, version, revision, deleted, user_id, row) "
        "VALUES ($1, $2, $3, $4, 1, $5, '-', $6::text::jsonb)",
        org,
        ns,
        uri,
        version,
        deleted,
        json.dumps({"source_uri": uri, "actor": actor, "content": "text"}),
    )


async def _seed_delivery(
    pg_conn: Any, org: str, ns: str, uri: str, version: int, *, parked: bool = False
) -> None:
    # Leased a day ahead, or parked, so no delivery worker claims it.
    lease = "'infinity', now(), 10" if parked else "now() + interval '1 day', NULL, 0"
    await pg_conn.execute(
        "INSERT INTO loom.knowledge_deliveries (org, namespace, source_uri, version, "
        "user_id, row, targets, lease_until, fenced_until, attempts) "
        f"VALUES ($1, $2, $3, $4, '-', '{{}}'::jsonb, 1, {lease})",
        org,
        ns,
        uri,
        version,
    )


def _plan_nodes(node: dict[str, Any]) -> list[dict[str, Any]]:
    return [node] + [n for child in node.get("Plans", []) for n in _plan_nodes(child)]


def _by_key(node: dict[str, Any], index: str, *conditions: str) -> bool:
    return (
        node["Node Type"] == "Index Scan"
        and node.get("Index Name") == index
        and all(c in node.get("Index Cond", "") for c in conditions)
    )


def _scans(plan: Any) -> tuple[dict[str, Any], dict[str, Any], list[dict[str, Any]]]:
    """The plan's one scan of the deliveries, its one scan of the heads, every node. A read
    of the text selects each head's content key beside it: one probe of its key partition
    by primary key for each head read."""
    walked = _plan_nodes((json.loads(plan) if isinstance(plan, str) else plan)[0]["Plan"])
    keys = [n for n in walked if n.get("Relation Name", "").startswith("content_keys")]
    assert all(n["Node Type"] == "Index Scan" for n in keys if n["Actual Loops"]), walked
    read = sorted(
        (
            n
            for n in walked
            if "Relation Name" in n and n["Node Type"] != "ModifyTable" and n not in keys
        ),
        key=lambda n: n["Relation Name"],
    )
    assert [n["Relation Name"] for n in read] == ["knowledge_deliveries", "knowledge_heads"]
    assert sum(n["Actual Loops"] for n in keys) <= read[1]["Actual Loops"], walked
    return read[0], read[1], walked


def _rows_read(node: dict[str, Any]) -> float:
    """The rows a scan read in one loop, which EXPLAIN reports as the average of its loops."""
    return float(node["Actual Rows"] + node.get("Rows Removed by Filter", 0))


# One organization's heads, or its deliveries, at a prefix followed by 1 to a count.
_MANY_HEADS = (
    "INSERT INTO loom.knowledge_heads "
    "(org, namespace, source_uri, version, revision, deleted, user_id, row) "
    "SELECT $1, $2, $3::text || n::text, 1, 1, false, '-', "
    "jsonb_build_object('actor', $4::text, 'content', 'text') FROM generate_series(1, $5) n"
)
_MANY_DELIVERIES = (
    "INSERT INTO loom.knowledge_deliveries (org, namespace, source_uri, version, "
    "user_id, row, targets, lease_until, settled) "
    "SELECT $1, $2, $3::text || n::text, 1, '-', '{}'::jsonb, 1, "
    "now() + interval '1 day', $5 FROM generate_series(1, $4) n"
)


async def test_owed_heads_names_only_the_sources_own_heads(
    pg_conn: Any, org: str, ns: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.core import pg
    from server.knowledge.domain.assigned_source import assigned_prefix
    from server.knowledge.domain.sources import SYNC_WORKER_ACTOR
    from server.knowledge.store import pg_documents

    first, second = str(uuid.uuid4()), str(uuid.uuid4())
    p, q = assigned_prefix(first), assigned_prefix(second)
    sync = SYNC_WORKER_ACTOR
    try:
        # x: a live copy whose commit is owed.
        await _seed_head(pg_conn, org, ns, p + "x", 2, deleted=False, actor=sync)
        await _seed_delivery(pg_conn, org, ns, p + "x", 2)
        # y: a tombstone owed over a live version still owed.
        await _seed_head(pg_conn, org, ns, p + "y", 2, deleted=True, actor=sync)
        await _seed_delivery(pg_conn, org, ns, p + "y", 2)
        await _seed_delivery(pg_conn, org, ns, p + "y", 1)
        # z: a member's own document at a copy address, parked.
        await _seed_head(pg_conn, org, ns, p + "z", 1, deleted=False, actor="wes")
        await _seed_delivery(pg_conn, org, ns, p + "z", 1, parked=True)
        # v: published at its head, an older version parked.
        await _seed_head(pg_conn, org, ns, p + "v", 3, deleted=False, actor=sync)
        await _seed_delivery(pg_conn, org, ns, p + "v", 2, parked=True)
        # An id that continues past the first one's without the ':'.
        alike = f"source-doc:{first}x:w"
        await _seed_head(pg_conn, org, ns, alike, 1, deleted=False, actor=sync)
        await _seed_delivery(pg_conn, org, ns, alike, 1)
        # The second source's copy, parked.
        await _seed_head(pg_conn, org, ns, q + "p", 1, deleted=False, actor=sync)
        await _seed_delivery(pg_conn, org, ns, q + "p", 1, parked=True)

        async def owed(prefix: str, after: str = "", *, tombstones: bool = False) -> list[str]:
            return await pg_documents.owed_heads(
                org, ns, prefix, sync, after, 500, tombstones=tombstones
            )

        assert await owed(p) == [p + "x"]
        assert await owed(p, tombstones=True) == [p + "x", p + "y"]
        assert await owed(p, p + "x") == []
        assert await owed(q) == [q + "p"]
        # At named addresses: live heads the sync wrote, whatever their source.
        asked = [p + name for name in "xyzv"] + [q + "p", p + "\x00"]
        at = await pg_documents.owed_heads_at(org, ns, asked, sync)
        assert at == sorted([p + "x", q + "p"])

        # One range of the deliveries' primary key, then each delivery's head by its key.
        sent: list[Any] = []
        fetch = pg.fetch

        async def record(sql: str, *args: Any) -> list[Any]:
            sent.append((sql, args))
            return await fetch(sql, *args)

        monkeypatch.setattr(pg, "fetch", record)
        await owed(p)
        ((sql, args),) = sent
        # Beside a third source's owed copies, under statistics taken with them. The
        # rollback removes the rows and the column statistics.
        third = assigned_prefix(str(uuid.uuid4()))
        beside = pg_conn.transaction()
        await beside.start()
        try:
            await pg_conn.execute(_MANY_HEADS, org, ns, third, sync, 2000)
            await pg_conn.execute(_MANY_DELIVERIES, org, ns, third, 2000, False)
            await pg_conn.execute("ANALYZE loom.knowledge_heads, loom.knowledge_deliveries")
            plan = await pg_conn.fetchval(
                f"EXPLAIN (ANALYZE, TIMING OFF, FORMAT JSON) {sql}", *args
            )
        finally:
            await beside.rollback()

        deliveries, heads, walked = _scans(plan)
        bounds = ("source_uri >= ", "source_uri < ")
        assert _by_key(deliveries, "knowledge_deliveries_pkey", *bounds), walked
        # The source's own five (x, y twice, z, v), read once: none of the third source's.
        assert deliveries["Actual Loops"] == 1, walked
        assert _rows_read(deliveries) == 5, walked
        assert _by_key(heads, "knowledge_heads_pkey", "source_uri = d.source_uri"), walked

        await pg_conn.execute(
            "UPDATE loom.knowledge_deliveries SET settled = true "
            "WHERE org = $1 AND namespace = $2 AND source_uri = $3",
            org,
            ns,
            p + "x",
        )
        assert await owed(p) == []
    finally:
        for table in ("knowledge_deliveries", "knowledge_heads"):
            await pg_conn.execute(f"DELETE FROM loom.{table} WHERE org = $1", org)


async def test_head_reads_keep_to_the_rows_asked_under_statistics_of_a_quiet_queue(
    pg_conn: Any, org: str, ns: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Statistics taken while no delivery is owed say the owed queue's index is empty and
    know nothing of the organization. A plan chosen on those estimates reads every head
    of the namespace and, for each, every tenant's owed deliveries. The statements' shape
    keeps both owed reads on the source's own deliveries and each one's head by its key,
    and keeps the read of heads at addresses (`heads`) and the drop of a head that owes
    nothing (`drop_unbacked`) on the heads asked and each one's own deliveries."""
    from server.core import pg
    from server.knowledge.domain.assigned_source import assigned_prefix
    from server.knowledge.domain.sources import SYNC_WORKER_ACTOR
    from server.knowledge.store import pg_documents

    sync = SYNC_WORKER_ACTOR
    p, near, far = (assigned_prefix(str(uuid.uuid4())) for _ in range(3))
    sent: list[tuple[str, tuple[Any, ...]]] = []

    async def record(sql: str, *args: Any) -> list[Any]:
        sent.append((sql, args))
        return []

    async def sent_alone(sql: str, *args: Any) -> str:
        return ""  # the drop's lock and key statements, which read no heads

    @contextlib.asynccontextmanager
    async def recording() -> AsyncIterator[Any]:
        yield SimpleNamespace(fetchval=record, execute=sent_alone)

    monkeypatch.setattr(pg, "fetch", record)
    monkeypatch.setattr(pg, "transaction", recording)
    asked = [p + name for name in "xyzv"]
    await pg_documents.owed_heads(org, ns, p, sync, "", 500, tombstones=True)
    await pg_documents.owed_heads_at(org, ns, asked, sync)
    await pg_documents.heads(org, ns, asked)
    await pg_documents.drop_unbacked(org, ns, p + "x", 2)

    # Every row below is rolled back, and with it the column statistics.
    quiet = pg_conn.transaction()
    await quiet.start()
    try:
        # A quiet queue: other organizations' heads, each delivery settled.
        for i in range(3):
            await pg_conn.execute(_MANY_HEADS, f"{org}-quiet-{i}", ns, far, sync, 1000)
            await pg_conn.execute(_MANY_DELIVERIES, f"{org}-quiet-{i}", ns, far, 1000, True)
        await pg_conn.execute("ANALYZE loom.knowledge_heads, loom.knowledge_deliveries")
        # The queue fills, and nothing analyzes the tables again: 20,000 owed deliveries
        # of other organizations, 4000 other documents and another source's 300 owed
        # copies in the namespace, and the source's own five deliveries (x, y twice, z, v).
        for i in range(20):
            await pg_conn.execute(_MANY_DELIVERIES, f"{org}-busy-{i}", ns, far, 1000, False)
        await pg_conn.execute(_MANY_HEADS, org, ns, "docs/", "ann", 4000)
        await pg_conn.execute(_MANY_HEADS, org, ns, near, sync, 300)
        await pg_conn.execute(_MANY_DELIVERIES, org, ns, near, 300, False)
        await _seed_head(pg_conn, org, ns, p + "x", 2, deleted=False, actor=sync)
        await _seed_delivery(pg_conn, org, ns, p + "x", 2)
        await _seed_head(pg_conn, org, ns, p + "y", 2, deleted=True, actor=sync)
        await _seed_delivery(pg_conn, org, ns, p + "y", 2)
        await _seed_delivery(pg_conn, org, ns, p + "y", 1)
        await _seed_head(pg_conn, org, ns, p + "z", 1, deleted=False, actor="wes")
        await _seed_delivery(pg_conn, org, ns, p + "z", 1, parked=True)
        await _seed_head(pg_conn, org, ns, p + "v", 3, deleted=False, actor=sync)
        await _seed_delivery(pg_conn, org, ns, p + "v", 2, parked=True)
        answers = [await pg_conn.fetch(sql, *args) for sql, args in sent]
        plans = [
            await pg_conn.fetchval(f"EXPLAIN (ANALYZE, TIMING OFF, FORMAT JSON) {sql}", *args)
            for sql, args in sent
        ]
    finally:
        await quiet.rollback()
    owed, owed_at, heads_at, dropped = answers
    assert [[r["source_uri"] for r in rows] for rows in (owed, owed_at)] == [
        [p + "x", p + "y"],
        [p + "x"],
    ]
    # v's head is newer than its parked delivery, and x's owed delivery keeps its head.
    assert {r["source_uri"]: r["owed"] for r in heads_at} == {
        p + "x": True,
        p + "y": True,
        p + "z": True,
        p + "v": False,
    }
    assert dropped == []

    # The range read ends before the next prefix; the read at addresses, at the last one.
    for plan, last in zip(plans[:2], ("source_uri < ", "source_uri <= "), strict=True):
        found, head, walked = _scans(plan)
        assert _by_key(found, "knowledge_deliveries_pkey", "source_uri >= ", last), walked
        # The source's own five, read once: no other source's and no other tenant's.
        assert found["Actual Loops"] == 1, walked
        assert _rows_read(found) == 5, walked
        # One head for each of the five, at the delivery's own address.
        assert _by_key(head, "knowledge_heads_pkey", "source_uri = d.source_uri"), walked
        assert head["Actual Loops"] == 5, walked
    # The heads at four addresses: each by its key, and for each the one delivery of its
    # version by its key.
    found, head, walked = _scans(plans[2])
    assert _by_key(head, "knowledge_heads_pkey", "source_uri = a.source_uri"), walked
    assert (head["Actual Loops"], _rows_read(head)) == (4, 1), walked
    at_version = ("source_uri = h.source_uri", "version = h.version")
    assert _by_key(found, "knowledge_deliveries_pkey", *at_version), walked
    assert found["Actual Loops"] == 4 and _rows_read(found) <= 1, walked
    # The drop of x's head: that head by its key, and its one delivery by its key.
    found, head, walked = _scans(plans[3])
    assert _by_key(head, "knowledge_heads_pkey", "source_uri = "), walked
    assert (head["Actual Loops"], _rows_read(head)) == (1, 1), walked
    assert _by_key(found, "knowledge_deliveries_pkey", "source_uri = h.source_uri"), walked
    assert (found["Actual Loops"], _rows_read(found)) == (1, 1), walked


async def test_heads_reads_each_address_by_its_key_in_an_organization_larger_than_most(
    pg_conn: Any, org: str, ns: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """`heads` binds the organization through a scalar subquery, which the planner prices
    as the average organization. A list of more addresses than that one holds heads, read
    in one scan, costs less through the index by user, which reads every head of the
    caller's organization. `heads` looks each address up on its own, so the length of the
    list never enters the price."""
    from server.core import pg
    from server.knowledge.store import pg_documents

    sent: list[tuple[str, tuple[Any, ...]]] = []

    async def record(sql: str, *args: Any) -> list[Any]:
        sent.append((sql, args))
        return []

    monkeypatch.setattr(pg, "fetch", record)
    await pg_documents.heads(org, ns, [f"docs/{n}" for n in range(101, 201)])
    ((sql, args),) = sent
    # Every row below is rolled back, and with it the column statistics.
    skewed = pg_conn.transaction()
    await skewed.start()
    try:
        # 300 organizations of 20 documents, each delivery settled, and one of 5000 that
        # owes its first 150: half of the 100 asked.
        for i in range(300):
            await pg_conn.execute(_MANY_HEADS, f"{org}-small-{i}", ns, "docs/", "ann", 20)
            await pg_conn.execute(_MANY_DELIVERIES, f"{org}-small-{i}", ns, "docs/", 20, True)
        await pg_conn.execute(_MANY_HEADS, org, ns, "docs/", "ann", 5000)
        await pg_conn.execute(_MANY_DELIVERIES, org, ns, "docs/", 150, False)
        await pg_conn.execute("ANALYZE loom.knowledge_heads, loom.knowledge_deliveries")
        got = await pg_conn.fetch(sql, *args)
        plan = await pg_conn.fetchval(f"EXPLAIN (ANALYZE, TIMING OFF, FORMAT JSON) {sql}", *args)
    finally:
        await skewed.rollback()
    assert {r["source_uri"]: r["owed"] for r in got} == {
        f"docs/{n}": n <= 150 for n in range(101, 201)
    }
    found, head, walked = _scans(plan)
    # One head for each of the 100 addresses, by its key: none of the other 4900.
    assert _by_key(head, "knowledge_heads_pkey", "source_uri = a.source_uri"), walked
    assert (head["Actual Loops"], _rows_read(head)) == (100, 1), walked
    at_version = ("source_uri = h.source_uri", "version = h.version")
    assert _by_key(found, "knowledge_deliveries_pkey", *at_version), walked
    assert found["Actual Loops"] == 100 and _rows_read(found) <= 1, walked


async def test_an_owed_delivery_counts_only_for_the_source_whose_addresses_it_ends(
    pg_conn: Any, org: str, ns: str
) -> None:
    from server.knowledge.store import pg_documents

    # Leased a day ahead, so no delivery worker claims these rows; removed at the end.
    for uri in ("https://docs.example.com/d/1#sid-a", "https://docs.example.com/d/2#sid-b"):
        await pg_conn.execute(
            "INSERT INTO loom.knowledge_deliveries "
            "(org, namespace, source_uri, version, user_id, row, targets, lease_until) "
            "VALUES ($1, $2, $3, 1, '-', '{}'::jsonb, 1, now() + interval '1 day')",
            org,
            ns,
            uri,
        )
    try:
        assert await pg_documents.owed_ending(org, ns, "#sid-a") == "owed"
        assert await pg_documents.owed_ending(org, ns, "#sid-c") == ""
        await pg_conn.execute(
            "UPDATE loom.knowledge_deliveries SET settled = true "
            "WHERE org = $1 AND namespace = $2 AND source_uri LIKE '%#sid-a'",
            org,
            ns,
        )
        assert await pg_documents.owed_ending(org, ns, "#sid-a") == ""
        assert await pg_documents.owed_ending(org, ns, "#sid-b") == "owed"  # the other's
        await pg_conn.execute(
            "UPDATE loom.knowledge_deliveries SET lease_until = 'infinity', "
            "fenced_until = now(), attempts = 10 "
            "WHERE org = $1 AND namespace = $2 AND source_uri LIKE '%#sid-b'",
            org,
            ns,
        )
        assert await pg_documents.owed_ending(org, ns, "#sid-b") == "parked"
    finally:
        await pg_conn.execute(
            "DELETE FROM loom.knowledge_deliveries WHERE org = $1 AND namespace = $2", org, ns
        )


async def test_a_commit_over_a_version_its_writer_did_not_read_is_refused(
    call: Any, pg_conn: Any, org: str, ns: str
) -> None:
    from server.knowledge.store import documents as documents_repo
    from server.knowledge.store import pg_documents

    uri = "docs/raced.md"
    await call("knowledge.add", {"source_uri": uri, "content": "First."})
    head = await _head(pg_conn, org, ns, uri)
    live = await documents_repo.get_one(org, ns, uri)
    assert live is not None and live.version == head["version"]

    stale = documents_repo.build_document_row(live, version=head["version"] + 1, title="stale")
    with pytest.raises(pg_documents.HeadMoved):
        await documents_repo.insert_one(stale, admission=admitting(stale), over=head["version"] - 1)
    after = await _head(pg_conn, org, ns, uri)
    assert after["version"] == head["version"] and await _owed(pg_conn, org, ns) == 0


async def test_a_source_written_before_its_namespace_had_heads_is_adopted(
    call: Any, pg_conn: Any, org: str, ns: str
) -> None:
    """A loom.documents row with no head (an earlier build's write) is read from
    ClickHouse, and the source's next write takes its first head over it."""
    from server.knowledge.store import documents as documents_repo

    uri = "docs/older.md"
    await call("knowledge.add", {"source_uri": uri, "content": "Written before heads."})
    await pg_conn.execute(
        "DELETE FROM loom.knowledge_heads WHERE org = $1 AND namespace = $2", org, ns
    )
    got = await call("knowledge.get", {"source_uri": uri})
    assert got["found"] and got["content"] == "Written before heads."
    read = await documents_repo.get_one(org, ns, uri)
    assert read is not None

    await call("knowledge.upsert", {"source_uri": uri, "content": "Written after heads."})
    head = await _head(pg_conn, org, ns, uri)
    assert head is not None and head["version"] > read.version and head["revision"] == 2
    assert (await call("knowledge.get", {"source_uri": uri}))["content"] == "Written after heads."


async def test_a_deleted_source_is_missing_and_a_live_one_without_a_head_is_found(
    call: Any, pg_conn: Any, org: str, ns: str
) -> None:
    """`knowledge.citations.check` answers a deleted document as missing, and a live one
    whose head is gone as found."""
    quote = "keeps every pinned row"
    texts = {"docs/a.md": "Retention keeps every pinned row.", "docs/b.md": f"B {quote}."}
    for uri, text in texts.items():
        await call("knowledge.add", {"source_uri": uri, "content": text})

    async def verdict(uri: str) -> tuple[str, str]:
        out = await call(
            "knowledge.citations.check",
            {"citations": [{"ref": {"key": uri, "version": 1}, "quote": quote}]},
        )
        (answer,) = out["citations"]
        return answer["verdict"], answer.get("reason", "")

    assert await verdict("docs/a.md") == ("found", "")
    await call("knowledge.delete", {"source_uri": "docs/a.md"})
    assert await verdict("docs/a.md") == ("unchecked", "missing")

    await pg_conn.execute(
        "DELETE FROM loom.knowledge_heads WHERE org = $1 AND namespace = $2 AND source_uri = $3",
        org,
        ns,
        "docs/b.md",
    )
    assert await verdict("docs/b.md") == ("found", "")


async def test_removal_hides_an_owed_copy_at_its_tombstone(
    pg_conn: Any,
    control_plane_url: str,
    mint_test_token: Any,
    ch_client: Any,
    worker_source_org: Any,
) -> None:
    """A copy a sync turn committed whose publication to ClickHouse is still owed: the
    removal tombstones it from its head, so no read serves it once `remove` answers, and
    the owed live version published later stays under the tombstone."""
    from unittest import mock

    from server.core.pg_lease import PublicationPending
    from server.knowledge.api.models_knowledge import KnowledgeUpsertInput
    from server.knowledge.app import pg_delivery, writes
    from server.knowledge.domain.assigned_source import assigned_uri
    from server.knowledge.domain.sources import SYNC_WORKER_ACTOR
    from server.knowledge.store import documents as documents_repo
    from server.memory.domain.provenance import pipeline_actor
    from tests.integration.test_assigned_source_ch import (
        HOME,
        HOST,
        _agent_home,
        _assignment,
        _post,
    )

    org = worker_source_org(unique_org("owed-copy"))
    _agent_home(ch_client, org)
    at = {"org": org, "namespace": HOME}
    host = mint_test_token(org=org, namespaces=[HOME], roles=["admin"], subject=HOST)
    reader = mint_test_token(org=org, namespaces=[HOME], roles=["viewer"], subject="vera")
    made = _post(control_plane_url, host, "knowledge.source.worker_assign", _assignment(org))
    assert made.status_code == 200, made.text[:300]
    uri = assigned_uri(made.json()["source_id"], "page-0")

    def hit() -> bool:
        query = {**at, "query": "airship hangar inventory", "top_k": 10}
        found = _post(control_plane_url, reader, "knowledge.search", query)
        assert found.status_code == 200, found.text[:300]
        return uri in {h["source_uri"] for h in found.json()["results"]}

    def held() -> bool:
        got = _post(control_plane_url, reader, "knowledge.get", {**at, "source_uri": uri})
        assert got.status_code == 200, got.text[:300]
        return bool(got.json()["found"])

    async def refuse(*args: Any, **kw: Any) -> None:
        raise RuntimeError("ClickHouse refused the row")

    try:
        # Committed with its chunks; its row never reaches ClickHouse.
        with (
            pipeline_actor(SYNC_WORKER_ACTOR),
            mock.patch.object(documents_repo, "publish", refuse),
            contextlib.suppress(PublicationPending),
        ):
            await writes.handle_knowledge_upsert(
                KnowledgeUpsertInput(
                    org=org,
                    namespace=HOME,
                    source_uri=uri,
                    content="Airship hangar inventory. " + "Count the mooring lines. " * 6,
                    title="Hangar",
                    tags=["source:notes"],
                    source_class="imported",
                )
            )
        # Leased a day ahead, so no delivery worker publishes it meanwhile.
        await pg_conn.execute(
            "UPDATE loom.knowledge_deliveries SET lease_until = now() + interval '1 day' "
            "WHERE org = $1 AND namespace = $2 AND source_uri = $3",
            org,
            HOME,
            uri,
        )
        assert await _ch_document(org, HOME, uri) is None
        assert held() and hit()

        remove = {**at, "name": "notes", "confirm": "notes"}
        removed = _post(control_plane_url, host, "knowledge.source.remove", remove)
        assert removed.status_code == 200, removed.text[:300]
        assert removed.json()["documents_pending"] == 0
        assert not held() and not hit()
        head = await _head(pg_conn, org, HOME, uri)
        assert head is not None and head["deleted"]
        owed = await pg_conn.fetchval(
            "SELECT count(*) FROM loom.knowledge_deliveries WHERE org = $1 AND namespace = $2 "
            "AND source_uri = $3 AND version = $4 AND NOT settled",
            org,
            HOME,
            uri,
            head["version"],
        )
        assert owed == 0

        # The live version published after its tombstone stays under it.
        await pg_conn.execute(
            "UPDATE loom.knowledge_deliveries SET lease_until = now() - interval '1 second' "
            "WHERE org = $1 AND namespace = $2 AND source_uri = $3 AND NOT settled",
            org,
            HOME,
            uri,
        )
        deadline = time.monotonic() + 30
        while await _owed(pg_conn, org, HOME) and time.monotonic() < deadline:
            await pg_delivery.publish_due(100)
            await asyncio.sleep(0.2)
        assert await _owed(pg_conn, org, HOME) == 0
        ch_row = await _ch_document(org, HOME, uri)
        assert ch_row is not None and ch_row["superseded_at"] is not None
        assert int(ch_row["version"]) == int(head["version"])
        assert not held() and not hit()
    finally:
        for table in ("knowledge_deliveries", "knowledge_heads"):
            await pg_conn.execute(f"DELETE FROM loom.{table} WHERE org = $1", org)


async def test_a_delivery_its_request_left_is_published_by_the_worker(
    pg_conn: Any, org: str, ns: str
) -> None:
    """A commit whose request stopped before ClickHouse: the delivery worker publishes
    the row once its lease runs out, its retirement bit included (the source has no older
    chunks here; the unit tests pin the retirement)."""
    from server.knowledge.app import pg_delivery
    from server.knowledge.store import documents as documents_repo
    from server.knowledge.store import pg_documents

    uri = "docs/stranded.md"
    row = documents_repo.build_document_row(
        prior=None,
        org=org,
        namespace=ns,
        source_uri=uri,
        content="Only Postgres has it.",
        version=time.time_ns(),
        revision=1,
    )
    await pg_documents.commit(
        [row],
        over={},
        targets={uri: pg_documents.DOCUMENT_ROW | pg_documents.RETIRE_OLDER},
    )
    assert await _ch_document(org, ns, uri) is None
    assert (await documents_repo.get_one(org, ns, uri)) is not None  # the head serves it

    await pg_conn.execute(
        "UPDATE loom.knowledge_deliveries SET lease_until = now() - interval '1 second' "
        "WHERE org = $1 AND namespace = $2",
        org,
        ns,
    )
    # This process's pass, or the server's delivery worker when it claims first.
    deadline = time.monotonic() + 30
    while (ch_row := await _ch_document(org, ns, uri)) is None and time.monotonic() < deadline:
        await pg_delivery.publish_due(100)
        await asyncio.sleep(0.2)
    assert ch_row is not None and int(ch_row["version"]) == int(row["version"])
    for _ in range(150):  # the publisher settles its delivery after the insert
        if not await _owed(pg_conn, org, ns):
            break
        await asyncio.sleep(0.2)
    assert await _owed(pg_conn, org, ns) == 0
    settled = await pg_conn.fetchval(  # kept until the request it replaced is waited out
        "SELECT count(*) FROM loom.knowledge_deliveries "
        "WHERE org = $1 AND namespace = $2 AND settled",
        org,
        ns,
    )
    assert settled == 1


async def test_unpublished_commit_is_seen(call: Any, pg_conn: Any, org: str, ns: str) -> None:
    """`knowledge.citations.check` compares a quote with a commit ClickHouse does not
    have yet: its identifier read and its text read both take the head."""
    from server.core.hashing import canonical_document_text, sha256_text
    from server.knowledge.store import documents as documents_repo
    from server.knowledge.store import pg_documents

    uri = "docs/unpublished.md"
    text = "Only Postgres holds this sentence so far, and the check reads it there."
    row = documents_repo.build_document_row(
        prior=None,
        org=org,
        namespace=ns,
        source_uri=uri,
        content=text,
        version=time.time_ns(),
        revision=1,
    )
    await pg_documents.commit(
        [row],
        over={},
        targets={uri: pg_documents.DOCUMENT_ROW | pg_documents.RETIRE_OLDER},
    )
    # Leased a day ahead, so no delivery worker publishes the row under the check.
    await pg_conn.execute(
        "UPDATE loom.knowledge_deliveries SET lease_until = now() + interval '1 day' "
        "WHERE org = $1 AND namespace = $2",
        org,
        ns,
    )
    try:
        ref = {"key": uri, "version": 1}
        out = await call(
            "knowledge.citations.check",
            {
                "citations": [
                    {"ref": ref, "quote": "Only Postgres holds this sentence"},
                    {"ref": ref, "quote": "Only ClickHouse holds this sentence"},
                    {"ref": {"key": uri, "version": 2}, "quote": "Only Postgres holds this"},
                ]
            },
        )
        assert await _ch_document(org, ns, uri) is None  # the head answered, not a publication
    finally:
        await pg_conn.execute(
            "DELETE FROM loom.knowledge_deliveries WHERE org = $1 AND namespace = $2", org, ns
        )
    found, altered, other_revision = out["citations"]
    assert found["verdict"] == "found"
    assert found["text_sha256"] == sha256_text(canonical_document_text(text))
    assert altered["verdict"] == "not_in_cited_revision"
    assert (other_revision["verdict"], other_revision["reason"]) == ("unchecked", "superseded")


async def test_a_namespace_erasure_leaves_no_knowledge_heads(
    call: Any, pg_conn: Any, org: str, ns: str
) -> None:
    for i in range(3):
        await call("knowledge.add", {"source_uri": f"docs/{i}.md", "content": f"Page {i}."})
    out = await call(
        "erasure.request", {"scope_type": "namespace", "scope_value": ns, "requester": "t"}
    )
    assert out["status"] == "completed", out
    steps = {s["step"]: s for s in out["steps"]}
    assert steps["pg_knowledge.delete"]["rows_affected"] >= 3
    for table in ("loom.knowledge_heads", "loom.knowledge_deliveries"):
        assert (
            await pg_conn.fetchval(
                f"SELECT count(*) FROM {table} WHERE org = $1 AND namespace = $2", org, ns
            )
            == 0
        ), table


async def test_a_newer_row_a_build_without_heads_wrote_is_served_and_adopted(
    call: Any, pg_conn: Any, org: str, ns: str
) -> None:
    """A rolling upgrade's older replica writes loom.documents alone: the newer row
    serves over the head, and the source's next commit replaces the head over it."""
    from server.knowledge.store import documents as documents_repo

    uri = "docs/mixed.md"
    await call("knowledge.add", {"source_uri": uri, "content": "Written with a head."})
    head = await _head(pg_conn, org, ns, uri)
    live = await documents_repo.get_one(org, ns, uri)
    assert live is not None
    older_build = documents_repo.build_document_row(
        live, version=head["version"] + 1, content="Written without one.", revision=2
    )
    await documents_repo.publish([older_build])
    assert (await call("knowledge.get", {"source_uri": uri}))["content"] == "Written without one."

    await call("knowledge.upsert", {"source_uri": uri, "content": "Written with one again."})
    after = await _head(pg_conn, org, ns, uri)
    assert after["version"] > older_build["version"] and after["revision"] == 3
    got = await call("knowledge.get", {"source_uri": uri})
    assert got["content"] == "Written with one again."


async def test_a_source_a_build_without_heads_erased_is_not_served_from_its_head(
    call: Any, pg_conn: Any, org: str, ns: str, ch_client: Any
) -> None:
    """An older replica's erasure removes the source's ClickHouse rows and leaves its
    head: the head owes nothing, so the read drops it, and the source can be written
    again."""
    uri = "docs/erased.md"
    await call("knowledge.add", {"source_uri": uri, "content": "Erased by an older build."})
    ch_client.command(
        "DELETE FROM loom.documents WHERE org = {org:String} AND namespace = {ns:String}",
        parameters={"org": org, "ns": ns},
    )
    assert not (await call("knowledge.get", {"source_uri": uri}))["found"]
    assert await _head(pg_conn, org, ns, uri) is None

    await call("knowledge.add", {"source_uri": uri, "content": "Written again."})
    assert (await call("knowledge.get", {"source_uri": uri}))["content"] == "Written again."


async def test_of_two_first_commits_of_a_source_one_is_refused(
    pg_conn: Any, org: str, ns: str
) -> None:
    """Neither writer read a head: a lock taken on a row that does not exist holds
    nothing, so the head's insert itself decides."""
    from server.knowledge.store import documents as documents_repo
    from server.knowledge.store import pg_documents

    uri = "docs/first.md"
    rows = [
        documents_repo.build_document_row(
            prior=None,
            org=org,
            namespace=ns,
            source_uri=uri,
            content=f"Writer {i}.",
            version=time.time_ns(),
        )
        for i in range(2)
    ]
    got = await asyncio.gather(
        *(
            pg_documents.commit([r], over={}, targets={uri: pg_documents.DOCUMENT_ROW})
            for r in rows
        ),
        return_exceptions=True,
    )
    assert sorted(type(g).__name__ for g in got) == ["HeadMoved", "float"]
    won = rows[[i for i, g in enumerate(got) if isinstance(g, float)][0]]
    head = await _head(pg_conn, org, ns, uri)
    assert head["version"] == won["version"] and await _owed(pg_conn, org, ns) == 1


async def test_an_erasure_over_a_parked_delivery_completes(
    call: Any, pg_conn: Any, org: str, ns: str, control_plane_url: str
) -> None:
    """A parked delivery's lease is endless: the erasure waits only as long as its last
    send could still land (`fenced_until`), here not at all."""
    from server.knowledge.store import documents as documents_repo
    from server.knowledge.store import pg_documents

    uri = "docs/parked.md"
    row = documents_repo.build_document_row(
        prior=None,
        org=org,
        namespace=ns,
        source_uri=uri,
        content="Never published.",
        version=time.time_ns(),
    )
    await pg_documents.commit([row], over={}, targets={uri: pg_documents.DOCUMENT_ROW})
    await pg_conn.execute(  # parked an hour ago: its last send cannot land any more
        "UPDATE loom.knowledge_deliveries SET lease_until = 'infinity', attempts = 10, "
        "fenced_until = now() - interval '1 hour' WHERE org = $1 AND namespace = $2",
        org,
        ns,
    )
    assert await pg_documents.parked_count() >= 1
    async with httpx.AsyncClient(base_url=control_plane_url, timeout=10) as c:
        health = (await c.get("/v1/health?include=postgres")).json()
    assert health["postgres"]["parked_knowledge_deliveries"] >= 1
    out = await call(
        "erasure.request", {"scope_type": "namespace", "scope_value": ns, "requester": "t"}
    )
    assert out["status"] == "completed", out
    assert await _owed(pg_conn, org, ns) == 0 and await _head(pg_conn, org, ns, uri) is None


async def test_a_write_built_from_a_document_read_before_its_erasure_is_refused(
    call: Any, pg_conn: Any, org: str, ns: str
) -> None:
    """A delete or a metadata edit copies the row it read: once an erasure removed that
    document, its commit is refused, and no version of it is committed or published."""
    from server.knowledge.store import documents as documents_repo
    from server.knowledge.store import pg_documents

    uri = "docs/secret.md"
    await call("knowledge.add", {"source_uri": uri, "content": "Erase me."})
    read = await documents_repo.get_one(org, ns, uri)
    assert read is not None
    out = await call(
        "erasure.request", {"scope_type": "namespace", "scope_value": ns, "requester": "t"}
    )
    assert out["status"] == "completed", out
    evidence = await pg_conn.fetchval(
        "SELECT count(*) FROM loom.erased_documents WHERE org = $1 AND namespace = $2 "
        "AND doc_id = $3",
        org,
        ns,
        read.doc_id,
    )
    assert evidence == 1

    late = documents_repo.build_document_row(read, version=time.time_ns(), title="edited")
    with pytest.raises(pg_documents.DocumentErased):
        await documents_repo.insert_one(late, admission=admitting(late), over=read.version)
    assert await _head(pg_conn, org, ns, uri) is None and await _owed(pg_conn, org, ns) == 0
    ch_row = await _ch_document(org, ns, uri)  # the erasure's own tombstone, at most
    assert ch_row is None or (int(ch_row["version"]), ch_row["superseded_at"] is not None) == (
        read.version,
        True,
    )
    assert not (await call("knowledge.get", {"source_uri": uri}))["found"]


async def test_an_upsert_built_from_an_erased_document_deletes_its_own_chunks(
    call: Any,
    pg_conn: Any,
    org: str,
    ns: str,
    control_plane_url: str,
    mint_test_token: Any,
) -> None:
    """An upsert carries the live document's author (`built_from`): refused once an
    erasure recorded that document's id, it deletes the chunk rows it inserted rather
    than retiring them, so the erased author does not stay in loom.chunks."""
    from server.core.ch import get_client
    from server.knowledge.store import documents as documents_repo

    uri = "docs/erased-author.md"
    await call("knowledge.upsert", {"source_uri": uri, "content": "First text."})
    live = await documents_repo.get_one(org, ns, uri)
    assert live is not None
    await pg_conn.execute(  # the evidence an erasure of that document leaves
        "INSERT INTO loom.erased_documents (org, namespace, doc_id) VALUES ($1, $2, $3)",
        org,
        ns,
        live.doc_id,
    )
    token = mint_test_token(org=org, namespaces=["*"], roles=["writer"])
    async with httpx.AsyncClient(base_url=control_plane_url, timeout=120) as c:
        r = await c.post(
            "/v1/knowledge.upsert",
            json={"org": org, "namespace": ns, "source_uri": uri, "content": "Second text."},
            headers={"Authorization": f"Bearer {token}"},
        )
    assert r.status_code == 404, r.text[:400]
    detail = r.json()["detail"]  # DocumentErased, not a missing document
    assert (detail["code"], detail["message"]) == (
        "RESOURCE_NOT_FOUND",
        "the document was erased while this write ran",
    ), detail
    rows = await get_client().query_all(
        "SELECT DISTINCT doc_version FROM loom.chunks "
        "WHERE org = {org:String} AND namespace = {ns:String} AND source_uri = {uri:String} "
        "SETTINGS select_sequential_consistency = 1",
        params={"org": org, "ns": ns, "uri": uri},
    )
    assert [int(r["doc_version"]) for r in rows] == [live.version], "only the first write's"
    head = await _head(pg_conn, org, ns, uri)
    assert head is not None and head["version"] == live.version


async def test_a_tombstone_a_build_without_heads_stamped_in_place_hides_the_head(
    call: Any, pg_conn: Any, org: str, ns: str, ch_client: Any
) -> None:
    """An older replica's default erasure stamps `superseded_at` on the rows it finds,
    at their version: at a tie ClickHouse's copy answers, so the document reads as gone."""
    uri = "docs/stamped.md"
    await call("knowledge.add", {"source_uri": uri, "content": "Tombstoned by an older build."})
    ch_client.command(
        "ALTER TABLE loom.documents UPDATE superseded_at = now() "
        "WHERE org = {org:String} AND namespace = {ns:String}",
        parameters={"org": org, "ns": ns},
        settings={"mutations_sync": 2},
    )
    head = await _head(pg_conn, org, ns, uri)
    assert head is not None and not head["deleted"]  # the older build left it live
    assert not (await call("knowledge.get", {"source_uri": uri}))["found"]


async def test_a_user_erasure_removes_that_users_documents_only(
    call: Any, pg_conn: Any, org: str, ns: str
) -> None:
    from server.knowledge.store import documents as documents_repo

    other_ns = f"{ns}-b"
    for namespace, uri, user in (
        (ns, "a.md", "alice"),
        (other_ns, "b.md", "alice"),
        (ns, "c.md", "bob"),
    ):
        row = documents_repo.build_document_row(
            prior=None,
            org=org,
            namespace=namespace,
            source_uri=uri,
            content=f"{user}'s page.",
            user_id=user,
            version=time.time_ns(),
        )
        # Committed and published, as a request does.
        await documents_repo.insert_one(row, admission=admitting(row), over=0)
    out = await call(
        "erasure.request", {"scope_type": "user_id", "scope_value": "alice", "requester": "t"}
    )
    assert out["status"] == "completed", out
    left = await pg_conn.fetch(
        "SELECT namespace, source_uri FROM loom.knowledge_heads WHERE org = $1 ORDER BY 1, 2", org
    )
    assert [(r["namespace"], r["source_uri"]) for r in left] == [(ns, "c.md")]
    owed = await pg_conn.fetchval(
        "SELECT count(*) FROM loom.knowledge_deliveries WHERE org = $1 AND user_id = 'alice'",
        org,
    )
    assert owed == 0
    evidence = await pg_conn.fetchval(
        "SELECT count(*) FROM loom.erased_documents WHERE org = $1", org
    )
    assert evidence == 2  # each version's doc_id: one per document here


async def test_an_upsert_built_from_a_live_read_before_its_erasure_is_refused(
    call: Any, pg_conn: Any, org: str, ns: str
) -> None:
    """A new row of its own id that would carry the erased document's original and author:
    it names the document it read, which the evidence refuses."""
    from server.knowledge.store import documents as documents_repo
    from server.knowledge.store import pg_documents

    uri = "docs/carried.md"
    await call("knowledge.add", {"source_uri": uri, "content": "Carried forward."})
    read = await documents_repo.get_one(org, ns, uri)
    assert read is not None
    out = await call(
        "erasure.request", {"scope_type": "namespace", "scope_value": ns, "requester": "t"}
    )
    assert out["status"] == "completed", out
    fresh = documents_repo.build_document_row(
        prior=None,
        org=org,
        namespace=ns,
        source_uri=uri,
        content="New text.",
        version=time.time_ns(),
    )
    with pytest.raises(pg_documents.DocumentErased):
        await documents_repo.insert_one(
            fresh,
            admission=admitting(fresh),
            over=read.version,
            built_from=read.doc_id,
        )
    assert await _head(pg_conn, org, ns, uri) is None


async def test_a_head_an_older_builds_user_purge_deleted_is_not_served_over_an_older_row(
    call: Any, pg_conn: Any, org: str, ns: str, ch_client: Any
) -> None:
    """An older build's user purge deletes the user's rows and stamps another writer's
    older version deleted: the head, at the purged version and owing nothing, is
    dropped, and the document reads as deleted."""
    from server.knowledge.store import documents as documents_repo

    uri = "docs/two-writers.md"
    first = documents_repo.build_document_row(
        prior=None,
        org=org,
        namespace=ns,
        source_uri=uri,
        content="Bob's text.",
        user_id="bob",
        version=time.time_ns(),
    )
    await documents_repo.insert_one(first, admission=admitting(first), over=0)
    second = documents_repo.build_document_row(
        prior=None,
        org=org,
        namespace=ns,
        source_uri=uri,
        content="Alice's text.",
        user_id="alice",
        version=documents_repo.version_past(first["version"]),
    )
    await documents_repo.insert_one(second, admission=admitting(second), over=first["version"])
    head = await _head(pg_conn, org, ns, uri)
    assert head["version"] == second["version"] and await _owed(pg_conn, org, ns) == 0

    for sql in (  # what the older build's purge of alice does to loom.documents
        "ALTER TABLE loom.documents UPDATE superseded_at = now() WHERE org = {org:String} "
        "AND namespace = {ns:String} AND user_id != 'alice'",
        "ALTER TABLE loom.documents DELETE WHERE org = {org:String} "
        "AND namespace = {ns:String} AND user_id = 'alice'",
    ):
        ch_client.command(sql, parameters={"org": org, "ns": ns}, settings={"mutations_sync": 2})
    assert not (await call("knowledge.get", {"source_uri": uri}))["found"]
    assert await _head(pg_conn, org, ns, uri) is None
    # A merge may have folded Bob's older version into Alice's before the purge: then no
    # row is left, as after a purge of the only writer. Either way the head serves nothing.
    gone = await documents_repo.get_one(org, ns, uri, include_superseded=True)
    assert gone is None or gone.version == first["version"]


async def test_an_erasure_waits_for_the_send_that_parked_a_delivery(
    pg_conn: Any, org: str, ns: str
) -> None:
    """Parked by a timed-out insert that may still land: the erasure's wait covers it from
    the moment it parked, as a lease would."""
    from server.erasure.store import steps_pg
    from server.knowledge.store import documents as documents_repo
    from server.knowledge.store import pg_documents

    uri = "docs/parked-now.md"
    row = documents_repo.build_document_row(
        prior=None,
        org=org,
        namespace=ns,
        source_uri=uri,
        content="Parked just now.",
        version=time.time_ns(),
    )
    await pg_documents.commit([row], over={}, targets={uri: pg_documents.DOCUMENT_ROW})
    # Parked under the commit's own token while its request lease still runs: no
    # delivery worker beside the test can claim it first.
    delivery = pg_documents.Delivery(
        org,
        ns,
        uri,
        int(row["version"]),
        dict(row),
        pg_documents.DOCUMENT_ROW,
        pg_documents.COMMIT_TOKEN,
        9,
    )
    await pg_documents.failed(delivery, "BackendTimeoutError", park=True)
    removed, leases = await steps_pg._erase_knowledge_once(org, [ns], None)
    assert removed == 2 and len(leases) == 1 and -5 < leases[0] <= 0


async def test_an_erasure_waits_for_a_writer_whose_delivery_the_worker_finished(
    pg_conn: Any, org: str, ns: str
) -> None:
    """The worker took a delivery over and published it: the request that held it first
    may still have an insert in flight, so the delivery is kept settled, its lease ending
    then, and the erasure waits it out. A delivery its own request finished is gone."""
    from server.erasure.store import steps_pg

    await _publish_by(pg_conn, org, ns, "docs/own.md", "-", taken_over=False)
    await _publish_by(pg_conn, org, ns, "docs/taken-over.md", "-", taken_over=True)
    removed, leases = await steps_pg._erase_knowledge_once(org, [ns], None)
    assert removed == 3 and len(leases) == 1 and -5 < leases[0] <= 0  # the settled one


async def test_a_user_erasure_waits_for_that_users_publication_another_write_replaced(
    pg_conn: Any, org: str, ns: str
) -> None:
    """Alice's publication was taken over and finished, then Bob's write took the head:
    her settled delivery still names her, so erasing her waits for her request."""
    from server.erasure.store import steps_pg
    from server.knowledge.store import documents as documents_repo

    uri = "docs/shared.md"
    first = await _publish_by(pg_conn, org, ns, uri, "alice", taken_over=True)
    bobs = documents_repo.build_document_row(
        prior=None,
        org=org,
        namespace=ns,
        source_uri=uri,
        content="Bob's.",
        user_id="bob",
        version=documents_repo.version_past(first),
    )
    await documents_repo.insert_one(bobs, admission=admitting(bobs), over=first)
    removed, leases = await steps_pg._erase_knowledge_once(org, None, "alice")
    assert removed == 1 and len(leases) == 1 and -5 < leases[0] <= 0
    assert (await _head(pg_conn, org, ns, uri))["version"] == bobs["version"]


async def _publish_by(
    pg_conn: Any, org: str, ns: str, uri: str, user: str, *, taken_over: bool
) -> int:
    """Commit a row of `user`, and publish it as its request (token 1) or as the worker
    after a takeover (token 2). Returns its version."""
    from server.knowledge.store import documents as documents_repo
    from server.knowledge.store import pg_documents

    row = documents_repo.build_document_row(
        prior=None,
        org=org,
        namespace=ns,
        source_uri=uri,
        content=f"{user}'s.",
        user_id=user,
        version=time.time_ns(),
    )
    await pg_documents.commit([row], over={}, targets={uri: pg_documents.DOCUMENT_ROW})
    token = 2 if taken_over else pg_documents.COMMIT_TOKEN
    await pg_conn.execute(  # the worker's claim, under the next token
        "UPDATE loom.knowledge_deliveries SET lease_token = $4 "
        "WHERE org = $1 AND namespace = $2 AND source_uri = $3",
        org,
        ns,
        uri,
        token,
    )
    await documents_repo.publish([row])
    if taken_over:
        await pg_documents.complete(org, ns, uri, int(row["version"]), token=token)
    else:
        await pg_documents.complete_own([row])
    return int(row["version"])


async def test_a_settled_delivery_does_not_keep_a_head_whose_row_an_older_build_purged(
    call: Any, pg_conn: Any, org: str, ns: str, ch_client: Any
) -> None:
    """A publication the worker took over stays settled for the insert bound, but owes
    nothing: an older build's purge of the row drops the head at once."""
    uri = "docs/settled-purged.md"
    await _publish_by(pg_conn, org, ns, uri, "-", taken_over=True)
    ch_client.command(
        "DELETE FROM loom.documents WHERE org = {org:String} AND namespace = {ns:String}",
        parameters={"org": org, "ns": ns},
    )
    assert not (await call("knowledge.get", {"source_uri": uri}))["found"]
    assert await _head(pg_conn, org, ns, uri) is None


async def test_text_postgres_cannot_store_is_kept_exactly_and_the_document_deletes(
    call: Any, pg_conn: Any, org: str, ns: str
) -> None:
    """A NUL in a document's text, which ClickHouse stores: the head keeps it (in base64
    inside its row), a read serves it as written, and the document can be deleted."""
    uri = "docs/nul.md"
    await call("knowledge.add", {"source_uri": uri, "title": "a\u0000b", "content": "x\u0000y"})
    got = await call("knowledge.get", {"source_uri": uri})
    assert (got["title"], got["content"]) == ("a\u0000b", "x\u0000y")
    from server.knowledge.store import pg_documents

    stored = (await _head(pg_conn, org, ns, uri))["row"]  # what a read before publish serves
    assert "\u0000" not in str(stored["content"])
    decoded = pg_documents.decode_row(stored)
    assert (decoded["title"], decoded["content"]) == ("a\u0000b", "x\u0000y")
    out = await call("knowledge.delete", {"source_uri": uri})
    assert out["deleted"]
    head = await _head(pg_conn, org, ns, uri)
    assert head is not None and head["deleted"]


async def test_a_write_built_from_a_read_older_than_the_erased_head_is_refused(
    call: Any, pg_conn: Any, org: str, ns: str
) -> None:
    """A delete read version 1, an upsert then committed version 2, and an erasure removed
    that head: the delete's tombstone, built from version 1, keeps version 1's doc_id,
    which the erasure recorded from ClickHouse, and is refused. Version 1 lives in an
    earlier month's partition, so no merge folds it into version 2 first. A write that
    reads after the erasure commits."""
    from datetime import datetime

    from server.knowledge.store import documents as documents_repo
    from server.knowledge.store import pg_documents

    uri = "docs/raced-erasure.md"
    earlier = datetime(2025, 1, 15)  # another partition than version 2's
    v1 = documents_repo.build_document_row(
        prior=None,
        org=org,
        namespace=ns,
        source_uri=uri,
        content="First.",
        version=time.time_ns(),
        ingested_at=earlier,
    )
    await documents_repo.insert_one(v1, admission=admitting(v1), over=0)
    first = await documents_repo.get_one(org, ns, uri)
    assert first is not None and first.version == v1["version"]
    await call("knowledge.upsert", {"source_uri": uri, "content": "Second."})
    out = await call(
        "erasure.request", {"scope_type": "namespace", "scope_value": ns, "requester": "t"}
    )
    assert out["status"] == "completed", out
    stale = documents_repo.build_document_row(
        first, version=documents_repo.version_past(first.version), superseded_at=first.ingested_at
    )
    with pytest.raises(pg_documents.DocumentErased):
        await documents_repo.insert_one(stale, admission=admitting(stale), over=first.version)
    assert await _head(pg_conn, org, ns, uri) is None

    await call("knowledge.upsert", {"source_uri": uri, "content": "After the erasure."})
    got = await call("knowledge.get", {"source_uri": uri})
    assert got["content"] == "After the erasure."


async def test_a_write_after_an_erasure_of_a_head_never_published_commits(
    call: Any, pg_conn: Any, org: str, ns: str
) -> None:
    """The erased head was still owed to ClickHouse, which keeps the version before it
    (stamped deleted by the erasure): a write that reads after the erasure reads that one,
    carries no recorded id, and commits."""
    from server.knowledge.store import documents as documents_repo
    from server.knowledge.store import pg_documents

    uri = "docs/owed-then-erased.md"
    await call("knowledge.add", {"source_uri": uri, "content": "Published."})
    first = await documents_repo.get_one(org, ns, uri)
    assert first is not None
    owed = documents_repo.build_document_row(
        prior=None,
        org=org,
        namespace=ns,
        source_uri=uri,
        content="Never published.",
        version=documents_repo.version_past(first.version),
    )
    await pg_documents.commit(
        [owed], over={uri: first.version}, targets={uri: pg_documents.DOCUMENT_ROW}
    )
    await pg_conn.execute(  # parked long ago, its last send past landing: nothing to wait
        "UPDATE loom.knowledge_deliveries SET lease_until = 'infinity', attempts = 10, "
        "fenced_until = now() - interval '1 hour' WHERE org = $1 AND namespace = $2",
        org,
        ns,
    )
    out = await call(
        "erasure.request", {"scope_type": "namespace", "scope_value": ns, "requester": "t"}
    )
    assert out["status"] == "completed", out
    await call("knowledge.upsert", {"source_uri": uri, "content": "After the erasure."})
    got = await call("knowledge.get", {"source_uri": uri})
    assert got["content"] == "After the erasure."


async def test_a_restore_waits_while_a_taken_over_delete_may_still_land(
    call: Any, pg_conn: Any, org: str, ns: str
) -> None:
    """The worker took a delete over and settled it: the request it replaced may still
    land its retirement of the chunks until the insert bound has passed, so the source
    counts as owed and a restore waits, rather than have its chunks retired again."""
    from server.knowledge.store import documents as documents_repo
    from server.knowledge.store import pg_documents

    uri = "docs/settled-delete.md"
    await call("knowledge.add", {"source_uri": uri, "content": "Deleted, then restored."})
    live = await documents_repo.get_one(org, ns, uri)
    assert live is not None
    tomb = documents_repo.build_document_row(
        live, version=documents_repo.version_past(live.version), superseded_at=live.ingested_at
    )
    await pg_documents.commit(
        [tomb],
        over={uri: live.version},
        targets={uri: pg_documents.DOCUMENT_ROW | pg_documents.RETIRE_OLDER},
    )
    await pg_conn.execute(  # the worker's claim, under the next token
        "UPDATE loom.knowledge_deliveries SET lease_token = 2 "
        "WHERE org = $1 AND namespace = $2 AND source_uri = $3",
        org,
        ns,
        uri,
    )
    await documents_repo.publish([tomb], retire_older={uri})
    await pg_documents.complete(org, ns, uri, int(tomb["version"]), token=2)
    # Settled, nothing owed, yet within the insert bound: restore must wait (it answers 503
    # on this, `test_knowledge_restore.py`).
    assert await _owed(pg_conn, org, ns) == 0
    assert await documents_repo.publication_may_land(org, ns, uri)
    await pg_conn.execute(  # past the bound: the replaced request can land nothing more
        "UPDATE loom.knowledge_deliveries SET lease_until = now() - interval '1 hour' "
        "WHERE org = $1 AND namespace = $2",
        org,
        ns,
    )
    assert not await documents_repo.publication_may_land(org, ns, uri)


async def test_an_unpublished_commit_keeps_its_original_from_the_sweep(
    pg_conn: Any, org: str, ns: str
) -> None:
    """A commit whose document row has not landed names its original only in Postgres:
    the originals sweep spares it, and another user's erasure keeps it, until the
    delivery is published. A pending delete's tombstone needs no original."""
    from server.erasure.store import steps_memory
    from server.knowledge.store import blobs, pg_documents
    from server.knowledge.store import documents as documents_repo
    from server.knowledge.workers import blob_gc

    uri = "docs/owed-original.md"
    sha = await blobs.put(org, ns, f"owed {uuid.uuid4()}".encode())
    row = documents_repo.build_document_row(
        prior=None,
        org=org,
        namespace=ns,
        source_uri=uri,
        content="Its row is still owed.",
        version=time.time_ns(),
        blob_path=sha,
        user_id="bob",
    )
    await pg_documents.commit([row], over={}, targets={uri: pg_documents.DOCUMENT_ROW})
    await pg_conn.execute(  # owed for the whole test: no worker publishes it meanwhile
        "UPDATE loom.knowledge_deliveries SET lease_until = now() + interval '1 hour' "
        "WHERE org = $1 AND namespace = $2 AND source_uri = $3",
        org,
        ns,
        uri,
    )
    assert await pg_documents.owed_originals(org, ns) == {sha}
    assert await steps_memory._others_owed_originals(org, "alice", [(ns, sha)]) == {(ns, sha)}
    assert await steps_memory._others_owed_originals(org, "bob", [(ns, sha)]) == set()
    assert sha in await blobs.unreferenced(org, ns, 0, 10)  # ClickHouse names it nowhere
    await blob_gc.sweep_namespace(org, ns, 0)
    assert sha in await blobs.unreferenced(org, ns, 0, 10)  # spared: still stored
    await pg_documents.complete_own([row])
    # A pending delete of it names the original, and needs none.
    tomb = {
        **row,
        "version": documents_repo.version_past(int(row["version"])),
        "superseded_at": row["ingested_at"],
    }
    await pg_documents.commit(
        [tomb], over={uri: int(row["version"])}, targets={uri: pg_documents.DOCUMENT_ROW}
    )
    await pg_conn.execute(  # the tombstone stays owed through the sweep below
        "UPDATE loom.knowledge_deliveries SET lease_until = now() + interval '1 hour' "
        "WHERE org = $1 AND namespace = $2 AND source_uri = $3",
        org,
        ns,
        uri,
    )
    assert await pg_documents.owed_originals(org, ns) == set()
    assert await steps_memory._others_owed_originals(org, "alice", [(ns, sha)]) == set()
    await blob_gc.sweep_namespace(org, ns, 0)
    assert sha not in await blobs.unreferenced(org, ns, 0, 10)  # swept


async def test_a_settled_delivery_and_an_artifact_alone_are_read_as_the_fragment_says(
    pg_conn: Any, org: str, ns: str
) -> None:
    """A delivery the worker settled has published its row: it holds no original. A live
    row with an extraction artifact and no original still keeps the artifact."""
    from server.knowledge.store import documents as documents_repo
    from server.knowledge.store import pg_documents

    uri = "docs/artifact-only.md"
    artifact = "e" * 64
    row = documents_repo.build_document_row(
        prior=None,
        org=org,
        namespace=ns,
        source_uri=uri,
        content="Restored without its original.",
        version=time.time_ns(),
        artifact_sha256=artifact,
    )
    await pg_documents.commit([row], over={}, targets={uri: pg_documents.DOCUMENT_ROW})
    assert await pg_documents.owed_originals(org, ns) == {artifact}
    await pg_conn.execute(  # the worker's claim, under the next token
        "UPDATE loom.knowledge_deliveries SET lease_token = 2 "
        "WHERE org = $1 AND namespace = $2 AND source_uri = $3",
        org,
        ns,
        uri,
    )
    await pg_documents.complete(org, ns, uri, int(row["version"]), token=2)
    assert await pg_documents.owed_originals(org, ns) == set()  # settled: published


async def test_inspect_says_what_clickhouse_does_not_hold_and_lists_only_served_documents(
    call: Any, pg_conn: Any, org: str, ns: str
) -> None:
    """knowledge.inspect reads ClickHouse's documents: a newer version committed in
    Postgres whose delivery is parked is counted in `skipped`, the older ClickHouse row
    leaves the listing (knowledge.get serves the newer one), and the listing is not
    called complete."""
    from server.knowledge.store import pg_documents
    from server.knowledge.store.pg_documents import decode_row

    moved, kept = "docs/moved.md", "docs/kept.md"
    await call("knowledge.upsert", {"source_uri": kept, "content": "# Kept\nStays."})
    await call("knowledge.upsert", {"source_uri": moved, "content": "# Moved\nOld."})
    before = await call("knowledge.inspect", {"sample_limit": 10})
    assert {d["source_uri"] for d in before["listed"]} == {kept, moved}
    assert before["listed_complete"] is True

    head = await _head(pg_conn, org, ns, moved)
    newer = {**decode_row(head["row"]), "version": time.time_ns(), "content": "# Moved\nNew."}
    await pg_documents.commit(
        [newer], over={moved: head["version"]}, targets={moved: pg_documents.DOCUMENT_ROW}
    )
    await pg_conn.execute(  # parked: ClickHouse keeps the older row
        "UPDATE loom.knowledge_deliveries SET lease_until = 'infinity', attempts = 10, "
        "fenced_until = now() WHERE org = $1 AND namespace = $2 AND NOT settled",
        org,
        ns,
    )

    after = await call("knowledge.inspect", {"sample_limit": 10})
    assert [d["source_uri"] for d in after["listed"]] == [kept]
    assert after["listed_complete"] is False
    assert (
        "documents.projection: 1 document commit(s) whose publication to ClickHouse has not finished, "
        "1 of them parked after LOOM_PG_DELIVERY_MAX_ATTEMPTS refusals; the document "
        "sections may miss them or still count older versions"
    ) in after["skipped"]
    assert any(s.startswith("listed.heads: 1 document(s) rewritten") for s in after["skipped"])
    got = await call("knowledge.get", {"source_uri": moved})
    assert got["content"] == "# Moved\nNew."


async def test_inspect_counts_a_job_whose_latest_version_clickhouse_does_not_hold(
    call: Any, pg_conn: Any, org: str, ns: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A job saved in Postgres whose projection did not land is counted in `skipped`:
    knowledge.inspect's ingestion sections read ClickHouse's older copy."""
    from datetime import UTC, datetime, timedelta

    from server.knowledge.store import ingestions, pg_jobs

    later = datetime.now(UTC).replace(tzinfo=None) + timedelta(hours=6)  # no worker takes it
    row = ingestions.ingestion_row(
        org=org,
        namespace=ns,
        ingestion_id=str(uuid.uuid4()),
        source_uri="repo://behind.sql",
        upload_id=str(uuid.uuid4()),
        sha256="a" * 64,
        state="pending",
        next_attempt_at=later,
    )
    await pg_jobs.insert(row)
    before = await call("knowledge.inspect", {"sample_limit": 10})
    assert not [s for s in before["skipped"] if s.startswith("ingestions.projection")]

    async def lost(*_: object, **__: object) -> None:
        raise TimeoutError("the projection did not land")

    taken = await pg_jobs.take(org, ns, row["ingestion_id"])
    assert taken is not None
    with monkeypatch.context() as m:
        m.setattr(ingestions, "insert_ingestion", lost)
        saved = ingestions.ingestion_row(row, state="failed", stage="parse")
        assert await pg_jobs.save(saved, taken[0]) == "saved"

    after = await call("knowledge.inspect", {"sample_limit": 10})
    assert (
        "ingestions.projection: 1 ingestion job(s) whose latest state ClickHouse does not "
        "hold yet; the ingestion sections and the listed jobs may miss them or show an "
        "older state"
    ) in after["skipped"]
    assert after["ingestions"]["pending"] == 1  # ClickHouse's older copy


async def _live_versions(org: str, ns: str, uri: str) -> set[int]:
    """The chunk versions of the source ClickHouse reads as live."""
    from server.core.ch import get_client
    from server.knowledge.domain.live_chunks import live_chunk_sql

    rows = await get_client().query_all(
        "SELECT DISTINCT doc_version FROM loom.chunks WHERE org = {org:String} "
        "AND namespace = {ns:String} AND source_uri = {uri:String} AND "
        + live_chunk_sql(namespace="ns")
        + " SETTINGS select_sequential_consistency = 1",
        params={"org": org, "ns": ns, "uri": uri},
    )
    return {int(r["doc_version"]) for r in rows}


async def _search(call: Any, query: str) -> dict[str, Any]:
    return await call("knowledge.search", {"query": query, "top_k": 10})


async def test_a_search_serves_the_heads_version_while_the_older_ones_retirement_is_owed(
    call: Any, pg_conn: Any, org: str, ns: str, ch_client: Any
) -> None:
    """ClickHouse reads both versions' chunks as live until the older one's retirement
    lands: search, the outline and a synthesis read show the head's alone."""
    from server.knowledge.app.document_reads import document_chunks
    from server.knowledge.store import documents as documents_repo

    uri = "docs/zebra.md"
    await call("knowledge.upsert", {"source_uri": uri, "content": "# Zebra\nzebra original"})
    first = await documents_repo.get_one(org, ns, uri)
    await call("knowledge.upsert", {"source_uri": uri, "content": "# Zebra\nzebra replacement"})
    head = await _head(pg_conn, org, ns, uri)
    assert head is not None and first is not None
    ch_client.command(  # the older version's retirement, not landed yet
        "DELETE FROM loom.chunk_supersessions WHERE org = {org:String} AND "
        "namespace = {ns:String} AND source_uri = {uri:String} AND doc_version = {v:UInt64} "
        "SETTINGS lightweight_deletes_sync = 2",
        parameters={"org": org, "ns": ns, "uri": uri, "v": first.version},
    )
    assert await _live_versions(org, ns, uri) == {first.version, head["version"]}

    out = await _search(call, "zebra")
    assert [r["content"] for r in out["results"]] == ["zebra replacement"]
    assert out["stale_dropped"] >= 1
    outline = await call("knowledge.outline", {"source_uri": uri})
    assert outline["chunk_count"] == 1
    [served] = await document_chunks(org, ns, uri)
    assert "replacement" in served.text and "original" not in served.text


@pytest.mark.parametrize("racer", [False, True])
async def test_chunks_of_a_write_that_did_not_commit_are_not_served(
    call: Any, pg_conn: Any, org: str, ns: str, racer: bool
) -> None:
    """A write's chunks land before its commit; one still to commit (its next revision)
    or one refused for a racer that took the revision first (the head's revision, its own
    version) serves nothing until it commits, even when its cleanup failed."""
    from datetime import UTC, datetime

    from server.embedding import get_embedder
    from server.knowledge.app import writes
    from server.knowledge.store import chunks as knowledge_repo

    uri = "docs/quokka.md"
    await call("knowledge.upsert", {"source_uri": uri, "content": "The committed text."})
    head = await _head(pg_conn, org, ns, uri)
    assert head is not None
    embedder = get_embedder()
    chunks = writes.chunk_text("quokka pending text")
    contexts = writes.chunk_contexts(chunks, "", "")
    vectors = await writes._embed_inline_batch(embedder, writes.embedding_texts(chunks, contexts))
    version = head["version"] + 1000
    await knowledge_repo.insert_chunks(
        knowledge_repo.build_chunk_rows(
            org=org,
            namespace=ns,
            source_uri=uri,
            title="",
            chunks=chunks,
            contexts=contexts,
            embeddings=vectors,
            tags=[],
            metadata="{}",
            doc_version=version,
            revision=head["revision"] if racer else head["revision"] + 1,
            doc_format="",
            embedding_model=embedder.model_name,
            embedding_dim=embedder.dim,
            now=datetime.now(UTC).replace(tzinfo=None),
            author={"agent": "-", "user_id": "-", "session_id": "-", "source_class": ""},
        )
    )
    assert version in await _live_versions(org, ns, uri)
    out = await _search(call, "quokka")
    assert all("quokka" not in r["content"] for r in out["results"])
    assert out["stale_dropped"] >= 1


async def test_a_deleted_documents_chunks_are_not_served_while_its_tombstone_is_owed(
    call: Any, pg_conn: Any, org: str, ns: str
) -> None:
    from server.knowledge.store import documents as documents_repo
    from server.knowledge.store import pg_documents

    uri = "docs/kiwi.md"
    await call("knowledge.add", {"source_uri": uri, "content": "kiwi orchard notes"})
    live = await documents_repo.get_one(org, ns, uri)
    assert live is not None
    tomb = documents_repo.build_document_row(
        live, version=documents_repo.version_past(live.version), superseded_at=live.ingested_at
    )
    await pg_documents.commit(  # committed, not published: ClickHouse still serves the row
        [tomb],
        over={uri: live.version},
        targets={uri: pg_documents.DOCUMENT_ROW | pg_documents.RETIRE_OLDER},
    )
    assert await _live_versions(org, ns, uri) == {live.version}
    out = await _search(call, "kiwi orchard")
    assert all(r["source_uri"] != uri for r in out["results"])
    assert out["stale_dropped"] >= 1
    assert not (await call("knowledge.get", {"source_uri": uri}))["found"]


async def test_a_metadata_edit_a_delete_and_a_restore_keep_the_chunks_the_head_serves(
    call: Any, pg_conn: Any, org: str, ns: str
) -> None:
    """None of them inserts chunks: the head keeps serving the ones its last chunked write
    recorded, at a version older than its own row's."""
    uri = "docs/lynx.md"
    await call("knowledge.upsert", {"source_uri": uri, "content": "lynx habitat survey"})
    written = await _head(pg_conn, org, ns, uri)
    await call("knowledge.update_metadata", {"source_uri": uri, "title": "Lynx"})
    await call("knowledge.delete", {"source_uri": uri})
    await call("knowledge.restore", {"source_uri": uri})
    head = await pg_conn.fetchrow(
        "SELECT version, revision, chunks_revision, chunks_version FROM loom.knowledge_heads "
        "WHERE org = $1 AND namespace = $2 AND source_uri = $3",
        org,
        ns,
        uri,
    )
    assert head["version"] > written["version"]
    assert (head["chunks_revision"], head["chunks_version"]) == (
        written["revision"],
        written["version"],
    )
    out = await _search(call, "lynx habitat")
    assert [r["source_uri"] for r in out["results"]][:1] == [uri]


@pytest.mark.parametrize("op", ["knowledge.add", "knowledge.bulk_add"])
async def test_an_add_again_retires_the_earlier_text(
    call: Any, pg_conn: Any, org: str, ns: str, op: str
) -> None:
    """Search serves the head's version alone, so an add or a bulk add over an existing
    document retires the older chunks, as an upsert does, rather than leave chunks nothing
    serves."""
    uri = "docs/heron.md"

    async def write(content: str) -> None:
        entry = {"source_uri": uri, "content": content}
        await call(op, {"entries": [entry]} if op == "knowledge.bulk_add" else entry)

    await write("heron first sighting")
    await write("heron second sighting")
    head = await _head(pg_conn, org, ns, uri)
    assert head is not None and await _live_versions(org, ns, uri) == {head["version"]}
    out = await _search(call, "heron sighting")
    assert [r["content"] for r in out["results"]] == ["heron second sighting"]
    assert out["stale_dropped"] == 0
