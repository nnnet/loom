"""Restore drills: a store restored to an earlier point, then `loom reconcile`.

Each drill writes, takes a copy of one org's rows of the store it restores (the backup),
writes more (a redaction and a user's erasure among it), puts the copy back in place of
the org's rows (the restore), and reconciles. Then search serves what it served before
the restore, and nothing erased or redacted after the copy is back.

The Postgres authority job runs this file with no background workers, so the reconcile
is the only publisher; it runs in this process. After a Postgres restore it runs with
`--allow-live` (the server under test is up); after a ClickHouse restore, which refuses
it, it runs as with every worker stopped, then one embedding pass gives the search
documents it sent their vectors, as the embedding worker does once the deployment starts.
"""

from __future__ import annotations

import asyncio
import json
import os
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

import httpx
import pytest

from tests.integration._authority_reports import (
    REPORTS,
    answered,
    differing,
    sets_ledgered,
    timeless,
)
from tests.integration._eventually import eventually
from tests.integration._resources import unique_org, worker_history_orgs

pytestmark = pytest.mark.asyncio

_SEQUENTIAL = {"select_sequential_consistency": 1}
# The ClickHouse tables one org's memory lives in, the copy a drill restores.
_CH_TABLES = ("memory", "memory_versions", "memory_embeddings", "erasure_requests")
# The Postgres tables that hold an org's rows, parents first (memory_deliveries refers to
# memory_revisions). The journal is what the readers of a revision read.
_PG_TABLES = (
    "scope_generations",
    "memory_revisions",
    "memory_current",
    "memory_deliveries",
    "memory_journal",
    "memory_journal_floor",
    "memory_redactions",
    "idempotency",
    "erased_memories",
    "audit_outbox",
    "knowledge_heads",
    "knowledge_deliveries",
    "erased_documents",
    "erasure_ledger",
    "memory_refusals",
)
_SECRET = "the vault code is 4417"


@pytest.fixture
async def stores(control_plane_url: str) -> Any:
    """This process's ClickHouse client and Postgres pool, under the Postgres authority."""
    from server.core import pg
    from server.core.ch import get_client

    os.environ.get("LOOM_PG_DSN") or pytest.skip("LOOM_PG_DSN not set")
    async with httpx.AsyncClient(base_url=control_plane_url, timeout=10) as c:
        if (await c.get("/v1/health")).json().get("storage_authority") != "postgres":
            pytest.skip("the server under test is not of the Postgres authority")
    assert pg.enabled(), "the pytest process needs LOOM_STORAGE_AUTHORITY=postgres too"
    ch = get_client()
    await ch.connect()
    try:
        yield ch
    finally:
        await ch.disconnect()
        await pg.close_pool()


class _Org:
    def __init__(self, url: str, mint: Any) -> None:
        self.org, self.ns = unique_org("restore"), f"rs-{uuid.uuid4().hex[:8]}"
        self.url = url
        self.headers = {
            "Authorization": "Bearer "
            + mint(org=self.org, namespaces=["*"], roles=["writer", "admin", "org_admin"])
        }

    async def post(self, op: str, body: dict[str, Any]) -> httpx.Response:
        # An erasure's mutations run as long as ClickHouse takes.
        async with httpx.AsyncClient(base_url=self.url, timeout=600) as c:
            return await c.post(f"/v1/{op}", json={"org": self.org, **body}, headers=self.headers)

    async def call(self, op: str, body: dict[str, Any]) -> dict[str, Any]:
        r = await self.post(op, body)
        assert r.status_code == 200, (op, r.text)
        return r.json()

    async def set(self, user: str, key: str, value: str) -> dict[str, Any]:
        return await self.call(
            "memory.set",
            {
                "namespace": self.ns,
                "agent": "a",
                "user_id": user,
                "memory_key": key,
                "memory_type": "semantic",
                "value": value,
            },
        )

    async def search(self, query: str) -> list[tuple[str, float]]:
        out = await self.call(
            "memory.search",
            {"namespace": self.ns, "agent": "*", "user_id": "*", "query": query, "top_k": 10},
        )
        return [(h["memory_key"], round(float(h.get("score") or 0), 4)) for h in out["results"]]


async def _settled(org: str) -> None:
    """Every delivery of the org published."""
    from server.core import pg

    async def none_owed() -> bool:
        n = await pg.fetchval("SELECT count(*) FROM loom.memory_deliveries WHERE org = $1", org)
        return int(n) == 0

    await eventually(none_owed, description="the org's deliveries published")


async def _reconcile_clickhouse(point: datetime, ch: Any, org: str) -> int:
    """`loom reconcile --restored clickhouse` without `--allow-live`, then the embedding
    pass that fills the org's stub search documents."""
    from server.cli import restore as cli_restore
    from server.memory.workers.embedding import EmbeddingWorkerConfig, run_pass

    rc = await cli_restore.reconcile("clickhouse", point, apply=True, ch=ch, steps=[])
    if rc == 0:
        await run_pass(EmbeddingWorkerConfig(org_filter=org))
    return rc


def _ch_text(ch_sync: Any, org: str, text: str) -> int:
    """Rows of the org's memory tables in ClickHouse whose value holds `text`."""
    n = 0
    for table, col in (("memory", "value"), ("memory_versions", "value")):
        n += int(
            ch_sync.query(
                f"SELECT count() FROM loom.{table} WHERE org = {{o:String}} "
                f"AND position({col}, {{t:String}}) > 0",
                settings=_SEQUENTIAL,
                parameters={"o": org, "t": text},
            ).result_rows[0][0]
        )
    return n


async def _writes_after_the_backup(o: _Org) -> None:
    """A new memory, an update then a redaction of the first version of k2, and the
    erasure of user u1 (whose memory holds the secret)."""
    await o.set("u2", "k3", "the gamma ray burst was detected at dawn")
    first = await o.set("u2", "k2", f"beta note: {_SECRET}")
    await o.set("u2", "k2", "beta note, the code removed")
    await o.call(
        "memory.redact",
        {"memory_id": first["memory_id"], "version": str(first["version"]), "reason": "leak"},
    )
    await o.call(
        "erasure.request",
        {"scope_type": "user_id", "scope_value": "u1", "purge": True, "requester": "drill"},
    )


async def _copy_authority_rows(org: str) -> str:
    """The backup of a Postgres drill: a copy of the org's rows of every authority
    table. Returns the tag `_put_back` finds the copy by."""
    from server.core import pg

    tag = uuid.uuid4().hex[:8]
    async with pg.dedicated() as conn:
        for t in _PG_TABLES:
            await conn.execute(
                f"CREATE TABLE public.drill_{tag}_{t} AS SELECT * FROM loom.{t} WHERE org = $1",
                org,
            )
    return tag


async def _put_back(org: str, tag: str) -> None:
    """The point-in-time restore of a Postgres drill: the org's rows of every authority
    table as the copy `tag` holds them, in one transaction; the copy is then dropped."""
    from server.core import pg

    async with pg.dedicated() as conn, conn.transaction():
        for t in reversed(_PG_TABLES):
            await conn.execute(f"DELETE FROM loom.{t} WHERE org = $1", org)
        for t in _PG_TABLES:
            cols = ", ".join(
                r["column_name"]
                for r in await conn.fetch(
                    "SELECT column_name FROM information_schema.columns WHERE table_schema = "
                    "'loom' AND table_name = $1 AND is_generated = 'NEVER' ORDER BY ordinal_position",
                    t,
                )
            )
            await conn.execute(
                f"INSERT INTO loom.{t} ({cols}) SELECT {cols} FROM public.drill_{tag}_{t}"
            )
    async with pg.dedicated() as conn:
        for t in _PG_TABLES:
            await conn.execute(f"DROP TABLE public.drill_{tag}_{t}")


async def test_a_clickhouse_restore_is_reconciled(
    control_plane_url: str, mint_test_token: Any, stores: Any, ch_client: Any
) -> None:
    o = _Org(control_plane_url, mint_test_token)
    await o.set("u1", "k1", f"alpha: {_SECRET}")
    await o.set("u2", "k2", "beta note")
    await _settled(o.org)
    backup = {
        t: ch_client.query(
            f"SELECT * FROM loom.{t} WHERE org = {{o:String}}",
            settings=_SEQUENTIAL,
            parameters={"o": o.org},
        )
        for t in _CH_TABLES
    }
    point = datetime.now(UTC)
    await asyncio.sleep(1)  # the point is before everything below, at a second's grain
    await _writes_after_the_backup(o)
    await o.set("u1", "k4", "the delta observatory opens at nine")  # after the erasure
    await _settled(o.org)
    queries = ["gamma ray burst", "beta note", "vault code", "alpha"]
    control = {q: await o.search(q) for q in queries}
    assert _ch_text(ch_client, o.org, _SECRET) == 0

    # The restore: the org's rows as the backup held them.
    for t, rows in backup.items():
        ch_client.command(f"DELETE FROM loom.{t} WHERE org = {{o:String}}", parameters={"o": o.org})
        if rows.result_rows:
            ch_client.insert(f"loom.{t}", rows.result_rows, column_names=rows.column_names)
    assert _ch_text(ch_client, o.org, _SECRET) > 0  # the erased memory came back

    rc = await _reconcile_clickhouse(point, stores, o.org)
    # After a ClickHouse restore `loom reconcile` refuses a worker row that names no
    # owner or no worker account, and removes a registration whose account Postgres
    # does not hold: the orgs name the test that left a worker row.
    assert rc == 0, f"orgs that hold source worker rows: {worker_history_orgs(ch_client)}"
    assert _ch_text(ch_client, o.org, _SECRET) == 0
    # The replayed erasure reads completed in the restored ledger: nothing for the
    # recovery worker to resume.
    states = ch_client.query(
        "SELECT status FROM loom.erasure_requests FINAL WHERE org = {o:String}",
        settings=_SEQUENTIAL,
        parameters={"o": o.org},
    ).result_rows
    assert states and {s for (s,) in states} == {"completed"}, states
    assert {q: await o.search(q) for q in queries} == control
    # What the erased user wrote after the erasure stays: the replay deletes no later
    # write, and the republish brings its row and search document back.
    for table in ("memory", "memory_embeddings"):
        rows = ch_client.query(
            f"SELECT count() FROM loom.{table} FINAL WHERE org = {{o:String}} "
            "AND memory_key = 'k4' AND tombstoned_at IS NULL",
            settings=_SEQUENTIAL,
            parameters={"o": o.org},
        ).result_rows
        assert rows[0][0] == 1, table


def _ch_rows(ch_sync: Any, sql: str, org: str) -> set[tuple[Any, ...]]:
    return set(
        ch_sync.query(sql, settings=_SEQUENTIAL, parameters={"o": org}).result_rows  # type: ignore[arg-type]
    )


async def test_a_clickhouse_restore_gets_the_journals_window_back_in_one_copy_and_bulk_inserts(
    control_plane_url: str,
    mint_test_token: Any,
    stores: Any,
    ch_client: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """ClickHouse holds none of the org's memory rows, as after a restore to a point
    before them: the reconcile reads the journal's window in one `COPY` and sends each
    table one insert, the search documents three (the copies of a document ClickHouse holds
    at an older version, the stubs, the tombstones under a head that serves none). Every
    revision committed after the point is back in `loom.memory_versions`, each head in
    `loom.memory` with its search document, and each revision's audit row once; a revision
    committed before the point and stamped delivered after it is back by its stamp, and one
    committed before it with no stamp is not sent. The margin and LATE_DELIVERY_S are none
    here, so the window starts at the point."""
    from datetime import timedelta

    from server.cli import restore as cli_restore
    from server.core import pg
    from server.memory.store import pg_memory, restore_backlog

    monkeypatch.setattr(cli_restore, "margin", lambda: timedelta(0))
    monkeypatch.setattr(pg_memory, "LATE_DELIVERY_S", 0)
    o = _Org(control_plane_url, mint_test_token)
    await o.set("u1", "kept", "the restored copy holds this one")
    await o.set("u1", "late", "delivered after the point")
    await _settled(o.org)
    await asyncio.sleep(1)  # the point is after the two above, at a second's grain
    point = datetime.now(UTC)
    await asyncio.sleep(1)  # and before everything below
    await o.set("u1", "k1", "the first words")
    await o.set("u1", "k1", "the second words")
    await o.set("u2", "k2", "a note the user then deletes")
    await o.call(
        "memory.delete", {"namespace": o.ns, "agent": "a", "user_id": "u2", "memory_key": "k2"}
    )
    await _settled(o.org)
    # As a delivery after LATE_DELIVERY_S stamps it.
    await pg.execute(
        "UPDATE loom.memory_journal SET delivered_at = now() "
        "WHERE org = $1 AND memory_key = 'late'",
        o.org,
    )
    journal = {
        (r["memory_key"], int(r["version"]), r["payload"]["audit"]["row_hash"])
        for r in await pg.fetch(
            "SELECT memory_key, version, payload FROM loom.memory_journal WHERE org = $1 "
            "AND memory_key <> 'kept'",
            o.org,
        )
    }
    assert {k for k, _, _ in journal} == {"late", "k1", "k2"} and len(journal) == 5
    heads = {
        (r["memory_key"], int(r["version"]))
        for r in await pg.fetch(
            "SELECT memory_key, version FROM loom.memory_current WHERE org = $1", o.org
        )
    }

    # The restore: none of the org's memory rows.
    for t in ("memory", "memory_versions", "memory_embeddings"):
        ch_client.command(f"DELETE FROM loom.{t} WHERE org = {{o:String}}", parameters={"o": o.org})
    ch_client.command(
        "ALTER TABLE loom.audit_log DELETE WHERE org = {o:String} "
        "AND event_type = 'memory.revision' SETTINGS mutations_sync = 2",
        parameters={"o": o.org},
    )

    copies: list[str] = []
    stream = restore_backlog._stream

    async def counted(sql: str, args: Any, insert: Any) -> int:
        copies.append(sql)
        return await stream(sql, args, insert)

    inserts: list[str] = []
    execute = type(stores).execute

    async def seen(self: Any, sql: str, *args: Any, **kwargs: Any) -> Any:
        if sql.startswith("INSERT INTO loom.") and restore_backlog.TABLE in sql:
            inserts.append(sql.split(" ", 3)[2])
        return await execute(self, sql, *args, **kwargs)

    monkeypatch.setattr(restore_backlog, "_stream", counted)
    monkeypatch.setattr(type(stores), "execute", seen)
    # With the server under test serving: --allow-live is refused before anything is sent.
    refused = await cli_restore.reconcile(
        "clickhouse", point, apply=True, live=True, ch=stores, steps=[]
    )
    assert refused == 2 and copies == inserts == []
    assert await _reconcile_clickhouse(point, stores, o.org) == 0
    monkeypatch.undo()

    assert copies == [restore_backlog._WINDOW]
    documents = ["loom.memory_embeddings"] * 3
    assert sorted(inserts) == sorted(
        [restore_backlog.TABLE, "loom.memory", *documents, "loom.audit_log"]
    )
    versions = _ch_rows(
        ch_client,
        "SELECT memory_key, version FROM loom.memory_versions WHERE org = {o:String}",
        o.org,
    )
    assert versions == {(k, v) for k, v, _ in journal}  # `kept` is not sent
    assert _ch_rows(
        ch_client,
        "SELECT memory_key, version FROM loom.memory FINAL WHERE org = {o:String}",
        o.org,
    ) == heads - {h for h in heads if h[0] == "kept"}
    # The live heads' documents, embedded by the pass after the reconcile (which writes each
    # above its stub's version).
    assert _ch_rows(
        ch_client,
        "SELECT memory_key FROM loom.memory_embeddings FINAL WHERE org = {o:String} "
        "AND tombstoned_at IS NULL AND embedding_dim > 0",
        o.org,
    ) == {("late",), ("k1",)}
    audit = ch_client.query(
        "SELECT toString(row_hash), count() FROM loom.audit_log WHERE org = {o:String} "
        "AND event_type = 'memory.revision' GROUP BY row_hash",
        settings=_SEQUENTIAL,
        parameters={"o": o.org},
    ).result_rows
    assert dict(audit) == {h: 1 for _, _, h in journal}


async def test_a_point_the_journal_does_not_cover_republishes_every_head(
    control_plane_url: str,
    mint_test_token: Any,
    stores: Any,
    ch_client: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """When the journal may lack part of the window (a point older than its horizon), the
    reconcile streams every head after the window: each is back in `loom.memory`, a
    deleted one included, and a stub is written only where ClickHouse holds no live
    search document of the head's content, so a restored embedded one keeps its vector."""
    from datetime import timedelta

    from server.cli import restore as cli_restore
    from server.core import pg
    from server.memory.app import restore_reconcile
    from server.memory.store import pg_memory, restore_backlog

    async def lacking(after: datetime) -> bool:
        return False

    monkeypatch.setattr(cli_restore, "margin", lambda: timedelta(0))
    monkeypatch.setattr(pg_memory, "LATE_DELIVERY_S", 0)
    monkeypatch.setattr(restore_reconcile, "covers", lacking)
    o = _Org(control_plane_url, mint_test_token)
    await o.set("u1", "kept", "the restored copy holds this one")
    await o.set("u1", "lost", "the restored copy lost this one")
    await o.set("u2", "gone", "a note the user then deletes")
    await o.call(
        "memory.delete", {"namespace": o.ns, "agent": "a", "user_id": "u2", "memory_key": "gone"}
    )
    await _settled(o.org)
    heads = {
        (r["memory_key"], int(r["version"]))
        for r in await pg.fetch(
            "SELECT memory_key, version FROM loom.memory_current WHERE org = $1", o.org
        )
    }
    documents = (
        "SELECT memory_key, embedding_dim > 0 FROM loom.memory_embeddings FINAL "
        "WHERE org = {o:String} AND tombstoned_at IS NULL"
    )
    assert _ch_rows(ch_client, documents, o.org) == {("kept", True), ("lost", True)}
    # The restore lost one key's rows, and the point is after every write above.
    for t in ("memory", "memory_versions", "memory_embeddings"):
        ch_client.command(
            f"DELETE FROM loom.{t} WHERE org = {{o:String}} AND memory_key = 'lost'",
            parameters={"o": o.org},
        )
    await asyncio.sleep(1)
    point = datetime.now(UTC)

    copies: list[str] = []
    stream = restore_backlog._stream

    async def counted(sql: str, args: Any, insert: Any) -> int:
        copies.append(sql)
        return await stream(sql, args, insert)

    monkeypatch.setattr(restore_backlog, "_stream", counted)
    rc = await cli_restore.reconcile("clickhouse", point, apply=True, ch=stores, steps=[])
    monkeypatch.undo()

    assert rc == 0
    assert copies == [restore_backlog._WINDOW, restore_backlog._HEADS]
    assert (
        _ch_rows(
            ch_client,
            "SELECT memory_key, version FROM loom.memory FINAL WHERE org = {o:String}",
            o.org,
        )
        == heads
    )
    # The lost key's stub waits for the embedding worker; the restored document stays.
    assert _ch_rows(ch_client, documents, o.org) == {("kept", True), ("lost", False)}


async def test_every_head_copies_the_document_of_its_content_and_leaves_a_parked_one_out(
    control_plane_url: str,
    mint_test_token: Any,
    stores: Any,
    ch_client: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A write after the point that keeps the content (a touch, which sets the expiry)
    owes its search document, and ClickHouse restored to before it holds the document at
    the older version: every head republished copies that document at the head's version
    with the head's expiry and keeps its vector, so nothing is embedded again. A revision
    whose delivery is parked owing its memory row, which ClickHouse refused, is not sent:
    it stays parked for `loom deliveries release`."""
    from datetime import timedelta

    from server.cli import restore as cli_restore
    from server.core import pg
    from server.memory.app import restore_reconcile
    from server.memory.store import pg_memory

    async def lacking(after: datetime) -> bool:
        return False

    monkeypatch.setattr(cli_restore, "margin", lambda: timedelta(0))
    monkeypatch.setattr(pg_memory, "LATE_DELIVERY_S", 0)
    monkeypatch.setattr(restore_reconcile, "covers", lacking)
    o = _Org(control_plane_url, mint_test_token)
    await o.set("u1", "touched", "a note the user touches after the point")
    await o.set("u1", "parked", "a note ClickHouse refused")
    await _settled(o.org)
    document = (
        "SELECT * FROM loom.memory_embeddings FINAL WHERE org = {o:String} "
        "AND memory_key = 'touched' AND tombstoned_at IS NULL"
    )
    restored = ch_client.query(document, settings=_SEQUENTIAL, parameters={"o": o.org})
    [old] = restored.named_results()
    assert old["embedding_dim"] > 0
    await o.call(
        "memory.touch",
        {
            "namespace": o.ns,
            "agent": "a",
            "user_id": "u1",
            "memory_key": "touched",
            "ttl_seconds": 3600,
        },
    )
    await _settled(o.org)
    head = await pg.fetchrow(
        "SELECT version, row->>'expires_at' AS expires_at FROM loom.memory_current "
        "WHERE org = $1 AND memory_key = 'touched'",
        o.org,
    )
    assert head["version"] > old["version"] and head["expires_at"] is not None
    seq = await pg.fetchval(
        "SELECT seq FROM loom.memory_current WHERE org = $1 AND memory_key = 'parked'", o.org
    )
    # The restore: the touched key's document as it was before the touch, and none of the
    # parked key's rows, whose delivery ClickHouse kept refusing.
    ch_client.command(
        "DELETE FROM loom.memory_embeddings WHERE org = {o:String} AND memory_key = 'touched'",
        parameters={"o": o.org},
    )
    ch_client.insert(
        "loom.memory_embeddings", restored.result_rows, column_names=restored.column_names
    )
    for t in ("memory", "memory_versions", "memory_embeddings"):
        ch_client.command(
            f"DELETE FROM loom.{t} WHERE org = {{o:String}} AND memory_key = 'parked'",
            parameters={"o": o.org},
        )
    await pg.execute(
        "INSERT INTO loom.memory_deliveries (org, namespace, seq, targets, lease_until, "
        "fenced_until, attempts, last_error, committed_at) "
        "SELECT org, namespace, seq, $4, 'infinity', now(), 9, 'ClickHouse refused', "
        "committed_at FROM loom.memory_journal WHERE org = $1 AND namespace = $2 AND seq = $3 "
        "ORDER BY committed_at DESC LIMIT 1",
        o.org,
        o.ns,
        seq,
        pg_memory.MEMORY_ROW,
    )
    await asyncio.sleep(1)
    point = datetime.now(UTC)
    try:
        rc = await cli_restore.reconcile("clickhouse", point, apply=True, ch=stores, steps=[])
        assert rc == 0
        [copied] = ch_client.query(
            document, settings=_SEQUENTIAL, parameters={"o": o.org}
        ).named_results()
        assert copied["version"] == head["version"]
        assert copied["expires_at"] is not None and copied["expires_at"] != old["expires_at"]
        assert copied["embedding_dim"] == old["embedding_dim"]
        assert copied["embedding"] == old["embedding"]
        keys = _ch_rows(
            ch_client, "SELECT memory_key FROM loom.memory FINAL WHERE org = {o:String}", o.org
        )
        assert keys == {("touched",)}
        assert await pg.fetchval(
            "SELECT lease_until = 'infinity' FROM loom.memory_deliveries "
            "WHERE org = $1 AND namespace = $2 AND seq = $3",
            o.org,
            o.ns,
            seq,
        )
    finally:
        await pg.execute(
            "DELETE FROM loom.memory_deliveries WHERE org = $1 AND namespace = $2 AND seq = $3",
            o.org,
            o.ns,
            seq,
        )


async def test_a_postgres_restore_is_reconciled(
    control_plane_url: str, mint_test_token: Any, stores: Any
) -> None:
    from server.cli import restore as cli_restore
    from server.core import pg

    o = _Org(control_plane_url, mint_test_token)
    await o.set("u1", "k1", f"alpha: {_SECRET}")
    leaked = await o.set("u2", "k2", f"beta note: {_SECRET}")
    await _settled(o.org)
    tag = await _copy_authority_rows(o.org)
    point = datetime.now(UTC)
    await asyncio.sleep(1)
    # After the point: k2 rewritten and its leaked version redacted, u1 erased. The
    # restore loses the rewrite, so the redacted version is the restored copy's head.
    await o.set("u2", "k2", "beta note, the code removed")
    await o.call(
        "memory.redact",
        {"memory_id": leaked["memory_id"], "version": str(leaked["version"]), "reason": "leak"},
    )
    await o.call(
        "erasure.request",
        {"scope_type": "user_id", "scope_value": "u1", "purge": True, "requester": "drill"},
    )
    later = "the delta observatory opens at nine"
    await o.set("u1", "k4", later)  # after the erasure, so the restore loses its head
    await _settled(o.org)
    # Each Postgres step is recorded in the ledger row in the transaction it committed
    # in, which the restore below undoes with the rest.
    marked = await pg.fetchval("SELECT pg_steps FROM loom.erasure_ledger WHERE org = $1", o.org)
    assert {"pg_memory.delete", "pg_knowledge.delete"} <= set(marked)

    await _put_back(o.org, tag)
    heads = await pg.fetchval(
        "SELECT count(*) FROM loom.memory_current WHERE org = $1 AND user_id = 'u1'", o.org
    )
    assert heads == 1  # the erased memory is a live head again

    rc = await cli_restore.reconcile("postgres", point, apply=True, live=True, ch=stores, steps=[])
    assert rc == 0
    assert not await pg.fetchval(
        "SELECT count(*) FROM loom.memory_current WHERE org = $1 AND user_id = 'u1'", o.org
    )
    # The search finds neither the erased memory nor the redacted text, and the head the
    # restore brought back serves no secret.
    for q in ("vault code", "alpha"):
        assert all(key != "k1" for key, _ in await o.search(q))
    got = await o.call(
        "memory.get",
        {"namespace": o.ns, "agent": "a", "user_id": "u2", "memory_key": "k2"},
    )
    assert _SECRET not in str(got)
    # The replay refused nothing the erased user wrote after the erasure: ClickHouse,
    # which was not restored, still holds it, and it can be written again.
    assert (await o.set("u1", "k4", later))["memory_id"]


def _twin_rows(ch_sync: Any, org: str) -> set[tuple[Any, ...]]:
    """The org's refusal rows in ClickHouse's twin, each by its Postgres key."""
    rows = ch_sync.query(
        "SELECT scope_kind, scope_value, user_id, kind, units, toString(digest) "
        "FROM loom.memory_refusals WHERE org = {o:String}",
        settings=_SEQUENTIAL,
        parameters={"o": org},
    ).result_rows
    return {tuple(r) for r in rows}


async def _pg_refusals(org: str) -> set[tuple[Any, ...]]:
    from server.core import pg

    rows = await pg.fetch(
        "SELECT scope_kind, scope_value, user_id, kind, units, digest "
        "FROM loom.memory_refusals WHERE org = $1 AND kind <> 'unmarked'",
        org,
    )
    return {tuple(r.values()) for r in rows}


@pytest.mark.parametrize("delivered", [True, False])
async def test_a_postgres_restore_takes_an_erasures_refusals_back_from_the_twin(
    control_plane_url: str, mint_test_token: Any, stores: Any, ch_client: Any, delivered: bool
) -> None:
    """After a user erasure ClickHouse's `loom.memory_refusals` holds the refusal rows its
    captures recorded in Postgres. A Postgres restore to a point before the erasure loses
    them with the memory written after the point, and no step run again can record them:
    the erasure removed their sources. The reconcile copies them back before it runs the
    erasure again, so the erased value written again is refused. A memory whose delivery
    was not sent when the erasure ran is in no ClickHouse table, so only
    `pg_memory.delete` records its refusals, and its page writes them to the twin."""
    from server.cli import restore as cli_restore

    o = _Org(control_plane_url, mint_test_token)
    await o.set("u2", "k0", "the harbour office opens at nine")
    await _settled(o.org)
    tag = await _copy_authority_rows(o.org)
    point = datetime.now(UTC)
    await asyncio.sleep(1)
    erased = f"alpha: {_SECRET}"
    await o.set("u1", "k1", erased)  # after the point: the restore loses it
    await _settled(o.org)
    if not delivered:
        for table in _CH_TABLES[:3]:
            ch_client.command(
                f"ALTER TABLE loom.{table} DELETE WHERE org = {{o:String}} AND user_id = 'u1'",
                parameters={"o": o.org},
                settings={"mutations_sync": 2},
            )
        assert _ch_text(ch_client, o.org, _SECRET) == 0
    done = await o.call(
        "erasure.request",
        {"scope_type": "user_id", "scope_value": "u1", "purge": True, "requester": "drill"},
    )
    assert done["status"] == "completed", done
    twin = _twin_rows(ch_client, o.org)
    assert ("user_id", "u1") in {(kind, value) for kind, value, *_ in twin}
    assert twin <= await _pg_refusals(o.org)

    await _put_back(o.org, tag)
    assert not await _pg_refusals(o.org)

    rc = await cli_restore.reconcile("postgres", point, apply=True, live=True, ch=stores, steps=[])
    assert rc == 0
    assert twin <= await _pg_refusals(o.org)
    again = await o.post(
        "memory.set",
        {
            "namespace": o.ns,
            "agent": "a",
            "user_id": "u1",
            "memory_key": "k1",
            "memory_type": "semantic",
            "value": erased,
        },
    )
    assert again.status_code == 422, again.text
    assert again.json()["detail"]["reason"] == "forgotten"


@dataclass(frozen=True)
class _Loss:
    """A drill org whose authority is about to lose two revisions ClickHouse holds: a
    rewrite of `kept` (at version `lost`, over `first`) and the proposal `gone` (at
    version `born`), each with `nonce` in its value."""

    o: _Org
    tag: str
    point: datetime
    nonce: str
    kept: str
    gone: str
    first: int
    lost: int
    born: int

    def named_in(self, answer: Any, at: str = "") -> list[str]:
        """Where `answer` names a lost revision: the path of each field that holds the
        nonce, the lost key or a lost version number, as a name or as a value."""
        marks = (self.nonce, self.gone, str(self.lost), str(self.born))
        if isinstance(answer, dict):
            found = [f"{at}.{k}" for k in answer if any(m in str(k) for m in marks)]
            return found + [p for k, v in answer.items() for p in self.named_in(v, f"{at}.{k}")]
        if isinstance(answer, list):
            return [p for i, v in enumerate(answer) for p in self.named_in(v, f"{at}[{i}]")]
        return [at] if any(m in str(answer) for m in marks) else []

    async def lose(self) -> None:
        """The failover that lost the commits after the copy: the org's authority rows
        as the copy held them. ClickHouse keeps both lost revisions."""
        from server.core import pg

        await _put_back(self.o.org, self.tag)
        heads = await pg.fetch(
            "SELECT memory_key, version FROM loom.memory_current WHERE org = $1", self.o.org
        )
        assert [(h["memory_key"], int(h["version"])) for h in heads] == [(self.kept, self.first)]


async def _revisions_to_lose(url: str, mint: Any, ch_sync: Any) -> _Loss:
    """Write `kept`, copy the org's authority rows, then write what the put-back loses:
    `kept` again as a JSON object (the audit's double-encoded finding cites it) and the
    proposal `gone`. Returns once ClickHouse holds both and the event ledger holds the
    three writes, so no later report counts one it had not counted before."""
    o = _Org(url, mint)
    nonce = f"nonce{uuid.uuid4().hex[:12]}"
    kept, gone = f"drill/kept-{uuid.uuid4().hex[:8]}", f"drill/gone-{uuid.uuid4().hex[:8]}"
    first = await o.set("-", kept, "the harbour office opens at nine")
    await _settled(o.org)
    tag = await _copy_authority_rows(o.org)
    point = datetime.now(UTC)
    await asyncio.sleep(1)  # the point is before everything below, at a second's grain
    blob = json.dumps({"office": "harbour", "opens": f"at ten {nonce}"})
    lost = await o.set("-", kept, blob)
    born = await o.call(
        "memory.set",
        {
            "namespace": o.ns,
            "agent": "a",
            "memory_key": gone,
            "memory_type": "semantic",
            "value": f"the harbour office closes at four {nonce}",
            "proposed": True,
        },
    )
    await _settled(o.org)
    await sets_ledgered(ch_sync, o.org, 3)
    return _Loss(
        o=o,
        tag=tag,
        point=point,
        nonce=nonce,
        kept=kept,
        gone=gone,
        first=int(first["version"]),
        lost=int(lost["version"]),
        born=int(born["version"]),
    )


async def _reports(loss: _Loss) -> dict[str, dict[str, Any]]:
    """Each report's answer without its clock fields, none naming a lost revision, in a
    sample of the audit or anywhere else."""
    out = {op: await answered(loss.o.post, op, loss.o.ns) for op in REPORTS}
    named = {op: loss.named_in(answer) for op, answer in out.items()}
    assert not any(named.values()), {op: paths for op, paths in named.items() if paths}
    out = {op: timeless(op, answer) for op, answer in out.items()}
    finding = _double_encoded(out["namespace.audit"])
    assert finding["evidence"] == [], finding["evidence"]
    # The version history is ClickHouse's, so the count keeps the three versions it
    # holds; the sample of the key the authority no longer holds is left out, and the
    # finding says its samples do not list every match.
    churn = _finding(out["namespace.audit"], "version_churn")
    assert churn["count"] == 3, churn
    assert [s["memory_key"] for s in churn["samples"]] == [loss.kept], churn["samples"]
    assert churn["samples_complete"] is False, churn
    return out


def _finding(audit: dict[str, Any], code: str) -> dict[str, Any]:
    return next(f for f in audit["findings"] if f["code"] == code)


def _double_encoded(audit: dict[str, Any]) -> dict[str, Any]:
    return _finding(audit, "double_encoded_values")


async def test_no_report_names_a_revision_the_authority_lost_before_or_after_the_reconcile(
    control_plane_url: str, mint_test_token: Any, stores: Any, ch_client: Any
) -> None:
    """After a failover lost commits ClickHouse holds, no report holds their text or
    their version numbers in any field, lists the proposal, cites the rewrite or names
    the lost key, before the reconcile or after it, and the reconcile changes no
    report."""
    from server.cli import restore as cli_restore

    loss = await _revisions_to_lose(control_plane_url, mint_test_token, ch_client)
    o = loss.o
    # The control, while the authority holds both: the audit cites the rewrite and
    # samples both keys' version history, and the worklist lists the proposal. Without
    # it an empty answer below would prove nothing.
    audit = await answered(o.post, "namespace.audit", o.ns)
    assert [e["version"] for e in _double_encoded(audit)["evidence"]] == [loss.lost]
    churn = _finding(audit, "version_churn")
    assert {s["memory_key"] for s in churn["samples"]} == {loss.kept, loss.gone}, churn
    assert (churn["count"], churn["samples_complete"]) == (3, True), churn
    worklist = await answered(o.post, "namespace.worklist", o.ns)
    assert [(i["kind"], i["memory_key"]) for i in worklist["items"]] == [("proposal", loss.gone)]

    await loss.lose()
    before = await _reports(loss)
    rc = await cli_restore.reconcile(
        "postgres", loss.point, apply=True, live=True, ch=stores, steps=[]
    )
    assert rc == 0
    after = await _reports(loss)
    for op in REPORTS:
        assert after[op] == before[op], (op, differing(after[op], before[op]))


async def _citable_reads(loss: _Loss) -> dict[str, Any]:
    """The answers of the reads an assistant's answer can cite a memory from, over both
    keys: every agent's rows, proposals included."""
    o = loss.o
    row = {"namespace": o.ns, "agent": "a", "user_id": "-"}
    search = {
        "namespace": o.ns,
        "agent": "*",
        "query": f"when does the harbour office open {loss.nonce}",
        "top_k": 10,
        "include_proposed": True,
    }
    return {
        "memory.get kept": await o.call("memory.get", {**row, "memory_key": loss.kept}),
        "memory.get gone": await o.call("memory.get", {**row, "memory_key": loss.gone}),
        "memory.search": await o.call("memory.search", search),
        "memory.search_trace": await o.call("memory.search_trace", search),
        "memory.list": await o.call("memory.list", {**row, "include_proposed": True}),
        "memory.inspect": await o.call(
            "memory.inspect", {"namespace": o.ns, "subject": "agent", "id": "a"}
        ),
        "memory.history kept": await o.call("memory.history", {**row, "memory_key": loss.kept}),
        "memory.history gone": await o.call("memory.history", {**row, "memory_key": loss.gone}),
    }


async def test_a_point_read_a_search_a_listing_a_history_and_an_inspection_return_no_revision_the_authority_lost(
    control_plane_url: str, mint_test_token: Any, stores: Any, ch_client: Any
) -> None:
    """After a failover lost commits ClickHouse holds, before the reconcile and after
    it: `memory.get` serves the head the authority holds and finds nothing under the
    lost key, `memory.list` and `memory.inspect` return no row of a lost revision,
    `memory.history` lists the one version the authority holds of the kept key, as its
    newest, and none of the lost key, and `memory.search` and `memory.search_trace`
    return no hit of the key the authority no longer holds and none showing the lost
    rewrite of the key it still holds: ClickHouse's document of that rewrite does not
    hold the head's text, so the hit is dropped and counted."""
    from server.cli import restore as cli_restore

    loss = await _revisions_to_lose(control_plane_url, mint_test_token, ch_client)
    # The control, while the authority holds both: each read returns a lost revision.
    control = await _citable_reads(loss)
    assert control["memory.get kept"]["version"] == loss.lost
    assert control["memory.get gone"]["version"] == loss.born
    for op in ("memory.search", "memory.search_trace"):
        assert {h["memory_key"] for h in control[op]["results"]} == {loss.kept, loss.gone}, op
    history = [int(r["version"]) for r in control["memory.history kept"]["rows"]]
    assert history == [loss.lost, loss.first], history
    # The first version's period ended at the rewrite.
    assert control["memory.history kept"]["rows"][1]["held_for"]["end"] is not None
    unnamed = [read for read, answer in control.items() if not loss.named_in(answer)]
    assert not unnamed, f"reads that returned neither revision before the loss: {unnamed}"

    await loss.lose()

    async def served() -> None:
        reads = await _citable_reads(loss)
        got = reads["memory.get kept"]
        assert (got["found"], got["version"]) == (True, loss.first), got
        assert reads["memory.get gone"]["found"] is False, reads["memory.get gone"]
        # The namespace's change marker is ClickHouse's newest version, a row's or not.
        listed = {k: v for k, v in reads["memory.list"].items() if k != "namespace_version"}
        whole = (
            "memory.get kept",
            "memory.get gone",
            "memory.inspect",
            "memory.history kept",
            "memory.history gone",
        )
        named = {read: loss.named_in(reads[read]) for read in whole}
        named["memory.list"] = loss.named_in(listed)
        assert not any(named.values()), {r: n for r, n in named.items() if n}
        for op in ("memory.search", "memory.search_trace"):
            found = reads[op]
            assert not loss.named_in(found["results"]), (op, found["results"])
            # ClickHouse holds one document of the kept key, the lost rewrite's.
            assert loss.kept not in [h["memory_key"] for h in found["results"]], (op, found)
            assert found["stale_dropped"] >= 2, (op, found)  # the lost key's hit and the kept key's
        # The history is read around the lost rewrite: the version the authority holds
        # is the newest, and nothing ended its period.
        (row,) = reads["memory.history kept"]["rows"]
        assert (int(row["version"]), row["held_for"]["end"]) == (loss.first, None), row
        assert reads["memory.history kept"]["next_cursor"] is None
        assert reads["memory.history gone"]["rows"] == [], reads["memory.history gone"]

    await served()
    rc = await cli_restore.reconcile(
        "postgres", loss.point, apply=True, live=True, ch=stores, steps=[]
    )
    assert rc == 0
    await served()


async def _page(o: _Org, search: dict[str, Any], handle: str) -> dict[str, Any]:
    """The page of `search` that `handle` names, read once the insert that parked it
    has landed."""

    async def read() -> dict[str, Any] | None:
        page = await o.call("memory.search", {**search, "page": handle})
        return None if page.get("abstain_code") == "page_expired" else page

    return await eventually(read, description=f"the page {handle} to be readable")


async def test_a_later_page_of_a_search_serves_no_document_of_a_rewrite_the_authority_lost(
    control_plane_url: str, mint_test_token: Any, stores: Any, ch_client: Any
) -> None:
    """A later page of `memory.search` drops ClickHouse's document of a rewrite the
    authority lost and counts it, as the first page does: a page parked while the
    authority held the rewrite and read after the failover, and, before the reconcile
    and after it, a page parked after the failover from the ranked rows the first page
    did not check."""
    from server.cli import restore as cli_restore

    loss = await _revisions_to_lose(control_plane_url, mint_test_token, ch_client)
    o = loss.o
    scope = {"namespace": o.ns, "agent": "*", "top_k": 1, "include_proposed": True}
    # The lost proposal's own text ranks it first, so the rewrite is the page's tail.
    early = {**scope, "query": f"the harbour office closes at four {loss.nonce}"}
    first = await o.call("memory.search", {**early, "paging": True})
    assert [h["memory_key"] for h in first["results"]] == [loss.gone], first
    # The control, while the authority holds the rewrite: the later page serves it.
    held = await _page(o, early, first["next_page"])
    assert [h["memory_key"] for h in held["results"]] == [loss.kept], held
    assert loss.named_in(held["results"]), held

    await loss.lose()
    after = await _page(o, early, first["next_page"])
    assert (after["results"], after["stale_dropped"]) == ([], 1), after

    # Two memories written after the failover hold the query's text, so they are the two
    # rows a first page of one hit checks. The deep pool of five rows holds both lost
    # documents behind them, unchecked.
    late = {**scope, "query": "the tide table of the harbour office", "retrieval_budget": "deep"}
    notes = {f"drill/note-{i}": f"{late['query']}, sheet {i}" for i in (1, 2)}
    for key, value in notes.items():
        await o.set("-", key, value)
    await _settled(o.org)

    async def walked() -> None:
        page = await o.call("memory.search", {**late, "paging": True})
        assert (len(page["results"]), page["stale_dropped"]) == (1, 0), page
        served = [h["memory_key"] for h in page["results"]]
        dropped = 0
        while page["next_page"]:
            page = await _page(o, late, page["next_page"])
            assert not loss.named_in(page["results"]), page
            served += [h["memory_key"] for h in page["results"]]
            dropped += page["stale_dropped"]
        # The lost key has no head, so no page holds its hit; the rewrite's is dropped.
        assert (sorted(served), dropped) == (sorted(notes), 1), (served, dropped)

    await walked()
    rc = await cli_restore.reconcile(
        "postgres", loss.point, apply=True, live=True, ch=stores, steps=[]
    )
    assert rc == 0
    await walked()


async def test_the_ledger_copy_fills_in_what_postgres_missed_and_keeps_what_it_ended(
    stores: Any,
) -> None:
    """`pg_ledger.backfill` against this Postgres, from a ClickHouse ledger it is handed:
    a row only ClickHouse records is copied in, a completion this ledger missed is copied
    over its open row, a row it already ended is left alone, and the walk pages on to the
    end of ClickHouse's rows and starts over; `sweep` removes a row past the ledger's days."""
    from datetime import timedelta

    from server.core import pg
    from server.erasure.store import pg_ledger
    from server.settings import settings

    org = unique_org("ledger")
    now = datetime.now(UTC).replace(tzinfo=None, microsecond=0)
    old = now - timedelta(hours=1)  # past the open-row check's wait
    ids = {k: str(uuid.uuid4()) for k in ("only_ch", "missed", "ended", "swept")}

    def ch_row(
        key: str, *, at: datetime, completed: datetime | None, abandoned: datetime | None
    ) -> dict[str, Any]:
        return {
            "org": org, "id": ids[key], "scope_type": "user_id", "scope_value": key, "purge": True,
            "requester": "drill", "urgency": "normal", "requested_at": at,
            "completed_at": completed, "abandoned_at": abandoned, "mirror_marked": False,
        }  # fmt: skip

    ch_rows = [
        ch_row("only_ch", at=old, completed=old + timedelta(minutes=1), abandoned=None),
        ch_row("missed", at=old + timedelta(seconds=1), completed=old + timedelta(minutes=2), abandoned=None),
        ch_row("ended", at=old + timedelta(seconds=2), completed=None, abandoned=old + timedelta(minutes=3)),
    ]  # fmt: skip
    for key, completed in (("missed", None), ("ended", old + timedelta(minutes=4))):
        row = next(r for r in ch_rows if r["id"] == ids[key])
        await pg_ledger.record(row)
        if completed:
            await pg_ledger.complete(org, ids[key], completed)

    class _Ledger:
        """ClickHouse's ledger as `backfill` reads it: this org's rows, by its cursor."""

        async def query_all(self, sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
            if "id IN" in sql:
                wanted = {str(i) for i in params["ids"]}
                return [
                    r
                    for r in ch_rows
                    if r["id"] in wanted and (r["completed_at"] or r["abandoned_at"])
                ]
            # The walk has passed the missed row: only the open-row check finds it.
            after = (params["at"], params["id"])
            walked = [r for r in ch_rows if r["id"] != ids["missed"]]
            page = [r for r in walked if (r["requested_at"], r["id"]) > after]
            return page[: params["limit"]]  # fmt: skip

    pg_ledger._cursor = None
    await pg_ledger.backfill(2, ch=_Ledger())  # type: ignore[arg-type]
    assert pg_ledger._cursor is not None  # a full page: the walk goes on from its last row
    await pg_ledger.backfill(2, ch=_Ledger())  # type: ignore[arg-type]
    assert pg_ledger._cursor is None  # a short page: the next walk starts over

    got = {
        str(r["id"]): r
        for r in await pg.fetch(
            "SELECT id, completed_at, abandoned_at FROM loom.erasure_ledger WHERE org = $1", org
        )
    }
    assert got[ids["only_ch"]]["completed_at"] is not None  # copied in
    # Open here past `_OPEN_CHECK_AFTER`: its completion copied over by the check.
    assert got[ids["missed"]]["completed_at"] is not None
    # Already ended here: ClickHouse's abandonment does not replace the completion.
    assert got[ids["ended"]]["completed_at"] is not None
    assert got[ids["ended"]]["abandoned_at"] is None

    gone = now - timedelta(days=settings.erasure_ledger_days + 1)
    await pg_ledger.record(ch_row("swept", at=gone, completed=None, abandoned=None))
    while await pg_ledger.sweep(1000):
        pass
    assert not await pg.fetchval(
        "SELECT count(*) FROM loom.erasure_ledger WHERE org = $1 AND id = $2",
        org,
        uuid.UUID(ids["swept"]),
    )
    await pg.execute("DELETE FROM loom.erasure_ledger WHERE org = $1", org)


async def test_held_knowledge_deliveries_count_their_attempts_from_none(
    control_plane_url: str, mint_test_token: Any, stores: Any
) -> None:
    """A knowledge delivery parked out of attempts before the restore would be parked
    again at its claim: held, its attempts count from none."""
    from datetime import timedelta

    from server.core import pg, pg_lease
    from server.knowledge.store import pg_documents

    o = _Org(control_plane_url, mint_test_token)
    await o.call(
        "knowledge.add",
        {"namespace": o.ns, "source_uri": "kb://parked", "content": "a parked document"},
    )
    head = await pg.fetchrow(
        "SELECT version, committed_at FROM loom.knowledge_heads "
        "WHERE org = $1 AND namespace = $2 AND source_uri = 'kb://parked'",
        o.org,
        o.ns,
    )

    async def park() -> None:
        # The head's delivery, parked out of attempts (written again if it was published).
        await pg.execute(
            "INSERT INTO loom.knowledge_deliveries AS d (org, namespace, source_uri, version, "
            "user_id, row, targets, lease_until, fenced_until, attempts, last_error) "
            "SELECT org, namespace, source_uri, version, user_id, row, 1, 'infinity', now(), 99, "
            "'ClickHouse refused' FROM loom.knowledge_heads "
            "WHERE org = $1 AND namespace = $2 AND source_uri = 'kb://parked' "
            "ON CONFLICT (org, namespace, source_uri, version) DO UPDATE SET attempts = 99, "
            "lease_until = 'infinity', fenced_until = now(), last_error = 'ClickHouse refused'",
            o.org,
            o.ns,
        )

    async def read() -> Any:
        return await pg.fetchrow(
            "SELECT attempts, last_error, lease_until = 'infinity' AS parked "
            "FROM loom.knowledge_deliveries WHERE org = $1 AND namespace = $2 "
            "AND source_uri = 'kb://parked' AND version = $3",
            o.org,
            o.ns,
            head["version"],
        )

    try:
        for hold in (
            lambda: pg_documents.hold_for_republish(head["committed_at"] - timedelta(seconds=1)),
            lambda: pg_documents.hold_heads([(o.org, o.ns, "kb://parked")]),
        ):
            await park()
            await hold()
            got = await read()
            assert got["attempts"] == 0
            assert got["last_error"] == pg_lease.HELD_BY_RECONCILE and got["parked"]
    finally:
        await pg_documents.release_held()


async def test_forget_deletes_only_an_open_ledger_row(stores: Any) -> None:
    """A request whose first checkpoint failed leaves no open row; one that ended is kept."""
    from server.core import pg
    from server.erasure.store import pg_ledger

    org = unique_org("forget")
    now = datetime.now(UTC).replace(tzinfo=None)
    ids = [str(uuid.uuid4()) for _ in range(2)]
    for i in ids:
        await pg_ledger.record(
            {"org": org, "id": i, "scope_type": "user_id", "scope_value": "u", "requested_at": now}
        )
    await pg_ledger.complete(org, ids[1], now)
    for i in ids:
        await pg_ledger.forget(org, i)
    left = {
        str(r["id"])
        for r in await pg.fetch("SELECT id FROM loom.erasure_ledger WHERE org = $1", org)
    }
    assert left == {ids[1]}
    await pg.execute("DELETE FROM loom.erasure_ledger WHERE org = $1", org)
