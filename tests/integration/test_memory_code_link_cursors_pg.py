"""Under the Postgres authority the code-link worker reads each namespace's revisions by
seq after its cursor, against a git repository indexed in a live ClickHouse and a Postgres
database of the test's own. Writes in two namespaces are linked with no queue row; the
first pass rescans what the queue holds after the old reader's cursor and reads later
writes by seq; a parked first write is linked from its Postgres head; a namespace whose
unread revisions are 8 days old is rescanned; a suspended org's write is linked once the
org is active; and a rewrite after a namespace erasure is linked. The worker's keys live
in a state namespace of the test's own. Skips without LOOM_CH_HOST or LOOM_PG_DSN."""

from __future__ import annotations

import contextlib
import json
import os
import time
import uuid
from collections.abc import AsyncIterator
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from server.core import pg
from server.core.hashing import sha256_value
from server.memory.store import pg_memory
from tests.integration._indexed_repo import Repo, index_commit
from tests.integration._pg_database import own_database
from tests.integration._resources import unique_org

pytestmark = pytest.mark.asyncio

REMOTE = "https://github.com/acme/widgets.git"
PATH = "src/reader.py"
READ_ROWS = "src.reader::Reader::read_rows"
_READER = """class Reader:
    def read_rows(self, limit):
        return limit
"""
_TEXT = "`Reader.read_rows` returns its limit."
_LINKED = [(PATH, READ_ROWS, "fresh")]


@dataclass
class World:
    pool: Any
    ch: Any
    org: str
    configured: list[list[str]]
    ns: str  # the worker's state namespace


@pytest.fixture
async def world(tmp_path: Any, monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[World]:
    """An org that indexes the repository, the Postgres statements on a database of the
    test's own, and the worker's keys under a state namespace of the test's own, with
    the old reader's queue cursor at the test's start."""
    os.environ.get("LOOM_CH_HOST") or pytest.skip("LOOM_CH_HOST not set")
    import asyncpg

    from server.code.app import memory_links
    from server.code.domain.index.repos import RepoConfig, set_registry_repos
    from server.core.ch import get_client
    from server.core.schema import link_queue_view
    from server.erasure.store import steps_memory
    from server.memory.app import code_link_cursors

    async with own_database() as dsn:
        pool = await asyncpg.create_pool(dsn, min_size=1, max_size=4, init=pg.init_connection)

        @contextlib.asynccontextmanager
        async def transaction() -> AsyncIterator[Any]:
            async with pool.acquire() as conn, conn.transaction():
                yield conn

        ch = get_client()
        await ch.connect()
        try:
            monkeypatch.setattr(pg, "enabled", lambda: True)
            for name in ("fetch", "fetchrow", "fetchval", "execute"):
                monkeypatch.setattr(pg, name, getattr(pool, name))
            monkeypatch.setattr(pg, "transaction", transaction)
            monkeypatch.setattr(pg, "durable_transaction", transaction)
            state_ns = f"memory_code_links_{os.urandom(4).hex()}"
            monkeypatch.setattr(code_link_cursors, "NS", state_ns)
            monkeypatch.setattr(steps_memory, "_LINK_CURSOR_NS", state_ns)
            # A test's first pass would drop the database's one view, which the next test's
            # first pass needs; the drop is tested in test_code_link_view_drop_pg.py.
            monkeypatch.setattr(link_queue_view, "drop_within", _kept)
            org = unique_org("linkcursors-pg")
            repo = Repo(tmp_path / "widgets")
            sha = repo.commit({PATH: _READER})
            cfg = RepoConfig(
                org=org,
                namespace=f"code-widgets-{os.urandom(3).hex()}",
                repo="acme/widgets",
                git_dir=str(repo.root / ".git"),
                git_remote=REMOTE,
                git_branch="main",
                path_prefixes=("",),
                github_token="",
                source="registry",
            )
            set_registry_repos([cfg], frozenset())
            await index_commit(cfg.org, cfg.namespace, repo, sha, [PATH])
            monkeypatch.setattr(memory_links, "refresh_repos", _nothing)
            # the old reader's queue position: (queued_at µs, version, *identity)
            started = [int(datetime.now(UTC).timestamp() * 1_000_000), 0, *[""] * 6]
            await memory_links.set_link_cursor("queue", json.dumps(started), namespace=state_ns)
            configured = [[org, cfg.namespace]]  # acknowledged by the old reader too
            await memory_links.set_link_cursor("repos", json.dumps(configured), namespace=state_ns)
            yield World(pool, ch, org, configured, state_ns)
        finally:
            set_registry_repos([], frozenset())
            await ch.disconnect()
            await pool.close()


async def _nothing() -> None:
    return None


def _kept(seconds: int) -> None:
    return None


async def _commit(
    world: World,
    ns: str,
    memory_id: str,
    *,
    key: str = "notes/reader",
    version: int = 1,
    published: bool = True,
    parked: bool = False,
    committed_at: datetime | None = None,
) -> int:
    """A `repo:`-tagged write as a commit stores it: the namespace's next seq, its
    revision and its head, and the delivery it owes ClickHouse, parked when `parked`; as
    its publication, when `published`, its `loom.memory` row. Returns its seq."""
    from server.code.domain.index.remote import repo_tag

    when = committed_at or datetime.now(UTC)
    row = {
        "org": world.org, "namespace": ns, "agent": "a", "user_id": "-", "session_id": "-",
        "memory_key": key, "memory_id": memory_id, "memory_type": "semantic",
        "value": _TEXT, "version": version, "tags": [repo_tag(REMOTE)], "files": [PATH],
        "status": "active", "tombstoned_at": None, "content_sha256": sha256_value(_TEXT),
        "updated_at": when.replace(tzinfo=None, microsecond=0),
    }  # fmt: skip
    payload = pg_memory.sparse_row(pg_memory.encode_row(row))
    async with world.pool.acquire() as conn, conn.transaction():
        seq = await conn.fetchval(
            "INSERT INTO loom.scope_generations (org, scope, generation) VALUES ($1, $2, 1) "
            "ON CONFLICT (org, scope) DO UPDATE "
            "SET generation = loom.scope_generations.generation + 1 RETURNING generation",
            world.org,
            ns,
        )
        await conn.execute(
            "INSERT INTO loom.memory_revisions (org, namespace, seq, user_id, memory_id, "
            "version, content_sha256, actor, source_class, committed_at, row, audit) "
            "VALUES ($1, $2, $3, '-', $4, $5, $6, 'test', 'direct', $7, $8, '{}'::jsonb)",
            world.org, ns, seq, uuid.UUID(memory_id), version, row["content_sha256"], when,
            payload,
        )  # fmt: skip
        await conn.execute(
            "INSERT INTO loom.memory_current (org, namespace, agent, user_id, session_id, "
            "memory_key, memory_id, version, seq, content_sha256, row) "
            "VALUES ($1, $2, 'a', '-', '-', $3, $4, $5, $6, $7, $8) "
            "ON CONFLICT (org, namespace, agent, user_id, session_id, memory_key) DO UPDATE "
            "SET memory_id = EXCLUDED.memory_id, version = EXCLUDED.version, "
            "seq = EXCLUDED.seq, content_sha256 = EXCLUDED.content_sha256, row = EXCLUDED.row",
            world.org, ns, key, uuid.UUID(memory_id), version, seq, row["content_sha256"],
            payload,
        )  # fmt: skip
        if parked or not published:
            # a parked delivery has no lease of its own; an owed one is leased
            await conn.execute(
                "INSERT INTO loom.memory_deliveries (org, namespace, seq, targets, "
                "lease_until, fenced_until) VALUES ($1, $2, $3, 1, CASE WHEN $4 "
                "THEN 'infinity'::timestamptz ELSE now() + interval '1 hour' END, now())",
                world.org,
                ns,
                seq,
                parked,
            )
    if published:
        await world.ch.insert("loom.memory", [row | {"memory_id": uuid.UUID(memory_id)}])
    return int(seq)


async def _pass(world: World, *, refused: list[str] | None = None) -> Any:
    """One pass of the link phase, as the worker runs it."""
    from server.memory.app import code_link_cursors, code_link_pass

    result = code_link_pass.PassResult()
    await code_link_cursors.link_revisions(
        100,
        result,
        refused=refused or [],
        configured=world.configured,
        deadline=time.monotonic() + 60,
    )
    assert not result.errors, result.errors
    return result


async def _keys(world: World) -> dict[str, str]:
    from server.code.app import memory_links

    return await memory_links.worker_cursors("", namespace=world.ns)


async def _cursor(world: World, ns: str) -> dict[str, Any] | None:
    raw = (await _keys(world)).get(f"seq/{world.org}/{ns}")
    return json.loads(raw) if raw else None


async def _links(world: World, memory_id: str) -> list[tuple[str, str, str]]:
    from server.memory.store import code_links as link_store

    rows = await link_store.for_memories(world.org, [memory_id])
    return sorted((a["path"], a["qualified_name"], a["state"]) for a in rows)


async def _drop_queue_rows(world: World) -> None:
    await world.ch.execute(
        "DELETE FROM loom.memory_code_link_queue WHERE org = {org:String} "
        "SETTINGS lightweight_deletes_sync = 2",
        params={"org": world.org},
    )


async def test_writes_in_two_namespaces_are_linked_with_no_queue_row(world: World) -> None:
    await _pass(world)  # the first pass, of no namespace
    assert "revisions" in await _keys(world)
    a, b = str(uuid.uuid4()), str(uuid.uuid4())
    await _commit(world, "notes-a", a)
    await _commit(world, "notes-b", b, key="notes/other")
    await _commit(world, "notes-b", str(uuid.uuid4()), key="notes/third")
    await _drop_queue_rows(world)
    result = await _pass(world)
    assert await _links(world, a) == _LINKED
    assert await _links(world, b) == _LINKED
    assert (await _cursor(world, "notes-a") or {})["seq"] == 1
    assert (await _cursor(world, "notes-b") or {})["seq"] == 2
    assert result.revisions == {"read": 3, "behind": 0, "unread_since": None, "rescans": 0}


async def test_the_first_pass_rescans_the_queued_writes_and_reads_later_ones_by_seq(
    world: World,
) -> None:
    queued, later = str(uuid.uuid4()), str(uuid.uuid4())
    await _commit(world, "notes-a", queued)  # published: the view queues it
    await _pass(world)
    # the cursor stands at the watermark, above the queued write, which the rescan read
    assert (await _cursor(world, "notes-a") or {})["seq"] == 1
    assert await _links(world, queued) == _LINKED
    assert not [k for k in await _keys(world) if k.startswith("rescan/")]
    await _commit(world, "notes-a", later, key="notes/later", published=False)
    await _pass(world)
    assert await _links(world, later) == _LINKED
    assert (await _cursor(world, "notes-a") or {})["seq"] == 2


async def test_a_parked_first_write_is_linked_by_the_first_pass(world: World) -> None:
    mid = str(uuid.uuid4())
    seq = await _commit(world, "notes-a", mid, published=False, parked=True)
    await _pass(world)
    assert await _links(world, mid) == _LINKED
    assert (await _cursor(world, "notes-a") or {}).get("parked") is None
    # the retry publishes the row, and the link stays
    await world.pool.execute(
        "DELETE FROM loom.memory_deliveries WHERE org = $1 AND namespace = $2 AND seq = $3",
        world.org,
        "notes-a",
        seq,
    )
    await _commit(world, "notes-b", str(uuid.uuid4()))  # unrelated, so a pass has work
    await _pass(world)
    assert await _links(world, mid) == _LINKED


async def test_a_namespace_behind_is_linked_by_its_rescan(world: World) -> None:
    await _pass(world)  # the first pass, of no namespace
    backfill = (await _keys(world)).get("backfill")
    old = datetime.now(UTC) - timedelta(days=8)
    mids = [str(uuid.uuid4()) for _ in range(2)]
    for i, mid in enumerate(mids):
        await _commit(world, "notes-a", mid, key=f"notes/{i}", committed_at=old)
    await _drop_queue_rows(world)
    await _pass(world)
    for mid in mids:
        assert await _links(world, mid) == _LINKED
    assert (await _cursor(world, "notes-a") or {})["seq"] == 2
    assert (await _keys(world)).get("backfill") == backfill


async def test_a_suspended_org_s_write_is_linked_once_it_is_active(world: World) -> None:
    await _pass(world)  # the first pass, of no namespace
    mid = str(uuid.uuid4())
    await _commit(world, "notes-a", mid)
    await _pass(world, refused=[world.org])
    assert await _links(world, mid) == []
    assert await _cursor(world, "notes-a") is None
    await _pass(world)
    assert await _links(world, mid) == _LINKED


async def test_a_rewrite_after_a_namespace_erasure_is_linked(world: World) -> None:
    from server.erasure.store import steps_memory

    await _pass(world)  # the first pass, of no namespace
    first = str(uuid.uuid4())
    await _commit(world, "notes-a", first)
    await _pass(world)
    assert await _links(world, first) == _LINKED
    # the erasure: Postgres drops the namespace's rows and raises its generation, and the
    # link tables' step deletes its links and the worker's keys of the namespace
    async with world.pool.acquire() as conn, conn.transaction():
        for table in ("memory_current", "memory_revisions"):
            await conn.execute(
                f"DELETE FROM loom.{table} WHERE org = $1 AND namespace = $2",
                world.org,
                "notes-a",
            )
        before = await conn.fetchval(
            "UPDATE loom.scope_generations SET generation = generation + 1 "
            "WHERE org = $1 AND scope = $2 RETURNING generation - 1",
            world.org,
            "notes-a",
        )
    await steps_memory.delete_code_links_by_namespace(world.org, "notes-a")
    assert await _cursor(world, "notes-a") is None
    rewrite = str(uuid.uuid4())
    seq = await _commit(world, "notes-a", rewrite)
    assert seq > before
    result = await _pass(world)
    assert await _links(world, rewrite) == _LINKED
    assert await _links(world, first) == []
    assert (await _cursor(world, "notes-a") or {})["seq"] == seq
    assert result.revisions is not None and result.revisions["read"] == 1
