"""The Postgres memory authority, against a server run with LOOM_STORAGE_AUTHORITY=postgres.

Each test reads Postgres directly (LOOM_PG_DSN) beside the API: the head a read
serves, the revision journal, the deliveries still owed to ClickHouse and the
idempotency rows. Skipped against a server of the ClickHouse authority, all but the
tests that use the API alone (they hold under either authority).
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import os
import re
import time
import uuid
from collections.abc import AsyncIterator, Awaitable
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any, NamedTuple

import httpx
import pytest

from server.memory.domain.entity_sentinels import PARSE_FAILED_SENTINEL
from tests.integration._authority_reports import (
    ANSWER_WITHIN_S,
    REPORTS,
    answered,
    differing,
    refusal,
    sets_ledgered,
    timeless,
)
from tests.integration._eventually import eventually
from tests.integration._publisher_wait import publisher_wait_s
from tests.integration._resources import past_rate_limit, unique_org

if TYPE_CHECKING:
    from server.memory.store.pg_memory import Admission, Committed

pytestmark = pytest.mark.asyncio

# Reads of ClickHouse right after a write: from the replica that has it, on any service.
_SEQUENTIAL = {"select_sequential_consistency": 1}

_COUNTER_ROWS_SQL = (
    "SELECT count(*) FROM loom.memory_usage_counters WHERE org = $1 AND namespace = $2"
)


@pytest.mark.parametrize("scope_type", ["user_id", "namespace"])
async def test_erasure_refuses_old_values_after_native_revision_payload_cleanup(
    pg_conn, call, org, ch_client, scope_type
):
    from server.core import pg
    from server.core.ch import get_client
    from server.memory.store import history, pg_memory
    from server.memory.store.payload_horizon import effective_horizon_minutes

    namespace, user = f"cleared-{uuid.uuid4().hex[:8]}", "alice"
    values = [f"retired secret {uuid.uuid4().hex}", f"replacement secret {uuid.uuid4().hex}"]
    for value in values:
        response = await call(
            "memory.set", _set(namespace, "secret", value, user_id=user, classify=False)
        )
        assert response.status_code == 200, response.text
        await _published(pg_conn, org)
    await pg_conn.execute("DELETE FROM loom.memory_deliveries WHERE org=$1 AND settled", org)
    await pg_conn.execute(
        "UPDATE loom.memory_revisions SET committed_at=now()-interval '30 days', "
        "delivered_at=now()-interval '30 days' WHERE org=$1",
        org,
    )
    ch = get_client()
    await ch.connect()
    try:
        horizon = effective_horizon_minutes() * 60.0
        offered = [
            r for r in await pg_memory.clearable_revisions(horizon, None, 100_000) if r.org == org
        ]
        assert len(offered) == 2
        assert await pg_memory.clear_payloads(horizon, await history.versions_held(offered)) == 2
    finally:
        await ch.disconnect()
        await pg.close_pool()
    assert (
        await pg_conn.fetchval(
            "SELECT count(*) FROM loom.memory_revisions WHERE org=$1 AND row IS NULL", org
        )
        == 2
    )
    erased = await call(
        "erasure.request",
        {
            "scope_type": scope_type,
            "scope_value": user if scope_type == "user_id" else namespace,
            "requester": "operator",
        },
    )
    assert erased.status_code == 200 and erased.json()["status"] == "completed", erased.text
    assert (
        await pg_conn.fetchval("SELECT count(*) FROM loom.memory_revisions WHERE org=$1", org) == 0
    )
    target = "future" if scope_type == "user_id" else namespace
    for value in values:
        returned = await call(
            "memory.set", _set(target, uuid.uuid4().hex, value, user_id=user, classify=False)
        )
        assert returned.status_code == 422, returned.text
        assert returned.json()["detail"]["reason"] == "forgotten"
    unrelated = await call(
        "memory.set",
        _set(target, "unrelated", "A separate current fact", user_id=user, classify=False),
    )
    assert unrelated.status_code == 200, unrelated.text


async def test_erasure_keeps_consent_for_native_dependents_without_a_clickhouse_parent(
    pg_conn, call, org, ch_client
):
    """Authoritative keys capture another writer's raw quote despite projection lag."""
    private = f"private source {uuid.uuid4().hex}"
    quote = f"derived quote {uuid.uuid4().hex}"
    for key, user, value, tags in (
        ("source", "alice", private, []),
        ("summary", "bob", "A consolidated private source", ["consolidated", "src:source"]),
    ):
        response = await call(
            "memory.set", _set("facts", key, value, user_id=user, tags=tags, classify=False)
        )
        assert response.status_code == 200, response.text
    await _published(pg_conn, org)
    ch_client.insert(
        "loom.memory_chunks",
        [[org, "facts", "a", "bob", "-", "summary", 0, quote, [0.0] * 3072, 3072]],
        column_names=[
            "org",
            "namespace",
            "agent",
            "user_id",
            "session_id",
            "parent_memory_key",
            "chunk_index",
            "content",
            "embedding",
            "embedding_dim",
        ],
    )
    for table in ("memory", "memory_versions"):
        ch_client.command(
            f"DELETE FROM loom.{table} WHERE org={{org:String}}", parameters={"org": org}
        )
    erased = await call(
        "erasure.request",
        {"scope_type": "user_id", "scope_value": "alice", "requester": "operator"},
    )
    assert erased.status_code == 200 and erased.json()["status"] == "completed", erased.text
    assert await pg_conn.fetchval("SELECT count(*) FROM loom.memory_current WHERE org=$1", org) == 0
    for value in (private, quote, "A consolidated private source"):
        returned = await call(
            "memory.set", _set("future", uuid.uuid4().hex, value, user_id="alice", classify=False)
        )
        assert returned.status_code == 422, returned.text
        assert returned.json()["detail"]["reason"] == "forgotten"
    unrelated = await call(
        "memory.set",
        _set("future", "unrelated", "An unrelated current fact", user_id="alice", classify=False),
    )
    assert unrelated.status_code == 200, unrelated.text


@pytest.fixture
async def pg_authority(control_plane_url: str) -> str:
    """The DSN of the Postgres authority the server under test runs on; skips otherwise."""
    dsn = os.environ.get("LOOM_PG_DSN") or pytest.skip("LOOM_PG_DSN not set")
    async with httpx.AsyncClient(base_url=control_plane_url, timeout=10) as c:
        health = (await c.get("/v1/health")).json()
    if health.get("storage_authority") != "postgres":
        pytest.skip("the server under test is not of the Postgres authority")
    from server.core import pg

    # These tests also run the authority's code in this process, which reads its own settings.
    assert pg.enabled(), "the pytest process needs LOOM_STORAGE_AUTHORITY=postgres too"
    return dsn


@pytest.fixture
async def pg_conn(pg_authority: str) -> AsyncIterator[Any]:
    import asyncpg

    from server.core import pg

    conn = await asyncpg.connect(pg_authority)
    await pg.init_connection(conn)  # jsonb as Python values, as the server's pool reads it
    try:
        yield conn
    finally:
        await conn.close()


@pytest.fixture
async def process_ch(pg_authority: str) -> AsyncIterator[None]:
    """This process's ClickHouse client, connected as a server's is, for a test that commits
    here: the commit reads the namespace's review rule through it, and refuses with 503
    when a read it needs fails. After `pg_authority`, so a test that skips never connects
    it."""
    from server.core.ch import get_client

    ch = get_client()
    await ch.connect()
    try:
        yield
    finally:
        await ch.disconnect()


@pytest.fixture
def org() -> str:
    return unique_org("pgauth")


@pytest.fixture
def call(control_plane_url: str, mint_test_token: Any, org: str) -> Any:
    token = mint_test_token(org=org, namespaces=["*"], roles=["writer", "admin", "org_admin"])

    async def _call(op: str, body: dict[str, Any], **headers: str) -> httpx.Response:
        # Erasure waits out publishers before waiting for ClickHouse mutations; a
        # redaction waits them out before it scrubs ClickHouse.
        read_s = {"erasure.request": 600.0, "memory.redact": 120 + publisher_wait_s()}.get(
            op, 120.0
        )
        timeout = httpx.Timeout(120, read=read_s)
        async with httpx.AsyncClient(base_url=control_plane_url, timeout=timeout) as c:
            return await c.post(
                f"/v1/{op}",
                json={"org": org, **body},
                headers={"Authorization": f"Bearer {token}", **headers},
            )

    return _call


def _set(ns: str, key: str, value: str, **extra: Any) -> dict[str, Any]:
    return {
        "namespace": ns,
        "agent": "a",
        "memory_key": key,
        "memory_type": "semantic",
        "value": value,
        **extra,
    }


# A delivery staged over a revision's own, which is settled once its flush landed and
# stays until the delivery worker sweeps it.
_OVER_SETTLED = (
    " ON CONFLICT (org, namespace, seq) DO UPDATE SET targets = EXCLUDED.targets, "
    "lease_token = EXCLUDED.lease_token, lease_until = EXCLUDED.lease_until, "
    "fenced_until = EXCLUDED.fenced_until, held = false"
)


async def _published(pg_conn: Any, org: str) -> None:
    """Wait until every delivery of `org` has landed: a memory.set answers at its commit,
    and its flush follows within LOOM_PG_PUBLISH_INTERVAL_MS."""

    async def landed() -> bool:
        owed = await pg_conn.fetchval(
            "SELECT count(*) FROM loom.memory_deliveries WHERE org = $1 AND NOT settled", org
        )
        return owed == 0

    await eventually(landed, description="the org's deliveries published")


async def _published_or_delivered(pg_conn: Any, org: str) -> int:
    """`_published`, for writes whose flush a loaded server may not finish within their
    lease: such a commit is left to the delivery worker, and the server under test may run
    none. This process publishes the deliveries of `org` whose lease ran out, as the worker
    would. Returns how many revisions it published."""
    from server.core import pg
    from server.core.ch import get_client
    from server.memory.app.pg_delivery import deliver_namespace

    delivered = 0

    async def landed() -> bool:
        nonlocal delivered
        due = await pg_conn.fetch(
            "SELECT DISTINCT namespace FROM loom.memory_deliveries "
            "WHERE org = $1 AND NOT settled AND lease_until < now()",
            org,
        )
        for row in due:
            delivered += await deliver_namespace(org, row["namespace"])
        # Read after the publishing: the poll that publishes the last delivery ends the wait.
        owed = await pg_conn.fetchval(
            "SELECT count(*) FROM loom.memory_deliveries WHERE org = $1 AND NOT settled", org
        )
        return owed == 0

    ch = get_client()
    await ch.connect()
    try:
        await eventually(landed, description="the org's deliveries published")
    finally:
        await ch.disconnect()
        await pg.close_pool()
    return delivered


@pytest.mark.usefixtures("pg_authority")
async def test_a_write_is_listed_and_rolled_back_right_after_it_answers(
    call: Any, org: str
) -> None:
    """memory.set answers at its commit; memory.list and namespace.rollback's plan, which
    read ClickHouse, wait for its flush and see it."""
    ns = f"pg-{uuid.uuid4().hex[:8]}"
    assert (await call("memory.set", _set(ns, "first", "the first fact"))).status_code == 200
    await asyncio.sleep(1.5)
    as_of = datetime.now(UTC)
    await asyncio.sleep(1.5)
    assert (
        await call("memory.set", _set(ns, "born", "a fact written just now"))
    ).status_code == 200
    listed = (await call("memory.list", {"namespace": ns, "agent": "a"})).json()
    assert {e["memory_key"] for e in listed["entries"]} == {"first", "born"}, listed
    plan = await call("namespace.rollback", {"namespace": ns, "as_of": as_of.isoformat()})
    assert plan.status_code == 200, plan.text
    assert [a["memory_key"] for a in plan.json()["sample"]] == ["born"], plan.text


def _pg_statements(response: httpx.Response) -> int:
    """The statements the request ran on pooled Postgres connections, from its
    `Server-Timing`."""
    timing = response.headers["Server-Timing"]
    # Not split on ", ": the `ch` metric's description holds one.
    match = re.search(r'pg;dur=[0-9.]+;desc="([0-9]+) statement', timing)
    assert match, timing
    return int(match.group(1))


async def test_releasing_a_pooled_connection_sends_nothing(
    pg_conn: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The session's last statement after a release is still the block's own: the pool
    sent no reset. A block that left a transaction open is rolled back on release (the
    driver does it before the pool's reset), so the next checkout starts outside it."""
    from server.core import pg
    from server.settings import settings

    # One connection, so every block below gets the same one.
    monkeypatch.setattr(settings, "pg_pool_min_size", 1)
    monkeypatch.setattr(settings, "pg_pool_max_size", 1)
    await pg.close_pool()
    activity = "SELECT state, query FROM pg_stat_activity WHERE pid = $1"
    try:
        async with pg.connection() as conn:
            pid = conn.get_server_pid()
            await conn.execute("SELECT 1")
        assert tuple(await pg_conn.fetchrow(activity, pid)) == ("idle", "SELECT 1")

        async with pg.connection() as conn:
            assert conn.get_server_pid() == pid
            await conn.execute("BEGIN")
        assert tuple(await pg_conn.fetchrow(activity, pid)) == ("idle", "ROLLBACK")

        async with pg.connection() as conn:
            assert conn.get_server_pid() == pid
            assert not conn.is_in_transaction()
    finally:
        await pg.close_pool()


@pytest.mark.parametrize("statement", ["answers", "times out"])
async def test_a_session_ended_while_its_connection_is_released_keeps_the_blocks_outcome(
    pg_conn: Any, monkeypatch: pytest.MonkeyPatch, statement: str
) -> None:
    """asyncpg's pool checks that a connection is still checked out, then starts its
    holder's release a loop turn later. A session the server ends in between is taken
    back by the driver's cleanup, and the holder refuses the release. The block's outcome
    stands (the rows of a statement that answered, the 503 of one that timed out), the
    pool's place is free, and the next checkout gets a session of its own."""
    from asyncpg.pool import PoolConnectionHolder

    from server.core import pg
    from server.settings import settings

    monkeypatch.setattr(settings, "pg_pool_min_size", 1)
    monkeypatch.setattr(settings, "pg_pool_max_size", 1)
    monkeypatch.setattr(settings, "pg_statement_timeout_ms", 500)
    await pg.close_pool()
    release = PoolConnectionHolder.release
    refused: list[str] = []

    async def cut_then_release(holder: Any, timeout: float | None) -> None:  # noqa: ASYNC109
        # Set once the driver read the session's end, in the cleanup that frees the holder.
        gone = asyncio.Event()
        holder._con.add_termination_listener(lambda _: gone.set())
        assert await pg_conn.fetchval(
            "SELECT pg_terminate_backend($1)", holder._con.get_server_pid()
        )
        async with asyncio.timeout(30):
            await gone.wait()
        try:
            await release(holder, timeout)
        except Exception as e:
            refused.append(str(e))
            raise

    try:
        pid = await pg.fetchval("SELECT pg_backend_pid()")
        with monkeypatch.context() as cut:
            cut.setattr(PoolConnectionHolder, "release", cut_then_release)
            if statement == "answers":
                assert await pg.fetchval("SELECT pg_backend_pid()") == pid
            else:
                with pytest.raises(pg.PostgresUnavailableError) as raised:
                    await pg.fetch("SELECT pg_sleep(30)")
                assert raised.value.status_code == 503
        assert refused == ["PoolConnectionHolder.release() called on a free connection holder"]
        assert pg.pool_reading()["in_use"] == 0
        assert await pg.fetchval("SELECT pg_backend_pid()") != pid
    finally:
        await pg.close_pool()


@pytest.mark.usefixtures("pg_authority")
async def test_a_set_pins_its_postgres_statement_count(call: Any, org: str, pg_conn: Any) -> None:
    """memory.set reads the head, the policy generations and the namespace's watermark,
    then commits: a savepoint, a judgement and one write statement, which also applies the
    org's usage count when the write creates the key and marks the Idempotency-Key
    committed. A first write that projects entities marks the projection in flight before
    it answers (`graph_write_marks.track`); a revision that projects entities adds the head
    read of each of its two graph fences, its probe for rows that restated the replaced value reads the new head
    (`restates.flag_restaters`), and an Idempotency-Key adds its claim. Each counted write
    waits for the last one's publication, so its commit finds no gap to read. A
    connection's first run of a statement can add the driver's type lookups, and the
    server's processes and pooled connections are not all warm, so the count pinned for
    the revisions is the fewest a write took."""
    ns = f"pg-{uuid.uuid4().hex[:8]}"
    # The namespace's first write also checks its registration.
    assert (await call("memory.set", _set(ns, "first", "the first fact"))).status_code == 200
    counts: dict[bool, list[int]] = {False: [], True: []}
    for i in range(10):
        keyed = i % 2 == 1  # the SDKs send a key
        await _published(pg_conn, org)
        r = await call(
            "memory.set",
            _set(ns, "k", f"the deploy window is day {i}", pinned=i >= 6),
            **({"Idempotency-Key": f"set-{uuid.uuid4().hex}"} if keyed else {}),
        )
        assert r.status_code == 200, r.text
        counts[keyed].append(_pg_statements(r))
    # Write 0 creates the key and every later one revises it.
    created, *revised = counts[False]
    assert created == 17, counts
    assert min(revised) == 19, counts
    assert min(counts[True]) == 24, counts
    got = await call("memory.get", {"namespace": ns, "agent": "a", "memory_key": "k"})
    assert got.json()["value"] == "the deploy window is day 9", got.text
    assert got.json()["pinned"] is True, got.text


@pytest.mark.usefixtures("pg_authority")
@pytest.mark.parametrize("read", ["history", "get_as_of", "get_by_id_as_of"])
async def test_a_read_of_clickhouses_history_right_after_a_write_sees_it(
    call: Any, org: str, read: str
) -> None:
    """A write answers at its commit; memory.history and an `as_of` replay, which read
    ClickHouse's history, wait for its flush and see it."""
    ns = f"pg-{uuid.uuid4().hex[:8]}"
    written = await call("memory.set", _set(ns, "k", "a fact written just now"))
    assert written.status_code == 200, written.text
    now = (datetime.now(UTC) + timedelta(seconds=1)).isoformat()
    key = {"namespace": ns, "agent": "a", "memory_key": "k"}
    if read == "history":
        r = await call("memory.history", key)
        assert r.status_code == 200 and len(r.json()["rows"]) == 1, r.text
    elif read == "get_as_of":
        r = await call("memory.get", {**key, "as_of": now})
        assert r.status_code == 200 and r.json()["value"] == "a fact written just now", r.text
    else:
        r = await call("memory.get_by_id", {"memory_id": written.json()["memory_id"], "as_of": now})
        assert r.status_code == 200 and r.json()["found"], r.text


@pytest.mark.usefixtures("pg_authority")
@pytest.mark.parametrize("keeper", ["undelivered", "deleted", "rewritten"])
async def test_a_bulk_write_of_bytes_another_key_holds_is_judged_on_the_authority(
    call: Any, pg_conn: Any, org: str, keeper: str
) -> None:
    """Identity dedup holds an entry whose bytes a live key of the identity holds, even
    one whose delivery ClickHouse is still owed (a write that answered at its commit);
    a key rewritten since holds them no more, whatever ClickHouse holds yet. An explicit
    deletion refuses those bytes under another key too."""
    from server.core.hashing import sha256_value
    from server.memory.store import pg_memory

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    value = f"the {keeper} keeper's fact {uuid.uuid4().hex[:6]}"
    first = "another fact" if keeper == "undelivered" else value
    assert (await call("memory.set", _set(ns, "a", first))).status_code == 200
    await _published(pg_conn, org)
    try:
        if keeper == "undelivered":
            # A's head now holds `value`, its delivery owed for an hour: ClickHouse still
            # shows the other fact.
            await _unpublished(
                pg_conn,
                org,
                ns,
                "a",
                {"value": json.dumps(value), "content_sha256": sha256_value(value)},
                pg_memory.MEMORY_ROW,
                timedelta(hours=1),
            )
        elif keeper == "deleted":
            gone = await call("memory.delete", {"namespace": ns, "agent": "a", "memory_key": "a"})
            assert gone.status_code == 200, gone.text
        else:
            assert (await call("memory.set", _set(ns, "a", "another fact"))).status_code == 200
        out = await call(
            "memory.bulk_set",
            {"namespace": ns, "agent": "a", "entries": [{"memory_key": "b", "value": value}]},
        )
        if keeper == "deleted":
            assert out.status_code == 422, out.text
            assert out.json()["detail"]["reason"] == "forgotten"
            assert (
                await pg_conn.fetchval(
                    "SELECT count(*) FROM loom.memory_current "
                    "WHERE org = $1 AND namespace = $2 AND memory_key = 'b'",
                    org,
                    ns,
                )
                == 0
            )
            return
        assert out.status_code == 200, out.text
        written = [r["memory_key"] for r in out.json()["written"] if r.get("version")]
        assert written == ([] if keeper == "undelivered" else ["b"]), out.text
    finally:
        # The hour-leased delivery must not outlive the test.
        await pg_conn.execute(
            "DELETE FROM loom.memory_deliveries WHERE org = $1 AND namespace = $2", org, ns
        )


@pytest.mark.usefixtures("pg_authority")
async def test_a_revisions_metadata_is_kept_from_its_row_and_outlives_it(
    call: Any, pg_conn: Any, org: str
) -> None:
    """The journal's typed columns follow `row` whoever writes it: a commit, a revision
    inserted without them (as an older build writes one), a scrub; a cleared `row`
    leaves them as they were, and a revision without them (written before the columns)
    takes them from the payload it loses."""
    ns = f"pg-{uuid.uuid4().hex[:8]}"
    assert (await call("memory.set", _set(ns, "k", "a fact", user_id="u"))).status_code == 200
    await _published(pg_conn, org)
    meta = (
        "SELECT agent, session_id, memory_key, status, redacted_at, redaction_reason "
        "FROM loom.memory_revisions "
        "WHERE org = $1 AND namespace = $2 AND seq = $3"
    )
    written = dict(await pg_conn.fetchrow(meta, org, ns, 1))
    assert written == {
        "agent": "a",
        "session_id": "-",
        "memory_key": "k",
        "status": "active",
        "redacted_at": None,
        "redaction_reason": "",
    }
    async with pg_conn.transaction():
        seq = await pg_conn.fetchval(
            "UPDATE loom.scope_generations SET generation = generation + 1 "
            "WHERE org = $1 AND scope = $2 RETURNING generation",
            org,
            ns,
        )
        # The columns an older build's commit names.
        await pg_conn.execute(
            "INSERT INTO loom.memory_revisions (org, namespace, seq, user_id, memory_id, "
            "version, content_sha256, actor, source_class, row, audit) "
            "SELECT org, namespace, $3, user_id, memory_id, version + 1, content_sha256, actor, "
            "source_class, row || jsonb_build_object('version', version + 1, 'memory_key', "
            "'k2') - 'status', audit "
            "FROM loom.memory_revisions WHERE org = $1 AND namespace = $2 AND seq = 1",
            org,
            ns,
            seq,
        )
    older = dict(await pg_conn.fetchrow(meta, org, ns, seq))
    assert (older["memory_key"], older["status"]) == ("k2", "active")
    await pg_conn.execute(
        "UPDATE loom.memory_revisions SET row = row || jsonb_build_object('redacted_at', "
        "'2026-02-01T00:00:00', 'redaction_reason', 'a secret') "
        "WHERE org = $1 AND namespace = $2 AND seq = 1",
        org,
        ns,
    )
    await pg_conn.execute(
        "UPDATE loom.memory_revisions SET row = NULL WHERE org = $1 AND namespace = $2 AND seq = 1",
        org,
        ns,
    )
    cleared = dict(await pg_conn.fetchrow(meta, org, ns, 1))
    assert cleared == {
        **written,
        "redacted_at": "2026-02-01T00:00:00",
        "redaction_reason": "a secret",
    }
    # A revision written before the columns existed (NULL there; an UPDATE that sets no
    # `row` leaves the trigger out) takes them from the payload it loses.
    at = "WHERE org = $1 AND namespace = $2 AND seq = $3"
    await pg_conn.execute(
        "UPDATE loom.memory_revisions SET agent = NULL, session_id = NULL, memory_key = NULL, "
        f"status = NULL, redacted_at = NULL, redaction_reason = NULL {at}",
        org,
        ns,
        seq,
    )
    await pg_conn.execute(f"UPDATE loom.memory_revisions SET row = NULL {at}", org, ns, seq)
    assert dict(await pg_conn.fetchrow(meta, org, ns, seq)) == older


@pytest.mark.usefixtures("pg_authority")
async def test_a_head_that_leaves_out_its_default_fields_is_served_as_the_full_one(
    call: Any, pg_conn: Any, org: str
) -> None:
    """A commit stores a row without the fields at their loom.memory default: a point read
    serves such a head as it serves the full one, listing and search find it and bulk_get
    serves its value, and the journal's revisions, the cross-session heads, the usage fold
    and the erasure export take a missing field as its default."""
    from server.core import pg
    from server.erasure.store.exports import export_memory_heads
    from server.identity.domain.read_scope import WHOLE_NAMESPACE
    from server.memory.store import pg_memory

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    assert (
        await call("memory.set", _set(ns, "k", "the deploy window is tuesday"))
    ).status_code == 200
    await _published(pg_conn, org)
    get = {"namespace": ns, "agent": "a", "memory_key": "k"}
    tables = ("memory_current", "memory_revisions")

    async def store(table: str, row: dict[str, Any]) -> None:
        await pg_conn.execute(
            f"UPDATE loom.{table} SET row = $3 WHERE org = $1 AND namespace = $2", org, ns, row
        )

    # The row as a build storing every field would: the defaults filled back in.
    full: dict[str, dict[str, Any]] = {}
    for table in tables:
        stored = await pg_conn.fetchval(
            f"SELECT row FROM loom.{table} WHERE org = $1 AND namespace = $2", org, ns
        )
        assert pg_memory.sparse_row(stored) == stored  # the commit left its defaults out
        full[table] = pg_memory.encode_row(pg_memory.decode_row(stored))
        assert len(full[table]) > len(stored)
        await store(table, full[table])
    before = (await call("memory.get", get)).json()
    for table in tables:
        await store(table, pg_memory.sparse_row(full[table]))
    assert (await call("memory.get", get)).json() == before
    listed = (await call("memory.list", {"namespace": ns, "agent": "a"})).json()
    assert [e["memory_key"] for e in listed["entries"]] == ["k"], listed
    found = (await call("memory.search", {"namespace": ns, "agent": "a", "query": "deploy"})).json()
    assert [h["memory_key"] for h in found["results"]] == ["k"], found
    got = (
        await call("memory.bulk_get", {"namespace": ns, "agent": "a", "memory_keys": ["k"]})
    ).json()
    assert got["results"]["k"]["value"] == "the deploy window is tuesday", got
    try:
        # The journal's reader serves the sparse revision as the full one.
        (revision,) = await pg_memory.revisions_since(org, ns, 0, 2**62)
        assert {c: v for c, v in revision.items() if c != "seq"} == pg_memory.decode_row(
            full["memory_revisions"]
        )
        (across,) = await pg_memory.key_heads_across_sessions(
            org, ns, "a", "-", ["k"], scope=WHOLE_NAMESPACE
        )
        assert (across["head_status"], across["head_sensitivity"]) == ("active", "")
        # A recall-only fold over the sparse head: the evidence keeps its default, not zero.
        await pg_memory.fold_usage([(org, ns, uuid.UUID(before["memory_id"]), 1, 3, None)])
        key = (org, ns, "a", "-", "-", "k")
        counted = (await pg_memory.heads_by_keys([key]))[key]
        assert (counted["evidence_count"], counted["recall_count"]) == (1, 3)
        (exported,) = await export_memory_heads(
            org, "namespace", ns, include_tombstoned=True, limit=9
        )
        assert (exported["source_trace"], exported["sensitivity"]) == ("", "")
    finally:
        await pg.close_pool()


@pytest.mark.usefixtures("pg_authority")
async def test_writes_made_together_share_their_clickhouse_inserts(
    call: Any, pg_conn: Any, org: str, ch_client: Any
) -> None:
    """Twenty writes to as many namespaces, made at once, share the publication batch's
    inserts into loom.memory rather than making a part each, and every one is
    published."""
    tag = uuid.uuid4().hex[:8]
    namespaces = [f"pg-{tag}-{i}" for i in range(20)]
    started = ch_client.query("SELECT toUnixTimestamp64Micro(now64(6))").result_rows[0][0]
    answers = await asyncio.gather(
        *(
            call("memory.set", _set(ns, "k", f"fact {i} of the batch"))
            for i, ns in enumerate(namespaces)
        )
    )
    assert [r.status_code for r in answers] == [200] * 20, [r.text for r in answers]
    delivered = await _published_or_delivered(pg_conn, org)
    rows = ch_client.query(
        "SELECT count() FROM loom.memory FINAL WHERE org = {o:String} "
        "AND namespace IN {ns:Array(String)}",
        settings=_SEQUENTIAL,
        parameters={"o": org, "ns": namespaces},
    ).result_rows[0][0]
    assert rows == 20
    ch_client.command("SYSTEM FLUSH LOGS query_log")
    # The flushes' own inserts, by their query tag: one each, not one per write.
    flushes = ch_client.query(
        "SELECT count() FROM system.query_log WHERE type = 'QueryFinish' "
        "AND query_kind = 'Insert' AND has(tables, 'loom.memory') "
        "AND startsWith(log_comment, 'pg_batch.flush') "
        "AND query_start_time_microseconds >= fromUnixTimestamp64Micro({t:Int64})",
        parameters={"t": started},
    ).result_rows[0][0]
    # A write this process delivered counts for no flush: the others still shared theirs.
    assert 0 < flushes < 20 - delivered, (flushes, delivered)


async def test_a_write_is_the_postgres_head_and_its_clickhouse_rows(
    call: Any, pg_conn: Any, org: str, ch_client: Any
) -> None:
    ns = f"pg-{uuid.uuid4().hex[:8]}"
    r = await call("memory.set", _set(ns, "k", "the deploy window is tuesday"))
    assert r.status_code == 200, r.text
    out = r.json()
    head = await pg_conn.fetchrow(
        "SELECT memory_id::text AS id, version, content_sha256, seq, row "
        "FROM loom.memory_current WHERE org = $1 AND namespace = $2 AND memory_key = 'k'",
        org,
        ns,
    )
    assert head is not None
    assert (head["id"], head["version"], head["content_sha256"]) == (
        out["memory_id"],
        out["version"],
        out["content_sha256"],
    )
    revision = await pg_conn.fetchrow(
        "SELECT version, actor, source_class, audit FROM loom.memory_revisions "
        "WHERE org = $1 AND namespace = $2 AND seq = $3",
        org,
        ns,
        head["seq"],
    )
    assert revision["version"] == out["version"]
    assert revision["source_class"] == "asserted" and revision["actor"]
    assert revision["audit"]["event_type"] == "memory.revision"
    # Answered at the commit; the publication batch's flush delivers it.
    await _published(pg_conn, org)
    got = (await call("memory.get", {"namespace": ns, "agent": "a", "memory_key": "k"})).json()
    assert got["value"] == "the deploy window is tuesday"
    assert (got["memory_id"], got["version"], got["content_sha256"]) == (
        out["memory_id"],
        out["version"],
        out["content_sha256"],
    )
    rows = ch_client.query(
        "SELECT version, content_sha256 FROM loom.memory FINAL "
        "WHERE org = {o:String} AND namespace = {n:String} AND memory_key = 'k'",
        settings=_SEQUENTIAL,
        parameters={"o": org, "n": ns},
    ).result_rows
    assert [(int(v), bytes(s).decode()) for v, s in rows] == [
        (out["version"], out["content_sha256"])
    ]
    # one audit row for the one revision, however often its publish ran
    audits = ch_client.query(
        "SELECT subject FROM loom.audit_log WHERE org = {o:String} AND namespace = {n:String} "
        "AND event_type = 'memory.revision'",
        settings=_SEQUENTIAL,
        parameters={"o": org, "n": ns},
    ).result_rows
    [(subject,)] = audits
    stored = json.loads(subject)
    assert (stored["memory_key"], stored["memory_id"], int(stored["version"])) == (
        "k",
        out["memory_id"],
        out["version"],
    )
    assert stored["content_sha256"] == out["content_sha256"]


class _NoClickHouse:
    async def query_all(self, sql: str, params: Any = None) -> list[dict[str, Any]]:
        raise AssertionError(f"a fence on named values read ClickHouse: {sql}")


@pytest.mark.usefixtures("pg_authority")
async def test_a_graph_fence_on_named_values_reads_the_postgres_heads(call: Any, org: str) -> None:
    """A fence on named values reads `memory_current` and sends ClickHouse nothing: the
    value a write just committed is held at once, a revision's old value no longer is,
    and a deleted row holds none."""
    from server.core import pg
    from server.memory.app import graph_holders
    from server.memory.store import pg_memory

    ns = f"fence-{uuid.uuid4().hex[:8]}"
    key = ("a", "-", "-", "k")
    body = _set(ns, "k", "Alice met Bob in Paris", entities=["alice", "bob"], classify=False)
    first = (await call("memory.set", body)).json()
    old = (first["memory_id"], first["content_sha256"])
    try:
        held = await graph_holders.versions_held(org, ns, [old], ch=_NoClickHouse(), key=key)
        assert held == {old}
        holders = await graph_holders.edge_holders(org, ns, [old], ch=_NoClickHouse())
        assert holders[old][1] == {"alice", "bob"}
        (head,) = await pg_memory.heads_at_values(org, ns, [old])
        assert head["status"] == "active" and "value" not in head and "value_json" not in head
        revised = _set(ns, "k", "Alice met Bob in Rome", entities=["alice", "bob"], classify=False)
        second = (await call("memory.set", revised)).json()
        new = (second["memory_id"], second["content_sha256"])
        assert second["memory_id"] == first["memory_id"] and new != old
        held = await graph_holders.versions_held(org, ns, [old, new], ch=_NoClickHouse())
        assert held == {new}
        gone = await call("memory.delete", {"namespace": ns, "agent": "a", "memory_key": "k"})
        assert gone.status_code == 200, gone.text
        assert await graph_holders.versions_held(org, ns, [new], ch=_NoClickHouse()) == set()
        assert await graph_holders.edge_holders(org, ns, [new], ch=_NoClickHouse()) == {}
    finally:
        await pg.close_pool()


async def test_a_revisions_audit_rows_name_its_caller(
    call: Any, pg_conn: Any, org: str, ch_client: Any, control_plane_url: str, mint_test_token: Any
) -> None:
    """A delete's tombstone carries its earlier writer's actor; its revision's audit row
    names the principal that deleted. A revision by id leaves the op's own row beside the
    commit's."""
    ns = f"pg-{uuid.uuid4().hex[:8]}"
    await call("memory.set", _set(ns, "gone", "the deploy window is tuesday"))
    kept = (await call("memory.set", _set(ns, "kept", "the freeze starts friday"))).json()
    other = mint_test_token(org=org, namespaces=["*"], roles=["writer"], subject="deleter")
    async with httpx.AsyncClient(base_url=control_plane_url, timeout=60) as c:
        for op, body in [
            ("memory.delete", {"namespace": ns, "agent": "a", "memory_key": "gone"}),
            ("memory.update_by_id", {"memory_id": kept["memory_id"], "value": "it is monday"}),
        ]:
            r = await c.post(
                f"/v1/{op}", json={"org": org, **body}, headers={"Authorization": f"Bearer {other}"}
            )
            assert r.status_code == 200, r.text
    tombstone = await pg_conn.fetchrow(
        "SELECT actor, audit FROM loom.memory_revisions WHERE org = $1 AND namespace = $2 "
        "AND row->>'memory_key' = 'gone' ORDER BY seq DESC LIMIT 1",
        org,
        ns,
    )
    assert json.loads(tombstone["audit"]["subject"])["tombstoned"] is True
    assert "deleter" in tombstone["audit"]["actor"]
    assert "deleter" not in tombstone["actor"]  # the version row keeps its earlier writer
    revised = await pg_conn.fetchval(
        "SELECT audit FROM loom.memory_revisions WHERE org = $1 AND namespace = $2 "
        "AND memory_id = $3::uuid ORDER BY seq DESC LIMIT 1",
        org,
        ns,
        kept["memory_id"],
    )
    assert "deleter" in revised["actor"]
    events = ch_client.query(
        "SELECT actor FROM loom.audit_log WHERE org = {o:String} AND namespace = {n:String} "
        "AND event_type = 'memory.update_by_id'",
        settings=_SEQUENTIAL,
        parameters={"o": org, "n": ns},
    ).result_rows
    assert len(events) == 1 and "deleter" in events[0][0]


async def test_two_updates_from_one_read_land_once(call: Any, pg_conn: Any) -> None:
    ns = f"pg-{uuid.uuid4().hex[:8]}"
    first = (await call("memory.set", _set(ns, "k", "version one"))).json()
    attempts = await asyncio.gather(
        *(
            call(
                "memory.set",
                _set(
                    ns, "k", f"version two from writer {i}", if_match_sha256=first["content_sha256"]
                ),
            )
            for i in range(4)
        )
    )
    codes = sorted(r.status_code for r in attempts)
    assert codes.count(200) == 1, [r.text for r in attempts]
    assert all(c in (200, 409) for c in codes), codes


async def _head(pg_conn: Any, org: str, ns: str, key: str) -> Any:
    return await pg_conn.fetchrow(
        "SELECT content_sha256, row->>'pinned' AS pinned, row->>'tombstoned_at' AS gone "
        "FROM loom.memory_current WHERE org = $1 AND namespace = $2 AND memory_key = $3",
        org,
        ns,
        key,
    )


def _pause_commit(monkeypatch: pytest.MonkeyPatch, held: Any) -> tuple[Any, Any]:
    """Hold the first commit whose memory row `held` picks, after the write's read, its
    checks and its version draw, until `release` is set; `reached` is set once it waits."""
    from server.memory.store import pg_publish

    commit = pg_publish.commit
    reached, release = asyncio.Event(), asyncio.Event()

    async def paused(rows: Any, **kw: Any) -> Any:
        if not reached.is_set() and held(rows[0]):
            reached.set()
            await release.wait()
        return await commit(rows, **kw)

    monkeypatch.setattr(pg_publish, "commit", paused)
    return reached, release


async def _outcome(write: Any) -> Any:
    """A write's answer, or the code of the 409 it raised."""
    from fastapi import HTTPException

    try:
        return await write
    except HTTPException as e:
        return e.detail["code"]


def _pause_precondition(monkeypatch: pytest.MonkeyPatch) -> tuple[Any, Any]:
    """Hold the first memory.set after its guards' read, before its if_match_sha256 check,
    until `release` is set; `reached` is set once it waits."""
    from server.memory.app import write

    check = write._set_check_if_match
    reached, release = asyncio.Event(), asyncio.Event()

    async def paused(w: Any) -> None:
        if not reached.is_set():
            reached.set()
            await release.wait()
        await check(w)

    monkeypatch.setattr(write, "_set_check_if_match", paused)
    return reached, release


async def _held(event: asyncio.Event, task: Any, what: str) -> None:
    """Wait until `event` is set; fails with `task`'s outcome when it ended first."""
    waiting = asyncio.create_task(event.wait())
    await asyncio.wait([task, waiting], timeout=60, return_when=asyncio.FIRST_COMPLETED)
    waiting.cancel()
    assert event.is_set(), task.result() if task.done() else f"no {what} was held"


async def _race(pause: tuple[Any, Any], paused: Any, other: Any) -> Any:
    """`paused` waits at its `pause` while `other` runs to its end, then goes on: the other
    write lands inside the paused one. Both outcomes, in that order."""
    reached, release = pause
    first = asyncio.create_task(_outcome(paused))
    try:
        await _held(reached, first, "write")
        second = await asyncio.wait_for(_outcome(other), 60)
    finally:
        release.set()
    return await asyncio.wait_for(first, 60), second


def _in(org: str, ns: str, value: str, **extra: Any) -> Any:
    from server.memory.api.models_crud import MemorySetInput

    return MemorySetInput(org=org, **_set(ns, "k", value, **extra))


def _delete_of(org: str, ns: str, version: int) -> Any:
    from server.memory.api.models_crud import MemoryDeleteVersionInput

    return MemoryDeleteVersionInput(
        org=org, namespace=ns, agent="a", memory_key="k", version=version
    )


def _pinned(row: Any) -> bool:
    return bool(row.get("pinned"))


def _tombstone(row: Any) -> bool:
    return row.get("tombstoned_at") is not None


def _live_unpinned(row: Any) -> bool:
    return not _pinned(row) and not _tombstone(row)


@pytest.fixture
async def replica(process_ch: None) -> AsyncIterator[None]:
    """Writes run in this process against the server's stores, as a replica beside the
    server: the key lock it takes is its own. The pool closes after."""
    from server.core import pg
    from server.memory.app import after_write

    try:
        yield
    finally:
        await after_write.drain(timeout_s=60)
        await pg.close_pool()


@pytest.fixture
def in_process(monkeypatch: pytest.MonkeyPatch, replica: None) -> None:
    """`replica`, with the key lock off: the commit alone orders this process's writes, as
    it orders the writes of two replicas, which share no key lock under Postgres
    (rolling-upgrades rule 151)."""
    from server.memory.store import key_write_lock

    monkeypatch.setattr(
        key_write_lock.key_write_locks, "hold", lambda *args: contextlib.nullcontext()
    )


@pytest.mark.usefixtures("replica")
async def test_a_write_held_at_its_commit_keeps_no_other_replica_from_the_key(
    call: Any, pg_conn: Any, org: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A conditional write takes no key lease, so the server, another replica, pins the key
    while this process holds the write at its commit, key lock and all; a lease would keep
    the pin waiting until it answered 409. The write then finds the pin's head, starts over
    and is refused."""
    from server.core.hashing import sha256_value
    from server.memory.app.write import handle_memory_set

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    first = await handle_memory_set(_in(org, ns, "the deploy window is friday"))
    write = handle_memory_set(
        _in(org, ns, "release trains leave hourly", if_match_sha256=first.content_sha256)
    )
    pin = call("memory.pin", _set(ns, "k", "the deploy window is monday"))
    wrote, pinned = await _race(_pause_commit(monkeypatch, _live_unpinned), write, pin)
    assert pinned.status_code == 200, pinned.text
    assert wrote == "PINNED_CONFLICT", wrote
    head = await _head(pg_conn, org, ns, "k")
    monday = sha256_value("the deploy window is monday")
    assert (head["content_sha256"], head["pinned"]) == (monday, "1")


@pytest.mark.usefixtures("in_process")
@pytest.mark.parametrize("pin_commits_first", [True, False])
async def test_a_pin_and_a_compare_and_set_write_from_one_read_leave_the_pin_the_head(
    pg_conn: Any, org: str, monkeypatch: pytest.MonkeyPatch, pin_commits_first: bool
) -> None:
    """With the key lock off, each commits only over the very head it read. Held at its
    commit, the writer finds the pin's head and starts over into its refusal; held there,
    the pin, whose version was drawn before its read and so below the writer's, starts
    over above the writer."""
    from server.core.hashing import sha256_value
    from server.memory.app import handlers
    from server.memory.app.write import handle_memory_set

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    first = await handle_memory_set(_in(org, ns, "the deploy window is friday"))
    pin = handlers.handle_memory_pin(_in(org, ns, "the deploy window is monday"))
    write = handle_memory_set(
        _in(org, ns, "release trains leave hourly", if_match_sha256=first.content_sha256)
    )
    if pin_commits_first:
        # It starts over and finds the pin, which refuses another value.
        wrote, pinned = await _race(_pause_commit(monkeypatch, _live_unpinned), write, pin)
        assert wrote == "PINNED_CONFLICT", wrote
    else:
        pinned, wrote = await _race(_pause_commit(monkeypatch, _pinned), pin, write)
        assert wrote.content_sha256 == sha256_value("release trains leave hourly"), wrote
    assert pinned.pinned and pinned.content_sha256 == sha256_value("the deploy window is monday")
    head = await _head(pg_conn, org, ns, "k")
    assert (head["content_sha256"], head["pinned"]) == (pinned.content_sha256, "1")


@pytest.mark.usefixtures("in_process")
async def test_a_same_value_pin_inside_a_compare_and_set_write_refuses_the_write(
    pg_conn: Any, org: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A pin of the value the writer read keeps its hash. The writer, held after its guards'
    read, commits only over the row those guards checked, so it starts over, finds the pin
    and is refused instead of writing an unpinned value over it."""
    from server.memory.app import handlers
    from server.memory.app.write import handle_memory_set

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    first = await handle_memory_set(_in(org, ns, "the deploy window is friday"))
    write = handle_memory_set(
        _in(org, ns, "release trains leave hourly", if_match_sha256=first.content_sha256)
    )
    pin = handlers.handle_memory_pin(_in(org, ns, "the deploy window is friday"))
    wrote, pinned = await _race(_pause_precondition(monkeypatch), write, pin)
    assert wrote == "PINNED_CONFLICT", wrote
    assert pinned.pinned and pinned.content_sha256 == first.content_sha256, pinned
    head = await _head(pg_conn, org, ns, "k")
    assert (head["content_sha256"], head["pinned"]) == (first.content_sha256, "1")


@pytest.mark.usefixtures("in_process")
async def test_a_restatement_of_a_pinned_row_does_not_write_over_an_update(
    pg_conn: Any, org: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A plain write of a pinned row's value keeps the pin, so it commits only over the row
    it read. A memory.update that keeps the pin draws its version and is held at its commit;
    the restatement starts after it, so its version is the higher, reads the old value and
    is held at its commit until the update lands. Held only to the head's protection, it
    would write the old value back over the update; it starts over instead, finds the new
    pinned value and is refused."""
    from server.core.hashing import sha256_value
    from server.memory.api.models_crud import MemoryUpdateInput
    from server.memory.app import handlers
    from server.memory.app.update import handle_memory_update
    from server.memory.app.write import handle_memory_set

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    old, new = "the deploy window is friday", "the deploy window is monday"
    await handlers.handle_memory_pin(_in(org, ns, old))
    at_update, update_commit = _pause_commit(
        monkeypatch, lambda r: r.get("content_sha256") == sha256_value(new)
    )
    at_restated, restated_commit = _pause_commit(
        monkeypatch, lambda r: r.get("content_sha256") == sha256_value(old)
    )
    revision = MemoryUpdateInput(org=org, namespace=ns, memory_key="k", value=new)
    update = asyncio.create_task(_outcome(handle_memory_update(revision)))
    try:
        await _held(at_update, update, "update")
        restate = asyncio.create_task(_outcome(handle_memory_set(_in(org, ns, old))))
        await _held(at_restated, restate, "restatement")
        update_commit.set()
        updated = await asyncio.wait_for(update, 60)
    finally:
        update_commit.set()
        restated_commit.set()
    restated = await asyncio.wait_for(restate, 60)
    assert updated.updated and updated.content_sha256 == sha256_value(new), updated
    head = await _head(pg_conn, org, ns, "k")
    assert (head["content_sha256"], head["pinned"]) == (sha256_value(new), "1")
    assert restated == "PINNED_CONFLICT", restated


@pytest.mark.usefixtures("in_process")
@pytest.mark.parametrize("delete_commits_first", [True, False])
async def test_a_compare_and_set_write_and_a_delete_of_the_version_it_read_let_one_land(
    pg_conn: Any, org: str, monkeypatch: pytest.MonkeyPatch, delete_commits_first: bool
) -> None:
    """Whichever commits second finds the head moved: a writer then fails its precondition
    and a delete answers `version_changed`, so exactly one of them takes effect."""
    from server.core.hashing import sha256_value
    from server.memory.app import handlers
    from server.memory.app.write import handle_memory_set

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    first = await handle_memory_set(_in(org, ns, "the deploy window is friday"))
    delete = handlers.handle_memory_delete_version(_delete_of(org, ns, first.version))
    write = handle_memory_set(
        _in(org, ns, "release trains leave hourly", if_match_sha256=first.content_sha256)
    )
    head_of = sha256_value("release trains leave hourly")
    if delete_commits_first:
        wrote, deleted = await _race(_pause_commit(monkeypatch, _live_unpinned), write, delete)
        assert wrote == "PRECONDITION_FAILED", wrote
        assert deleted.tombstoned, deleted
        assert (await _head(pg_conn, org, ns, "k"))["gone"] is not None
    else:
        deleted, wrote = await _race(_pause_commit(monkeypatch, _tombstone), delete, write)
        assert wrote.content_sha256 == head_of, wrote
        assert (deleted.tombstoned, deleted.reason) == (False, "version_changed"), deleted
        head = await _head(pg_conn, org, ns, "k")
        assert (head["content_sha256"], head["gone"]) == (head_of, None)


@pytest.mark.usefixtures("in_process")
async def test_an_apply_delete_held_at_its_commit_is_refused_over_a_write_since_its_read(
    pg_conn: Any, org: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """With the key lock off, only the tombstone's commit holds an apply's delete to the
    version it read: a write that lands between that read and the commit stays the head,
    and the row answers refused."""
    from server.memory.api.models_apply import ApplyRowRef, ApplyTarget, MemoryApplyInput
    from server.memory.app.apply_ops import handle_memory_apply
    from server.memory.app.write import handle_memory_set
    from server.memory.domain.resolved_head import ROW_CHANGED_DETAIL

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    first = await handle_memory_set(_in(org, ns, "the deploy window is friday"))
    delete = handle_memory_apply(
        MemoryApplyInput(
            org=org,
            namespace=ns,
            agent="a",
            action="delete",
            reason="old notes",
            dry_run=False,
            target=ApplyTarget(rows=[ApplyRowRef(memory_key="k", version=first.version)]),
        )
    )
    write = handle_memory_set(_in(org, ns, "the deploy window is monday"))
    applied, wrote = await _race(_pause_commit(monkeypatch, _tombstone), delete, write)
    (row,) = applied.rows
    assert (row.status, row.detail) == ("refused", ROW_CHANGED_DETAIL), row
    head = await _head(pg_conn, org, ns, "k")
    assert (head["content_sha256"], head["gone"]) == (wrote.content_sha256, None)


@pytest.mark.usefixtures("in_process")
async def test_a_pin_landing_while_a_delete_finds_the_key_moved_on_stays_the_head(
    pg_conn: Any, org: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A plain write drawn before a delete's version commits between the delete's read and
    its tombstone, so the tombstone is refused and the delete finds the key moved on, the
    write below its tombstone's version. A pin of that write, landing before the delete
    copies the write back, stays the head: the copy goes only over the delete's own
    tombstone."""
    from server.memory.app import handlers
    from server.memory.app.write import handle_memory_set

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    first = await handle_memory_set(_in(org, ns, "the deploy window is friday"))
    write_above = handlers._write_above
    at_copy, copy = asyncio.Event(), asyncio.Event()

    async def held_copy(*args: Any, **kw: Any) -> None:
        at_copy.set()
        await copy.wait()
        await write_above(*args, **kw)

    monkeypatch.setattr(handlers, "_write_above", held_copy)
    at_write, write = _pause_commit(monkeypatch, _live_unpinned)
    at_tombstone, tombstone = _pause_commit(monkeypatch, _tombstone)
    later = asyncio.create_task(handle_memory_set(_in(org, ns, "the deploy window is monday")))
    try:
        await asyncio.wait_for(at_write.wait(), 60)
        delete = asyncio.create_task(
            handlers.handle_memory_delete_version(_delete_of(org, ns, first.version))
        )
        await asyncio.wait_for(at_tombstone.wait(), 60)
        write.set()
        wrote = await asyncio.wait_for(later, 60)
        tombstone.set()
        await _held(at_copy, delete, "copy")
        pinned = await handlers.handle_memory_pin(_in(org, ns, "the deploy window is monday"))
    finally:
        write.set()
        tombstone.set()
        copy.set()
    deleted = await asyncio.wait_for(delete, 60)
    assert (deleted.tombstoned, deleted.reason) == (False, "version_changed"), deleted
    assert pinned.pinned and pinned.content_sha256 == wrote.content_sha256, pinned
    head = await _head(pg_conn, org, ns, "k")
    assert (head["content_sha256"], head["pinned"], head["gone"]) == (
        wrote.content_sha256,
        "1",
        None,
    )


@pytest.mark.usefixtures("in_process")
async def test_two_creators_of_an_absent_key_overlapping_in_the_commit_land_once(
    pg_conn: Any, org: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """One creator is held inside its commit, its head written but not committed, until the
    other waits on a lock. No head row existed to lock: the namespace's generation row,
    which a commit's write takes only while it holds the generation the commit judged
    (`pg_memory._WRITE`), orders them. The second's write waits for the first's, finds the
    generation moved and writes nothing, and its judgement again finds the first's head
    and it starts over into its 409. Without that order the second would find no head, wait
    at its own head upsert and then write over the first."""
    from server.core import pg
    from server.core.hashing import sha256_value
    from server.memory.app.write import handle_memory_set
    from server.memory.store import pg_memory

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    transaction = pg.transaction
    reached, release = asyncio.Event(), asyncio.Event()

    class HeldAfterWrite:
        def __init__(self, conn: Any) -> None:
            self.conn = conn

        def __getattr__(self, name: str) -> Any:
            return getattr(self.conn, name)

        async def fetch(self, sql: str, *args: Any) -> Any:
            out = await self.conn.fetch(sql, *args)
            if sql == pg_memory._WRITE and not reached.is_set():
                reached.set()
                await release.wait()
            return out

    @contextlib.asynccontextmanager
    async def held_transaction() -> AsyncIterator[Any]:
        async with transaction() as conn:
            yield HeldAfterWrite(conn)

    async def lock_waits() -> int:
        return await pg_conn.fetchval(
            "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() "
            "AND wait_event_type = 'Lock' AND query ~ 'loom\\.(scope_generations|memory_current)'"
        )

    monkeypatch.setattr(pg, "transaction", held_transaction)
    first = asyncio.create_task(
        _outcome(handle_memory_set(_in(org, ns, "created first", if_match_sha256="absent")))
    )
    try:
        await _held(reached, first, "commit")
        second = asyncio.create_task(
            _outcome(handle_memory_set(_in(org, ns, "created second", if_match_sha256="absent")))
        )
        await eventually(lock_waits, max_wait=60, description="the second commit waits")
    finally:
        release.set()
    won, lost = await asyncio.wait_for(asyncio.gather(first, second), 60)
    assert won.content_sha256 == sha256_value("created first"), won
    assert lost == "PRECONDITION_FAILED", lost
    assert (await _head(pg_conn, org, ns, "k"))["content_sha256"] == won.content_sha256


@pytest.mark.usefixtures("in_process")
@pytest.mark.parametrize("check_first", [False, True])
async def test_a_write_that_found_no_live_row_lands_above_a_delete_after_its_read(
    pg_conn: Any, org: str, monkeypatch: pytest.MonkeyPatch, check_first: bool
) -> None:
    """A creator reads no head while another is in flight, and its version is drawn above
    the other's. The other commits, and a delete of that version tombstones it above the
    creator's version. The creator then commits after the delete's check or while it is
    held, before the check reads the key's history: either way the tombstone it did not
    read sends it back, and it lands above it and stays the head. Its flush is lost, so
    when the check runs after it, the check first waits until the write's lease runs out
    and the row is published, then finds the key moved on."""
    from server.core.hashing import sha256_value
    from server.memory.app import handlers
    from server.memory.app.write import handle_memory_set
    from server.memory.store import pg_publish
    from server.settings import settings

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    sooner, later = "the deploy window is friday", "the deploy window is monday"
    monkeypatch.setattr(settings, "pg_request_lease_seconds", 1)
    monkeypatch.setattr(settings, "pg_projection_wait_ms", 30_000)
    publish, lost = pg_publish.publish, asyncio.Event()

    async def flush_lost(committed: Any, **kw: Any) -> None:
        if lost.is_set() or committed.rows[0].get("content_sha256") != sha256_value(later):
            await publish(committed, **kw)
        else:
            lost.set()  # the creator's own flush, dropped

    monkeypatch.setattr(pg_publish, "publish", flush_lost)
    at_later, later_commit = _pause_commit(
        monkeypatch, lambda r: r.get("content_sha256") == sha256_value(later)
    )
    at_sooner, sooner_commit = _pause_commit(
        monkeypatch, lambda r: r.get("content_sha256") == sha256_value(sooner)
    )
    history = handlers._history_in_clickhouse
    at_check, check = asyncio.Event(), asyncio.Event()

    async def held_check(row: Any, **kw: Any) -> None:
        at_check.set()
        await check.wait()
        await history(row, **kw)

    monkeypatch.setattr(handlers, "_history_in_clickhouse", held_check)
    created = asyncio.create_task(handle_memory_set(_in(org, ns, sooner)))
    try:
        await _held(at_sooner, created, "first creator")
        write = asyncio.create_task(handle_memory_set(_in(org, ns, later)))
        await _held(at_later, write, "second creator")
        sooner_commit.set()
        first = await asyncio.wait_for(created, 60)
        delete = asyncio.create_task(
            handlers.handle_memory_delete_version(_delete_of(org, ns, first.version))
        )
        await _held(at_check, delete, "check")
        if check_first:
            check.set()
            deleted = await asyncio.wait_for(delete, 60)
        later_commit.set()
        wrote = await asyncio.wait_for(write, 60)
        if not check_first:
            check.set()
            deleted = await asyncio.wait_for(delete, 60)
    finally:
        sooner_commit.set()
        later_commit.set()
        check.set()
    assert lost.is_set(), "the creator's flush was not dropped"
    if check_first:
        assert deleted.tombstoned, deleted
    else:
        assert (deleted.tombstoned, deleted.reason) == (False, "version_changed"), deleted
    tombstone = await pg_conn.fetchval(
        "SELECT max(version) FROM loom.memory_revisions WHERE org = $1 AND namespace = $2 "
        "AND row->>'tombstoned_at' IS NOT NULL",
        org,
        ns,
    )
    assert first.version < tombstone < wrote.version, (first.version, tombstone, wrote.version)
    head = await _head(pg_conn, org, ns, "k")
    assert (head["content_sha256"], head["gone"]) == (wrote.content_sha256, None)


@pytest.mark.usefixtures("in_process")
async def test_a_delete_whose_own_tombstone_is_unpublished_answers_tombstoned(
    pg_conn: Any, org: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The delete's own tombstone loses its flush and keeps its writer's lease past the
    check's wait: the check does not wait for it, and the delete answers tombstoned."""
    from server.memory.app import handlers
    from server.memory.app.write import handle_memory_set
    from server.memory.store import pg_publish
    from server.settings import settings

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    written = await handle_memory_set(_in(org, ns, "the deploy window is friday"))
    monkeypatch.setattr(settings, "pg_request_lease_seconds", 60)
    monkeypatch.setattr(settings, "pg_projection_wait_ms", 500)
    publish, lost = pg_publish.publish, asyncio.Event()

    async def flush_lost(committed: Any, **kw: Any) -> None:
        if lost.is_set() or not _tombstone(committed.rows[0]):
            await publish(committed, **kw)
        else:
            lost.set()  # the tombstone's own flush, dropped

    monkeypatch.setattr(pg_publish, "publish", flush_lost)
    deleted = await handlers.handle_memory_delete_version(_delete_of(org, ns, written.version))
    assert lost.is_set(), "the tombstone's flush was not dropped"
    assert deleted.tombstoned, deleted
    head = await _head(pg_conn, org, ns, "k")
    assert head["gone"] is not None, head


@pytest.mark.usefixtures("in_process")
async def test_an_absent_creator_lands_above_a_write_and_its_delete_after_its_read(
    pg_conn: Any, org: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """With the key lock off, an `if_match_sha256='absent'` creator reads an empty key and
    is held at its commit while a plain write and a delete_version of it complete, both
    drawn above the creator's version. The key is absent again when the creator commits,
    but under a tombstone it did not read: it starts over and lands above it, never hidden
    under it."""
    from server.core.hashing import sha256_value
    from server.memory.app import handlers
    from server.memory.app.write import handle_memory_set

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    reached, release = _pause_commit(
        monkeypatch, lambda r: r.get("content_sha256") == sha256_value("created")
    )
    creator = asyncio.create_task(
        _outcome(handle_memory_set(_in(org, ns, "created", if_match_sha256="absent")))
    )
    try:
        await _held(reached, creator, "creator")
        plain = await handle_memory_set(_in(org, ns, "written between"))
        deleted = await handlers.handle_memory_delete_version(_delete_of(org, ns, plain.version))
    finally:
        release.set()
    created = await asyncio.wait_for(creator, 60)
    assert deleted.tombstoned, deleted
    assert created.version > deleted.version, (created, deleted)
    head = await _head(pg_conn, org, ns, "k")
    assert (head["content_sha256"], head["gone"]) == (created.content_sha256, None)


@pytest.mark.usefixtures("in_process")
async def test_a_delete_check_waits_for_its_own_key_alone(
    org: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Another key's row whose flush was lost stays unpublished for its lease. The delete's
    check reads only its own key's history, so it waits for that key's rows alone and the
    delete stands; waiting for the whole namespace, it ran out of time and answered 503."""
    from server.memory.api.models_crud import MemorySetInput
    from server.memory.app import handlers
    from server.memory.app.write import handle_memory_set
    from server.memory.store import pg_publish
    from server.settings import settings

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    monkeypatch.setattr(settings, "pg_request_lease_seconds", 120)
    monkeypatch.setattr(settings, "pg_projection_wait_ms", 1000)
    first = await handle_memory_set(_in(org, ns, "the deploy window is friday"))
    publish, lost = pg_publish.publish, asyncio.Event()

    async def flush_lost(committed: Any, **kw: Any) -> None:
        if committed.rows[0].get("memory_key") == "other":
            lost.set()
        else:
            await publish(committed, **kw)

    monkeypatch.setattr(pg_publish, "publish", flush_lost)
    await handle_memory_set(MemorySetInput(org=org, **_set(ns, "other", "release trains")))
    assert lost.is_set(), "the other key's flush was not dropped"
    deleted = await handlers.handle_memory_delete_version(_delete_of(org, ns, first.version))
    assert deleted.tombstoned, deleted


@pytest.mark.usefixtures("in_process")
async def test_a_retried_delete_reads_its_tombstone_once_published(
    org: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The tombstone's flush is lost and the check's first history read fails, so the
    delete answers 503. The retry waits for the key's rows before it reads the key's
    history: it finds its own tombstone once published and the delete stands, where reading
    first it took that tombstone for another remover's and answered found=False."""
    from server.core.errors import BackendUnavailableError
    from server.memory.app import handlers
    from server.memory.app.write import handle_memory_set
    from server.memory.store import pg_publish
    from server.settings import settings

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    monkeypatch.setattr(settings, "pg_request_lease_seconds", 3)
    monkeypatch.setattr(settings, "pg_projection_wait_ms", 30_000)
    first = await handle_memory_set(_in(org, ns, "the deploy window is friday"))
    publish, lost = pg_publish.publish, asyncio.Event()
    moved_on, failed = handlers._key_moved_on, asyncio.Event()

    async def flush_lost(committed: Any, **kw: Any) -> None:
        if lost.is_set() or not _tombstone(committed.rows[0]):
            await publish(committed, **kw)
        else:
            lost.set()  # the tombstone's own flush, dropped

    async def read_fails_once(*args: Any, **kw: Any) -> Any:
        if failed.is_set():
            return await moved_on(*args, **kw)
        failed.set()
        raise BackendUnavailableError("the history read failed")

    monkeypatch.setattr(pg_publish, "publish", flush_lost)
    monkeypatch.setattr(handlers, "_key_moved_on", read_fails_once)
    with pytest.raises(BackendUnavailableError, match="did not finish"):
        await handlers.handle_memory_delete_version(_delete_of(org, ns, first.version))
    assert lost.is_set(), "the tombstone's flush was not dropped"
    retried = await handlers.handle_memory_delete_version(_delete_of(org, ns, first.version))
    assert retried.tombstoned, retried


@pytest.mark.usefixtures("in_process")
async def test_two_deletes_of_one_version_tombstone_it_once(
    pg_conn: Any, org: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The delete that commits second is refused over the other's tombstone, which aims at
    the same version: it counts as the same delete, as a retry's would, and both answer
    with that one tombstone."""
    from server.memory.app import handlers
    from server.memory.app.write import handle_memory_set

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    first = await handle_memory_set(_in(org, ns, "the deploy window is friday"))
    later, sooner = await _race(
        _pause_commit(monkeypatch, _tombstone),
        handlers.handle_memory_delete_version(_delete_of(org, ns, first.version)),
        handlers.handle_memory_delete_version(_delete_of(org, ns, first.version)),
    )
    assert sooner.tombstoned and later == sooner, (later, sooner)
    tombstones = await pg_conn.fetchval(
        "SELECT count(*) FROM loom.memory_revisions WHERE org = $1 AND namespace = $2 "
        "AND row->>'tombstoned_at' IS NOT NULL",
        org,
        ns,
    )
    assert tombstones == 1
    assert (await _head(pg_conn, org, ns, "k"))["gone"] is not None


async def _open_check_jobs(pg_conn: Any, org: str) -> list[Any]:
    return await pg_conn.fetch(
        "SELECT id, state FROM loom.jobs WHERE org = $1 AND kind = 'delete_version_check' "
        "AND state IN ('ready', 'running')",
        org,
    )


def _announced_to(monkeypatch: pytest.MonkeyPatch, org: str, ns: str) -> None:
    """This process's webhook registry: one webhook of the namespace takes its
    tombstones."""
    from server.memory.app import webhooks

    async def hooks() -> Any:
        return {(org, ns): (("wh-delete-check", frozenset({"memory.tombstoned"})),)}

    monkeypatch.setattr(webhooks, "_fresh_hooks", hooks)


def _tombstoned_events(ch_client: Any, org: str, ns: str) -> int:
    return int(
        ch_client.query(
            "SELECT count() FROM loom.memory_webhook_outbox WHERE org = {org:String} "
            "AND namespace = {ns:String} AND event_type = 'memory.tombstoned'",
            parameters={"org": org, "ns": ns},
            settings={"select_sequential_consistency": 1},
        ).first_row[0]
    )


async def _deferred_delete(
    call: Any, monkeypatch: pytest.MonkeyPatch, org: str, ns: str, user_id: str = "-"
) -> None:
    """A delete_version of the head whose check's wait for ClickHouse runs out: it answers
    503, its tombstone committed with the check's job. The server writes the head, with
    its vectors."""
    from server.core.errors import BackendUnavailableError
    from server.memory.api.models_crud import MemoryDeleteVersionInput
    from server.memory.app import handlers
    from server.settings import settings

    monkeypatch.setattr(settings, "delete_version_check_grace_seconds", 0)
    written = await call(
        "memory.set", _set(ns, "k", "the deploy window is friday", user_id=user_id)
    )
    assert written.status_code == 200, written.text
    wait, ran_out = handlers._history_in_clickhouse, asyncio.Event()

    async def runs_out_once(*args: Any, **kw: Any) -> None:
        if not ran_out.is_set():
            ran_out.set()
            raise BackendUnavailableError("ClickHouse lags")
        await wait(*args, **kw)

    monkeypatch.setattr(handlers, "_history_in_clickhouse", runs_out_once)
    delete = MemoryDeleteVersionInput(
        org=org,
        namespace=ns,
        agent="a",
        user_id=user_id,
        memory_key="k",
        version=written.json()["version"],
    )
    with pytest.raises(BackendUnavailableError, match="did not finish"):
        await handlers.handle_memory_delete_version(delete)


@pytest.mark.usefixtures("replica")
async def test_a_deferred_delete_leaves_one_job_the_worker_finishes(
    call: Any, pg_conn: Any, org: str, ch_client: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The check's job is all the 503 leaves: no row of loom.delete_version_checks, and a
    pass of the worker runs the check, retiring the removed version's vectors and
    announcing the tombstone once, and leaves no open job."""
    from server.memory.workers import delete_version_check

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    _announced_to(monkeypatch, org, ns)
    await _deferred_delete(call, monkeypatch, org, ns)

    def live_vectors() -> int:
        return int(
            ch_client.query(
                "SELECT countIf(tombstoned_at IS NULL) FROM loom.memory_embeddings FINAL "
                "WHERE org = {org:String} AND namespace = {ns:String} AND memory_key = 'k'",
                parameters={"org": org, "ns": ns},
                settings={"select_sequential_consistency": 1},
            ).first_row[0]
        )

    assert len(await _open_check_jobs(pg_conn, org)) == 1
    assert (await _head(pg_conn, org, ns, "k"))["gone"] is not None
    assert _tombstoned_events(ch_client, org, ns) == 0

    async def published() -> bool:
        return live_vectors() == 1

    await eventually(published, max_wait=30, description="the removed version's vectors")
    checks = ch_client.query(
        "SELECT count() FROM loom.delete_version_checks WHERE org = {org:String}",
        parameters={"org": org},
        settings={"select_sequential_consistency": 1},
    ).first_row[0]
    assert checks == 0

    assert await delete_version_check.run_pass() >= 1
    assert await _open_check_jobs(pg_conn, org) == []
    assert _tombstoned_events(ch_client, org, ns) == 1
    assert live_vectors() == 0


@pytest.mark.usefixtures("replica")
async def test_a_delete_that_read_the_head_before_an_erasure_commits_no_job(
    call: Any, pg_conn: Any, org: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Once the erasure removed the head, the tombstone's commit is refused, and its job
    with it."""
    from server.memory.app import handlers
    from server.memory.app.write import handle_memory_set

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    written = await handle_memory_set(_in(org, ns, "the deploy window is friday"))
    reached, release = _pause_commit(monkeypatch, _tombstone)
    delete = asyncio.create_task(
        _outcome(handlers.handle_memory_delete_version(_delete_of(org, ns, written.version)))
    )
    try:
        await _held(reached, delete, "tombstone")
        erased = await call(
            "erasure.request",
            {"scope_type": "namespace", "scope_value": ns, "requester": "operator"},
        )
        assert erased.status_code == 200 and erased.json()["status"] == "completed", erased.text
    finally:
        release.set()
    with contextlib.suppress(Exception):
        await asyncio.wait_for(delete, 60)
    assert await pg_conn.fetchval("SELECT count(*) FROM loom.jobs WHERE org = $1", org) == 0
    assert await _head(pg_conn, org, ns, "k") is None


@pytest.mark.usefixtures("replica")
@pytest.mark.parametrize(
    ("scope", "resumed"),
    [
        ("namespace", "during_the_fence"),
        ("user_id", "during_the_fence"),
        # A run past its lease sends nothing, whatever the erasure's scope.
        ("namespace", "after_the_erasure"),
    ],
)
async def test_a_check_run_an_erasure_fenced_leaves_no_job_and_no_event(
    call: Any,
    pg_conn: Any,
    org: str,
    ch_client: Any,
    monkeypatch: pytest.MonkeyPatch,
    scope: str,
    resumed: str,
) -> None:
    """A worker run paused between its retirement and its announce, while an erasure of its
    key's namespace or user runs: resumed while `pg_cell_jobs.delete` waits out its job's
    lease, its event lands under the lease and the erasure's outbox step removes it;
    resumed after the erasure, it is past its lease and sends nothing. Either way no job
    of the kind and no memory.tombstoned event of the erased key is left."""
    from server.core import rmt_carry
    from server.memory.app import webhooks
    from server.memory.workers import delete_version_check

    ns, user = f"pg-{uuid.uuid4().hex[:8]}", f"u-{uuid.uuid4().hex[:6]}"
    _announced_to(monkeypatch, org, ns)
    await _deferred_delete(call, monkeypatch, org, ns, user_id=user)
    ((job,),) = [await _open_check_jobs(pg_conn, org)]
    announce, at_announce, resume = webhooks.announce, asyncio.Event(), asyncio.Event()

    async def paused(changes: Any, **kw: Any) -> bool:
        if rmt_carry.sent_under_lease():  # the worker's run, under its job's lease
            at_announce.set()
            await resume.wait()
        return await announce(changes, **kw)

    monkeypatch.setattr(webhooks, "announce", paused)
    run = asyncio.create_task(delete_version_check.run_pass())
    erasure: Any = None
    try:
        await _held(at_announce, run, "announce")
        value = ns if scope == "namespace" else user
        erasure = asyncio.create_task(
            call(
                "erasure.request",
                {"scope_type": scope, "scope_value": value, "requester": "operator"},
            )
        )
        if resumed == "during_the_fence":

            async def fenced() -> bool:
                state = await pg_conn.fetchval(
                    "SELECT state FROM loom.jobs WHERE id = $1", job["id"]
                )
                return state == "cancelled"

            # The fence comes after `pg_memory.delete` waited out its deliveries' leases.
            await eventually(fenced, max_wait=300, description="the erasure fenced the job")
            held = await pg_conn.fetchval(
                "SELECT lease_until > now() FROM loom.jobs WHERE id = $1", job["id"]
            )
            assert held and not erasure.done()
        else:
            await asyncio.wait_for(asyncio.shield(erasure), 600)
    finally:
        resume.set()
    assert await asyncio.wait_for(run, 120) == 0
    erased = await asyncio.wait_for(erasure, 600)
    assert erased.status_code == 200 and erased.json()["status"] == "completed", erased.text
    assert await pg_conn.fetchval("SELECT count(*) FROM loom.jobs WHERE org = $1", org) == 0
    assert _tombstoned_events(ch_client, org, ns) == 0


async def _carry(ch_client: Any, org: str, check: dict[str, Any]) -> None:
    """The check as a build before this one left it, a row of loom.delete_version_checks
    with no job, carried as the first boot under the Postgres authority carries it. The
    org's rows are deleted once carried, so no other test's carry finds them."""
    from server.core.ch import get_client
    from server.memory.app import delete_checks_boot
    from server.memory.store import delete_checks

    await delete_checks.record_delete_check(check, done=False)
    try:
        await delete_checks_boot.carry(get_client())
    finally:
        ch_client.command(
            "DELETE FROM loom.delete_version_checks WHERE org = {org:String}",
            parameters={"org": org},
        )


async def _check_jobs(pg_conn: Any, org: str) -> set[Any]:
    found = await pg_conn.fetch(
        "SELECT id FROM loom.jobs WHERE org = $1 AND kind = 'delete_version_check'", org
    )
    return {r["id"] for r in found}


@pytest.mark.usefixtures("replica")
async def test_a_carried_check_whose_tombstone_never_landed_is_finished_with_no_second_job(
    call: Any, pg_conn: Any, org: str, ch_client: Any
) -> None:
    """The check recorded before a tombstone that never landed: the worker runs its carried
    job, writes the tombstone again and finishes the delete, and the replacement tombstone
    enqueues no second job."""
    from server.memory.store import delete_checks, history, rows
    from server.memory.workers import delete_version_check

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    written = await call("memory.set", _set(ns, "k", "the deploy window is friday"))
    assert written.status_code == 200, written.text
    version = written.json()["version"]

    async def removed() -> Any:
        found = await history.fetch_version_rows(org, ns, [("k", version)], sequential=True)
        return found[0] if found else None

    row = await eventually(removed, max_wait=30, description="the written version")
    check = {
        "org": org,
        "namespace": ns,
        "agent": "a",
        "user_id": "-",
        "session_id": "-",
        "memory_key": "k",
        "checked": version,
        "tombstone": rows.version_over(row),
        "checked_state_sha256": delete_checks.checked_state_sha256(row),
    }
    await _carry(ch_client, org, check)
    ((job,),) = [await _open_check_jobs(pg_conn, org)]
    assert (await _head(pg_conn, org, ns, "k"))["gone"] is None
    assert await delete_version_check.run_pass() >= 1
    assert (await _head(pg_conn, org, ns, "k"))["gone"] is not None
    assert await _open_check_jobs(pg_conn, org) == []
    # The retention worker may have deleted the finished job; nothing added one.
    assert await _check_jobs(pg_conn, org) <= {job["id"]}


@pytest.mark.usefixtures("replica")
async def test_a_carried_check_is_finished_by_the_worker(
    call: Any, pg_conn: Any, org: str, ch_client: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The check of a delete whose tombstone landed, recorded before this build: the worker
    runs its carried job, retiring the removed version's vectors and announcing the
    tombstone once."""
    from server.memory.store import pg_delete_checks
    from server.memory.workers import delete_version_check

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    _announced_to(monkeypatch, org, ns)
    await _deferred_delete(call, monkeypatch, org, ns)
    ((job,),) = [await _open_check_jobs(pg_conn, org)]
    payload = await pg_conn.fetchval("SELECT payload FROM loom.jobs WHERE id = $1", job["id"])
    check = pg_delete_checks.check_of(org, ns, payload)
    assert check is not None
    await pg_conn.execute("DELETE FROM loom.jobs WHERE id = $1", job["id"])

    def live_vectors() -> int:
        return int(
            ch_client.query(
                "SELECT countIf(tombstoned_at IS NULL) FROM loom.memory_embeddings FINAL "
                "WHERE org = {org:String} AND namespace = {ns:String} AND memory_key = 'k'",
                parameters={"org": org, "ns": ns},
                settings=_SEQUENTIAL,
            ).first_row[0]
        )

    async def published() -> bool:
        return live_vectors() == 1

    await eventually(published, max_wait=30, description="the removed version's vectors")
    await _carry(ch_client, org, check)
    assert len(await _open_check_jobs(pg_conn, org)) == 1
    assert await delete_version_check.run_pass() >= 1
    assert await _open_check_jobs(pg_conn, org) == []
    assert _tombstoned_events(ch_client, org, ns) == 1
    assert live_vectors() == 0


async def test_concurrent_restatements_under_other_keys_see_each_other(
    call: Any, pg_conn: Any
) -> None:
    """Each write's verdict covers the ones that committed while it was checked: of
    one fact written at once under six keys, only the first lands as a new fact."""
    ns = f"pg-{uuid.uuid4().hex[:8]}"
    value = "the staging cluster runs clickhouse twenty six point nine"
    out = await asyncio.gather(*(call("memory.set", _set(ns, f"k{i}", value)) for i in range(6)))
    assert all(r.status_code == 200 for r in out), [r.text for r in out]
    verdicts = [r.json().get("conflict_verdict") for r in out]
    assert verdicts.count("clear") == 1, verdicts


async def test_a_pinned_peer_holds_against_a_close_write(call: Any, pg_conn: Any, org: str) -> None:
    """The same fact written under another key merges into the pinned peer instead of
    landing beside it, and the pinned head is unchanged."""
    ns = f"pg-{uuid.uuid4().hex[:8]}"
    pinned = await call("memory.pin", _set(ns, "rule", "the on-call rotation is weekly"))
    assert pinned.status_code == 200, pinned.text
    r = await call(
        "memory.set", {**_set(ns, "other", "the on-call rotation is weekly"), "agent": "b"}
    )
    assert r.status_code == 200, r.text
    assert r.json()["conflict_verdict"] == "merge", r.json()
    head = await pg_conn.fetchrow(
        "SELECT version, row->>'pinned' AS pinned FROM loom.memory_current "
        "WHERE org = $1 AND namespace = $2 AND memory_key = 'rule'",
        org,
        ns,
    )
    assert (head["version"], head["pinned"]) == (pinned.json()["version"], "1")


async def test_an_unpublished_commit_is_published_by_the_next_admission(
    call: Any, pg_conn: Any, org: str, ch_client: Any
) -> None:
    """A writer cut off after its commit leaves its delivery leased; once the lease is
    out, the next admission in the namespace publishes it before it checks: the memory
    row, and the search document built from the revision (as the delivery worker
    does, through the same `pg_delivery.publish_claims`)."""
    ns = f"pg-{uuid.uuid4().hex[:8]}"
    first = (await call("memory.set", _set(ns, "k", "written and published"))).json()
    # A later revision of `k` committed by a writer that stopped before publishing.
    async with pg_conn.transaction():
        seq = await pg_conn.fetchval(
            "UPDATE loom.scope_generations SET generation = generation + 1 "
            "WHERE org = $1 AND scope = $2 RETURNING generation",
            org,
            ns,
        )
        await pg_conn.execute(
            "INSERT INTO loom.memory_revisions (org, namespace, seq, user_id, memory_id, "
            "version, content_sha256, actor, source_class, row, audit) "
            "SELECT org, namespace, $3, user_id, memory_id, version + 1, content_sha256, actor, "
            "source_class, jsonb_set(row, '{version}', to_jsonb(version + 1)), audit "
            "FROM loom.memory_revisions WHERE org = $1 AND namespace = $2 "
            "ORDER BY seq DESC LIMIT 1",
            org,
            ns,
            seq,
        )
        await pg_conn.execute(
            "INSERT INTO loom.memory_deliveries (org, namespace, seq, targets, lease_until) "
            "VALUES ($1, $2, $3, 3, now() - interval '1 second')",
            org,
            ns,
            seq,
        )
    r = await call("memory.set", _set(ns, "k2", "a second fact in the namespace"))
    assert r.status_code == 200, r.text
    assert (
        await pg_conn.fetchval(
            # A delivery taken over stays settled (no target left) for the insert bound;
            # the second write's own is its flush's.
            "SELECT count(*) FROM loom.memory_deliveries "
            "WHERE org = $1 AND namespace = $2 AND seq = $3 AND targets <> 0",
            org,
            ns,
            seq,
        )
        == 0
    )
    versions = ch_client.query(
        "SELECT max(version) FROM loom.memory WHERE org = {o:String} AND namespace = {n:String} "
        "AND memory_key = 'k'",
        settings=_SEQUENTIAL,
        parameters={"o": org, "n": ns},
    ).result_rows
    assert int(versions[0][0]) == first["version"] + 1
    docs = ch_client.query(
        "SELECT max(version) FROM loom.memory_embeddings "
        "WHERE org = {o:String} AND namespace = {n:String} AND memory_key = 'k'",
        settings=_SEQUENTIAL,
        parameters={"o": org, "n": ns},
    ).result_rows
    assert int(docs[0][0]) == first["version"] + 1


async def test_a_retry_after_a_lost_answer_replays_the_commit(
    call: Any, pg_conn: Any, org: str
) -> None:
    ns = f"pg-{uuid.uuid4().hex[:8]}"
    key = uuid.uuid4().hex
    body = _set(ns, "k", "a fact whose answer is lost")
    first = await call("memory.set", body, **{"Idempotency-Key": key})
    assert first.status_code == 200, first.text
    # The answer never reached the caller: the commit stands, the stored answer does not.
    changed = await pg_conn.execute(
        "UPDATE loom.idempotency SET state = 'committed', response_body = NULL, "
        "lease_until = NULL WHERE org = $1 AND state = 'done'",
        org,
    )
    assert changed == "UPDATE 1"
    again = await call("memory.set", body, **{"Idempotency-Key": key})
    assert again.status_code == 200, again.text
    out = again.json()
    assert out["idempotent_replay"] == "committed"
    assert out["memory_id"] == first.json()["memory_id"]
    assert out["version"] == first.json()["version"]
    assert (
        await pg_conn.fetchval(
            "SELECT count(*) FROM loom.memory_revisions WHERE org = $1 AND namespace = $2", org, ns
        )
        == 1
    )
    other = await call(
        "memory.set", _set(ns, "k", "another body under the key"), **{"Idempotency-Key": key}
    )
    assert other.status_code == 409, other.text


async def test_a_bulk_batch_writing_a_key_twice_commits_its_later_value_as_the_head(
    call: Any, pg_conn: Any, org: str
) -> None:
    """A batch that writes one key twice: the head both stores serve is the later value,
    every row it wrote is a revision, and a replay after its answer was lost names the
    rows it committed, in their commit order."""
    ns = f"pg-{uuid.uuid4().hex[:8]}"
    key = uuid.uuid4().hex
    body = {
        "namespace": ns,
        "agent": "a",
        "entries": [
            {"memory_key": "k", "memory_type": "semantic", "value": "the deploy runs on monday"},
            {"memory_key": "k", "memory_type": "semantic", "value": "the deploy moved to friday"},
        ],
    }
    first = await call("memory.bulk_set", body, **{"Idempotency-Key": key})
    assert first.status_code == 200, first.text
    landed = [(r["memory_key"], r["version"]) for r in first.json()["written"] if r["version"]]
    revisions = await pg_conn.fetch(
        "SELECT row->>'memory_key' AS k, version FROM loom.memory_revisions "
        "WHERE org = $1 AND namespace = $2 ORDER BY seq",
        org,
        ns,
    )
    assert sorted((r["k"], r["version"]) for r in revisions) == sorted(landed)
    head = await pg_conn.fetchrow(
        "SELECT version, row->>'value' AS value FROM loom.memory_current "
        "WHERE org = $1 AND namespace = $2 AND memory_key = 'k'",
        org,
        ns,
    )
    assert head["version"] == max(v for _, v in landed)
    assert "friday" in head["value"]
    got = await call("memory.get", {"namespace": ns, "agent": "a", "memory_key": "k"})
    assert got.status_code == 200 and "friday" in json.dumps(got.json()["value"]), got.text
    await pg_conn.execute(
        "UPDATE loom.idempotency SET state = 'committed', response_body = NULL, "
        "lease_until = NULL WHERE org = $1 AND state = 'done'",
        org,
    )
    again = await call("memory.bulk_set", body, **{"Idempotency-Key": key})
    assert again.status_code == 200, again.text
    assert again.json()["idempotent_replay"] == "committed"
    assert [(r["memory_key"], r["version"]) for r in again.json()["written"]] == [
        (r["k"], r["version"]) for r in revisions
    ]


async def test_another_orgs_id_is_not_found(
    call: Any, pg_conn: Any, control_plane_url: str, mint_test_token: Any
) -> None:
    ns = f"pg-{uuid.uuid4().hex[:8]}"
    mine = (await call("memory.set", _set(ns, "k", "a private fact"))).json()
    other_org = unique_org("pgauth-other")
    token = mint_test_token(org=other_org, namespaces=["*"])
    async with httpx.AsyncClient(base_url=control_plane_url, timeout=30) as c:
        r = await c.post(
            "/v1/memory.get_by_id",
            json={"org": other_org, "memory_id": mine["memory_id"]},
            headers={"Authorization": f"Bearer {token}"},
        )
    assert r.status_code == 200, r.text
    assert r.json().get("found") is False
    assert "a private fact" not in r.text


async def test_a_token_narrowed_to_one_namespace_reads_nothing_of_another(
    call: Any, pg_conn: Any, org: str, control_plane_url: str, mint_test_token: Any
) -> None:
    mine, other = f"pg-{uuid.uuid4().hex[:8]}", f"pg-{uuid.uuid4().hex[:8]}"
    row = (await call("memory.set", _set(other, "k", "a fact of another namespace"))).json()
    token = mint_test_token(org=org, namespaces=[mine])
    async with httpx.AsyncClient(base_url=control_plane_url, timeout=30) as c:
        by_id = await c.post(
            "/v1/memory.get_by_id",
            json={"org": org, "memory_id": row["memory_id"]},
            headers={"Authorization": f"Bearer {token}"},
        )
    assert by_id.status_code == 200, by_id.text
    assert by_id.json().get("found") is False
    assert "another namespace" not in by_id.text


async def test_a_nul_character_is_refused_before_anything_commits(
    call: Any, pg_conn: Any, org: str
) -> None:
    ns = f"pg-{uuid.uuid4().hex[:8]}"
    # A value is stored JSON-escaped; a tag is stored as it is.
    r = await call("memory.set", _set(ns, "k", "a fact", tags=["a\x00b"]))
    assert r.status_code == 422, r.text
    assert r.json()["detail"]["code"] == "VALIDATION_FAILED"
    assert (
        await pg_conn.fetchval(
            "SELECT count(*) FROM loom.memory_revisions WHERE org = $1 AND namespace = $2", org, ns
        )
        == 0
    )


@pytest.mark.usefixtures("pg_authority")
@pytest.mark.parametrize("journal", ["written_before_the_columns", "payload_cleared"])
async def test_a_redact_reaches_a_revision_by_its_metadata(
    call: Any, pg_conn: Any, org: str, journal: str
) -> None:
    """A redaction finds its version in the journal whatever the revision holds: one
    written before the typed columns existed (NULL there) through its payload, and one
    whose payload is cleared through its columns, which it then marks."""
    ns = f"pg-{uuid.uuid4().hex[:8]}"
    first = (await call("memory.set", _set(ns, "k", "the token is hunter2"))).json()
    await _published(pg_conn, org)
    assert (await call("memory.set", _set(ns, "k", "the token was rotated"))).status_code == 200
    await _published(pg_conn, org)
    at = "WHERE org = $1 AND namespace = $2 AND version = $3"
    if journal == "written_before_the_columns":
        # An UPDATE that does not set `row` leaves the trigger out, as before the file.
        await pg_conn.execute(
            "UPDATE loom.memory_revisions SET agent = NULL, session_id = NULL, "
            "memory_key = NULL, status = NULL, "
            f"redacted_at = NULL, redaction_reason = NULL {at}",
            org,
            ns,
            first["version"],
        )
    else:
        await pg_conn.execute(
            f"UPDATE loom.memory_revisions SET row = NULL {at}", org, ns, first["version"]
        )
    r = await call(
        "memory.redact",
        {"memory_id": first["memory_id"], "version": first["version"], "reason": "leak"},
    )
    assert r.status_code == 200 and r.json()["redacted"] is True, r.text
    marked = await pg_conn.fetchrow(
        "SELECT redacted_at IS NOT NULL AS redacted, redaction_reason, "
        f"coalesce(row->>'value', '') AS value FROM loom.memory_revisions {at}",
        org,
        ns,
        first["version"],
    )
    assert marked["redacted"] and marked["redaction_reason"].startswith("leak")
    assert "hunter2" not in marked["value"]


async def test_a_redact_scrubs_the_postgres_journal_and_the_clickhouse_history(
    call: Any, pg_conn: Any, org: str, ch_client: Any
) -> None:
    ns = f"pg-{uuid.uuid4().hex[:8]}"
    first = (await call("memory.set", _set(ns, "k", "the token is hunter2"))).json()
    assert (await call("memory.set", _set(ns, "k", "the token was rotated"))).status_code == 200
    r = await call(
        "memory.redact",
        {"memory_id": first["memory_id"], "version": first["version"], "reason": "leak"},
    )
    assert r.status_code == 200, r.text
    assert r.json()["redacted"] is True, r.json()
    stored = await pg_conn.fetch(
        "SELECT version, row->>'value' AS value FROM loom.memory_revisions "
        "WHERE org = $1 AND namespace = $2 ORDER BY seq",
        org,
        ns,
    )
    assert [(x["version"], "hunter2" in (x["value"] or "")) for x in stored] == [
        (first["version"], False),
        (stored[1]["version"], False),
    ]
    head = await pg_conn.fetchval(
        "SELECT row->>'value' FROM loom.memory_current WHERE org = $1 AND namespace = $2",
        org,
        ns,
    )
    assert "rotated" in head
    history = ch_client.query(
        "SELECT value FROM loom.memory_versions WHERE org = {o:String} AND namespace = {n:String}",
        settings=_SEQUENTIAL,
        parameters={"o": org, "n": ns},
    ).result_rows
    assert history and not any("hunter2" in str(v) for (v,) in history)


async def test_a_clear_tombstones_the_postgres_heads(call: Any, pg_conn: Any, org: str) -> None:
    ns = f"pg-{uuid.uuid4().hex[:8]}"
    for i in range(3):
        assert (await call("memory.set", _set(ns, f"k{i}", f"cleared fact {i}"))).status_code == 200
    r = await call("memory.clear", {"namespace": ns, "agent": "a", "confirm_subject": "a"})
    assert r.status_code == 200, r.text
    live = await pg_conn.fetchval(
        "SELECT count(*) FROM loom.memory_current WHERE org = $1 AND namespace = $2 "
        "AND row->>'tombstoned_at' IS NULL",
        org,
        ns,
    )
    assert live == 0
    got = await call("memory.get", {"namespace": ns, "agent": "a", "memory_key": "k0"})
    assert got.status_code in (200, 404), got.text
    assert "cleared fact" not in got.text


async def test_a_user_erasure_removes_that_users_rows_only(
    call: Any, pg_conn: Any, org: str
) -> None:
    ns = f"pg-{uuid.uuid4().hex[:8]}"
    user = f"u-{uuid.uuid4().hex[:6]}"
    for who in (user, "someone-else"):
        r = await call("memory.set", _set(ns, "k", f"a fact about {who}", user_id=who))
        assert r.status_code == 200, r.text
    await _fold_some_usage(org, ns)
    # Deleted and set again, the user's key takes a new id; the first id keeps its counters.
    key = {"namespace": ns, "agent": "a", "memory_key": "k", "user_id": user}
    r = await call("memory.delete", key)
    assert r.status_code == 200, r.text
    r = await call("memory.set", _set(ns, "k", f"a new fact about {user}", user_id=user))
    assert r.status_code == 200, r.text
    await _fold_some_usage(org, ns)
    assert await pg_conn.fetchval(_COUNTER_ROWS_SQL, org, ns) == 3
    r = await call(
        "erasure.request", {"scope_type": "user_id", "scope_value": user, "requester": "t"}
    )
    assert r.status_code == 200, r.text
    assert r.json()["status"] == "completed", r.json()
    for table in ("loom.memory_current", "loom.memory_revisions"):
        users = await pg_conn.fetch(
            f"SELECT user_id FROM {table} WHERE org = $1 AND namespace = $2", org, ns
        )
        assert [u["user_id"] for u in users] == ["someone-else"], table
    # The other user's memory keeps its counters.
    kept = await pg_conn.fetch(
        "SELECT c.user_id FROM loom.memory_usage_counters u JOIN loom.memory_current c "
        "USING (org, namespace, memory_id) WHERE u.org = $1 AND u.namespace = $2",
        org,
        ns,
    )
    assert [k["user_id"] for k in kept] == ["someone-else"]
    assert await pg_conn.fetchval(_COUNTER_ROWS_SQL, org, ns) == 1
    # A fold that raced the erasure can add an erased id's row back after it: the sweep
    # of the id's evidence deletes it.
    await _sweeps_a_raced_counter_row(pg_conn, org, ns)
    assert await pg_conn.fetchval(_COUNTER_ROWS_SQL, org, ns) == 1


async def _sweeps_a_raced_counter_row(pg_conn: Any, org: str, ns: str) -> None:
    """Counter rows for the namespace's erased ids, as a fold that raced the erasure
    leaves them, then the evidence sweep past their hours."""
    from server.core import pg
    from server.memory.store import pg_memory
    from server.settings import settings

    erased = await pg_conn.fetch(
        "SELECT memory_id FROM loom.erased_memories WHERE org = $1 AND namespace = $2", org, ns
    )
    assert erased
    await pg_conn.executemany(
        "INSERT INTO loom.memory_usage_counters VALUES ($1, $2, $3, 2, 3, NULL)",
        [(org, ns, e["memory_id"]) for e in erased],
    )
    await pg_conn.execute(
        "UPDATE loom.erased_memories SET erased_at = now() - make_interval(hours => $3 + 1) "
        "WHERE org = $1 AND namespace = $2",
        org,
        ns,
        settings.pg_erasure_evidence_hours,
    )
    try:
        await pg_memory.sweep_erasure_evidence(10_000)
    finally:
        await pg.close_pool()


async def test_the_usage_fold_keeps_its_counters_beside_the_postgres_heads(
    call: Any, pg_conn: Any, org: str
) -> None:
    """The fold raises a memory's counters in their own row and leaves its head's row as
    the commit wrote it; every head read serves them, and a revision carries them."""
    from server.core import pg
    from server.memory.store import pg_memory

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    row = (await call("memory.set", _set(ns, "k", "a fact that gets recalled"))).json()
    head_sql = (
        "SELECT xmin::text AS xmin, row FROM loom.memory_current WHERE org = $1 AND namespace = $2"
    )
    written = await pg_conn.fetchrow(head_sql, org, ns)
    recalled = datetime(2026, 1, 2, 3, 4, 5)
    key = (org, ns, "a", "-", "-", "k")
    counter_tuple_sql = (
        "SELECT xmin::text, xmax::text FROM loom.memory_usage_counters "
        "WHERE org = $1 AND namespace = $2"
    )
    try:
        # Targets no higher than the defaults create no counter row.
        await pg_memory.fold_usage([(org, ns, row["memory_id"], 1, 0, None)])
        assert await pg_conn.fetchval(_COUNTER_ROWS_SQL, org, ns) == 0
        await pg_memory.fold_usage([(org, ns, row["memory_id"], 2, 5, recalled)])
        raised = await pg_conn.fetchrow(counter_tuple_sql, org, ns)
        # The same targets again, then lower ones: neither updates nor locks the row.
        await pg_memory.fold_usage([(org, ns, row["memory_id"], 2, 5, recalled)])
        await pg_memory.fold_usage([(org, ns, row["memory_id"], 1, 3, None)])
        head = (await pg_memory.heads_by_keys([key]))[key]
    finally:
        await pg.close_pool()
    assert await pg_conn.fetchrow(counter_tuple_sql, org, ns) == raised
    assert await pg_conn.fetchrow(head_sql, org, ns) == written  # no new tuple of the head
    counters = await pg_conn.fetchrow(
        "SELECT evidence_count, recall_count, last_recalled_at FROM loom.memory_usage_counters "
        "WHERE org = $1 AND namespace = $2",
        org,
        ns,
    )
    assert tuple(counters) == (2, 5, recalled)
    assert (head["evidence_count"], head["recall_count"], head["last_recalled_at"]) == (
        2,
        5,
        recalled,
    )
    get = {"namespace": ns, "agent": "a", "memory_key": "k"}
    got = (await call("memory.get", get)).json()
    assert (got["recall_count"], got["last_recalled_at"]) == (5, recalled.isoformat()), got
    # A revision is built from the head as a read serves it, its counters included.
    revised = await call("memory.set", _set(ns, "k", "a revised fact that gets recalled"))
    assert revised.status_code == 200, revised.text
    stored = await pg_conn.fetchval(
        "SELECT row FROM loom.memory_current WHERE org = $1 AND namespace = $2", org, ns
    )
    assert (stored["evidence_count"], stored["recall_count"]) == (2, 5)
    # A fold for a memory with no live head raises nothing.
    deleted = await call("memory.delete", get)
    assert deleted.status_code == 200, deleted.text
    try:
        await pg_memory.fold_usage([(org, ns, row["memory_id"], 9, 9, None)])
    finally:
        await pg.close_pool()
    assert (
        await pg_conn.fetchval(
            "SELECT recall_count FROM loom.memory_usage_counters WHERE org = $1 AND namespace = $2",
            org,
            ns,
        )
        == 5
    )


async def test_a_decided_proposal_keeps_the_counters_folded_onto_it(
    call: Any, pg_conn: Any, org: str, mint_test_token: Any
) -> None:
    """Accepting a proposal builds its new version from the head as a read serves it:
    the counters the fold raised while it was pending stay on the accepted revision."""
    from server.core import pg
    from server.memory.store import pg_memory

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    wrote = await call("memory.set", _set(ns, "k", "a proposed fact", proposed=True))
    assert wrote.status_code == 200, wrote.text
    row = wrote.json()
    recalled = datetime(2026, 1, 2, 3, 4, 5)
    try:
        await pg_memory.fold_usage([(org, ns, row["memory_id"], 2, 5, recalled)])
    finally:
        await pg.close_pool()
    reviewer = mint_test_token(
        org=org, roles=["admin"], subject="reviewer", is_service_account=False
    )
    decided = await call(
        "memory.proposal_decide",
        {
            "namespace": ns,
            "memory_keys": ["k"],
            "decision": "accept",
            "approved_sha256": {"k": row["content_sha256"]},
        },
        Authorization=f"Bearer {reviewer}",
    )
    assert decided.status_code == 200 and decided.json()["decided"] == 1, decided.text
    head = await pg_conn.fetchrow(
        "SELECT version, row FROM loom.memory_current WHERE org = $1 AND namespace = $2", org, ns
    )
    assert head["version"] > row["version"]
    stored = head["row"]
    assert (stored["evidence_count"], stored["recall_count"], stored["last_recalled_at"]) == (
        2,
        5,
        recalled.isoformat(),
    )


async def _fold_some_usage(org: str, ns: str) -> None:
    """Counters for every live head of the namespace, as the usage fold keeps them."""
    from server.core import pg
    from server.memory.store import pg_memory

    try:
        heads = await pg_memory.live_heads_in(org, ns)
        await pg_memory.fold_usage([(org, ns, h["memory_id"], 2, 3, None) for h in heads])
    finally:
        await pg.close_pool()


async def test_a_namespace_erasure_leaves_no_postgres_rows(
    call: Any, pg_conn: Any, org: str
) -> None:
    ns = f"pg-{uuid.uuid4().hex[:8]}"
    for i in range(3):
        assert (
            await call("memory.set", _set(ns, f"k{i}", f"fact {i} to erase"))
        ).status_code == 200
    await _fold_some_usage(org, ns)
    r = await call(
        "erasure.request", {"scope_type": "namespace", "scope_value": ns, "requester": "t"}
    )
    assert r.status_code == 200, r.text
    out = r.json()
    assert out["status"] == "completed", out
    steps = {s["step"]: s for s in out["steps"]}
    assert steps["pg_memory.delete"]["rows_affected"] >= 6  # 3 heads + 3 revisions
    for table in (
        "loom.memory_current",
        "loom.memory_revisions",
        "loom.memory_deliveries",
        "loom.memory_usage_counters",
    ):
        assert (
            await pg_conn.fetchval(
                f"SELECT count(*) FROM {table} WHERE org = $1 AND namespace = $2", org, ns
            )
            == 0
        ), table


# The tables no build writes yet whose rows an erasure deletes with its memories.
_FOLLOWERS = ("loom.memory_journal", "loom.memory_vector_stage", "loom.memory_redactions")


async def _seed_followers(pg_conn: Any, org: str, ns: str) -> None:
    """For each revision of (org, ns): a journal row in this hour's partition, staged
    vectors and a redaction row, as their writers will leave them."""
    from server.core import pg
    from server.memory.store import pg_journal

    hour = datetime.now(UTC).replace(minute=0, second=0, microsecond=0)
    try:
        assert await pg_journal.add_partition(hour)
    finally:
        await pg.close_pool()
    revisions = "FROM loom.memory_revisions WHERE org = $1 AND namespace = $2"
    await pg_conn.execute(
        "INSERT INTO loom.memory_journal (org, namespace, seq, committed_at, user_id, agent, "
        "session_id, memory_key, memory_id, version, content_sha256, actor, source_class, "
        "payload) SELECT org, namespace, seq, $3, user_id, agent, session_id, memory_key, "
        "memory_id, version, content_sha256, actor, source_class, "
        f"jsonb_build_object('row', row, 'audit', audit) {revisions}",
        org,
        ns,
        hour,
    )
    await pg_conn.execute(
        "INSERT INTO loom.memory_vector_stage (org, namespace, agent, user_id, session_id, "
        "memory_id, version, content_sha256, embedding_model, embedding, key_embedding) "
        "SELECT org, namespace, agent, user_id, session_id, memory_id, version, "
        f"content_sha256, 'fake-ngram-1024', '\\x00'::bytea, '\\x00'::bytea {revisions}",
        org,
        ns,
    )
    await pg_conn.execute(
        "INSERT INTO loom.memory_redactions (org, memory_id, version, namespace, agent, "
        "user_id, session_id, reason) SELECT org, memory_id, version, namespace, agent, "
        f"user_id, session_id, 'leak' {revisions}",
        org,
        ns,
    )


async def _follower_users(pg_conn: Any, org: str, ns: str) -> dict[str, list[str]]:
    """Per table of `_FOLLOWERS`, the user of each of its rows in (org, ns)."""
    out = {}
    for table in _FOLLOWERS:
        rows = await pg_conn.fetch(
            f"SELECT user_id FROM {table} WHERE org = $1 AND namespace = $2 ORDER BY user_id",
            org,
            ns,
        )
        out[table] = [r["user_id"] for r in rows]
    return out


async def _residue(org: str, scope_type: str, scope_value: str) -> dict[str, int]:
    """The residue census's counts of `_FOLLOWERS` in the scope."""
    from server.core import pg
    from server.erasure.store import steps_pg

    try:
        counts = await steps_pg.pg_residue(org, scope_type, scope_value)
    finally:
        await pg.close_pool()
    return {t: counts["pg:" + t] for t in _FOLLOWERS}


async def test_a_user_erasure_deletes_that_users_journal_staged_and_redaction_rows(
    call: Any, pg_conn: Any, org: str
) -> None:
    """In every namespace of the org, the user's rows alone; the saga completes only once
    the residue census counts none of them."""
    ns, other_ns = (f"pg-{uuid.uuid4().hex[:8]}" for _ in range(2))
    user = f"u-{uuid.uuid4().hex[:6]}"
    for namespace, who in ((ns, user), (ns, "someone-else"), (other_ns, user)):
        r = await call("memory.set", _set(namespace, "k", f"a fact about {who}", user_id=who))
        assert r.status_code == 200, r.text
    for namespace in (ns, other_ns):
        await _seed_followers(pg_conn, org, namespace)
    assert await _follower_users(pg_conn, org, ns) == dict.fromkeys(
        _FOLLOWERS, sorted([user, "someone-else"])
    )
    assert await _residue(org, "user_id", user) == dict.fromkeys(_FOLLOWERS, 2)
    r = await call(
        "erasure.request", {"scope_type": "user_id", "scope_value": user, "requester": "t"}
    )
    assert r.status_code == 200, r.text
    assert r.json()["status"] == "completed", r.json()
    assert await _residue(org, "user_id", user) == dict.fromkeys(_FOLLOWERS, 0)
    assert await _follower_users(pg_conn, org, ns) == dict.fromkeys(_FOLLOWERS, ["someone-else"])
    assert await _follower_users(pg_conn, org, other_ns) == dict.fromkeys(_FOLLOWERS, [])


async def test_a_namespace_erasure_deletes_its_journal_staged_and_redaction_rows(
    call: Any, pg_conn: Any, org: str
) -> None:
    ns, other_ns = (f"pg-{uuid.uuid4().hex[:8]}" for _ in range(2))
    for namespace in (ns, other_ns):
        for i in range(2):
            r = await call("memory.set", _set(namespace, f"k{i}", f"fact {i} in {namespace}"))
            assert r.status_code == 200, r.text
        await _seed_followers(pg_conn, org, namespace)
    assert await _residue(org, "namespace", ns) == dict.fromkeys(_FOLLOWERS, 2)
    r = await call(
        "erasure.request", {"scope_type": "namespace", "scope_value": ns, "requester": "t"}
    )
    assert r.status_code == 200, r.text
    out = r.json()
    assert out["status"] == "completed", out
    steps = {s["step"]: s for s in out["steps"]}
    # 2 heads, 2 revisions and each revision's journal row, staged vectors and redaction row
    assert steps["pg_memory.delete"]["rows_affected"] >= 10
    assert await _residue(org, "namespace", ns) == dict.fromkeys(_FOLLOWERS, 0)
    assert await _follower_users(pg_conn, org, ns) == dict.fromkeys(_FOLLOWERS, [])
    assert await _follower_users(pg_conn, org, other_ns) == dict.fromkeys(_FOLLOWERS, ["-", "-"])


async def test_a_redact_scrubs_the_journal_rows_and_drops_the_versions_staged_vectors(
    call: Any, pg_conn: Any, org: str
) -> None:
    """The redacted version's journal payload is scrubbed and its staged vectors deleted;
    the later version and another key keep theirs."""
    ns = f"pg-{uuid.uuid4().hex[:8]}"
    first = (await call("memory.set", _set(ns, "k", "the token is hunter2"))).json()
    second = (await call("memory.set", _set(ns, "k", "the token was rotated"))).json()
    other = (await call("memory.set", _set(ns, "k2", "an unrelated fact"))).json()
    await _seed_followers(pg_conn, org, ns)
    r = await call(
        "memory.redact",
        {"memory_id": first["memory_id"], "version": first["version"], "reason": "leak"},
    )
    assert r.status_code == 200 and r.json()["redacted"] is True, r.text
    journal = await pg_conn.fetch(
        "SELECT memory_key, version, payload->'row'->>'value' AS value, "
        "payload->'row'->>'redacted_at' IS NOT NULL AS redacted, "
        "payload->'row'->>'redaction_reason' AS reason "
        "FROM loom.memory_journal WHERE org = $1 AND namespace = $2 ORDER BY seq",
        org,
        ns,
    )
    assert [(j["memory_key"], j["version"], j["redacted"]) for j in journal] == [
        ("k", first["version"], True),
        ("k", second["version"], False),
        ("k2", other["version"], False),
    ]
    assert "hunter2" not in journal[0]["value"] and journal[0]["reason"].startswith("leak")
    assert [json.loads(j["value"]) for j in journal[1:]] == [
        "the token was rotated",
        "an unrelated fact",
    ]
    staged = await pg_conn.fetch(
        "SELECT memory_id, version FROM loom.memory_vector_stage "
        "WHERE org = $1 AND namespace = $2 ORDER BY version",
        org,
        ns,
    )
    assert sorted((str(s["memory_id"]), s["version"]) for s in staged) == sorted(
        [(second["memory_id"], second["version"]), (other["memory_id"], other["version"])]
    )


async def test_concurrent_boots_apply_each_migration_once(
    pg_conn: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Three boots migrating one empty database at once: the advisory lock serializes
    them, the first applies every file and the others find nothing pending."""
    from urllib.parse import urlsplit, urlunsplit

    from server.core.schema import pg_migrate
    from server.settings import settings

    name = f"loom_migrate_{uuid.uuid4().hex[:8]}"
    await pg_conn.execute(f'CREATE DATABASE "{name}"')
    try:
        dsn = urlsplit(os.environ["LOOM_PG_DSN"])
        monkeypatch.setattr(settings, "pg_dsn", urlunsplit(dsn._replace(path=f"/{name}")))
        applied = await asyncio.gather(*(pg_migrate.migrate() for _ in range(3)))
        files = [f.name for f in pg_migrate.migration_files()]
        assert sorted(applied, key=len) == [[], [], files]
    finally:
        await pg_conn.execute(f'DROP DATABASE "{name}" WITH (FORCE)')


async def test_a_request_whose_key_a_retry_took_over_cannot_commit_under_it(
    call: Any, pg_conn: Any, org: str
) -> None:
    """The key's row moved to the retry's token: the first request's commit is refused
    (503 IDEMPOTENT_TAKEN_OVER) and nothing of it lands."""
    from server.core import pg
    from server.memory.store import pg_memory

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    assert (await call("memory.set", _set(ns, "k", "the first answer"))).status_code == 200
    row = await _head_row(pg_conn, org, ns)
    row["version"] = int(row["version"]) + 1
    key = uuid.uuid4().hex
    await pg_conn.execute(
        "INSERT INTO loom.idempotency (org, key_hash, subject, operation, request_digest, "
        "state, lease_token, lease_until, expires_at) VALUES ($1, $2, 's', 'memory.set', 'h', "
        "'running', 2, "
        "now() + interval '1 minute', now() + interval '1 day')",
        org,
        key,
    )
    try:
        with pytest.raises(pg_memory.IdempotencyFenced) as e:
            await pg_memory.commit_versions(
                [row], [{}], writer="human:test", rules={}, idempotency=(org, key, 1)
            )
    finally:
        await pg.close_pool()
    assert e.value.status_code == 503 and e.value.code == "IDEMPOTENT_TAKEN_OVER"
    assert (
        await pg_conn.fetchval(
            "SELECT count(*) FROM loom.memory_revisions WHERE org = $1 AND namespace = $2", org, ns
        )
        == 1
    )


async def _blocked_by(watcher: Any, pid: int) -> int:
    """A backend waiting on a lock `pid` holds (0 for none). `watcher` may be the holder:
    the snapshot is cleared first, as pg_stat_activity is read once per transaction."""
    await watcher.execute("SELECT pg_stat_clear_snapshot()")
    blocked = await watcher.fetchval(
        "SELECT pid FROM pg_stat_activity WHERE $1 = ANY(pg_blocking_pids(pid))", pid
    )
    return int(blocked or 0)


async def _on_a_refusal_lock(watcher: Any, pid: int) -> int:
    """A backend waiting on an advisory lock, a refusal lock, that `pid` holds (0 for
    none)."""
    await watcher.execute("SELECT pg_stat_clear_snapshot()")
    blocked = await watcher.fetchval(
        "SELECT pid FROM pg_locks WHERE locktype = 'advisory' AND NOT granted "
        "AND $1 = ANY(pg_blocking_pids(pid))",
        pid,
    )
    return int(blocked or 0)


async def _commit(row: dict[str, Any], admission: Admission | None = None) -> Committed:
    from server.memory.store import pg_memory
    from server.memory.store.pg_publish import audit_row_for

    audits = [audit_row_for(row, request_id="", writer="")]
    return await pg_memory.commit_versions(
        [row], audits, writer="human:test", rules={}, admission=admission
    )


class Holding(NamedTuple):
    watcher: Any
    tx: Any
    tasks: list[asyncio.Task[Any]]


@pytest.fixture
async def holding(
    pg_conn: Any, pg_authority: str, monkeypatch: pytest.MonkeyPatch
) -> AsyncIterator[Holding]:
    """An open transaction on `pg_conn` for the test to take locks in, a watcher
    connection for `_blocked_by`, and a list for the tasks that queue behind them. A
    commit waits up to 60 s for a lock; all of it is rolled back and cleaned up at
    teardown."""
    import asyncpg

    from server.core import pg
    from server.settings import settings

    monkeypatch.setattr(settings, "pg_commit_lock_timeout_ms", 60_000)
    watcher = await asyncpg.connect(pg_authority)
    tx = pg_conn.transaction()
    await tx.start()
    tasks: list[asyncio.Task[Any]] = []
    try:
        yield Holding(watcher, tx, tasks)
    finally:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        if pg_conn.is_in_transaction():
            await tx.rollback()
        await watcher.close()
        await pg.close_pool()


@pytest.mark.usefixtures("process_ch")
async def test_a_commit_checks_refusals_before_its_namespace_lock_and_a_forget_waits_for_it(
    call: Any, pg_conn: Any, org: str, holding: Holding
) -> None:
    """A commit blocked on its namespace's generation row has already read the refusals
    and the erasure evidence; a memory.delete of the same value waits for that commit,
    and a later commit of the value is refused."""
    from server.core.errors import ValidationError
    from server.memory.store import rows

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    assert (await call("memory.set", _set(ns, "k", "the gate code is 2468"))).status_code == 200
    head = await _head_row(pg_conn, org, ns)
    # A new key of the same value, so the commit does not move the head the delete read.
    copy = {**head, "memory_key": "copy", "memory_id": str(uuid.uuid4())}
    await pg_conn.execute(
        "SELECT 1 FROM loom.scope_generations WHERE org = $1 AND scope = $2 FOR UPDATE",
        org,
        ns,
    )
    holding.tasks.append(asyncio.create_task(_commit({**copy, "version": rows.next_version()})))
    writer = await eventually(
        lambda: _blocked_by(holding.watcher, pg_conn.get_server_pid()),
        description="the commit waits for the namespace's generation row",
    )
    read = await holding.watcher.fetchval(
        "SELECT count(DISTINCT relation) FROM pg_locks WHERE pid = $1 AND granted "
        "AND relation IN ('loom.memory_refusals'::regclass, 'loom.erased_memories'::regclass)",
        writer,
    )
    assert read == 2, "refusals and erasure evidence are read before the generation lock"
    delete = {"namespace": ns, "agent": "a", "memory_key": "k"}
    deleted = asyncio.create_task(call("memory.delete", delete))
    holding.tasks.append(deleted)
    await eventually(
        lambda: _blocked_by(holding.watcher, writer), description="the delete waits for the commit"
    )
    await holding.tx.rollback()
    await asyncio.wait_for(asyncio.gather(*holding.tasks), timeout=30)
    assert deleted.result().status_code == 200, deleted.result().text
    with pytest.raises(ValidationError) as refused:
        await _commit({**copy, "version": rows.next_version()})
    assert refused.value.extra["reason"] == "forgotten"


async def _unqueued[T](holding: Holding, pid: int, work: Awaitable[T]) -> T:
    """`work`'s answer, checked while it runs: no backend ever waits on a lock `pid`
    holds, as a write queued behind the holder would."""
    task = asyncio.ensure_future(work)
    holding.tasks.append(task)
    while not task.done():
        assert await _blocked_by(holding.watcher, pid) == 0, "a write queued behind the holder"
        await asyncio.sleep(0.01)
    return await task


def _copy(head: dict[str, Any], org: str, ns: str) -> dict[str, Any]:
    """A new memory of `head`'s value, in `org`'s namespace `ns`."""
    from server.memory.store import rows

    return {
        **head,
        "org": org,
        "namespace": ns,
        "memory_key": uuid.uuid4().hex,
        "memory_id": str(uuid.uuid4()),
        "version": rows.next_version(),
    }


@pytest.mark.usefixtures("process_ch")
async def test_a_commit_an_erasure_holds_back_answers_at_once_and_its_retry_is_refused(
    call: Any, pg_conn: Any, org: str, holding: Holding
) -> None:
    """A commit does not queue behind an erasure holding its namespace's refusal lock: it
    answers a retryable 503 at once, and its retry after the erasure answers 404."""
    from server.memory.store import pg_memory, refusals, rows

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    assert (await call("memory.set", _set(ns, "k", "the safe opens at 7"))).status_code == 200
    head = await _head_row(pg_conn, org, ns)
    await refusals.lock_erasure(pg_conn, org)
    await refusals.lock_namespaces(pg_conn, org, [ns])
    await pg_conn.execute(
        "INSERT INTO loom.erased_memories (org, namespace, memory_id) VALUES ($1, $2, $3)",
        org,
        ns,
        uuid.UUID(str(head["memory_id"])),
    )
    with pytest.raises(refusals.RefusalLocked) as refused:
        await _unqueued(
            holding, pg_conn.get_server_pid(), _commit({**head, "version": rows.next_version()})
        )
    assert refused.value.status_code == 503 and refused.value.code == "POSTGRES_UNAVAILABLE"
    await holding.tx.commit()
    with pytest.raises(pg_memory.MemoryErased):
        await _commit({**head, "version": rows.next_version()})


@pytest.mark.usefixtures("process_ch")
async def test_a_commit_waits_for_a_forget_holding_its_user_lock(
    call: Any, pg_conn: Any, org: str, holding: Holding
) -> None:
    """A forget shares the namespace's refusal lock and takes the user's exclusively: a
    commit waits for it, then reads what it wrote, and the forgotten value is refused."""
    from server.core.errors import ValidationError
    from server.memory.store import refusals, rows

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    assert (await call("memory.set", _set(ns, "k", "the safe opens at 7"))).status_code == 200
    head = await _head_row(pg_conn, org, ns)
    await refusals.lock_postgres(pg_conn, [head], forgetting=True)
    await refusals.record_postgres(pg_conn, [head])
    commit = asyncio.create_task(_commit({**head, "version": rows.next_version()}))
    holding.tasks.append(commit)
    await eventually(
        lambda: _blocked_by(holding.watcher, pg_conn.get_server_pid()),
        description="the commit waits for the forget",
    )
    await holding.tx.commit()
    with pytest.raises(ValidationError) as refused:
        await asyncio.wait_for(commit, timeout=30)
    assert refused.value.extra["reason"] == "forgotten"


@pytest.mark.usefixtures("process_ch")
async def test_a_user_erasure_page_refuses_its_users_and_its_cuts_writes_and_no_other(
    call: Any, pg_conn: Any, org: str, holding: Holding
) -> None:
    """A user erasure page holds its user's erasure lock and its cut's namespaces: a write
    of the user to any namespace, and another user's write to a namespace of the cut,
    answer 503 at once instead of holding a pooled connection; another user's write to
    another namespace of the organization lands, and the refused writes land once the
    page ends."""
    from server.memory.store import refusals

    cut, elsewhere = (f"pg-{uuid.uuid4().hex[:8]}" for _ in range(2))
    assert (await call("memory.set", _set(cut, "k", "a fact", user_id="u"))).status_code == 200
    await refusals.lock_erasure(pg_conn, org, "u")
    await refusals.lock_namespaces(pg_conn, org, [cut])
    landed = await call("memory.set", _set(elsewhere, "k", "another fact", user_id="v"))
    assert landed.status_code == 200, landed.text
    held_back = [
        _set(elsewhere, "k2", "the user's fact", user_id="u"),
        _set(cut, "k2", "a fact of the cut", user_id="v"),
    ]
    for payload in held_back:
        write = call("memory.set", payload)
        refused = await _unqueued(holding, pg_conn.get_server_pid(), write)
        assert refused.status_code == 503, refused.text
        assert refused.json()["detail"]["code"] == "POSTGRES_UNAVAILABLE"
    await holding.tx.rollback()
    for payload in held_back:
        landed = await call("memory.set", payload)
        assert landed.status_code == 200, landed.text


@pytest.mark.usefixtures("process_ch")
async def test_a_delivery_pass_releases_an_erased_namespaces_claims_and_publishes_the_rest(
    call: Any, pg_conn: Any, org: str, holding: Holding
) -> None:
    from server.memory.app import pg_delivery
    from server.memory.store import pg_memory, refusals
    from server.memory.store.pg_publish import audit_row_for

    source, erased, kept = (f"pg-{uuid.uuid4().hex[:8]}" for _ in range(3))
    assert (await call("memory.set", _set(source, "k", "a fact"))).status_code == 200
    head = await _head_row(pg_conn, org, source)
    for ns in (erased, erased, kept):
        row = _copy(head, org, ns)
        audits = [audit_row_for(row, request_id="", writer="")]
        await pg_memory.commit_versions(
            [row], audits, writer="human:test", rules={}, publisher_lease=False
        )
    await refusals.lock_erasure(pg_conn, org)
    await refusals.lock_namespaces(pg_conn, org, [erased])
    held_back = await pg_memory.claim_due(10, scope=(org, erased), refused=[])
    published = await pg_memory.claim_due(10, scope=(org, kept), refused=[])
    assert (len(held_back), len(published)) == (2, 1)
    assert await pg_delivery.publish_claims(held_back + published, worker=False, refused=[]) == (
        1,
        0,
    )
    deliveries = await holding.watcher.fetch(
        "SELECT namespace, settled, held, attempts FROM loom.memory_deliveries "
        "WHERE org = $1 AND namespace = ANY($2::text[]) ORDER BY namespace",
        org,
        [erased, kept],
    )
    by_ns = {
        ns: [tuple(r)[1:] for r in deliveries if r["namespace"] == ns] for ns in (erased, kept)
    }
    assert by_ns[erased] == [(False, False, 0), (False, False, 0)]
    assert [settled for settled, _, _ in by_ns[kept]] == [True]


@pytest.mark.usefixtures("process_ch")
async def test_a_delivery_pass_counts_no_attempt_while_a_user_erasure_is_unfinished(
    call: Any, pg_conn: Any, org: str
) -> None:
    """An unfinished user erasure may reach every namespace of its organization, so it
    refuses the worker's send of another user's revision; with ClickHouse up, the pass
    releases the claim uncounted, and publishes it once the erasure ends."""
    from server.memory.app import pg_delivery
    from server.memory.store import pg_memory
    from server.memory.store.pg_publish import audit_row_for

    source, ns = (f"pg-{uuid.uuid4().hex[:8]}" for _ in range(2))
    assert (await call("memory.set", _set(source, "k", "a fact"))).status_code == 200
    row = _copy(await _head_row(pg_conn, org, source), org, ns)
    audits = [audit_row_for(row, request_id="", writer="")]
    await pg_memory.commit_versions(
        [row], audits, writer="human:test", rules={}, publisher_lease=False
    )
    erasure = uuid.uuid4()
    await pg_conn.execute(
        "INSERT INTO loom.erasure_ledger (org, id, scope_type, scope_value, requested_at) "
        "VALUES ($1, $2, 'user_id', 'u', now())",
        org,
        erasure,
    )
    delivery = (
        "SELECT settled, held, attempts FROM loom.memory_deliveries "
        "WHERE org = $1 AND namespace = $2"
    )
    claims = await pg_memory.claim_due(10, scope=(org, ns), refused=[])
    assert len(claims) == 1
    assert await pg_delivery.publish_claims(claims, refused=[], worker=True) == (0, 0)
    assert [tuple(r) for r in await pg_conn.fetch(delivery, org, ns)] == [(False, False, 0)]
    await pg_conn.execute(
        "UPDATE loom.erasure_ledger SET completed_at = now() WHERE org = $1 AND id = $2",
        org,
        erasure,
    )
    await pg_conn.execute(
        "UPDATE loom.memory_deliveries SET lease_until = now() - interval '1 second' "
        "WHERE org = $1 AND namespace = $2",
        org,
        ns,
    )
    claims = await pg_memory.claim_due(10, scope=(org, ns), refused=[])
    assert await pg_delivery.publish_claims(claims, refused=[], worker=True) == (1, 0)
    assert [r["settled"] for r in await pg_conn.fetch(delivery, org, ns)] == [True]


@pytest.mark.usefixtures("process_ch")
async def test_a_flush_an_erasure_holds_back_publishes_the_other_organizations_commit(
    call: Any, pg_conn: Any, org: str, ch_client: Any, holding: Holding
) -> None:
    """A user erasure page holding its user's erasure lock refuses the flush's send of the
    user's commit at once: each commit is sent alone, the other organization's lands, and
    the erased user's is handed to the delivery worker."""
    from server.core import pg_lease
    from server.core.ch import get_client
    from server.memory.store import pg_batch, refusals

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    assert (await call("memory.set", _set(ns, "k", "a fact", user_id="u"))).status_code == 200
    await _published(pg_conn, org)
    head = await _head_row(pg_conn, org, ns)
    other = unique_org("pgauth-other")
    erased_row, other_row = _copy(head, org, ns), _copy(head, other, ns)
    held_back, landing = await _commit(erased_row), await _commit(other_row)
    delivery = (
        "SELECT lease_until, lease_until <= now() AS ended, held FROM loom.memory_deliveries "
        "WHERE (org, namespace, seq) = ($1, $2, $3)"
    )
    committed = await holding.watcher.fetchrow(delivery, *held_back.seqs[0])
    await refusals.lock_erasure(pg_conn, org, "u")
    client = get_client()
    done = await asyncio.gather(
        pg_batch.submit(held_back, ch=client),
        pg_batch.submit(landing, ch=client),
        return_exceptions=True,
    )
    assert isinstance(done[0], pg_lease.PublicationPending) and done[1] is None, done
    # A flush answers its writers before it hands over the commits it left.
    await pg_batch.drain(timeout_s=5)
    sent = ch_client.query(
        "SELECT count() FROM loom.memory FINAL WHERE org = {o:String} AND memory_id = {id:UUID}",
        parameters={"o": other, "id": other_row["memory_id"]},
        settings=_SEQUENTIAL,
    ).result_rows[0][0]
    assert sent == 1
    handed = await holding.watcher.fetchrow(delivery, *held_back.seqs[0])
    # A delivery that published every target is deleted.
    assert handed is not None, "the erased commit was published"
    # The hand-over moves the lease's end earlier; a lease that ran out keeps its own.
    assert handed["lease_until"] < committed["lease_until"], "the lease was not handed over"
    assert (handed["ended"], handed["held"]) == (True, False)


@pytest.mark.parametrize("scope", ["namespace", "user"])
@pytest.mark.usefixtures("process_ch")
async def test_an_erasure_waits_on_a_refusal_lock_for_a_commit_then_removes_its_rows(
    call: Any,
    pg_conn: Any,
    org: str,
    scope: str,
    holding: Holding,
) -> None:
    """An erasure step started while a commit waits for its namespace's generation row
    waits for that commit on a refusal lock, then removes what it committed and keeps
    the memory's id, so a later commit of the memory answers 404.
    A namespace erasure takes the namespace's lock exclusively, a user erasure the user's
    erasure lock."""
    from server.erasure.store import steps_pg
    from server.memory.store import pg_memory, rows

    ns, user = f"pg-{uuid.uuid4().hex[:8]}", f"u-{uuid.uuid4().hex[:6]}"
    written = await call("memory.set", _set(ns, "k", "the door code is 1357", user_id=user))
    assert written.status_code == 200, written.text
    head = await _head_row(pg_conn, org, ns)
    await pg_conn.execute(
        "SELECT 1 FROM loom.scope_generations WHERE org = $1 AND scope = $2 FOR UPDATE",
        org,
        ns,
    )
    holding.tasks.append(asyncio.create_task(_commit({**head, "version": rows.next_version()})))
    writer = await eventually(
        lambda: _blocked_by(holding.watcher, pg_conn.get_server_pid()),
        description="the commit waits for the namespace's generation row",
    )
    if scope == "namespace":
        holding.tasks.append(asyncio.create_task(steps_pg._erase_once(org, [ns], None)))
    else:
        holding.tasks.append(asyncio.create_task(steps_pg._erase_once(org, None, user)))
    # The commit holds the key's head, so a commit of the key the server makes after the
    # write may queue on it too; the erasure is the one on a refusal lock.
    await eventually(
        lambda: _on_a_refusal_lock(holding.watcher, writer),
        description="the erasure waits for the commit on a refusal lock",
    )
    await holding.tx.rollback()
    await asyncio.wait_for(asyncio.gather(*holding.tasks), timeout=30)
    assert not await pg_conn.fetchval(
        "SELECT count(*) FROM loom.memory_current WHERE org = $1 AND namespace = $2",
        org,
        ns,
    )
    assert await pg_conn.fetchval(
        "SELECT count(*) FROM loom.erased_memories "
        "WHERE org = $1 AND namespace = $2 AND memory_id = $3",
        org,
        ns,
        uuid.UUID(str(head["memory_id"])),
    )
    with pytest.raises(pg_memory.MemoryErased):
        await _commit({**head, "version": rows.next_version()})


@pytest.mark.usefixtures("process_ch")
async def test_a_user_erasure_page_waits_for_a_commit_in_its_cuts_namespace_and_no_other(
    call: Any, pg_conn: Any, org: str, holding: Holding
) -> None:
    """A user page takes its cut's namespace locks once it has read its cut: it waits for
    another user's commit in a namespace of the cut, which keeps its row, while a write to
    another namespace of the organization lands."""
    from server.erasure.store import steps_pg

    ns, elsewhere = (f"pg-{uuid.uuid4().hex[:8]}" for _ in range(2))
    user = f"u-{uuid.uuid4().hex[:6]}"
    written = await call("memory.set", _set(ns, "k", "the door code is 1357", user_id=user))
    assert written.status_code == 200, written.text
    head = await _head_row(pg_conn, org, ns)
    await pg_conn.execute(
        "SELECT 1 FROM loom.scope_generations WHERE org = $1 AND scope = $2 FOR UPDATE",
        org,
        ns,
    )
    holding.tasks.append(asyncio.create_task(_commit({**_copy(head, org, ns), "user_id": "v"})))
    writer = await eventually(
        lambda: _blocked_by(holding.watcher, pg_conn.get_server_pid()),
        description="the commit waits for the namespace's generation row",
    )
    holding.tasks.append(asyncio.create_task(steps_pg._erase_once(org, None, user)))
    eraser = await eventually(
        lambda: _blocked_by(holding.watcher, writer), description="the erasure waits for the commit"
    )
    on_a_refusal_lock = await holding.watcher.fetchval(
        "SELECT count(*) FROM pg_locks WHERE pid = $1 AND locktype = 'advisory' AND NOT granted",
        eraser,
    )
    assert on_a_refusal_lock == 1
    landed = await call("memory.set", _set(elsewhere, "k", "another fact", user_id="w"))
    assert landed.status_code == 200, landed.text
    await holding.tx.rollback()
    await asyncio.wait_for(asyncio.gather(*holding.tasks), timeout=30)
    left = await pg_conn.fetch(
        "SELECT user_id FROM loom.memory_current WHERE org = $1 AND namespace = $2", org, ns
    )
    assert [r["user_id"] for r in left] == ["v"]


@pytest.mark.usefixtures("process_ch")
async def test_a_refused_write_of_an_erased_memory_answers_that_it_was_erased(
    call: Any, pg_conn: Any, org: str
) -> None:
    """A write of a memory erased since its read is a 404 (MemoryErased), its value
    refused or not: the erasure check runs before the refusal check."""
    from server.core import pg
    from server.memory.store import pg_memory, refusals, rows

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    assert (await call("memory.set", _set(ns, "k", "the vault opens at 9"))).status_code == 200
    head = await _head_row(pg_conn, org, ns)
    await pg_conn.execute(
        "INSERT INTO loom.erased_memories (org, namespace, memory_id) VALUES ($1, $2, $3)",
        org,
        ns,
        uuid.UUID(str(head["memory_id"])),
    )
    try:
        async with pg.transaction() as conn:
            await refusals.record_postgres(conn, [head])
        with pytest.raises(pg_memory.MemoryErased):
            await _commit({**head, "version": rows.next_version()})
    finally:
        await pg.close_pool()


@pytest.mark.usefixtures("process_ch")
async def test_a_refused_copy_of_a_redacted_source_answers_that_it_was_forgotten(
    call: Any, pg_conn: Any, org: str
) -> None:
    """A copy whose source was redacted after the copy read it, and whose value a
    forget refused, is a 422 `forgotten`: the refusal check runs before the moved-source
    check (HeadMoved)."""
    from server.core import pg
    from server.core.errors import ValidationError
    from server.memory.store import pg_memory, refusals, rows

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    assert (await call("memory.set", _set(ns, "k", "the lift code is 8642"))).status_code == 200
    head = await _head_row(pg_conn, org, ns)
    await pg_conn.execute(
        "UPDATE loom.memory_revisions SET row = row || jsonb_build_object('redacted_at', "
        "'2026-02-01T00:00:00') WHERE org = $1 AND namespace = $2 AND memory_id = $3",
        org,
        ns,
        uuid.UUID(str(head["memory_id"])),
    )
    copy = {**head, "memory_key": "copy", "memory_id": str(uuid.uuid4())}
    source = pg_memory.Admission(sources=[(str(head["memory_id"]), int(head["version"]))])
    try:
        async with pg.transaction() as conn:
            await refusals.record_postgres(conn, [head])
        with pytest.raises(ValidationError) as refused:
            await _commit({**copy, "version": rows.next_version()}, source)
        assert refused.value.extra["reason"] == "forgotten"
    finally:
        await pg.close_pool()


@pytest.mark.usefixtures("process_ch")
async def test_a_summary_repeating_a_row_deleted_since_the_merge_read_leaves_it_unmerged(
    call: Any, pg_conn: Any, org: str
) -> None:
    """A memory.delete of a merged row after the merge read it refuses that row's value.
    A summary that repeats the value is refused before the moved source is found, and
    the merge leaves the cluster unmerged (`forgotten`) instead of failing the call."""
    from server.core import pg
    from server.core.ch import get_client
    from server.embedding import get_embedder
    from server.memory.api.models_admin import MemoryConsolidateInput
    from server.memory.app import consolidate

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    values = {"k1": "the boiler code is 4711", "k2": "the boiler is in the cellar"}
    for key, value in values.items():
        assert (await call("memory.set", _set(ns, key, value))).status_code == 200
    cluster = [await _head_row(pg_conn, org, ns, key) for key in values]
    deleted = await call("memory.delete", {"namespace": ns, "agent": "a", "memory_key": "k1"})
    assert deleted.status_code == 200, deleted.text
    ch = get_client()
    await ch.connect()
    try:
        with pytest.raises(consolidate._Forgotten):
            await consolidate._write_canonical(
                ch,
                MemoryConsolidateInput(org=org, namespace=ns, agent="a"),
                get_embedder(),
                cluster,
                canonical_key="boiler",
                canonical_value="the boiler code is 4711; the boiler is in the cellar",
                now_naive=datetime.now(UTC).replace(tzinfo=None),
                claimed=set(),
            )
    finally:
        await ch.disconnect()
        await pg.close_pool()
    assert not await pg_conn.fetchval(
        "SELECT count(*) FROM loom.memory_current WHERE org = $1 AND namespace = $2 "
        "AND memory_key = 'boiler'",
        org,
        ns,
    )


@pytest.mark.parametrize("ends", ["commit", "rollback", "never"])
async def test_a_settled_head_read_waits_for_the_commit_holding_the_head(
    call: Any, pg_conn: Any, pg_authority: str, org: str, ends: str
) -> None:
    """A commit whose answer was lost may still hold the head's row (on the synchronous
    standby, say): the settled read waits on that row's lock and answers what the commit
    left, or 503 past `pg_commit_lock_timeout_ms`."""
    import asyncpg

    from server.core import pg
    from server.memory.store import pg_memory

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    assert (await call("memory.set", _set(ns, "k", "the head"))).status_code == 200
    key = (org, ns, "a", "-", "-", "k")
    watcher = await asyncpg.connect(pg_authority)
    holder = pg_conn.get_server_pid()
    tx = pg_conn.transaction()
    open_tx = False
    read: asyncio.Task[dict[Any, int]] | None = None

    try:
        await tx.start()
        open_tx = True
        moved = await pg_conn.fetchval(
            "UPDATE loom.memory_current SET version = version + 1 "
            "WHERE org = $1 AND namespace = $2 AND memory_key = 'k' RETURNING version",
            org,
            ns,
        )
        read = asyncio.create_task(pg_memory.settled_head_versions([key]))
        await eventually(
            lambda: _blocked_by(watcher, holder), description="the read waits on the head's lock"
        )
        if ends == "never":
            with pytest.raises(pg.PostgresUnavailableError):
                await asyncio.wait_for(read, timeout=10)
            return
        open_tx = False
        await (tx.commit() if ends == "commit" else tx.rollback())
        heads = await asyncio.wait_for(read, timeout=10)
    finally:
        if open_tx:
            await tx.rollback()
        if read is not None:
            read.cancel()
        await watcher.close()
        await pg.close_pool()
    assert heads[key] == (moved if ends == "commit" else moved - 1)


async def test_the_status_before_a_version_is_read_from_the_authoritys_revisions(
    call: Any, pg_conn: Any, org: str
) -> None:
    """The status of the newest revision below the version, of this key and id, that is not
    `superseded`: an Undo skips its retirement and brings back what the key held before it.
    A revision under another org, key part, id or namespace does not count."""
    from server.core import pg
    from server.memory.store import pg_memory

    ns, elsewhere = f"pg-{uuid.uuid4().hex[:8]}", f"pg-{uuid.uuid4().hex[:8]}"
    for namespace, count in ((ns, 3 + 5), (elsewhere, 1)):
        for n in range(count):
            body = _set(namespace, "k", f"v{n}", user_id="u", session_id="s")
            written = await call("memory.set", body)
            assert written.status_code == 200, written.text
    revisions_sql = (
        "SELECT namespace, seq, memory_id, version FROM loom.memory_revisions "
        "WHERE org = $1 AND namespace = $2 ORDER BY version"
    )
    own = await pg_conn.fetch(revisions_sql, org, ns)
    [elsewhere_revision] = await pg_conn.fetch(revisions_sql, org, elsewhere)
    reviewed, active, retired, *off_key = own
    mid = str(reviewed["memory_id"])
    assert {str(r["memory_id"]) for r in own} == {mid}

    async def rewrite(revision: Any, **fields: str) -> None:
        # user_id and memory_id are columns of the revisions as well as fields of `row`.
        done = await pg_conn.execute(
            "UPDATE loom.memory_revisions SET row = row || $4::jsonb, "
            "user_id = coalesce($5, user_id), memory_id = coalesce($6::uuid, memory_id) "
            "WHERE org = $1 AND namespace = $2 AND seq = $3",
            org,
            revision["namespace"],
            revision["seq"],
            fields,
            fields.get("user_id"),
            fields.get("memory_id"),
        )
        assert done == "UPDATE 1"

    # Each of `off_key` differs from the key or the id in one part and names it in its status,
    # so a leak would be the answer. The other namespace's revision takes this id.
    await rewrite(reviewed, status="conflicted")
    await rewrite(retired, status="superseded")
    other_agent, other_session, other_key, other_user, other_id = off_key
    await rewrite(other_agent, agent="b", status="under another agent")
    await rewrite(other_session, session_id="s2", status="under another session_id")
    await rewrite(other_key, memory_key="k2", status="under another memory_key")
    await rewrite(other_user, user_id="u2", status="under another user_id")
    await rewrite(other_id, memory_id=str(uuid.uuid4()), status="under another memory_id")
    await rewrite(elsewhere_revision, memory_id=mid, status="duplicate")
    # Its memory.set ran after every set in `ns`, so with this id it is the newest revision:
    # a read that ignored the namespace would answer it.
    assert int(elsewhere_revision["version"]) > max(int(r["version"]) for r in own)
    # A copy of `active` under another org, newer than every revision of `org`.
    newest = max(int(r["version"]) for r in [*own, elsewhere_revision]) + 1
    await pg_conn.execute(
        "INSERT INTO loom.memory_revisions (org, namespace, seq, user_id, memory_id, version, "
        "content_sha256, actor, source_class, request_id, committed_at, row, audit) "
        "SELECT $3, namespace, seq, user_id, memory_id, $4, "
        "content_sha256, actor, source_class, request_id, committed_at, "
        "row || jsonb_build_object('org', $3::text, 'version', $4::bigint, "
        "'status', 'under another org'), audit "
        "FROM loom.memory_revisions WHERE org = $1 AND namespace = $2 AND seq = $5",
        org,
        ns,
        unique_org("pgauth-other"),
        newest,
        active["seq"],
    )
    key = (org, ns, "a", "u", "s", "k")
    above = newest + 1
    try:
        assert await pg_memory.status_before(key, mid, above) == "active"
        assert await pg_memory.status_before(key, mid, int(active["version"])) == "conflicted"
        assert await pg_memory.status_before(key, mid, int(reviewed["version"])) == ""
        assert await pg_memory.status_before((org, elsewhere, *key[2:]), mid, above) == "duplicate"
    finally:
        await pg.close_pool()


@pytest.mark.usefixtures("pg_authority", "process_ch")
@pytest.mark.parametrize("change", ["none", "before_read", "before_commit"])
async def test_activation_keeps_reviewed_links_safe_under_postgres(
    call: Any, org: str, monkeypatch: pytest.MonkeyPatch, change: str
) -> None:
    from server.core.datetimes import naive_utc_now_seconds
    from server.core.hashing import sha256_value
    from server.memory.store import conflicts, lifecycle
    from server.memory.store.pg_memory import AdmissionContendedError

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    ids = [(await call("memory.set", _set(ns, key, key))).json()["memory_id"] for key in ("a", "b")]
    for mid, other in (ids, ids[::-1]):
        await lifecycle.write_versions_by_ids(
            org,
            [mid],
            lambda _row, other=other: {"status": "conflicted", "conflict_with": [other]},
            namespace=ns,
            exact=True,
        )
    heads = await lifecycle.heads_by_ids(org, ns, ids, strong=True)
    expected = {mid: heads[mid].content_sha256 for mid in ids}
    changed_value = "Revised"
    changed_hash = sha256_value(changed_value)

    async def replace_peer() -> None:
        await lifecycle.write_versions_by_ids(
            org,
            [ids[1]],
            lambda row: {"value": json.dumps(changed_value), "content_sha256": changed_hash},
            namespace=ns,
            exact=True,
        )

    async def settle() -> Any:
        return await conflicts.settle(
            org,
            namespace=ns,
            retire=[],
            activate=ids,
            audit_note="allow",
            when=naive_utc_now_seconds(),
            expected_sha256=expected,
        )

    if change == "before_read":
        await replace_peer()
        assert await settle() is None
    elif change == "before_commit":
        commit = lifecycle.insert_versions_over_heads

        async def race(*args: Any, **kwargs: Any) -> Any:
            monkeypatch.setattr(lifecycle, "insert_versions_over_heads", commit)
            await replace_peer()
            return await commit(*args, **kwargs)

        monkeypatch.setattr(lifecycle, "insert_versions_over_heads", race)
        with pytest.raises(AdmissionContendedError):
            await settle()
    else:
        assert await settle() == []

    after = await lifecycle.heads_by_ids(org, ns, ids, strong=True)
    for mid, other in (ids, ids[::-1]):
        assert after[mid].status == ("active" if change == "none" else "conflicted")
        assert after[mid].conflict_with == [other]  # kept, as a resolve leaves it
    assert after[ids[1]].content_sha256 == (expected[ids[1]] if change == "none" else changed_hash)


@pytest.mark.usefixtures("pg_authority", "process_ch")
async def test_conflict_backlog_counts_a_published_postgres_head_without_a_vector(
    call: Any, org: str
) -> None:
    from server.core.hashing import hash_text
    from server.identity.domain.read_scope import WHOLE_NAMESPACE
    from server.memory.store import conflicts, lifecycle

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    created = await call("memory.set", {**_set(ns, "private", "Sensitive"), "sensitivity": "high"})
    mid = created.json()["memory_id"]
    assert (
        await lifecycle.write_versions_by_ids(
            org,
            [mid],
            # The origin holds for the value it is stamped with.
            lambda row: {
                "status": "conflicted",
                "capture_origin": "codex",
                "capture_sha256": hash_text(row.content_sha256),
            },
            namespace=ns,
            exact=True,
        )
        == 1
    )

    async def published() -> bool:
        return (await conflicts.count_review(org, ns, scope=WHOLE_NAMESPACE))[0] == 1

    await eventually(published)
    counts = await conflicts.count_conflict_backlog(org, ns, scope=WHOLE_NAMESPACE)
    assert counts["pending_judgement"]["plugin_captured"] == 1
    assert sum(sum(bucket.values()) for bucket in counts.values()) == 1


@pytest.mark.usefixtures("pg_authority", "process_ch")
@pytest.mark.parametrize("relabel_winner", [False, True])
async def test_bulk_write_rechecks_relabelled_guard_under_postgres(
    call: Any, org: str, monkeypatch: Any, relabel_winner: bool
) -> None:
    import server.memory.store as memory_repo
    from server.core.ch import get_client
    from server.identity.domain.read_scope import WHOLE_NAMESPACE
    from server.memory.api.models_conflicts import ConflictsResolveInput
    from server.memory.app import conflicts, conflicts_ops
    from server.memory.store import lifecycle

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    old = (await call("memory.set", _set(ns, "old", "old value"))).json()
    new = (await call("memory.set", _set(ns, "new", "new value"))).json()
    ch = get_client()

    async def head(mid: str) -> Any:
        return await memory_repo.get_by_id(
            mid, org=org, namespace=ns, scope=WHOLE_NAMESPACE, fresh=True, strong=True
        )

    old_row, new_row = await head(old["memory_id"]), await head(new["memory_id"])
    assert old_row is not None and new_row is not None
    await conflicts.mark_peers_conflicted(
        org=org,
        namespace=ns,
        new_memory_id=new["memory_id"],
        peer_ids=[old["memory_id"]],
        expected_sha256=str(new_row.content_sha256),
        peer_sha256={old["memory_id"]: str(old_row.content_sha256)},
    )
    original_heads = lifecycle.heads_by_ids
    relabelled = False
    target = new["memory_id"] if relabel_winner else old["memory_id"]

    async def relabel_before_guard(*args: Any, **kwargs: Any) -> Any:
        nonlocal relabelled
        if not relabelled:
            relabelled = True
            await lifecycle.write_versions_by_ids(
                org,
                [target],
                lambda row: {"sensitivity": "high"},
                namespace=ns,
                ch=ch,
                strong=True,
                exact=True,
            )
        return await original_heads(*args, **kwargs)

    monkeypatch.setattr(lifecycle, "heads_by_ids", relabel_before_guard)
    protected: set[str] = set()
    result = await conflicts_ops._resolve_conflict(
        ConflictsResolveInput(
            org=org,
            namespace=ns,
            memory_id=new["memory_id"],
            peer_id=old["memory_id"],
            decision="revise",
        ),
        expected_sha256={
            new["memory_id"]: str(new_row.content_sha256),
            old["memory_id"]: str(old_row.content_sha256),
        },
        write_fence_protected=protected,
    )
    assert not result.resolved and protected == {target}
    old_after, new_after = await head(old["memory_id"]), await head(new["memory_id"])
    assert old_after is not None and new_after is not None
    assert old_after.tombstoned_at is None and new_after.tombstoned_at is None
    assert old_after.content_sha256 == old_row.content_sha256
    assert new_after.content_sha256 == new_row.content_sha256
    assert old_after.status == new_after.status == "conflicted"


@pytest.mark.usefixtures("pg_authority")
@pytest.mark.parametrize("level", ["high", "medium"])
async def test_the_sweep_relabels_only_the_head_it_scanned(call: Any, org: str, level: str) -> None:
    """The sweep scans ClickHouse, which can lag the authority: a candidate whose head moved
    since its scan, to a version its writer labelled high, is left as that writer wrote it."""
    from server.core import pg
    from server.memory.app import sensitivity_sweep
    from server.memory.store import pg_memory
    from server.memory.store.sensitivity_sweep_sql import SORT_KEY

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    scanned = await call("memory.set", _set(ns, "k", "write to ana@example.com"))
    assert scanned.status_code == 200, scanned.text
    newer = await call("memory.set", _set(ns, "k", "the door code", sensitivity="high"))
    assert newer.status_code == 200, newer.text
    key = (org, ns, "a", "-", "-", "k")
    candidate = sensitivity_sweep.SweepCandidate(
        memory_id=scanned.json()["memory_id"],
        org=org,
        namespace=ns,
        agent="a",
        user_id="-",
        session_id="-",
        memory_key="k",
        level=level,
        shapes=("credential",) if level == "high" else ("email",),
        sort_key=dict(zip(SORT_KEY, key, strict=True)),
        version=scanned.json()["version"],
    )
    assert newer.json()["memory_id"] == scanned.json()["memory_id"]  # moved, not gone
    try:
        result = await sensitivity_sweep.apply([candidate])
        assert (result.relabelled, len(result.left)) == (0, 1) and not result.failed
        head = (await pg_memory.heads_by_keys([key]))[key]
        assert (head["version"], head["sensitivity"]) == (newer.json()["version"], "high")
    finally:
        await pg.close_pool()


@pytest.mark.usefixtures("pg_authority")
async def test_the_sweep_labels_its_key_whatever_other_key_holds_its_id(
    call: Any, pg_conn: Any, ch_client: Any, org: str
) -> None:
    """A namespace restored into itself under another agent holds the id under two keys,
    the copy's head newer: the sweep labels the candidate's own key, whose commit retires
    its vectors, and leaves the copy."""
    from server.core import pg
    from server.core.ch import get_client
    from server.memory.app import sensitivity_sweep
    from server.memory.store import pg_memory, rows
    from server.memory.store.pg_publish import audit_row_for
    from server.memory.store.sensitivity_sweep_sql import SORT_KEY

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    scanned = (await call("memory.set", _set(ns, "k", "the vault password is hunter2"))).json()
    await _published(pg_conn, org)
    head = await _head_row(pg_conn, org, ns)
    assert head["sensitivity"] == ""  # the candidate's level is stated, not detected
    assert _live_sweep_vectors(ch_client, org, ns, "a") >= 1
    copy = {**head, "agent": "b", "version": rows.next_version()}
    key, copy_key = (org, ns, "a", "-", "-", "k"), (org, ns, "b", "-", "-", "k")
    candidate = sensitivity_sweep.SweepCandidate(
        memory_id=scanned["memory_id"],
        org=org,
        namespace=ns,
        agent="a",
        user_id="-",
        session_id="-",
        memory_key="k",
        level="high",
        shapes=("credential",),
        sort_key=dict(zip(SORT_KEY, key, strict=True)),
        version=scanned["version"],
    )
    ch = get_client()
    await ch.connect()
    try:
        await pg_memory.commit_versions(
            [copy], [audit_row_for(copy, request_id="", writer="")], writer="human:test", rules={}
        )
        result = await sensitivity_sweep.apply([candidate], ch=ch)
        heads = await pg_memory.heads_by_keys([key, copy_key])
    finally:
        await ch.disconnect()
        await pg.close_pool()
    assert (result.high, result.left, result.failed) == (1, [], [])
    assert heads[key]["version"] > scanned["version"] and heads[key]["sensitivity"] == "high"
    assert _live_sweep_vectors(ch_client, org, ns, "a") == 0
    assert (heads[copy_key]["version"], heads[copy_key]["sensitivity"]) == (copy["version"], "")


@pytest.mark.usefixtures("pg_authority")
async def test_a_relabel_refused_for_a_head_written_since_its_read_fences_nothing(
    call: Any, pg_conn: Any, ch_client: Any, org: str, monkeypatch: Any
) -> None:
    """A head committed between the sweep's read and its commit, at a version below the
    relabel's, refuses the commit: the candidate is left, with no retire or fence at the
    relabel's version hiding the key's vectors."""
    import server.memory.store as memory_repo
    from server.core import pg
    from server.core.ch import get_client
    from server.memory.app import sensitivity_sweep
    from server.memory.store import pg_memory
    from server.memory.store.pg_publish import audit_row_for
    from server.memory.store.sensitivity_sweep_sql import SORT_KEY

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    scanned = (await call("memory.set", _set(ns, "k", "the vault password is hunter2"))).json()
    await _published(pg_conn, org)
    assert _live_sweep_vectors(ch_client, org, ns, "a") >= 1
    key = (org, ns, "a", "-", "-", "k")
    candidate = sensitivity_sweep.SweepCandidate(
        memory_id=scanned["memory_id"],
        org=org,
        namespace=ns,
        agent="a",
        user_id="-",
        session_id="-",
        memory_key="k",
        level="high",
        shapes=("credential",),
        sort_key=dict(zip(SORT_KEY, key, strict=True)),
        version=scanned["version"],
    )
    insert = memory_repo.insert_versions_over_heads
    relabel: list[int] = []

    async def written_first(rows: Any, read: Any, **kw: Any) -> int:
        relabel.append(int(rows[0]["version"]))
        newer = {**await _head_row(pg_conn, org, ns), "version": relabel[0] - 1}
        await pg_memory.commit_versions(
            [newer], [audit_row_for(newer, request_id="", writer="")], writer="human:test", rules={}
        )
        return await insert(rows, read, **kw)

    monkeypatch.setattr(memory_repo, "insert_versions_over_heads", written_first)
    ch = get_client()
    await ch.connect()
    try:
        result = await sensitivity_sweep.apply([candidate], ch=ch)
    finally:
        await ch.disconnect()
        await pg.close_pool()
    assert (result.relabelled, len(result.left), result.failed) == (0, 1, [])
    assert _live_sweep_vectors(ch_client, org, ns, "a") >= 1
    at_relabel = ch_client.query(
        "SELECT count() FROM loom.memory_embeddings FINAL WHERE org = {o:String} "
        "AND namespace = {n:String} AND memory_key = 'k' AND version = {v:UInt64}",
        settings=_SEQUENTIAL,
        parameters={"o": org, "n": ns, "v": relabel[0]},
    ).result_rows[0][0]
    assert at_relabel == 0


@pytest.mark.usefixtures("pg_authority")
async def test_a_relabel_whose_publication_is_pending_owes_its_facts_until_published(
    call: Any, pg_conn: Any, ch_client: Any, org: str, monkeypatch: Any
) -> None:
    """The graph is judged from ClickHouse: a 'high' relabel committed while its publish
    failed leaves the facts its row stated open and owed to the projection repair, which
    waits while ClickHouse lacks the relabel and closes them once the delivery worker has
    published it, resolving the debt."""
    from server.core import pg
    from server.core.ch import get_client
    from server.memory.app import pg_delivery, projection_failures, sensitivity_sweep
    from server.memory.store import pg_memory, pg_publish
    from server.memory.store.sensitivity_sweep_sql import SORT_KEY

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    stated = ("alice", "meet", "bob")  # as stored: the relation is lemmatised
    write = _set(
        ns,
        "k",
        "alice met bob in oslo",
        entities=["alice", "bob", "oslo"],
        relations=[list(stated)],
    )
    scanned = (await call("memory.set", write)).json()
    key = (org, ns, "a", "-", "-", "k")

    def open_triple() -> bool:
        return bool(
            ch_client.query(
                "SELECT count() FROM loom.entity_triples WHERE org = {o:String} "
                "AND namespace = {n:String} AND (subject, relation, object) = "
                "({s:String}, {r:String}, {b:String}) AND valid_to IS NULL "
                "AND invalid_at IS NULL",
                settings={**_SEQUENTIAL, "apply_mutations_on_fly": 1},
                parameters={"o": org, "n": ns, "s": stated[0], "r": stated[1], "b": stated[2]},
            ).result_rows[0][0]
        )

    for _ in range(100):  # the projection lands beside the write's answer
        if open_triple():
            break
        await asyncio.sleep(0.1)
    assert open_triple()
    candidate = sensitivity_sweep.SweepCandidate(
        memory_id=scanned["memory_id"],
        org=org,
        namespace=ns,
        agent="a",
        user_id="-",
        session_id="-",
        memory_key="k",
        level="high",
        shapes=("credential",),
        sort_key=dict(zip(SORT_KEY, key, strict=True)),
        version=scanned["version"],
    )

    from server.core import pg_lease

    async def refused(*_a: Any, **_k: Any) -> None:
        raise pg_lease.PublicationPending()

    publish = pg_publish.publish
    monkeypatch.setattr(pg_publish, "publish", refused)
    monkeypatch.setattr(projection_failures, "OWED_GRACE_S", 0)
    ch = get_client()
    await ch.connect()
    try:
        result = await sensitivity_sweep.apply([candidate], ch=ch)
        assert (result.high, result.failed) == (1, [])
        (owed,) = await projection_failures.list_projection_failures(
            org=org, namespace=ns, projection=projection_failures.SENSITIVITY_FACTS, ch=ch
        )
        (waiting,) = await projection_failures.retry_failures([owed], ch=ch)
        assert waiting.reason == "pending" and open_triple()
        monkeypatch.setattr(pg_publish, "publish", publish)
        await pg_conn.execute(
            "UPDATE loom.memory_deliveries SET lease_until = now() - interval '1 s' "
            "WHERE org = $1 AND namespace = $2",
            org,
            ns,
        )
        await pg_delivery._publish(await pg_memory.claim_due(10, scope=(org, ns), refused=[]))
        (closed,) = await projection_failures.retry_failures([owed], ch=ch)
        assert closed.resolved
    finally:
        await ch.disconnect()
        await pg.close_pool()
    assert not open_triple()
    assert _live_sweep_vectors(ch_client, org, ns, "a") == 0


def _live_sweep_vectors(ch_client: Any, org: str, ns: str, agent: str) -> int:
    """The live search vectors of `agent`'s key `k`, read with sequential consistency."""
    return int(
        ch_client.query(
            "SELECT count() FROM loom.memory_embeddings FINAL WHERE org = {o:String} "
            "AND namespace = {n:String} AND agent = {a:String} AND memory_key = 'k' "
            "AND tombstoned_at IS NULL",
            settings=_SEQUENTIAL,
            parameters={"o": org, "n": ns, "a": agent},
        ).result_rows[0][0]
    )


async def test_postgres_orders_keys_as_the_commit_sorts_them(pg_conn: Any) -> None:
    """A commit locks heads in Python's order of its keys and every other locker in
    the table's: the key columns' "C" collation keeps the two one order, so two
    writers never take the same locks in opposite orders."""
    keys = ["b", "B", "a_1", "a-1", "Z", "é", "e", "ß", "日本", "😀", "a", "A"]
    ordered = await pg_conn.fetch(
        'SELECT k FROM unnest($1::text[]) AS k ORDER BY k COLLATE "C"', keys
    )
    assert [r["k"] for r in ordered] == sorted(keys)
    collations = await pg_conn.fetch(
        "SELECT table_name, column_name, collation_name FROM information_schema.columns "
        "WHERE table_schema = 'loom' AND table_name = 'memory_current' "
        "AND column_name IN ('org', 'namespace', 'agent', 'user_id', 'session_id', 'memory_key')"
    )
    assert {r["collation_name"] for r in collations} == {"C"}, collations


async def test_search_never_serves_a_hit_the_authority_moved_past(
    call: Any, pg_conn: Any, org: str
) -> None:
    """ClickHouse still ranks the old revision's document; the head in Postgres moved on
    to other content (a commit not yet published). The hit is dropped and counted."""
    ns = f"pg-{uuid.uuid4().hex[:8]}"
    for key, value in (
        ("deploy", "deploys run on tuesday mornings"),
        ("other", "lunch is at noon"),
    ):
        assert (await call("memory.set", _set(ns, key, value))).status_code == 200
    query = {"namespace": ns, "agent": "a", "query": "when do deploys run", "top_k": 5}
    before = (await call("memory.search", query)).json()
    assert "deploy" in [h["memory_key"] for h in before["results"]], before
    assert before["stale_dropped"] == 0
    await pg_conn.execute(
        "UPDATE loom.memory_current SET version = version + 1, content_sha256 = 'changed', "
        "row = jsonb_set(row, '{version}', to_jsonb(version + 1)) "
        "WHERE org = $1 AND namespace = $2 AND memory_key = 'deploy'",
        org,
        ns,
    )
    after = (await call("memory.search", query)).json()
    assert "deploy" not in [h["memory_key"] for h in after["results"]], after
    assert after["stale_dropped"] == 1


@pytest.mark.usefixtures("process_ch")
async def test_a_review_withdrawn_at_the_head_and_not_yet_projected_is_not_served(
    call: Any,
    pg_conn: Any,
    org: str,
    ch_client: Any,
    mint_test_token: Any,
    control_plane_url: str,
) -> None:
    """A person's review is withdrawn in the authority and its revision is not published,
    so ClickHouse still holds the row as attested. While the revision's writer holds its
    lease, a `reviewed_only` search waits for it and answers 503 PROJECTION_BEHIND. Once
    the delivery is parked, which no search waits for, the search is served, and the
    review check judges the head in Postgres: the row is dropped before the cut and the
    other reviewed row is served."""
    from server.core import pg
    from server.memory.store import inserts, pg_memory, rows

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    reviewer = mint_test_token(
        org=org, namespaces=[ns], subject="ada@loom.test", is_service_account=False
    )
    facts = {
        "deploy": "deploys run on tuesday mornings",
        "freeze": "deploys stop during the release freeze",
    }
    async with httpx.AsyncClient(base_url=control_plane_url, timeout=120) as person:
        for key, value in facts.items():
            wrote = await call("memory.set", _set(ns, key, value))
            assert wrote.status_code == 200, wrote.text
            # The set's flush sends the search document only while the row it wrote is the
            # head, and the review commits the next version: it waits for the flush.
            await _published(pg_conn, org)
            attested = await person.post(
                "/v1/memory.verify",
                json={"org": org, "memory_id": wrote.json()["memory_id"]},
                headers={"Authorization": f"Bearer {reviewer}"},
            )
            assert attested.status_code == 200 and attested.json()["changed"], attested.text
    await _published(pg_conn, org)
    query = {
        "namespace": ns,
        "agent": "a",
        "query": "when do deploys run",
        "top_k": 5,
        "reviewed_only": True,
    }

    async def both_served() -> bool:
        out = (await call("memory.search", query)).json()
        return {h["memory_key"] for h in out["results"]} == set(facts)

    await eventually(both_served, description="the search copies carry the attestation")

    # The revoke as memory.verify commits it, left unpublished.
    stored = await pg_conn.fetchval(
        "SELECT row FROM loom.memory_current WHERE org = $1 AND namespace = $2 "
        "AND memory_key = 'deploy'",
        org,
        ns,
    )
    head = rows._hydrate(pg_memory.decode_row(stored))
    assert head.verified_by.startswith("human:"), head.verified_by
    revoked = rows.build_memory_version_row(
        head,
        version=rows.version_over(head),
        verified_by="",
        verified_at=None,
        verified_sha256="",
    )
    try:
        await inserts.insert_memory_versions([revoked], publish_now=False)
    finally:
        await pg.close_pool()
    lease = (
        "UPDATE loom.memory_deliveries SET {} WHERE org = $1 AND namespace = $2 "
        "AND NOT settled AND seq = (SELECT max(seq) FROM loom.memory_revisions "
        "WHERE org = $1 AND namespace = $2) RETURNING seq"
    )
    # A writer still publishing: the search waits for it, no longer than its bound.
    held = await pg_conn.fetchval(
        lease.format("lease_until = now() + interval '60 seconds'"), org, ns
    )
    assert held is not None, "the revoke's delivery was published before its lease was held"
    behind = await call("memory.search", query)
    assert behind.status_code == 503, behind.text
    assert behind.json()["detail"]["code"] == "PROJECTION_BEHIND", behind.text

    # Parked: no search waits for it, and ClickHouse keeps the attested row.
    parked = await pg_conn.fetchval(
        lease.format("lease_until = 'infinity', fenced_until = now()"), org, ns
    )
    assert parked == held
    projected = ch_client.query(
        "SELECT verified_by FROM loom.memory FINAL WHERE org = {org:String} "
        "AND namespace = {ns:String} AND memory_key = 'deploy'",
        parameters={"org": org, "ns": ns},
        settings=_SEQUENTIAL,
    ).result_rows
    assert [row[0] for row in projected] == [head.verified_by], projected
    served = await call("memory.search", query)
    assert served.status_code == 200, served.text
    out = served.json()
    assert [h["memory_key"] for h in out["results"]] == ["freeze"], out
    # The review check dropped it on the head it read, before the stale check saw the page.
    assert out["retrieval_work"]["review_filter_dropped"] == 1, out["retrieval_work"]
    assert out["stale_dropped"] == 0, out


async def test_a_search_sees_through_its_barrier(call: Any, pg_conn: Any, org: str) -> None:
    """A revision committed before the search and left unpublished by its writer: the
    search publishes it before it retrieves, and serves the new version."""
    ns = f"pg-{uuid.uuid4().hex[:8]}"
    first = (await call("memory.set", _set(ns, "deploy", "deploys run on tuesday"))).json()
    async with pg_conn.transaction():
        seq = await pg_conn.fetchval(
            "UPDATE loom.scope_generations SET generation = generation + 1 "
            "WHERE org = $1 AND scope = $2 RETURNING generation",
            org,
            ns,
        )
        row = await pg_conn.fetchval(
            "UPDATE loom.memory_current SET version = version + 1, seq = $3, "
            "row = jsonb_set(row, '{version}', to_jsonb(version + 1)) "
            "WHERE org = $1 AND namespace = $2 RETURNING row",
            org,
            ns,
            seq,
        )
        await pg_conn.execute(
            "INSERT INTO loom.memory_revisions (org, namespace, seq, user_id, memory_id, "
            "version, content_sha256, actor, source_class, row, audit) "
            "SELECT org, namespace, $3, user_id, memory_id, version + 1, content_sha256, actor, "
            "source_class, $4::jsonb, audit FROM loom.memory_revisions "
            "WHERE org = $1 AND namespace = $2 ORDER BY seq DESC LIMIT 1",
            org,
            ns,
            seq,
            row,
        )
        await pg_conn.execute(
            "INSERT INTO loom.memory_deliveries (org, namespace, seq, targets, lease_until) "
            "VALUES ($1, $2, $3, 3, now() - interval '1 second')",
            org,
            ns,
            seq,
        )
    out = (
        await call("memory.search", {"namespace": ns, "agent": "a", "query": "when do deploys run"})
    ).json()
    hits = {h["memory_key"]: h["version"] for h in out["results"]}
    assert hits.get("deploy") == first["version"] + 1, out
    assert out["stale_dropped"] == 0


async def test_list_postgres_barrier_then_read(call: Any, pg_conn: Any, org: str) -> None:
    """A list at another time reads ClickHouse's history, where today's list reads the
    authority's heads, so it first clears the namespace's delivery barrier: a key
    written just before the list is in it, at the version its write answered and
    the authority holds, with what the answer covers."""
    ns = f"pg-{uuid.uuid4().hex[:8]}"
    wrote = await call("memory.set", _set(ns, "deploy", "deploys run on tuesday"))
    assert wrote.status_code == 200, wrote.text
    version = wrote.json()["version"]
    as_of = datetime.now(UTC).isoformat()
    r = await call("memory.list", {"namespace": ns, "agent": "a", "as_of": as_of})
    assert r.status_code == 200, r.text
    out = r.json()
    assert [(e["memory_key"], e["version"], e["verdict"]) for e in out["entries"]] == [
        ("deploy", version, "value")
    ], out
    assert out["coverage"]["clock"] == "world" and out["coverage"]["namespace"] == ns, out
    held = await pg_conn.fetchval(
        "SELECT version FROM loom.memory_current "
        "WHERE org = $1 AND namespace = $2 AND memory_key = 'deploy'",
        org,
        ns,
    )
    assert held == version


async def test_a_read_of_a_key_holding_a_nul_finds_nothing(pg_conn: Any, org: str) -> None:
    """Postgres text holds no NUL, so a key carrying one has no head: not found, as the
    ClickHouse authority answers, never a Postgres error."""
    from server.core import pg
    from server.memory.store import pg_memory

    scope = type("Scope", (), {"scope": "namespace", "narrowed": False})()
    try:
        key = (org, "n", "a", "-", "-", "k\x00")
        assert await pg_memory.head_by_key(key, scope=scope) is None
        assert await pg_memory.heads_by_keys([key]) == {}
    finally:
        await pg.close_pool()


async def test_another_users_head_of_the_key_never_vouches_for_a_deleted_hit(
    call: Any, pg_conn: Any, org: str
) -> None:
    """Users A and B hold one key; A's memory is deleted in Postgres while ClickHouse
    still ranks A's document. B's head under the same key does not make A's hit live."""
    ns = f"pg-{uuid.uuid4().hex[:8]}"
    for user, value in (
        ("user-b", "the editor of choice is emacs"),
        ("user-a", "the editor of choice is vim"),
    ):
        r = await call("memory.set", _set(ns, "pref/editor", value, user_id=user))
        assert r.status_code == 200, r.text
    query = {"namespace": ns, "agent": "a", "query": "which editor of choice", "top_k": 5}
    before = (await call("memory.search", query)).json()
    assert len([h for h in before["results"] if h["memory_key"] == "pref/editor"]) == 2, before
    await pg_conn.execute(
        "UPDATE loom.memory_current SET row = jsonb_set(row, '{tombstoned_at}', "
        "to_jsonb('2026-01-01T00:00:00'::text)) "
        "WHERE org = $1 AND namespace = $2 AND user_id = 'user-a'",
        org,
        ns,
    )
    after = (await call("memory.search", query)).json()
    excerpts = [h["content_excerpt"] for h in after["results"] if h["memory_key"] == "pref/editor"]
    assert len(excerpts) == 1 and "emacs" in excerpts[0], after
    assert after["stale_dropped"] == 1


async def test_a_write_built_before_an_erasure_never_brings_the_memory_back(
    call: Any, pg_conn: Any, org: str
) -> None:
    """A writer read the head, then the user's erasure ran: its commit is refused (404),
    and nothing of the memory is back in Postgres."""
    from server.core import pg
    from server.memory.store import pg_memory

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    assert (
        await call("memory.set", _set(ns, "k", "a fact about the user", user_id="u-erased"))
    ).status_code == 200
    row = await _head_row(pg_conn, org, ns)
    r = await call(
        "erasure.request", {"scope_type": "user_id", "scope_value": "u-erased", "requester": "t"}
    )
    assert r.json()["status"] == "completed", r.text
    row["version"] = int(row["version"]) + 1
    try:
        with pytest.raises(pg_memory.MemoryErased):
            await pg_memory.commit_versions([row], [{}], writer="human:test", rules={})
    finally:
        await pg.close_pool()
    assert (
        await pg_conn.fetchval(
            "SELECT count(*) FROM loom.memory_current WHERE org = $1 AND namespace = $2", org, ns
        )
        == 0
    )


@pytest.mark.usefixtures("pg_authority")
@pytest.mark.parametrize("scope_type", ["namespace", "user_id"])
async def test_an_erasure_saga_skips_the_pre_copy_step(
    call: Any, org: str, ch_client: Any, scope_type: str
) -> None:
    """Under the Postgres authority the copy is the authority: the saga leaves out the
    step that reaches a `loom authority migrate` pre-copy and writes no checkpoint for it."""
    ns, user = f"pg-{uuid.uuid4().hex[:8]}", f"u-{uuid.uuid4().hex[:6]}"
    made = await call("memory.set", _set(ns, "k", "a fact to erase", user_id=user))
    assert made.status_code == 200, made.text
    scope = user if scope_type == "user_id" else ns
    r = await call(
        "erasure.request", {"scope_type": scope_type, "scope_value": scope, "requester": "t"}
    )
    assert r.status_code == 200 and r.json()["status"] == "completed", r.text
    ((status, steps),) = ch_client.query(
        "SELECT status, steps_completed FROM loom.erasure_requests FINAL "
        "WHERE org = {o:String} AND id = {id:UUID}",
        settings=_SEQUENTIAL,
        parameters={"o": org, "id": r.json()["erasure_id"]},
    ).result_rows
    assert status == "completed"
    assert "pg_memory.delete" in steps and "authority_copy.forget" not in steps


async def test_a_user_erasure_leaves_a_consolidated_row_another_namespace_built(
    call: Any, pg_conn: Any, org: str, ch_client: Any
) -> None:
    """A consolidated row is the user's dependent only where the user wrote its source
    key: a row of another namespace built from a key of the same name stays, in both
    stores."""
    mine, theirs = f"pg-{uuid.uuid4().hex[:8]}", f"pg-{uuid.uuid4().hex[:8]}"
    user = f"u-{uuid.uuid4().hex[:6]}"
    tags = {"tags": ["consolidated", "src:prefs/editor"]}
    for body in (
        _set(mine, "prefs/editor", "vim", user_id=user),
        _set(theirs, "prefs/editor", "emacs", user_id="someone-else"),
        _set(mine, "profile", "uses vim", **tags),
        _set(theirs, "profile", "uses emacs", **tags),
    ):
        assert (await call("memory.set", body)).status_code == 200
    await _published(pg_conn, org)
    r = await call(
        "erasure.request", {"scope_type": "user_id", "scope_value": user, "requester": "t"}
    )
    assert r.json()["status"] == "completed", r.text
    left = await pg_conn.fetch(
        "SELECT namespace, memory_key FROM loom.memory_current WHERE org = $1 "
        "ORDER BY namespace, memory_key",
        org,
    )
    assert [(x["namespace"], x["memory_key"]) for x in left] == [
        (theirs, "prefs/editor"),
        (theirs, "profile"),
    ]
    live = ch_client.query(
        "SELECT memory_key FROM loom.memory FINAL WHERE org = {o:String} "
        "AND namespace = {n:String} AND tombstoned_at IS NULL ORDER BY memory_key",
        settings=_SEQUENTIAL,
        parameters={"o": org, "n": theirs},
    ).result_rows
    assert [r[0] for r in live] == ["prefs/editor", "profile"]
    # The user's own summary is retired from ClickHouse's copy too.
    gone = ch_client.query(
        "SELECT count() FROM loom.memory FINAL WHERE org = {o:String} AND namespace = {n:String} "
        "AND memory_key = 'profile' AND tombstoned_at IS NULL",
        settings=_SEQUENTIAL,
        parameters={"o": org, "n": mine},
    ).result_rows
    assert gone[0][0] == 0


async def test_only_a_claim_taken_over_mid_publish_counts_an_attempt(
    call: Any, pg_conn: Any, org: str
) -> None:
    """A claim is marked held just before its own publish: taken over while marked (its
    publish stopped the process) it counts one attempt; released (a pass cut short) or
    never reached, none."""
    from server.core import pg
    from server.memory.store import pg_memory

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    assert (await call("memory.set", _set(ns, "k", "a fact to deliver"))).status_code == 200
    await _published(pg_conn, org)

    async def _due() -> list[Any]:
        # Its revision owing its memory row again, with the lease run out.
        await pg_conn.execute(
            "INSERT INTO loom.memory_deliveries (org, namespace, seq, targets, lease_until) "
            "SELECT org, namespace, seq, 1, now() - interval '1 s' FROM loom.memory_revisions "
            "WHERE org = $1 AND namespace = $2 "
            "ON CONFLICT (org, namespace, seq) DO UPDATE SET lease_until = EXCLUDED.lease_until",
            org,
            ns,
        )
        return await pg_memory.claim_due(10, scope=(org, ns), refused=[])

    async def _state() -> tuple[int, bool]:
        r = await pg_conn.fetchrow(
            "SELECT attempts, held FROM loom.memory_deliveries WHERE org = $1 AND namespace = $2",
            org,
            ns,
        )
        return int(r["attempts"]), bool(r["held"])

    try:
        claimed = await _due()
        assert [c.taken_over for c in claimed] == [False] and await _state() == (0, False)
        await pg_memory.renew(claimed)  # its publish starts, and the process stops
        assert await _state() == (0, True)
        claimed = await _due()
        assert [c.taken_over for c in claimed] == [True] and await _state() == (1, False)
        await pg_memory.release(await pg_memory.renew(claimed))  # a pass cut short
        claimed = await _due()
        assert [c.taken_over for c in claimed] == [False] and await _state() == (1, False)
    finally:
        await pg_conn.execute(
            "DELETE FROM loom.memory_deliveries WHERE org = $1 AND namespace = $2", org, ns
        )
        await pg.close_pool()


@pytest.mark.usefixtures("process_ch")
async def test_a_redaction_refuses_a_lock_on_a_profile_key_rebuilt_without_it(
    call: Any, pg_conn: Any, org: str
) -> None:
    """The lock a redaction checks inside its transaction is on every profile key with a
    revision built from the memory, as the handler's check reads them: one whose head was
    rebuilt from other memories since still refuses the scrub of its older revision."""
    from fastapi import HTTPException

    from server.core import pg
    from server.memory.store import pg_memory, rows

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    fact = (await call("memory.set", _set(ns, "k", "the badge pin is 4321"))).json()
    head = await _head_row(pg_conn, org, ns)
    profile = {
        **head,
        "agent": "-",
        "memory_key": "profile",
        "memory_type": "profile",
        "memory_id": str(uuid.uuid4()),
        "source_trace": f"profile.fold:{fact['memory_id']}",
        "version": rows.next_version(),
    }
    rebuilt = {
        **profile,
        "source_trace": f"profile.fold:{uuid.uuid4()}",
        "version": rows.next_version(),
        "lock_mode": "no_delete",
        "lock_reason": "audit",
    }
    try:
        await pg_memory.commit_versions([profile], [{}], writer="human:test", rules={})
        await pg_memory.commit_versions([rebuilt], [{}], writer="human:test", rules={})
        with pytest.raises(HTTPException) as refused:
            await pg_memory.redact(
                (org, ns, "a", "-", "-", "k"),
                fact["memory_id"],
                int(fact["version"]),
                when=datetime.now(UTC),
                reason_blob="",
                head=(fact["memory_id"], int(fact["version"])),
            )
        assert refused.value.status_code == 423
    finally:
        await pg.close_pool()
    still = await pg_conn.fetchval(
        "SELECT count(*) FROM loom.memory_revisions WHERE org = $1 AND namespace = $2 "
        "AND row->>'redacted_at' IS NOT NULL",
        org,
        ns,
    )
    assert still == 0


async def test_a_copy_over_a_head_locked_since_its_read_answers_contended(
    call: Any, pg_conn: Any, org: str
) -> None:
    """A copy writer (a delete's tombstone, a touch) built from a head read before a lock
    never drops the lock: 503, and its retry reads the locked head."""
    from server.core import pg
    from server.memory.store import lifecycle, pg_memory, rows

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    assert (await call("memory.set", _set(ns, "k", "a fact to lock"))).status_code == 200
    read = rows._hydrate(await _head_row(pg_conn, org, ns))
    locked = await call(
        "memory.lock",
        {"namespace": ns, "agent": "a", "memory_key": "k", "mode": "no_delete", "reason": "audit"},
    )
    assert locked.json()["locked"] is True, locked.text
    tombstone = rows.build_memory_version_row(
        read, version=rows.next_version(), tombstoned_at=datetime.now(UTC)
    )
    try:
        with pytest.raises(pg_memory.AdmissionContendedError):
            await lifecycle.insert_versions_over_heads([tombstone], [read])
    finally:
        await pg.close_pool()
    head = await _head_row(pg_conn, org, ns)
    assert head.get("lock_mode") == "no_delete" and head.get("tombstoned_at") is None


async def test_a_redaction_over_a_head_written_since_its_check_answers_contended(
    call: Any, pg_conn: Any, org: str
) -> None:
    """The live head a redaction checked is checked again inside its transaction: one
    written or restored since answers 503 and nothing is scrubbed."""
    from server.core import pg
    from server.memory.store import pg_memory

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    first = (await call("memory.set", _set(ns, "k", "the pin is 0000"))).json()
    second = (await call("memory.set", _set(ns, "k", "the pin changed"))).json()
    assert (await call("memory.set", _set(ns, "k", "the pin changed again"))).status_code == 200
    try:
        with pytest.raises(pg_memory.AdmissionContendedError):
            await pg_memory.redact(
                (org, ns, "a", "-", "-", "k"),
                first["memory_id"],
                int(first["version"]),
                when=datetime.now(UTC),
                reason_blob="",
                head=(second["memory_id"], int(second["version"])),  # before the last write
            )
    finally:
        await pg.close_pool()
    scrubbed = await pg_conn.fetchval(
        "SELECT count(*) FROM loom.memory_revisions WHERE org = $1 AND namespace = $2 "
        "AND row->>'redacted_at' IS NOT NULL",
        org,
        ns,
    )
    assert scrubbed == 0


async def test_a_redaction_scrubs_the_copies_of_its_version_on_the_key(
    call: Any, pg_conn: Any, org: str
) -> None:
    """A touch and the delete copied the redacted version's text: the transaction scrubs
    them with it, in the journal and in the key's tombstoned head, and returns them, on a
    retry too."""
    from server.core import pg
    from server.memory.store import pg_memory

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    first = (await call("memory.set", _set(ns, "k", "the safe code is 4711"))).json()
    touched = await call(
        "memory.touch", {"namespace": ns, "agent": "a", "memory_key": "k", "ttl_seconds": 3600}
    )
    assert touched.status_code == 200, touched.text
    gone = await call("memory.delete", {"namespace": ns, "agent": "a", "memory_key": "k"})
    assert gone.status_code == 200, gone.text
    later = [
        int(r["version"])
        for r in await pg_conn.fetch(
            "SELECT version FROM loom.memory_revisions WHERE org = $1 AND namespace = $2 "
            "AND version > $3 ORDER BY version",
            org,
            ns,
            int(first["version"]),
        )
    ]
    try:
        _, copies = await pg_memory.redact(
            (org, ns, "a", "-", "-", "k"),
            first["memory_id"],
            int(first["version"]),
            when=datetime.now(UTC),
            reason_blob="",
            head=None,
        )
        # A retry after a ClickHouse step failed names the same copies again; they keep
        # the first call's reason, the named version takes the retry's.
        _, again = await pg_memory.redact(
            (org, ns, "a", "-", "-", "k"),
            first["memory_id"],
            int(first["version"]),
            when=datetime.now(UTC),
            reason_blob="retry",
            head=None,
        )
    finally:
        await pg.close_pool()
    assert copies == again == later and len(later) == 2
    reasons = {
        int(r["version"]): r["reason"]
        for r in await pg_conn.fetch(
            "SELECT version, row->>'redaction_reason' AS reason FROM loom.memory_revisions "
            "WHERE org = $1 AND namespace = $2",
            org,
            ns,
        )
    }
    assert reasons == {int(first["version"]): "retry", **{v: "" for v in later}}
    texts = await pg_conn.fetch(
        "SELECT row->>'value' AS value FROM loom.memory_revisions WHERE org = $1 "
        "AND namespace = $2",
        org,
        ns,
    )
    assert all("4711" not in str(r["value"]) for r in texts)
    assert "4711" not in str((await _head_row(pg_conn, org, ns)).get("value"))


@pytest.mark.usefixtures("process_ch")
async def test_a_copy_of_a_version_redacted_since_its_read_answers_contended(
    call: Any, pg_conn: Any, org: str
) -> None:
    """A rollback copies an old revision's text: a redaction of that revision committed
    after the copy read it refuses the copy, so its text never comes back as a head."""
    from server.core import pg
    from server.memory.store import lifecycle, pg_memory, rows

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    first = (await call("memory.set", _set(ns, "k", "the vault code is 9183"))).json()
    second = (await call("memory.set", _set(ns, "k", "the vault code changed"))).json()
    old = await pg_conn.fetchval(
        "SELECT row FROM loom.memory_revisions WHERE org = $1 AND namespace = $2 AND version = $3",
        org,
        ns,
        int(first["version"]),
    )
    head = rows._hydrate(await _head_row(pg_conn, org, ns))
    copy = rows.build_memory_version_row(
        rows._hydrate(pg_memory.decode_row(old)),
        version=rows.version_over(head),
    )
    try:
        await pg_memory.redact(
            (org, ns, "a", "-", "-", "k"),
            first["memory_id"],
            int(first["version"]),
            when=datetime.now(UTC),
            reason_blob="",
            head=(second["memory_id"], int(second["version"])),
        )
        with pytest.raises(pg_memory.AdmissionContendedError):
            await lifecycle.insert_versions_over_heads(
                [copy], [head], sources=[(first["memory_id"], int(first["version"]))]
            )
    finally:
        await pg.close_pool()
    assert "9183" not in str((await _head_row(pg_conn, org, ns)).get("value"))


@pytest.mark.parametrize("since", ["deleted", "rewritten"])
@pytest.mark.usefixtures("process_ch")
async def test_a_summary_over_a_source_moved_since_its_read_answers_contended(
    call: Any, pg_conn: Any, org: str, since: str
) -> None:
    """A merge's summary names its merged rows as sources that must still be their keys'
    live heads: a source deleted or rewritten after the merge read it refuses the summary."""
    from server.core import pg
    from server.memory.store import lifecycle, pg_memory, rows

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    written = [(await call("memory.set", _set(ns, k, f"a fact {k}"))).json() for k in ("k1", "k2")]
    sources = [(w["memory_id"], int(w["version"])) for w in written]
    template = rows._hydrate(await _head_row(pg_conn, org, ns, "k2"))
    summary = rows.build_memory_version_row(
        template,
        memory_id=str(uuid.uuid4()),
        memory_key="summary",
        value="a fact both keys hold",
        version=rows.next_version(),
    )
    if since == "deleted":
        moved = await call("memory.delete", {"namespace": ns, "agent": "a", "memory_key": "k1"})
    else:
        moved = await call("memory.set", _set(ns, "k1", "a fact k1, changed"))
    assert moved.status_code == 200, moved.text
    try:
        with pytest.raises(pg_memory.AdmissionContendedError):
            await lifecycle.insert_versions_over_heads(
                [summary], [None], sources=sources, live_sources=True
            )
        assert not await pg_conn.fetchval(
            "SELECT count(*) FROM loom.memory_current WHERE org = $1 AND namespace = $2 "
            "AND memory_key = 'summary'",
            org,
            ns,
        )
        # the same copy of revisions that still exist, not asked to be live, commits
        await lifecycle.insert_versions_over_heads([summary], [None], sources=sources)
    finally:
        await pg.close_pool()
    assert (await _head_row(pg_conn, org, ns, "summary"))["value"] == "a fact both keys hold"


async def test_a_summary_only_the_authority_holds_goes_with_its_last_source(
    call: Any, pg_conn: Any, org: str
) -> None:
    """A summary whose `src:` tags ClickHouse has not received yet is still found, and
    judged on the authority: deleting its last source tombstones its head there."""
    from server.memory.store import pg_memory

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    for key in ("k1", "summary"):
        assert (await call("memory.set", _set(ns, key, f"a fact {key}"))).status_code == 200
    await _published(pg_conn, org)
    # The summary's revision naming k1 as its source is committed, its delivery owed.
    await _unpublished(
        pg_conn, org, ns, "summary", {"tags": ["consolidated", "src:k1"]}, pg_memory.MEMORY_ROW
    )
    gone = await call("memory.delete", {"namespace": ns, "agent": "a", "memory_key": "k1"})
    assert gone.status_code == 200, gone.text
    assert gone.json().get("dependents_tombstoned") == 1, gone.text
    head = await _head_row(pg_conn, org, ns, "summary")
    assert head.get("tombstoned_at") is not None


async def test_an_enforcing_apply_refuses_a_row_the_authority_moved_past(
    call: Any, pg_conn: Any, org: str
) -> None:
    """The authority holds a newer head of a key than ClickHouse does. An enforcing
    `memory.apply` reads the authority's heads: rows named at the version ClickHouse
    holds are refused, and rows built from a preview, which shows the authority's
    version, apply. Read from ClickHouse, the first call would write over the newer head."""
    from server.memory.store import pg_memory

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    made = await call("memory.set", _set(ns, "k", "a fact k", tags=["old"]))
    assert made.status_code == 200, made.text
    await _published(pg_conn, org)
    in_clickhouse = int((await _head_row(pg_conn, org, ns, "k"))["version"])
    label = {
        "namespace": ns,
        "agent": "a",
        "action": "label",
        "label": {"tags": ["reviewed"]},
        "reason": "reviewed",
    }

    async def apply(target: dict[str, Any], **more: Any) -> dict[str, Any]:
        answer = await call("memory.apply", {**label, "target": target, **more})
        assert answer.status_code == 200, answer.text
        return dict(answer.json())

    async with contextlib.AsyncExitStack() as cleanup:
        # The hour-leased delivery must not outlive the test.
        cleanup.push_async_callback(
            pg_conn.execute,
            "DELETE FROM loom.memory_deliveries WHERE org = $1 AND namespace = $2",
            org,
            ns,
        )
        # An edit is committed and is the head; its delivery is owed and leased for an
        # hour, so ClickHouse keeps the version before it during the test.
        await _unpublished(
            pg_conn,
            org,
            ns,
            "k",
            {"tags": ["old", "edited"]},
            pg_memory.MEMORY_ROW,
            timedelta(hours=1),
        )
        stale = {"rows": [{"memory_key": "k", "version": str(in_clickhouse)}]}
        refused = await apply(stale, dry_run=False)
        (row,) = refused["rows"]
        assert (row["status"], row["detail"]) == (
            "refused",
            "PRECONDITION_FAILED: the row changed since the preview",
        )
        assert row["version_text"] == str(in_clickhouse + 1) and refused["applied"] == 0
        assert (await _head_row(pg_conn, org, ns, "k"))["tags"] == ["old", "edited"]

        preview = await apply({"keys": ["k"]})
        rows = [
            {"memory_key": r["memory_key"], "version": r["version_text"]}
            for r in preview["rows"]
            if r["status"] == "would_apply"
        ]
        assert rows == [{"memory_key": "k", "version": str(in_clickhouse + 1)}]
        done = await apply({"rows": rows}, dry_run=False)
        assert [r["status"] for r in done["rows"]] == ["applied"], done
        head = await _head_row(pg_conn, org, ns, "k")
        assert head["tags"] == ["old", "edited", "reviewed"]
        assert str(head["version"]) == done["rows"][0]["version_text"]


async def test_a_row_pinned_in_postgres_ahead_of_clickhouse_is_left_out(
    call: Any, pg_conn: Any, org: str
) -> None:
    """A pin the authority holds and ClickHouse has not received decides the row's mark
    and the `pinned` predicate of `memory.apply`: decided from ClickHouse's copy, a wide
    removal that leaves pinned rows out would write to this one."""
    from server.memory.store import pg_memory

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    for key in ("plain", "pinned"):
        made = await call("memory.set", _set(ns, key, f"a fact {key}", tags=["old"]))
        assert made.status_code == 200, made.text
    await _published(pg_conn, org)

    async def dry_run(**predicates: bool) -> dict[str, Any]:
        body = {
            "namespace": ns,
            "agent": "a",
            "target": {"filter": {"tags_all": ["old"], **predicates}},
            "action": "delete",
            "reason": "old notes",
            "limit": 10,
        }
        answer = await call("memory.apply", body)
        assert answer.status_code == 200, answer.text
        return dict(answer.json())

    async with contextlib.AsyncExitStack() as cleanup:
        # The hour-leased delivery must not outlive the test.
        cleanup.push_async_callback(
            pg_conn.execute,
            "DELETE FROM loom.memory_deliveries WHERE org = $1 AND namespace = $2",
            org,
            ns,
        )
        # The pin is committed and is the head; its delivery is owed and leased for an
        # hour, so nothing lands it in ClickHouse during the test.
        await _unpublished(
            pg_conn, org, ns, "pinned", {"pinned": True}, pg_memory.MEMORY_ROW, timedelta(hours=1)
        )
        listed = await dry_run()
        assert {r["memory_key"]: r["pinned"] for r in listed["rows"]} == {
            "plain": False,
            "pinned": True,
        }
        assert listed["protected"] == {"pinned": 1, "verified": 0, "has_files": 0}
        narrowed = await dry_run(pinned=False)
        assert [r["memory_key"] for r in narrowed["rows"]] == ["plain"]
        assert narrowed["protected"]["pinned"] == 0


async def test_a_summary_left_a_source_is_downgraded_with_its_vectors_and_searchable_at_once(
    call: Any, pg_conn: Any, org: str, ch_client: Any
) -> None:
    """A summary that keeps a live source is downgraded under its commit's lease: its
    vectors take the downgrade at the row's version, the document they make is settled,
    so no delivery holds the namespace and a search answers at once."""
    ns = f"pg-{uuid.uuid4().hex[:8]}"
    for key in ("k1", "k2"):
        assert (await call("memory.set", _set(ns, key, f"a fact {key}"))).status_code == 200
    tags = ["consolidated", "src:k1", "src:k2"]
    made = await call("memory.set", _set(ns, "summary", "a summary of k1 and k2", tags=tags))
    assert made.status_code == 200, made.text
    # The downgrade copies vectors from the summary's initial publication.
    await _published(pg_conn, org)
    gone = await call("memory.delete", {"namespace": ns, "agent": "a", "memory_key": "k1"})
    assert gone.status_code == 200, gone.text
    assert gone.json().get("dependents_downgraded") == 1, gone.text
    head = await _head_row(pg_conn, org, ns, "summary")
    assert head["status"] == "conflicted" and "stale-source:k1" in head["tags"]
    owed = await pg_conn.fetchval(
        "SELECT count(*) FROM loom.memory_deliveries WHERE org = $1 AND namespace = $2", org, ns
    )
    assert owed == 0
    found = await call("memory.search", {"namespace": ns, "query": "a summary of k1 and k2"})
    assert found.status_code == 200, found.text
    hits = {h["memory_key"]: h for h in found.json()["results"]}
    assert "summary" in hits and hits["summary"]["version"] == head["version"], found.text
    rows = ch_client.query(
        "SELECT version, status, tags FROM loom.memory_embeddings FINAL "
        "WHERE org = {o:String} AND namespace = {n:String} AND memory_key = 'summary'",
        settings=_SEQUENTIAL,
        parameters={"o": org, "n": ns},
    ).result_rows
    assert rows and all(
        int(v) == int(head["version"]) and st == "conflicted" and "stale-source:k1" in t
        for v, st, t in rows
    )


async def test_a_summary_left_no_source_is_tombstoned_with_its_vectors_holding_no_text(
    call: Any, pg_conn: Any, org: str, ch_client: Any
) -> None:
    """A summary whose last source goes is tombstoned, and its vectors are retired at the
    tombstone's version with no text or vector, so none outlives a redaction's purge."""
    ns = f"pg-{uuid.uuid4().hex[:8]}"
    assert (await call("memory.set", _set(ns, "k1", "a fact k1"))).status_code == 200
    tags = ["consolidated", "src:k1"]
    made = await call("memory.set", _set(ns, "summary", "a summary of k1", tags=tags))
    assert made.status_code == 200, made.text
    # The retirement needs the summary's initial vectors to have published.
    await _published(pg_conn, org)
    gone = await call("memory.delete", {"namespace": ns, "agent": "a", "memory_key": "k1"})
    assert gone.status_code == 200, gone.text
    assert gone.json().get("dependents_tombstoned") == 1, gone.text
    head = await _head_row(pg_conn, org, ns, "summary")
    assert head.get("tombstoned_at") is not None
    rows = ch_client.query(
        "SELECT version, tombstoned_at IS NOT NULL, content_excerpt, embedding_dim "
        "FROM loom.memory_embeddings FINAL "
        "WHERE org = {o:String} AND namespace = {n:String} AND memory_key = 'summary'",
        settings=_SEQUENTIAL,
        parameters={"o": org, "n": ns},
    ).result_rows
    assert rows and all(
        int(v) == int(head["version"]) and tombstoned and excerpt == "" and int(dim) == 0
        for v, tombstoned, excerpt, dim in rows
    ), rows


async def test_a_set_over_a_delete_from_a_clock_ahead_becomes_the_head(
    call: Any, pg_conn: Any, org: str
) -> None:
    """The tombstone is the authority's head and ClickHouse may not hold it: the set
    goes above it, or its commit lands below and the key still reads as deleted."""
    ns = f"pg-{uuid.uuid4().hex[:8]}"
    assert (await call("memory.set", _set(ns, "k", "the first value"))).status_code == 200
    gone = await call("memory.delete", {"namespace": ns, "agent": "a", "memory_key": "k"})
    assert gone.status_code == 200, gone.text
    ahead = int(time.time_ns()) + 15 * 60 * 10**9  # a replica whose clock runs 15 min ahead
    await pg_conn.execute(
        "UPDATE loom.memory_current SET version = $3, "
        "row = jsonb_set(row, '{version}', to_jsonb($3::bigint)) "
        "WHERE org = $1 AND namespace = $2 AND memory_key = 'k'",
        org,
        ns,
        ahead,
    )
    written = await call("memory.set", _set(ns, "k", "the value written after"))
    assert written.status_code == 200, written.text
    assert int(written.json()["version"]) > ahead
    head = await _head_row(pg_conn, org, ns, "k")
    assert head.get("tombstoned_at") is None and "written after" in str(head.get("value"))


@pytest.mark.usefixtures("process_ch")
async def test_a_redaction_leaves_another_key_holding_the_same_id_alone(
    call: Any, pg_conn: Any, org: str
) -> None:
    """A namespace restored into itself under another agent holds the memory's id under a
    second key, with the same text: the redaction of the first key's version scrubs that
    key's copies only, and the target is the version's own key."""
    from server.core import pg
    from server.memory.store import pg_memory, rows
    from server.memory.store.pg_publish import audit_row_for

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    first = (await call("memory.set", _set(ns, "k", "the badge number is 99"))).json()
    copy = {**await _head_row(pg_conn, org, ns), "agent": "b", "version": rows.next_version()}
    try:
        await pg_memory.commit_versions(
            [copy], [audit_row_for(copy, request_id="", writer="")], writer="human:test", rules={}
        )
    finally:
        await pg.close_pool()
    gone = await call("memory.delete", {"namespace": ns, "agent": "a", "memory_key": "k"})
    assert gone.status_code == 200, gone.text
    tombstone = await pg_conn.fetchval(
        "SELECT version FROM loom.memory_current WHERE org = $1 AND namespace = $2 AND agent = 'a'",
        org,
        ns,
    )
    try:
        _, copies = await pg_memory.redact(
            (org, ns, "a", "-", "-", "k"),
            first["memory_id"],
            int(first["version"]),
            when=datetime.now(UTC),
            reason_blob="",
            head=None,
        )
        # The redaction's target is the named version's own key, not the id's newest row.
        target = await pg_memory.history_target(org, first["memory_id"], int(first["version"]))
    finally:
        await pg.close_pool()
    assert target is not None and target["agent"] == "a"
    assert copies == [int(tombstone)]
    other = await pg_conn.fetchrow(
        "SELECT row->>'redacted_at' AS redacted, row->>'value' AS value "
        "FROM loom.memory_current WHERE org = $1 AND namespace = $2 AND agent = 'b'",
        org,
        ns,
    )
    assert other["redacted"] is None and "99" in other["value"]
    revisions = {
        (r["agent"], int(r["version"])): r["value"]
        for r in await pg_conn.fetch(
            "SELECT row->>'agent' AS agent, version, row->>'value' AS value "
            "FROM loom.memory_revisions WHERE org = $1 AND namespace = $2",
            org,
            ns,
        )
    }
    assert "99" not in revisions[("a", int(tombstone))]
    assert "99" in revisions[("b", int(copy["version"]))]


@pytest.mark.usefixtures("process_ch")
async def test_a_search_document_is_judged_by_its_own_keys_revision(
    call: Any, pg_conn: Any, org: str
) -> None:
    """The same id under two keys (a namespace restored into itself under another agent),
    the first written again: the copy's document, its version lifted above that write,
    is judged by its own key's revision and stays live, with the head's content hash or
    with none. One that carries the rewrite's hash, which the copy's head does not hold,
    is not."""
    from server.core import pg
    from server.memory.store import pg_memory, rows
    from server.memory.store.pg_publish import audit_row_for

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    assert (await call("memory.set", _set(ns, "k", "the badge number is 99"))).status_code == 200
    head = await _head_row(pg_conn, org, ns)
    copy = {**head, "agent": "b", "version": rows.next_version()}
    try:
        await pg_memory.commit_versions(
            [copy], [audit_row_for(copy, request_id="", writer="")], writer="human:test", rules={}
        )
        rewritten = (await call("memory.set", _set(ns, "k", "the badge was reissued"))).json()
        lifted = int(rewritten["version"]) + 1
        doc = (ns, "b", "-", "-", "k", str(head["memory_type"]), lifted)
        unhashed, hashed = (*doc, ""), (*doc, str(head["content_sha256"]))
        other = (*doc, str(rewritten["content_sha256"]))
        live = await pg_memory.live_versions(org, [unhashed, hashed, other])
    finally:
        await pg.close_pool()
    assert other[7] != hashed[7] and len(other[7]) == 64
    assert live == {unhashed, hashed}


async def test_a_delete_not_yet_in_clickhouse_is_restored(
    call: Any, pg_conn: Any, org: str
) -> None:
    """A restore routes from the head Postgres holds: a delete committed there and not yet
    delivered to ClickHouse, where the key still reads live, is undone."""
    from server.core import pg
    from server.memory.store import pg_memory, rows

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    assert (await call("memory.set", _set(ns, "k", "a fact to delete"))).status_code == 200
    head = rows._hydrate(await _head_row(pg_conn, org, ns))
    tombstone = rows.build_memory_version_row(
        head, version=rows.next_version(), tombstoned_at=datetime.now(UTC)
    )
    try:
        await pg_memory.commit_versions(
            [tombstone], [{}], writer="human:test", rules={}
        )  # committed, not published
    finally:
        await pg.close_pool()
    # Held, so the delivery worker cannot publish the tombstone before the restore runs.
    await pg_conn.execute(
        "UPDATE loom.memory_deliveries SET lease_until = now() + interval '10 minutes' "
        "WHERE org = $1 AND namespace = $2",
        org,
        ns,
    )
    restored = await call("memory.restore", {"namespace": ns, "agent": "a", "memory_key": "k"})
    assert restored.status_code == 200 and restored.json()["restored"] is True, restored.text
    assert (await _head_row(pg_conn, org, ns)).get("tombstoned_at") is None
    await pg_conn.execute(
        "DELETE FROM loom.memory_deliveries WHERE org = $1 AND namespace = $2", org, ns
    )


@pytest.mark.usefixtures("process_ch")
async def test_an_export_shows_the_authoritys_heads_before_clickhouse_has_them(
    call: Any, pg_conn: Any, org: str
) -> None:
    """`erasure.export` reads memory from the authority: a key committed and not yet
    delivered to ClickHouse is in it, and a delete committed and not yet delivered
    takes its key out."""
    from server.core import pg
    from server.memory.store import pg_memory, rows

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    assert (await call("memory.set", _set(ns, "gone", "a fact to delete"))).status_code == 200
    head = rows._hydrate(await _head_row(pg_conn, org, ns))
    tombstone = rows.build_memory_version_row(
        head, version=rows.next_version(), tombstoned_at=datetime.now(UTC)
    )
    added = rows.build_memory_version_row(
        head,
        memory_key="new",
        memory_id=uuid.uuid4(),
        value='"a fact only Postgres holds"',
        version=rows.next_version(),
    )
    try:
        await pg_memory.commit_versions(
            [tombstone], [{}], writer="human:test", rules={}
        )  # committed, not published
        await pg_memory.commit_versions([added], [{}], writer="human:test", rules={})
    finally:
        await pg.close_pool()
    # Held, so the delivery worker cannot publish them before the export reads.
    await pg_conn.execute(
        "UPDATE loom.memory_deliveries SET lease_until = now() + interval '10 minutes' "
        "WHERE org = $1 AND namespace = $2",
        org,
        ns,
    )
    try:
        r = await call(
            "erasure.export",
            {
                "scope_type": "namespace",
                "scope_value": ns,
                "requester": "t",
                "include_tombstoned": False,
            },
        )
        assert r.status_code == 200, r.text
        exported = r.json()["memory"]["rows"]
        assert [(m["memory_key"], m["value"]) for m in exported] == [
            ("new", '"a fact only Postgres holds"')
        ]
        r = await call(
            "erasure.export", {"scope_type": "namespace", "scope_value": ns, "requester": "t"}
        )
        assert sorted(m["memory_key"] for m in r.json()["memory"]["rows"]) == ["gone", "new"]
    finally:
        await pg_conn.execute(
            "DELETE FROM loom.memory_deliveries WHERE org = $1 AND namespace = $2", org, ns
        )


@pytest.mark.usefixtures("process_ch")
async def test_a_users_export_shows_only_visible_heads_before_its_limit(
    call: Any, pg_conn: Any, org: str
) -> None:
    """A `user_id` export reads the user's heads across namespaces, leaves out the
    hidden ones and the collections not listed before the LIMIT, so a hidden head never
    takes a visible head's place."""
    from server.core import pg
    from server.erasure.store.exports import Shown, export_memory_heads
    from server.memory.store import pg_memory, rows

    tag = uuid.uuid4().hex[:8]
    hidden, shown_ns, unlisted, other = (
        f"pg-a-{tag}",
        f"pg-b-{tag}",
        f"col-c-{tag}",
        f"pg-d-{tag}",
    )
    for ns in (hidden, shown_ns):
        r = await call("memory.set", _set(ns, "k", f"fact in {ns}", user_id="u-exp"))
        assert r.status_code == 200, r.text
    r = await call("memory.set", _set(other, "k", "another user's fact", user_id="u-else"))
    assert r.status_code == 200, r.text
    # A collection's head, committed straight to the authority (writing a collection
    # takes a grant to it): first in key order, so a filter after the LIMIT would
    # serve nothing.
    head = rows._hydrate(await _head_row(pg_conn, org, shown_ns))
    in_collection = rows.build_memory_version_row(
        head, namespace=unlisted, memory_id=uuid.uuid4(), version=rows.next_version()
    )
    try:
        await pg_memory.commit_versions([in_collection], [{}], writer="human:test", rules={})
        got = await export_memory_heads(
            org,
            "user_id",
            "u-exp",
            include_tombstoned=True,
            limit=1,
            shown=Shown(hidden=(hidden,), collections=()),
        )
        every = await export_memory_heads(org, "user_id", "u-exp", include_tombstoned=True, limit=9)
    finally:
        await pg.close_pool()
        await pg_conn.execute(
            "DELETE FROM loom.memory_deliveries WHERE org = $1 AND namespace = $2", org, unlisted
        )
    assert [m["namespace"] for m in got] == [shown_ns]
    assert [m["namespace"] for m in every] == sorted([hidden, shown_ns, unlisted])


@pytest.mark.usefixtures("process_ch")
async def test_a_label_or_a_demote_read_before_a_lock_answers_contended(
    call: Any, pg_conn: Any, org: str
) -> None:
    """`memory.apply`'s label and demote built from a head read before a lock answer 503;
    the head keeps its lock and its tags and confidence."""
    from server.core import pg
    from server.memory.api.models_apply import ApplyDemote, ApplyLabel
    from server.memory.app import apply
    from server.memory.store import pg_memory, rows

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    assert (await call("memory.set", _set(ns, "k", "a fact to label"))).status_code == 200
    read = rows._hydrate(await _head_row(pg_conn, org, ns))
    locked = await call(
        "memory.lock",
        {"namespace": ns, "agent": "a", "memory_key": "k", "mode": "no_delete", "reason": "audit"},
    )
    assert locked.json()["locked"] is True, locked.text
    try:
        with pytest.raises(pg_memory.AdmissionContendedError):
            await apply._label(read, ApplyLabel(tags=["reviewed"]), reason="")
        with pytest.raises(pg_memory.AdmissionContendedError):
            await apply._demote(read, ApplyDemote(confidence_factor=0.5), reason="")
    finally:
        await pg.close_pool()
    head = await _head_row(pg_conn, org, ns)
    assert head.get("lock_mode") == "no_delete" and "reviewed" not in (head.get("tags") or [])
    assert float(head["confidence"]) == float(read.confidence)


@pytest.mark.usefixtures("process_ch")
async def test_a_status_flip_read_before_a_lock_answers_contended(
    call: Any, pg_conn: Any, org: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """`memory.dedup_resolve`'s status flip, handed a head read before a lock, answers 503
    and leaves the head as the lock left it."""
    from server.core import pg
    from server.memory.store import dedup, pg_memory, rows

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    assert (await call("memory.set", _set(ns, "k", "a fact to tag"))).status_code == 200
    # tagged a duplicate when it was read
    stale = rows._hydrate(await _head_row(pg_conn, org, ns)).model_copy(
        update={"status": "duplicate", "duplicate_of": "canon-id"}
    )
    locked = await call(
        "memory.lock",
        {"namespace": ns, "agent": "a", "memory_key": "k", "mode": "no_delete", "reason": "audit"},
    )
    assert locked.json()["locked"] is True, locked.text

    async def _stale_by_id(*_: Any, **__: Any) -> Any:
        return stale

    monkeypatch.setattr(dedup, "get_by_id", _stale_by_id)
    try:
        with pytest.raises(pg_memory.AdmissionContendedError):
            await dedup.clear_duplicate_tag(
                org, str(stale.memory_id), namespace=ns, duplicate_of="canon-id"
            )
    finally:
        await pg.close_pool()
    head = await _head_row(pg_conn, org, ns)
    assert head.get("lock_mode") == "no_delete"


def _entity_item(org: str, ns: str, head: dict[str, Any], entities: list[str]) -> dict[str, Any]:
    """The entity pass's item for entities extracted from `head`, as the extractor sends it."""
    return {
        "org": org,
        "namespace": ns,
        "agent": "a",
        "user_id": "-",
        "session_id": "-",
        "memory_key": head["memory_key"],
        "version": int(head["version"]),
        "content_sha256": head["content_sha256"],
        "entities": entities,
    }


@pytest.mark.parametrize("since", ["locked", "revised"])
async def test_the_entity_pass_follows_the_text_it_read(
    call: Any, pg_conn: Any, org: str, since: str
) -> None:
    """Entities extracted before a lock land on the lock's version, which keeps its lock:
    it holds the same text. A revision to other text keeps its own entities."""
    from server.core import pg
    from server.core.ch import get_client
    from server.memory.store import entities

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    assert (await call("memory.set", _set(ns, "k", "a fact to tag"))).status_code == 200
    read = await _head_row(pg_conn, org, ns, "k")
    if since == "locked":
        body = {
            "namespace": ns,
            "agent": "a",
            "memory_key": "k",
            "mode": "no_delete",
            "reason": "audit",
        }
        assert (await call("memory.lock", body)).json()["locked"] is True
    else:
        assert (await call("memory.set", _set(ns, "k", "another fact"))).status_code == 200
    ch = get_client()
    await ch.connect()
    try:
        written = await entities.apply_entities_batch([_entity_item(org, ns, read, ["vault"])])
    finally:
        await ch.disconnect()
        await pg.close_pool()
    head = await _head_row(pg_conn, org, ns, "k")
    if since == "locked":
        assert written["memory"] == 1 and head["entities"] == ["vault"]
        assert head["lock_mode"] == "no_delete" and int(head["version"]) > int(read["version"])
    else:
        assert written["memory"] == 0 and "vault" not in (head.get("entities") or [])


@pytest.mark.parametrize(
    ("tagged", "kept"), [(["vault"], ["vault"]), ([PARSE_FAILED_SENTINEL], [])]
)
async def test_a_set_of_the_same_text_carries_the_heads_entities_but_not_a_parse_failure(
    call: Any, pg_conn: Any, org: str, tagged: list[str], kept: list[str]
) -> None:
    """A set that repeats the head's text with no entities takes the head's, read from the
    authority's head, so the entity pass does not send the same text to its model again. It
    does not carry the parse-failure mark, which leaves the row to the entity pass to try
    again, and a set of other text takes none."""
    from server.core import pg
    from server.core.ch import get_client
    from server.memory.store import entities

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    assert (await call("memory.set", _set(ns, "k", "a fact to tag"))).status_code == 200
    read = await _head_row(pg_conn, org, ns, "k")
    ch = get_client()
    await ch.connect()
    try:
        written = await entities.apply_entities_batch([_entity_item(org, ns, read, tagged)])
    finally:
        await ch.disconnect()
        await pg.close_pool()
    assert written["memory"] == 1
    first = await _head_row(pg_conn, org, ns, "k")
    assert first["entities"] == tagged

    again = await call("memory.set", _set(ns, "k", "a fact to tag", tags=["kept"]))
    assert again.status_code == 200, again.text
    head = await _head_row(pg_conn, org, ns, "k")
    assert int(head["version"]) > int(first["version"]) and "kept" in head["tags"]
    assert head["content_sha256"] == first["content_sha256"]
    assert head["entities"] == kept

    assert (await call("memory.set", _set(ns, "k", "another fact"))).status_code == 200
    assert (await _head_row(pg_conn, org, ns, "k"))["entities"] == []


async def test_a_high_set_of_a_high_rows_text_keeps_its_entities(
    call: Any, pg_conn: Any, org: str
) -> None:
    """A 'high' set of a 'high' row's text that sends no entities keeps them, read from the
    authority's head."""
    ns = f"pg-{uuid.uuid4().hex[:8]}"
    high = {"sensitivity": "high"}
    first = await call("memory.set", _set(ns, "k", "the vault code", entities=["Vault"], **high))
    assert first.status_code == 200, first.text

    again = await call("memory.set", _set(ns, "k", "the vault code", tags=["kept"], **high))
    assert again.status_code == 200, again.text
    head = await _head_row(pg_conn, org, ns, "k")
    assert int(head["version"]) == again.json()["version"] and "kept" in head["tags"]
    assert (head["sensitivity"], head["entities"]) == ("high", ["vault"])


async def test_the_entity_pass_lands_the_keys_that_did_not_move(
    call: Any, pg_conn: Any, org: str, ch_client: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A write to one key between the pass's read and its commit refuses the commit; the
    pass reads again and writes the other key's entities, on its head and on its search
    document, and the newer write's document keeps its own."""
    from server.core import pg
    from server.core.ch import get_client
    from server.memory.store import entities

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    for key in ("k1", "k2"):
        assert (
            await call("memory.set", _set(ns, key, f"{key} works with Alice"))
        ).status_code == 200
    items = [
        _entity_item(org, ns, await _head_row(pg_conn, org, ns, key), [key]) for key in ("k1", "k2")
    ]
    real = entities.insert_versions_over_heads
    commits: list[list[str]] = []

    async def write_k2_first(rows: Any, read: Any, *, ch: Any, then: Any) -> Any:
        commits.append(sorted(r["memory_key"] for r in rows))
        if len(commits) == 1:
            moved = await call("memory.set", _set(ns, "k2", "k2 works with Bob"))
            assert moved.status_code == 200, moved.text
        return await real(rows, read, ch=ch, then=then)

    monkeypatch.setattr(entities, "insert_versions_over_heads", write_k2_first)
    ch = get_client()
    await ch.connect()
    try:
        written = await entities.apply_entities_batch(items)
    finally:
        await ch.disconnect()
        await pg.close_pool()
    assert commits == [["k1", "k2"], ["k1"]]
    assert written["memory"] == 1
    assert (await _head_row(pg_conn, org, ns, "k1"))["entities"] == ["k1"]
    k2 = await _head_row(pg_conn, org, ns, "k2")
    assert k2["value"] == '"k2 works with Bob"' and "k2" not in (k2.get("entities") or [])
    documents = ch_client.query(
        "SELECT memory_key, entities FROM loom.memory_embeddings FINAL "
        "WHERE org = {org:String} AND namespace = {ns:String} AND tombstoned_at IS NULL",
        parameters={"org": org, "ns": ns},
    ).result_rows
    assert {key for key, _ in documents} == {"k1", "k2"}, documents
    assert all(entities == ["k1"] for key, entities in documents if key == "k1"), documents
    assert all("k2" not in entities for key, entities in documents if key == "k2"), documents


async def test_a_reject_is_the_authoritys_head_and_clickhouses_row(
    call: Any, pg_conn: Any, org: str, ch_client: Any
) -> None:
    """memory.reject commits a revision over the head and publishes it: the Postgres head
    and ClickHouse's memory row both read rejected, with the reason."""
    ns = f"pg-{uuid.uuid4().hex[:8]}"
    assert (await call("memory.set", _set(ns, "k", "a fact to reject"))).status_code == 200
    await _published(pg_conn, org)
    assert _live_sweep_vectors(ch_client, org, ns, "a") >= 1
    before = int((await _head_row(pg_conn, org, ns, "k"))["version"])
    body = {"namespace": ns, "agent": "a", "memory_key": "k", "rejection_reason": "wrong"}
    rejected = await call("memory.reject", body)
    assert rejected.status_code == 200 and rejected.json()["rejected"] is True, rejected.text
    head = await _head_row(pg_conn, org, ns, "k")
    assert (head["status"], head["rejection_reason"]) == ("rejected", "wrong")
    assert int(head["version"]) > before
    row = ch_client.query(
        "SELECT status, rejection_reason FROM loom.memory FINAL "
        "WHERE org = {org:String} AND namespace = {ns:String} AND memory_key = 'k'",
        parameters={"org": org, "ns": ns},
    ).result_rows
    assert row == [("rejected", "wrong")]

    # the vectors are retired at the head's version too, so search serves no hit of it
    async def document_rejected() -> bool:
        rows = ch_client.query(
            "SELECT status, version FROM loom.memory_embeddings FINAL "
            "WHERE org = {org:String} AND namespace = {ns:String} AND memory_key = 'k'",
            settings=_SEQUENTIAL,
            parameters={"org": org, "ns": ns},
        ).result_rows
        return rows == [("rejected", int(head["version"]))]

    await eventually(document_rejected, description="the vector row reads rejected at the head")


async def test_health_reports_the_synchronous_standby(
    control_plane_url: str, pg_authority: str
) -> None:
    """The CI primary waits for its one standby (`dev/ci_start_postgres.sh`)."""
    if os.environ.get("LOOM_PG_STANDBY") == "0":
        pytest.skip("Postgres started without a synchronous standby")
    async with httpx.AsyncClient(base_url=control_plane_url, timeout=30) as c:
        health = (await c.get("/v1/health?include=postgres")).json()
    assert health["postgres"]["standby"] == "synchronous", health


async def test_a_strong_bulk_read_opens_the_axes_as_clickhouse_does(
    call: Any, pg_conn: Any, org: str
) -> None:
    """The heads a bulk touch or a proposal decision copies come from Postgres with the
    identity's axes opened as ClickHouse's bulk read opens them: '*' opens an axis, a
    pinned user filters under the wildcard agent, and the newest head answers a key."""
    from server.core import pg
    from server.identity.domain.read_scope import WHOLE_NAMESPACE
    from server.memory.store import reads

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    for agent, user, value in (("a", "u1", "u1's note"), ("b", "u2", "u2's note")):
        body = {**_set(ns, "k", value), "agent": agent, "user_id": user}
        assert (await call("memory.set", body)).status_code == 200, value

    async def _users(agent: str, user: str) -> list[str]:
        ident = reads.Identity(org=org, namespace=ns, agent=agent, user_id=user, session_id="-")
        got = await reads.get_many_by_keys(ident, ["k", "none"], strong=True, scope=WHOLE_NAMESPACE)
        return [r.user_id for r in got]

    try:
        assert await _users("*", "u1") == ["u1"]
        assert await _users("a", "*") == ["u1"]
        assert await _users("*", "-") == ["u2"]  # every user: the newest head
        assert await _users("a", "u2") == []
    finally:
        await pg.close_pool()


async def test_a_long_value_found_through_its_chunk_is_served(call: Any, pg_conn: Any) -> None:
    """A long value whose match is only in a passage past its embedded head comes back as
    its memory: the chunk folded onto it is checked by its parent's key."""
    ns = f"pg-{uuid.uuid4().hex[:8]}"
    filler = " ".join(f"routine maintenance log line {i} with nothing notable." for i in range(90))
    value = filler + " The quarterly zebrafish calibration happens in the north lab."
    assert (await call("memory.set", _set(ns, "lab-log", value))).status_code == 200
    out = (
        await call(
            "memory.search",
            {"namespace": ns, "agent": "a", "query": "zebrafish calibration north lab"},
        )
    ).json()
    assert "lab-log" in [h["memory_key"] for h in out["results"]], out
    assert out["stale_dropped"] == 0


async def _parked_page(call: Any, query: dict[str, Any], handle: str) -> dict[str, Any]:
    for _ in range(50):
        page = (await call("memory.search", {**query, "page": handle})).json()
        if page.get("abstain_code") != "page_expired":
            return page
        await asyncio.sleep(0.1)
    raise AssertionError(f"page {handle} was never readable")


async def test_a_page_is_refilled_and_the_next_page_skips_the_stale_hit(
    call: Any, pg_conn: Any, org: str
) -> None:
    ns = f"pg-{uuid.uuid4().hex[:8]}"
    for i in range(8):
        r = await call("memory.set", _set(ns, f"deploy-{i}", f"deploy note {i}: the release train"))
        assert r.status_code == 200, r.text
    query = {"namespace": ns, "agent": "a", "query": "deploy note release train", "top_k": 3}
    first = (await call("memory.search", {**query, "paging": True})).json()
    keys = [h["memory_key"] for h in first["results"]]
    assert len(keys) == 3 and first["next_page"], first
    # One served key and one parked key are deleted in Postgres only. A page is parked
    # by an asynchronous insert: read it once it is there.
    parked = await _parked_page(call, query, first["next_page"])
    victims = [keys[0], parked["results"][0]["memory_key"]]
    await pg_conn.execute(
        "UPDATE loom.memory_current SET row = jsonb_set(row, '{tombstoned_at}', "
        "to_jsonb('2026-01-01T00:00:00'::text)) "
        "WHERE org = $1 AND namespace = $2 AND memory_key = ANY($3::text[])",
        org,
        ns,
        victims,
    )
    again = (await call("memory.search", {**query, "paging": True})).json()
    served = [h["memory_key"] for h in again["results"]]
    assert len(served) == 3 and not set(served) & set(victims), again
    assert again["stale_dropped"] >= 1
    later = await _parked_page(call, query, again["next_page"])
    assert not {h["memory_key"] for h in later["results"]} & set(victims), later


async def test_the_census_finds_an_erased_memory_that_came_back(
    call: Any, pg_conn: Any, org: str
) -> None:
    from server.core import pg
    from server.erasure.store.steps_pg import pg_residue

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    assert (await call("memory.set", _set(ns, "k", "a fact to erase"))).status_code == 200
    await pg_conn.execute(
        "CREATE TEMP TABLE kept AS SELECT * FROM loom.memory_current "
        f"WHERE org = '{org}' AND namespace = '{ns}'"
    )
    r = await call(
        "erasure.request", {"scope_type": "namespace", "scope_value": ns, "requester": "t"}
    )
    assert r.json()["status"] == "completed", r.text
    # The head is put back, as a write that slipped past the erasure would.
    columns = "org, namespace, agent, user_id, session_id, memory_key, memory_id, version, seq, content_sha256, row"
    await pg_conn.execute(f"INSERT INTO loom.memory_current ({columns}) SELECT {columns} FROM kept")
    try:
        residue = await pg_residue(org, "namespace", ns)
    finally:
        await pg.close_pool()
    assert residue["pg:loom.memory_current"] == 1, residue


async def test_a_folded_chunk_is_served_by_its_writers_head(
    call: Any, pg_conn: Any, org: str
) -> None:
    """The check a chunk folded onto its parent gets, against the real heads: its
    writer's live head of the parent key passes, another user's does not."""
    from server.core import pg
    from server.memory.api.models_search import _MemorySearchHit
    from server.memory.app.search import pg_validation
    from server.memory.app.set_chunks import set_chunk_identities

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    assert (await call("memory.set", _set(ns, "long", "a long value " * 200))).status_code == 200

    def folded(user: str) -> Any:
        hit = _MemorySearchHit(
            memory_key="long",
            memory_type="semantic",
            content_excerpt="x",
            distance=0.1,
            similarity=0.9,
            namespace=ns,
            score_components={"folded_from_chunk": 1.0},
        )
        index, sha = min(set_chunk_identities("a long value " * 200, "semantic", "long"))
        hit._row_chunk = ("a", user, index, sha)
        return hit

    try:
        stale = await pg_validation.stale_flags(org, ns, [folded("-"), folded("someone")])
    finally:
        await pg.close_pool()
    assert stale == [False, True]


async def test_a_namespace_named_like_a_policy_scope_is_refused(call: Any, pg_conn: Any) -> None:
    r = await call("memory.set", _set("*", "k", "a fact"))
    assert r.status_code in (400, 403, 422), r.text


@pytest.mark.usefixtures("process_ch")
async def test_an_erasure_takes_an_in_flight_requests_claim(
    call: Any, pg_conn: Any, org: str
) -> None:
    """A claim a request still holds is fenced by the org's erasure: its commit then
    finds no claim under its token and is refused, so it stores no answer."""
    from server.core import pg
    from server.core.hashing import sha256_value
    from server.memory.store import pg_memory

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    assert (await call("memory.set", _set(ns, "k", "a fact in flight"))).status_code == 200
    row = await _head_row(pg_conn, org, ns)
    key = uuid.uuid4().hex
    await pg_conn.execute(
        "INSERT INTO loom.idempotency (org, key_hash, subject, operation, request_digest, "
        "state, lease_token, lease_until, expires_at) VALUES ($1, $2, 's', 'memory.set', 'h', "
        "'running', 1, now() + interval '1 minute', now() + interval '1 day')",
        org,
        key,
    )
    r = await call(
        "erasure.request", {"scope_type": "namespace", "scope_value": ns, "requester": "t"}
    )
    assert r.json()["status"] == "completed", r.text
    # Fenced, not deleted: a retry takes it over above the erased request's token.
    assert (
        await pg_conn.fetchval(
            "SELECT lease_token FROM loom.idempotency WHERE org = $1 AND key_hash = $2", org, key
        )
        == 2
    )
    row["memory_id"], row["version"] = str(uuid.uuid4()), int(row["version"]) + 1
    value = "A different request must still honor the fenced claim"
    row["value"], row["content_sha256"] = json.dumps(value), sha256_value(value)
    try:
        with pytest.raises(pg_memory.IdempotencyFenced):
            await pg_memory.commit_versions(
                [row], [{}], writer="human:test", rules={}, idempotency=(org, key, 1)
            )
    finally:
        await pg.close_pool()


async def test_scoped_claims_come_back_in_journal_order(call: Any, pg_conn: Any, org: str) -> None:
    """A namespace's claims come back in the order they were taken, its journal's: the
    pass publishes them oldest first."""
    from server.core import pg
    from server.memory.store import pg_memory

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    for i in range(6):
        assert (await call("memory.set", _set(ns, f"k{i}", f"fact {i}"))).status_code == 200
    await _published(pg_conn, org)
    seqs = [
        r["seq"]
        for r in await pg_conn.fetch(
            "SELECT seq FROM loom.memory_revisions WHERE org = $1 AND namespace = $2 "
            "ORDER BY seq DESC",
            org,
            ns,
        )
    ]
    for seq in seqs:  # newest first, so the table's own order is not the answer
        await pg_conn.execute(
            "INSERT INTO loom.memory_deliveries (org, namespace, seq, targets, lease_until) "
            "VALUES ($1, $2, $3, 1, now() - interval '1 second') ON CONFLICT DO NOTHING",
            org,
            ns,
            seq,
        )
    try:
        claimed = await pg_memory.claim_due(10, scope=(org, ns), refused=[])
        assert [c.seq for c in claimed] == sorted(seqs)
    finally:
        await pg_conn.execute(
            "DELETE FROM loom.memory_deliveries WHERE org = $1 AND namespace = $2", org, ns
        )
        await pg.close_pool()


async def test_a_delivery_past_its_attempts_is_parked_or_gets_its_stub_at_its_claim(
    call: Any, pg_conn: Any, org: str
) -> None:
    """A delivery past LOOM_PG_DELIVERY_MAX_ATTEMPTS that is not parked (the setting was
    lowered) never holds its namespace back unseen: one owing its memory row, only its
    audit row or only its decision record's retirement is parked by the claim, and one
    owing its search document and not its memory row is claimed for its stub, unless that
    stub stopped the process (held)."""
    from server.core import pg
    from server.memory.store import pg_memory
    from server.settings import settings

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    for i in range(6):
        assert (await call("memory.set", _set(ns, f"k{i}", f"fact {i}"))).status_code == 200
    await _published(pg_conn, org)
    seqs = [
        r["seq"]
        for r in await pg_conn.fetch(
            "SELECT seq FROM loom.memory_revisions WHERE org = $1 AND namespace = $2 ORDER BY seq",
            org,
            ns,
        )
    ]
    # The fifth owes only its document, and its stub stopped the process; the last owes
    # only its decision record's retirement.
    owes = (1, 2, 4, 6, 2, pg_memory.DECISION_RECORD)
    for seq, targets, held in zip(seqs, owes, (False,) * 4 + (True, False), strict=True):
        await pg_conn.execute(
            "INSERT INTO loom.memory_deliveries "
            "(org, namespace, seq, targets, lease_until, attempts, held) "
            "VALUES ($1, $2, $3, $4, now() - interval '1 second', $5, $6)",
            org,
            ns,
            seq,
            targets,
            settings.pg_delivery_max_attempts,
            held,
        )
    try:
        claimed = await pg_memory.claim_due(10, scope=(org, ns), refused=[])
        assert sorted(c.targets for c in claimed) == [2, 6]
        assert (
            await pg_memory.claim_due(10, scope=(org, ns), refused=[]) == []
        )  # the rest are leased
    finally:
        await pg.close_pool()
    parked = await pg_conn.fetch(
        "SELECT targets, attempts, fenced_until BETWEEN now() - interval '1 minute' "
        "AND now() AS kept FROM loom.memory_deliveries WHERE org = $1 AND namespace = $2 "
        "AND lease_until = 'infinity' ORDER BY targets",
        org,
        ns,
    )
    limit = settings.pg_delivery_max_attempts
    assert [(r["targets"], r["attempts"]) for r in parked] == [
        (1, limit),
        (2, limit + 1),
        (4, limit),
        (pg_memory.DECISION_RECORD, limit),
    ]
    # Each park keeps the last holder's lease, which a wait still covers.
    assert all(r["kept"] for r in parked)


async def test_a_hit_of_another_type_or_older_content_is_not_served(
    call: Any, pg_conn: Any, org: str
) -> None:
    from server.core import pg
    from server.memory.api.models_search import _MemorySearchHit
    from server.memory.app.search import pg_validation

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    first = (await call("memory.set", _set(ns, "k", "the first content"))).json()
    second = (await call("memory.set", _set(ns, "k", "the second content"))).json()

    def hit(memory_type: str, version: int) -> Any:
        h = _MemorySearchHit(
            memory_key="k",
            memory_type=memory_type,
            content_excerpt="x",
            distance=0.1,
            similarity=0.9,
            namespace=ns,
        )
        h._row_identity, h._row_version = ("a", "-", "-"), version
        return h

    current = hit("semantic", second["version"])
    try:
        stale = await pg_validation.stale_flags(
            org,
            ns,
            [current, hit("episodic", second["version"]), hit("semantic", first["version"])],
        )
    finally:
        await pg.close_pool()
    assert stale == [False, True, True]


@pytest.mark.usefixtures("process_ch")
async def test_a_retry_that_retakes_an_erased_claim_never_lets_the_old_request_commit(
    call: Any, pg_conn: Any, org: str
) -> None:
    """An erasure fences a claim in flight (its token advanced); a retry then takes the
    key over above it. The original request, still holding the first token, is refused."""
    from server.core import pg
    from server.erasure.store.steps_pg import delete_pg_idempotency
    from server.memory.store import pg_memory

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    assert (await call("memory.set", _set(ns, "k", "a fact"))).status_code == 200
    row = await _head_row(pg_conn, org, ns)
    key = uuid.uuid4().hex
    await pg_conn.execute(
        "INSERT INTO loom.idempotency (org, key_hash, subject, operation, request_digest, "
        "state, lease_token, lease_until, expires_at) VALUES ($1, $2, 's', 'memory.set', 'h', "
        "'running', 1, now() + interval '1 minute', now() + interval '1 day')",
        org,
        key,
    )
    row["memory_id"], row["memory_key"] = str(uuid.uuid4()), "k2"
    try:
        await delete_pg_idempotency(org)
        # The retry's takeover, as `check_owned` does past the claim's lease.
        await pg_conn.execute(
            "UPDATE loom.idempotency SET lease_token = lease_token + 1, "
            "lease_until = now() + interval '1 minute' WHERE org = $1 AND key_hash = $2",
            org,
            key,
        )
        with pytest.raises(pg_memory.IdempotencyFenced):
            await pg_memory.commit_versions(
                [row], [{}], writer="human:test", rules={}, idempotency=(org, key, 1)
            )
    finally:
        await pg.close_pool()
    assert (
        await pg_conn.fetchval(
            "SELECT lease_token FROM loom.idempotency WHERE org = $1 AND key_hash = $2", org, key
        )
        == 3
    )


async def test_a_redaction_fences_the_claim_still_sending_the_old_text(
    call: Any, pg_conn: Any, org: str, ch_client: Any
) -> None:
    """A delivery claimed before a redaction is fenced by it: its holder can no longer
    renew it, and the next claim publishes the scrubbed text."""
    from server.core import pg
    from server.memory.store import pg_memory

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    first = (await call("memory.set", _set(ns, "k", "the token is hunter2"))).json()
    await _published(pg_conn, org)
    assert (await call("memory.set", _set(ns, "k", "the token was rotated"))).status_code == 200
    await _published(pg_conn, org)
    seq = await pg_conn.fetchval(
        "SELECT seq FROM loom.memory_revisions WHERE org = $1 AND namespace = $2 AND version = $3",
        org,
        ns,
        first["version"],
    )
    # A worker's claim of the first revision, its lease run out long ago and no one else's
    # claim since: its holder (a slow publish) would renew it under the same token.
    await pg_conn.execute(
        "INSERT INTO loom.memory_deliveries (org, namespace, seq, targets, lease_token, "
        "lease_until) VALUES ($1, $2, $3, $4, 2, now() - interval '10 minutes')"
        f"{_OVER_SETTLED}",
        org,
        ns,
        seq,
        pg_memory.MEMORY_ROW | pg_memory.SEARCH_DOC,
    )
    r = await call(
        "memory.redact",
        {"memory_id": first["memory_id"], "version": first["version"], "reason": "leak"},
    )
    assert r.status_code == 200 and r.json()["redacted"] is True, r.text
    fenced = await pg_conn.fetchrow(
        "SELECT lease_token, lease_until <= now() AS ended FROM loom.memory_deliveries "
        "WHERE org = $1 AND namespace = $2 AND seq = $3",
        org,
        ns,
        seq,
    )
    assert (fenced["lease_token"], fenced["ended"]) == (3, True)
    claim = pg_memory.Claimed(
        org=org,
        namespace=ns,
        seq=seq,
        targets=pg_memory.MEMORY_ROW | pg_memory.SEARCH_DOC,
        lease_token=2,
        attempts=0,
        row={},
        audit={},
        deadline=0.0,
    )
    try:
        assert await pg_memory.renew([claim]) == []
    finally:
        await pg.close_pool()
    # A search's barrier publishes the delivery under a new claim.
    r = await call("memory.search", {"namespace": ns, "query": "the token"})
    assert r.status_code == 200, r.text
    owed = await pg_conn.fetchval(
        "SELECT coalesce(max(targets), 0) FROM loom.memory_deliveries "
        "WHERE org = $1 AND namespace = $2 AND seq = $3",
        org,
        ns,
        seq,
    )
    assert owed == 0
    # Every copy, merged or not: the row republished and the history it fed.
    for table in ("loom.memory", "loom.memory_versions"):
        values = ch_client.query(
            f"SELECT value FROM {table} WHERE org = {{o:String}} AND namespace = {{n:String}}",
            settings=_SEQUENTIAL,
            parameters={"o": org, "n": ns},
        ).result_rows
        assert values and not any("hunter2" in str(v) for (v,) in values), table


@pytest.mark.parametrize("lease", ["live", "parked"])
async def test_a_redaction_reads_a_live_claims_lease_and_leaves_a_parked_one_parked(
    call: Any, pg_conn: Any, org: str, lease: str
) -> None:
    """Called in-process: the wait it returns is the live holder's lease, which the fence
    ends and keeps, so a retry of the call waits it out again; a parked delivery (whose
    rows ClickHouse never took) is fenced but stays parked."""
    from datetime import UTC, datetime

    from server.core import pg
    from server.memory.store import pg_memory

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    first = (await call("memory.set", _set(ns, "k", "the token is hunter2"))).json()
    # Publish the initial head before the next write can supersede it.
    await _published(pg_conn, org)
    assert (await call("memory.set", _set(ns, "k", "the token was rotated"))).status_code == 200
    await _published(pg_conn, org)
    seq = await pg_conn.fetchval(
        "SELECT seq FROM loom.memory_revisions WHERE org = $1 AND namespace = $2 AND version = $3",
        org,
        ns,
        first["version"],
    )
    # A park keeps the lease it ended, here one past a second ago.
    until, fence = (
        ("now() + interval '30 seconds'", "NULL")
        if lease == "live"
        else ("'infinity'", "now() - interval '1 second'")
    )
    await pg_conn.execute(
        "INSERT INTO loom.memory_deliveries (org, namespace, seq, targets, lease_token, "
        f"lease_until, fenced_until) VALUES ($1, $2, $3, $4, 2, {until}, {fence})"
        f"{_OVER_SETTLED}",
        org,
        ns,
        seq,
        pg_memory.MEMORY_ROW,
    )

    async def _redact() -> float:
        (left,), _ = await pg_memory.redact(
            (org, ns, "a", "-", "-", "k"),
            first["memory_id"],
            first["version"],
            when=datetime.now(UTC),
            reason_blob="leak",
            head=await _live_head(pg_conn, org, ns),
        )
        return float(left)

    try:
        left = await _redact()
        retried = await _redact()
    finally:
        await pg.close_pool()
    after = await pg_conn.fetchrow(
        "SELECT lease_token, lease_until = 'infinity' AS parked, lease_until <= now() AS ended "
        "FROM loom.memory_deliveries WHERE org = $1 AND namespace = $2 AND seq = $3",
        org,
        ns,
        seq,
    )
    assert after["lease_token"] == 4
    if lease == "live":
        assert 25 < retried <= left <= 30 and after["ended"]
    else:
        assert -3 < retried <= left < 0 and after["parked"]


async def test_a_retried_redaction_waits_out_a_copy_it_scrubbed_before(
    call: Any, pg_conn: Any, org: str
) -> None:
    """A touch copied the redacted text: the first call scrubs the copy and ends its
    delivery's lease, and a retry (one stopped while it waited) still reads that lease,
    though the copy is already redacted."""
    from datetime import UTC, datetime

    from server.core import pg
    from server.memory.store import pg_memory

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    first = (await call("memory.set", _set(ns, "k", "the safe code is 4711"))).json()
    touched = await call(
        "memory.touch", {"namespace": ns, "agent": "a", "memory_key": "k", "ttl_seconds": 3600}
    )
    assert touched.status_code == 200, touched.text
    gone = await call("memory.delete", {"namespace": ns, "agent": "a", "memory_key": "k"})
    assert gone.status_code == 200, gone.text
    copy_seq = await pg_conn.fetchval(
        "SELECT seq FROM loom.memory_revisions WHERE org = $1 AND namespace = $2 "
        "AND version > $3 ORDER BY version LIMIT 1",
        org,
        ns,
        int(first["version"]),
    )
    await pg_conn.execute(
        "INSERT INTO loom.memory_deliveries (org, namespace, seq, targets, lease_token, "
        "lease_until) VALUES ($1, $2, $3, $4, 2, now() + interval '30 seconds')",
        org,
        ns,
        copy_seq,
        pg_memory.MEMORY_ROW,
    )

    async def _redact() -> list[float]:
        leases, _ = await pg_memory.redact(
            (org, ns, "a", "-", "-", "k"),
            first["memory_id"],
            int(first["version"]),
            when=datetime.now(UTC),
            reason_blob="leak",
            head=None,
        )
        return leases

    try:
        first_wait = max(await _redact())
        retried_wait = max(await _redact())
    finally:
        await pg.close_pool()
    assert 25 < retried_wait <= first_wait <= 30


async def test_a_claim_on_a_just_replaced_lease_moves_its_audit_row_to_the_outbox(
    call: Any, pg_conn: Any, org: str
) -> None:
    """The audit row goes to the outbox, due once the replaced holder's insert of it can
    no longer land, and the delivery owes it no more."""
    from server.core import pg
    from server.memory.store import pg_memory

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    assert (await call("memory.set", _set(ns, "k", "a fact"))).status_code == 200
    await _published(pg_conn, org)
    seq = await pg_conn.fetchval(
        "SELECT seq FROM loom.memory_revisions WHERE org = $1 AND namespace = $2", org, ns
    )
    await pg_conn.execute(
        "INSERT INTO loom.memory_deliveries (org, namespace, seq, targets, lease_token, "
        "lease_until) VALUES ($1, $2, $3, $4, 2, now() + interval '30 seconds')",
        org,
        ns,
        seq,
        pg_memory.MEMORY_ROW | pg_memory.AUDIT_ROW,
    )
    claim = pg_memory.Claimed(
        org=org,
        namespace=ns,
        seq=int(seq),
        targets=pg_memory.MEMORY_ROW | pg_memory.AUDIT_ROW,
        lease_token=2,
        attempts=0,
        row={},
        audit={},
        deadline=0.0,
        replaced_lease_s=-2.0,
    )
    try:
        await pg_memory.defer_audits([claim], 10.0)
    finally:
        await pg.close_pool()
    due_in = await pg_conn.fetchval(
        "SELECT extract(epoch FROM due_at - now()) FROM loom.audit_outbox "
        "WHERE org = $1 AND namespace = $2",
        org,
        ns,
    )
    assert 6 < float(due_in) <= 8  # 10 s past a lease that ended 2 s ago
    targets = await pg_conn.fetchval(
        "SELECT targets FROM loom.memory_deliveries WHERE org = $1 AND namespace = $2 AND seq = $3",
        org,
        ns,
        seq,
    )
    assert targets == pg_memory.MEMORY_ROW


async def test_a_claim_measures_the_lease_it_replaced_by_its_fence(
    call: Any, pg_conn: Any, org: str
) -> None:
    """A redaction fenced the delivery: its lease ended, but the holder may send until its
    fence, and the claim measures what it replaced by that."""
    from server.core import pg
    from server.memory.store import pg_memory

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    assert (await call("memory.set", _set(ns, "k", "a fact"))).status_code == 200
    await _published(pg_conn, org)
    seq = await pg_conn.fetchval(
        "SELECT seq FROM loom.memory_revisions WHERE org = $1 AND namespace = $2", org, ns
    )
    await pg_conn.execute(
        "INSERT INTO loom.memory_deliveries (org, namespace, seq, targets, lease_token, "
        "lease_until, fenced_until) VALUES ($1, $2, $3, $4, 2, now() - interval '1 second', "
        "now() + interval '20 seconds')",
        org,
        ns,
        seq,
        pg_memory.AUDIT_ROW,
    )
    try:
        (claim,) = await pg_memory.claim_due(10, scope=(org, ns), refused=[])
    finally:
        await pg.close_pool()
    assert 15 < claim.replaced_lease_s <= 20


async def test_a_user_erasure_run_again_waits_out_what_an_earlier_run_removed(
    call: Any, pg_conn: Any, org: str
) -> None:
    """A user's scope reads the org's evidence: a run that finds the user's rows gone still
    waits out the publishers the earlier run removed."""
    from server.core import pg
    from server.core.ch import get_client
    from server.erasure.store import steps_pg
    from server.memory.store import pg_memory

    ns, user = f"pg-{uuid.uuid4().hex[:8]}", f"u-{uuid.uuid4().hex[:6]}"
    assert (await call("memory.set", _set(ns, "k", "a fact", user_id=user))).status_code == 200
    await _published(pg_conn, org)
    seq = await pg_conn.fetchval(
        "SELECT seq FROM loom.memory_revisions WHERE org = $1 AND namespace = $2", org, ns
    )
    await pg_conn.execute(
        "INSERT INTO loom.memory_deliveries (org, namespace, seq, targets, lease_token, "
        "lease_until) VALUES ($1, $2, $3, $4, 2, now() + interval '20 seconds')",
        org,
        ns,
        seq,
        pg_memory.MEMORY_ROW,
    )
    ch = get_client()
    await ch.connect()
    try:
        removed, leases = await steps_pg._erase_once(org, None, user)
        assert removed == 2 and 15 < max(leases) <= 20
        removed, leases = await steps_pg._erase_once(org, None, user)
        assert removed == 0 and 15 < max(leases) <= 20
    finally:
        try:
            await ch.disconnect()
        finally:
            await pg.close_pool()


@pytest.mark.usefixtures("pg_authority")
async def test_a_same_key_write_in_another_session_retires_a_first_write_at_once(
    call: Any, pg_conn: Any, org: str
) -> None:
    """Under `newest_wins`, the same user's write of a key in another session retires the
    first one, which answered at its commit, though ClickHouse may not hold it yet: the
    supersession reads the authority's heads."""
    ns = f"pg-{uuid.uuid4().hex[:8]}"
    registered = await call(
        "namespace.register",
        {"namespace": ns, "owner_email": "w@example.com", "default_conflict_policy": "newest_wins"},
    )
    assert registered.status_code == 200, registered.text
    for session, value in (("s1", "the editor is vim"), ("s2", "the editor is helix")):
        w = await call(
            "memory.set",
            _set(ns, "user/pref/editor", value, user_id="u", session_id=session),
        )
        assert w.status_code == 200, w.text
    statuses = {
        r["session_id"]: r["status"]
        for r in await pg_conn.fetch(
            "SELECT session_id, coalesce(row->>'status', 'active') AS status "
            "FROM loom.memory_current "
            "WHERE org = $1 AND namespace = $2",
            org,
            ns,
        )
    }
    assert statuses == {"s1": "superseded", "s2": "active"}


@pytest.mark.usefixtures("pg_authority")
async def test_a_handed_over_delivery_is_due_at_once_and_only_under_the_commits_token(
    call: Any, pg_conn: Any, org: str
) -> None:
    """A flush hands over what it will not send (`pg_memory.hand_over`): the commit's
    lease on it ends now, so the delivery worker takes it at once; a delivery another
    publisher has taken since, under a newer token, keeps its lease."""
    from server.core import pg
    from server.memory.store import pg_memory

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    for key in ("k1", "k2"):
        assert (await call("memory.set", _set(ns, key, f"a fact {key}"))).status_code == 200
    await _published(pg_conn, org)
    an_hour = timedelta(hours=1)
    mine = await _unpublished(
        pg_conn, org, ns, "k1", {"tags": ["x"]}, pg_memory.MEMORY_ROW, an_hour
    )
    taken = await _unpublished(
        pg_conn, org, ns, "k2", {"tags": ["x"]}, pg_memory.MEMORY_ROW, an_hour
    )
    await pg_conn.execute(
        "UPDATE loom.memory_deliveries SET lease_token = lease_token + 1 "
        "WHERE (org, namespace, seq) = ($1, $2, $3)",
        org,
        ns,
        taken,
    )
    try:
        await pg_memory.hand_over([(org, ns, mine), (org, ns, taken)])
    finally:
        await pg.close_pool()
    due = {
        r["seq"]: r["due"]
        for r in await pg_conn.fetch(
            "SELECT seq, lease_until <= now() AS due FROM loom.memory_deliveries "
            "WHERE org = $1 AND namespace = $2 AND seq = ANY($3::bigint[])",
            org,
            ns,
            [mine, taken],
        )
    }
    assert due == {mine: True, taken: False}
    await pg_conn.execute(  # the worker would wait out the taken one's hour
        "UPDATE loom.memory_deliveries SET lease_until = now() WHERE org = $1 AND seq = $2",
        org,
        taken,
    )


async def _owing_old_vectors(pg_conn: Any, org: str, ns: str) -> int:
    """A later revision of `k`, made 'high' and now its head, committed by a writer that
    stopped before retiring the old vectors: its delivery owes only that, its lease run
    out. Its seq."""
    from server.memory.store import pg_memory

    return await _unpublished(pg_conn, org, ns, "k", {"sensitivity": "high"}, pg_memory.OLD_VECTORS)


async def _unpublished(
    pg_conn: Any,
    org: str,
    ns: str,
    key: str,
    change: dict[str, Any],
    targets: int,
    lease: timedelta = timedelta(seconds=-1),
) -> int:
    """A later revision of `key` with `change`, now its head, committed by a writer that
    stopped before publishing it: its delivery owes `targets`, its lease ending `lease`
    from now (run out by default). A `content_sha256` in `change` is also the typed column
    of both rows, which head readers lay over `row`. Its seq."""
    async with pg_conn.transaction():
        seq = await pg_conn.fetchval(
            "UPDATE loom.scope_generations SET generation = generation + 1 "
            "WHERE org = $1 AND scope = $2 RETURNING generation",
            org,
            ns,
        )
        await pg_conn.execute(
            "INSERT INTO loom.memory_revisions (org, namespace, seq, user_id, memory_id, "
            "version, content_sha256, actor, source_class, row, audit) "
            "SELECT org, namespace, $3, user_id, memory_id, version + 1, "
            "coalesce($5::jsonb->>'content_sha256', content_sha256), actor, source_class, "
            "row || $5::jsonb || jsonb_build_object('version', version + 1), "
            "audit FROM loom.memory_revisions "
            "WHERE org = $1 AND namespace = $2 AND row->>'memory_key' = $4 "
            "ORDER BY seq DESC LIMIT 1",
            org,
            ns,
            seq,
            key,
            change,
        )
        await pg_conn.execute(
            "UPDATE loom.memory_current c SET version = r.version, seq = r.seq, "
            "content_sha256 = r.content_sha256, row = r.row "
            "FROM loom.memory_revisions r WHERE (r.org, r.namespace, r.seq) = ($1, $2, $3) "
            "AND (c.org, c.namespace) = ($1, $2) AND c.memory_key = r.row->>'memory_key'",
            org,
            ns,
            seq,
        )
        await pg_conn.execute(
            "INSERT INTO loom.memory_deliveries (org, namespace, seq, targets, lease_until) "
            "VALUES ($1, $2, $3, $4, now() + $5::interval)",
            org,
            ns,
            seq,
            targets,
            lease,
        )
    return int(seq)


@pytest.mark.usefixtures("pg_authority")
async def test_heads_by_keys_read_a_deleted_head_from_postgres_only_when_asked(
    call: Any, org: str
) -> None:
    """`heads_by_keys` leaves a deleted head out unless asked, and `head_versions` answers
    its version all the same."""
    from server.core import pg
    from server.memory.store import pg_memory

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    for k in ("live", "deleted"):
        assert (await call("memory.set", _set(ns, k, f"a fact about {k}"))).status_code == 200
    deleted = {"namespace": ns, "agent": "a", "memory_key": "deleted"}
    assert (await call("memory.delete", deleted)).status_code == 200
    keys = [(org, ns, "a", "-", "-", k) for k in ("live", "deleted")]
    try:
        assert sorted(k[5] for k in await pg_memory.heads_by_keys(keys)) == ["live"]
        both = await pg_memory.heads_by_keys(keys, include_tombstoned=True)
        assert sorted(k[5] for k in both) == ["deleted", "live"]
        assert both[keys[1]]["tombstoned_at"] is not None
        versions = await pg_memory.head_versions(keys)
        assert versions[keys[1]] == int(both[keys[1]]["version"])
    finally:
        await pg.close_pool()


async def test_reconcile_status_holds_back_what_the_authority_has_not_published(
    call: Any, pg_conn: Any, org: str, ch_client: Any
) -> None:
    """A reject committed with its vectors copied but its memory row not published, a
    delete not published and an erased key are held back; a published divergence is
    mirrored. Once the reject publishes, its key no longer diverges."""
    import server.memory.store as memory_repo
    from server.core import pg
    from server.core.ch import get_client, sequential_reads
    from server.memory.app import pg_delivery
    from server.memory.store import pg_memory

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    keys = ("rejected", "deleted", "erased", "published")
    for k in keys:
        assert (
            await call("memory.set", _set(ns, k, f"an embedded fact about {k}"))
        ).status_code == 200
    # The divergence cases need both initial memory rows and their vectors.
    await _published(pg_conn, org)
    ident = {k: (org, ns, "a", "-", "-", k) for k in keys}

    def statuses() -> dict[str, str]:
        rows = ch_client.query(
            "SELECT memory_key, status FROM loom.memory_embeddings FINAL WHERE org = {o:String} "
            "AND namespace = {n:String} AND tombstoned_at IS NULL",
            settings=_SEQUENTIAL,
            parameters={"o": org, "n": ns},
        ).result_rows
        return dict(rows)

    def memory_status(key: str) -> str:
        rows = ch_client.query(
            "SELECT status FROM loom.memory FINAL WHERE org = {o:String} AND namespace = {n:String} "
            "AND memory_key = {k:String}",
            settings=_SEQUENTIAL,
            parameters={"o": org, "n": ns, "k": key},
        ).result_rows
        return str(rows[0][0]) if rows else ""

    ch = get_client()
    async with contextlib.AsyncExitStack() as cleanup:
        cleanup.push_async_callback(pg.close_pool)
        await ch.connect()
        cleanup.push_async_callback(ch.disconnect)
        # The hour-leased deliveries must not outlive the test.
        cleanup.push_async_callback(
            pg_conn.execute,
            "DELETE FROM loom.memory_deliveries WHERE org = $1 AND namespace = $2",
            org,
            ns,
        )
        # Leased for an hour, so the delivery worker leaves them; the test releases the
        # reject's alone.
        owed = pg_memory.MEMORY_ROW | pg_memory.AUDIT_ROW
        an_hour = timedelta(hours=1)
        rejected = {"status": "rejected"}
        seq = await _unpublished(pg_conn, org, ns, "rejected", rejected, owed, an_hour)
        version, sha = await pg_conn.fetchrow(
            "SELECT version, content_sha256 FROM loom.memory_current WHERE org = $1 "
            "AND namespace = $2 AND memory_key = 'rejected'",
            org,
            ns,
        )
        with sequential_reads():
            await memory_repo.reject_embedding_rows([(ident["rejected"], int(version), sha)], ch=ch)
        tombstoned = {"tombstoned_at": "2026-01-01T00:00:00"}
        await _unpublished(pg_conn, org, ns, "deleted", tombstoned, owed, an_hour)
        for k in ("deleted", "erased", "published"):
            vectors = await memory_repo.live_embedding_rows_for_key(
                ch, org=org, namespace=ns, agent="a", user_id="-", session_id="-", memory_key=k
            )
            assert vectors
            # Corrupt the projection directly; publication admission refuses this mismatch.
            await ch.insert(
                "loom.memory_embeddings",
                [
                    memory_repo.build_embedding_row(
                        **(
                            {
                                c: v
                                for c, v in vector.items()
                                if c in memory_repo.EMBEDDING_PERSISTED_COLS
                            }
                            | {
                                "status": "superseded",
                                "version": memory_repo.reemit_version(vector),
                            }
                        )
                    )
                    for vector in vectors
                ],
            )
        await pg_conn.execute(
            "DELETE FROM loom.memory_current WHERE org = $1 AND namespace = $2 "
            "AND memory_key = 'erased'",
            org,
            ns,
        )
        out = await memory_repo.reconcile_embedding_status(org, ns, dry_run=False, ch=ch)
        assert (out["held_back"], out["divergent_rows"], out["mirrored"]) == (3, 1, 1)
        assert statuses() == {
            "rejected": "rejected",
            "deleted": "superseded",
            "erased": "superseded",
            "published": "active",
        }
        await pg_conn.execute(
            "UPDATE loom.memory_deliveries SET lease_until = now() - interval '1 second' "
            "WHERE org = $1 AND namespace = $2 AND seq = $3",
            org,
            ns,
            seq,
        )
        # Whoever claims it, this test or the server's delivery worker, publishes it.
        published_here = await pg_delivery.deliver_namespace(org, ns)

        async def published() -> bool:
            return memory_status("rejected") == "rejected"

        await eventually(
            published,
            description=f"the reject published ({published_here} deliveries by this test)",
        )
        out = await memory_repo.reconcile_embedding_status(org, ns, dry_run=True, ch=ch)
        assert (out["held_back"], out["divergent_rows"]) == (2, 0)
        assert statuses()["rejected"] == "rejected"


async def test_the_worker_retires_the_old_vectors_a_revision_owes_in_clickhouse(
    call: Any, pg_conn: Any, org: str, ch_client: Any
) -> None:
    """The writer stopped before retiring: the delivery worker tombstones every live vector
    below the revision's version with a row holding no text or vector, and the delivery
    owes nothing more; a second retirement writes nothing."""
    import server.memory.store as memory_repo
    from server.core import pg
    from server.core.ch import get_client
    from server.memory.app import pg_delivery
    from server.memory.store import pg_memory

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    assert (await call("memory.set", _set(ns, "k", "an embedded fact"))).status_code == 200
    await _published(pg_conn, org)
    seq = await _owing_old_vectors(pg_conn, org, ns)

    def live_vectors() -> int:
        return int(
            ch_client.query(
                "SELECT count() FROM loom.memory_embeddings FINAL WHERE org = {o:String} "
                "AND namespace = {n:String} AND memory_key = 'k' AND tombstoned_at IS NULL",
                settings=_SEQUENTIAL,
                parameters={"o": org, "n": ns},
            ).result_rows[0][0]
        )

    assert live_vectors() >= 1
    ch = get_client()
    await ch.connect()
    try:
        claims = await pg_memory.claim_due(10, scope=(org, ns), refused=[])
        await pg_delivery._publish(claims)
        assert live_vectors() == 0
        retired = ch_client.query(
            "SELECT content_excerpt, embedding_dim FROM loom.memory_embeddings FINAL "
            "WHERE org = {o:String} AND namespace = {n:String} AND memory_key = 'k'",
            settings=_SEQUENTIAL,
            parameters={"o": org, "n": ns},
        ).result_rows
        assert retired and all(r == ("", 0) for r in retired)
        head = await pg_conn.fetchval(
            "SELECT version FROM loom.memory_revisions WHERE org = $1 AND namespace = $2 "
            "AND seq = $3",
            org,
            ns,
            seq,
        )
        assert (
            await memory_repo.retire_vectors_for_keys([((org, ns, "a", "-", "-", "k"), head)]) == 0
        )
        targets = await pg_conn.fetchval(
            "SELECT targets FROM loom.memory_deliveries WHERE org = $1 AND namespace = $2 "
            "AND seq = $3",
            org,
            ns,
            seq,
        )
        assert targets == 0  # taken over: settled for the insert bound, owing nothing
    finally:
        await ch.disconnect()
        await pg.close_pool()


async def test_a_restores_failed_search_document_is_left_to_the_worker(
    call: Any, pg_conn: Any, org: str, ch_client: Any
) -> None:
    """The restore commits; its mirror fails, so the delivery still owes the search
    document, and one worker pass writes it and owes nothing more."""
    from server.core import pg
    from server.core.ch import get_client
    from server.memory.api.models_crud import MemoryRestoreInput
    from server.memory.app import pg_delivery, restore
    from server.memory.store import pg_memory, rows

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    assert (await call("memory.set", _set(ns, "k", "a fact to bring back"))).status_code == 200
    # Automatic retirement has no permanent refusal, so a restore remains permitted.
    from server.memory.store.pg_publish import audit_row_for

    original = rows._hydrate(await _head_row(pg_conn, org, ns))
    retired = rows.build_memory_version_row(
        original, version=rows.version_over(original), tombstoned_at=datetime.now(UTC)
    )
    try:
        await pg_memory.commit_versions(
            [retired],
            [audit_row_for(retired, request_id="", writer="")],
            writer="human:test",
            rules={},
            publisher_lease=False,
        )
    finally:
        await pg.close_pool()
    head = rows._hydrate(await _head_row(pg_conn, org, ns))
    row = rows.build_memory_version_row(
        head, version=rows.version_over(head), tombstoned_at=None, expires_at=None
    )

    async def _mirror() -> None:
        raise RuntimeError("insert into loom.memory_embeddings unavailable")

    ch = get_client()
    await ch.connect()
    try:
        await restore._insert_restore(
            MemoryRestoreInput(org=org, namespace=ns, agent="a", memory_key="k"),
            row,
            head,
            ch=ch,
            what="the restore",
            mirror=_mirror,
        )
        seq = await pg_conn.fetchval(
            "SELECT seq FROM loom.memory_revisions WHERE org = $1 AND namespace = $2 "
            "AND version = $3",
            org,
            ns,
            int(row["version"]),
        )
        owed = await pg_conn.fetchval(
            "UPDATE loom.memory_deliveries SET lease_until = now() - interval '1 second' "
            "WHERE org = $1 AND namespace = $2 AND seq = $3 RETURNING targets",
            org,
            ns,
            seq,
        )
        assert owed & pg_memory.SEARCH_DOC
        await pg_delivery._publish(await pg_memory.claim_due(10, scope=(org, ns), refused=[]))
        served = ch_client.query(
            "SELECT version FROM loom.memory_embeddings FINAL WHERE org = {o:String} "
            "AND namespace = {n:String} AND memory_key = 'k' AND tombstoned_at IS NULL",
            settings=_SEQUENTIAL,
            parameters={"o": org, "n": ns},
        ).result_rows
        assert [int(v) for (v,) in served] == [int(row["version"])]
        targets = await pg_conn.fetchval(
            "SELECT targets FROM loom.memory_deliveries WHERE org = $1 AND namespace = $2 "
            "AND seq = $3",
            org,
            ns,
            seq,
        )
        assert targets == 0
    finally:
        await ch.disconnect()
        await pg.close_pool()


async def _late_revision(call: Any, pg_conn: Any, org: str, ns: str) -> dict[str, Any]:
    """A first write of key `k` under agent `b`, committed with no publisher: its delivery
    owes the memory row, the search document and the audit row, and the delivery worker
    may claim it at once. Its row, with the content of a write the server published."""
    from server.memory.store import pg_memory, rows
    from server.memory.store.pg_publish import audit_row_for

    assert (await call("memory.set", _set(ns, "k", "the pump runs at nine"))).status_code == 200
    await _published(pg_conn, org)
    head = await _head_row(pg_conn, org, ns)
    late = {**head, "agent": "b", "memory_id": str(uuid.uuid4()), "version": rows.next_version()}
    await pg_memory.commit_versions(
        [late],
        [audit_row_for(late, request_id="", writer="")],
        writer="human:test",
        rules={},
        targets=pg_memory.MEMORY_ROW | pg_memory.SEARCH_DOC | pg_memory.AUDIT_ROW,
        publisher_lease=False,
    )
    return late


def _served_documents(ch_client: Any, org: str, ns: str) -> list[tuple[int, int, datetime | None]]:
    """The live search documents of agent `b`'s key `k`: version, dimension, conflict mark."""
    return [
        (int(version), int(dim), mark)
        for version, dim, mark in ch_client.query(
            "SELECT version, embedding_dim, conflict_checked_at FROM loom.memory_embeddings FINAL "
            "WHERE org = {o:String} AND namespace = {n:String} AND agent = 'b' "
            "AND memory_key = 'k' AND tombstoned_at IS NULL",
            settings=_SEQUENTIAL,
            parameters={"o": org, "n": ns},
        ).result_rows
    ]


def _scan_everything_at_any_age(monkeypatch: Any) -> None:
    """This process's embedding worker judges a head of any age, on a new walk: the
    late revision reads as one whose writer drew its version longer ago than the grace."""
    from server.memory.workers import embedding, repair_walk
    from server.settings import settings

    monkeypatch.setattr(settings, "orphan_vector_reconcile_grace_seconds", 0)
    monkeypatch.setattr(embedding, "_walk", repair_walk.Walk("embedding_worker"))


@pytest.mark.parametrize("head", ["the revision", "a pin of it"])
async def test_the_orphan_scan_leaves_a_late_revision_to_the_delivery_that_owes_its_document(
    call: Any, pg_conn: Any, org: str, ch_client: Any, monkeypatch: Any, head: str
) -> None:
    """A revision published longer after its version was drawn than the grace, with an
    embedding worker pass between the delivery's memory insert and its document insert:
    the pass queues nothing, and the delivery's document is the key's, with the mark the
    conflict resolver judges it by. A pass that stubs the key fills it one version above
    that document, with no mark. The same when the key's head is a pin of the revision,
    which owes no document of its own: the revision's is built onto it."""
    from server.core import pg
    from server.core.ch import get_client
    from server.memory.app import pg_delivery
    from server.memory.store import pg_memory, rows
    from server.memory.store.conflict_resolver import OWED_MARK
    from server.memory.store.pg_publish import audit_row_for
    from server.memory.workers.embedding import EmbeddingWorkerConfig, run_pass
    from server.settings import settings

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    _scan_everything_at_any_age(monkeypatch)
    monkeypatch.setattr(settings, "memory_conflict_resolver_enabled", True)
    build = pg_delivery._search_documents
    passes: list[Any] = []

    async def scanned_first(claims: Any, **kw: Any) -> Any:
        # The memory row is in ClickHouse and the document is not.
        passes.append(await run_pass(EmbeddingWorkerConfig(org_filter=org, namespace_filter=ns)))
        return await build(claims, **kw)

    monkeypatch.setattr(pg_delivery, "_search_documents", scanned_first)
    ch = get_client()
    await ch.connect()
    try:
        served = await _late_revision(call, pg_conn, org, ns)
        owes = [pg_memory.SEARCH_DOC]
        if head == "a pin of it":
            pin = rows.version_over(int(served["version"]))
            served = {**served, "pinned": 1, "version": pin}
            await pg_memory.commit_versions(
                [served],
                [audit_row_for(served, request_id="", writer="")],
                writer="human:test",
                rules={},
                publisher_lease=False,
            )
            owes.append(0)
        claims = await pg_memory.claim_due(10, scope=(org, ns), refused=[])
        assert [c.targets & pg_memory.SEARCH_DOC for c in claims] == owes
        assert await pg_delivery._publish(claims) == len(claims)
    finally:
        await ch.disconnect()
        await pg.close_pool()
    (document,) = _served_documents(ch_client, org, ns)
    version, dim, mark = document
    assert (version, dim > 0) == (int(served["version"]), True)
    assert mark is not None and mark.replace(tzinfo=UTC) == OWED_MARK
    (scan,) = passes
    assert (scan.reconciled, scan.embedded) == ([], [])
    owed = await pg_conn.fetchval(
        "SELECT count(*) FROM loom.memory_deliveries WHERE org = $1 AND namespace = $2 "
        "AND NOT settled",
        org,
        ns,
    )
    assert owed == 0


@pytest.mark.parametrize("delivery", ["settled", "parked"])
async def test_the_orphan_scan_queues_a_memory_no_delivery_will_send_a_document_for(
    call: Any, pg_conn: Any, org: str, ch_client: Any, monkeypatch: Any, delivery: str
) -> None:
    """A memory row in ClickHouse with no search document, older than the grace, whose
    delivery owes none (settled) or is parked owing it, which no publisher sends: the
    pass queues it and embeds it. A scan that left either alone would leave the memory
    unfindable."""
    from server.core import pg
    from server.core.ch import get_client
    from server.memory.app import pg_delivery
    from server.memory.store import pg_memory
    from server.memory.workers.embedding import EmbeddingWorkerConfig, run_pass

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    _scan_everything_at_any_age(monkeypatch)

    async def no_document(claims: Any, **kw: Any) -> Any:
        raise RuntimeError("the embedding provider is unavailable")

    monkeypatch.setattr(pg_delivery, "_search_documents", no_document)
    ch = get_client()
    await ch.connect()
    try:
        late = await _late_revision(call, pg_conn, org, ns)
        with pytest.raises(RuntimeError, match="provider is unavailable"):
            await pg_delivery._publish(await pg_memory.claim_due(10, scope=(org, ns), refused=[]))
        left = {
            "settled": "targets = 0",
            "parked": "lease_until = 'infinity', fenced_until = now()",
        }[delivery]
        owed = await pg_conn.fetchval(
            f"UPDATE loom.memory_deliveries SET {left} WHERE org = $1 AND namespace = $2 "
            "RETURNING targets",
            org,
            ns,
        )
        assert owed == {"settled": 0, "parked": pg_memory.SEARCH_DOC}[delivery]
        assert _served_documents(ch_client, org, ns) == []
        scan = await run_pass(EmbeddingWorkerConfig(org_filter=org, namespace_filter=ns))
    finally:
        await ch.disconnect()
        await pg.close_pool()
    queued = [{"namespace": ns, "memory_key": "k"}]
    assert (scan.reconciled, scan.embedded) == (queued, queued)
    (document,) = _served_documents(ch_client, org, ns)
    version, dim, _ = document
    assert (version, dim > 0) == (int(late["version"]) + 1, True)


@pytest.mark.usefixtures("process_ch")
async def test_a_summary_over_a_merged_key_commits_over_its_own_source(
    call: Any, pg_conn: Any, org: str
) -> None:
    """The merged row at the summary's key is both a source the commit holds live and the
    head it writes over: checked before the head moves, the summary commits."""
    from server.core import pg
    from server.memory.store import lifecycle, rows

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    written = [(await call("memory.set", _set(ns, k, f"a fact {k}"))).json() for k in ("k1", "k2")]
    head = rows._hydrate(await _head_row(pg_conn, org, ns, "k1"))
    summary = rows.build_memory_version_row(
        head, value="a fact both keys hold", version=rows.version_over(head)
    )
    try:
        await lifecycle.insert_versions_over_heads(
            [summary],
            [head],
            sources=[(w["memory_id"], int(w["version"])) for w in written],
            live_sources=True,
        )
    finally:
        await pg.close_pool()
    after = await _head_row(pg_conn, org, ns, "k1")
    assert (after["value"], int(after["version"])) == ("a fact both keys hold", summary["version"])


async def test_a_summarys_failed_vector_is_left_to_the_worker(
    call: Any, pg_conn: Any, org: str, ch_client: Any
) -> None:
    """A merge commits its summary; the vector insert fails, so the delivery still owes
    the search document, and one worker pass writes it at the summary's version."""
    from server.core import pg
    from server.core.ch import get_client
    from server.embedding import get_embedder
    from server.memory.api.models_admin import MemoryConsolidateInput
    from server.memory.app import consolidate, pg_delivery
    from server.memory.store import pg_memory

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    for key in ("k1", "k2"):
        assert (await call("memory.set", _set(ns, key, f"a fact {key}"))).status_code == 200
    cluster = [await _head_row(pg_conn, org, ns, key) for key in ("k1", "k2")]
    ch = get_client()

    class _NoVectors:
        async def insert(self, table: str, rows: Any, **kw: Any) -> None:
            if table == "loom.memory_embeddings":
                raise RuntimeError("insert into loom.memory_embeddings unavailable")
            await ch.insert(table, rows, **kw)

        def __getattr__(self, name: str) -> Any:
            return getattr(ch, name)

    await ch.connect()
    try:
        row = await consolidate._write_canonical(
            _NoVectors(),
            MemoryConsolidateInput(org=org, namespace=ns, agent="a"),
            get_embedder(),
            cluster,
            canonical_key="summary",
            canonical_value="a fact both keys hold",
            now_naive=datetime.now(UTC).replace(tzinfo=None),
            claimed=set(),
        )
        seq = await pg_conn.fetchval(
            "SELECT seq FROM loom.memory_revisions WHERE org = $1 AND namespace = $2 "
            "AND memory_id = $3::uuid AND version = $4",
            org,
            ns,
            str(row["memory_id"]),
            int(row["version"]),
        )
        owed = await pg_conn.fetchval(
            "UPDATE loom.memory_deliveries SET lease_until = now() - interval '1 second' "
            "WHERE org = $1 AND namespace = $2 AND seq = $3 RETURNING targets",
            org,
            ns,
            seq,
        )
        assert owed & pg_memory.SEARCH_DOC
        await pg_delivery._publish(await pg_memory.claim_due(10, scope=(org, ns), refused=[]))
        served = ch_client.query(
            "SELECT version, session_id FROM loom.memory_embeddings FINAL "
            "WHERE org = {o:String} AND namespace = {n:String} AND memory_key = 'summary' "
            "AND tombstoned_at IS NULL",
            settings=_SEQUENTIAL,
            parameters={"o": org, "n": ns},
        ).result_rows
        assert [(int(v), s) for v, s in served] == [(int(row["version"]), "-")]
    finally:
        await ch.disconnect()
        await pg.close_pool()


async def test_an_undos_failed_search_rows_are_left_to_the_worker(
    call: Any, pg_conn: Any, org: str, ch_client: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The Undo commits; re-serving its search rows fails, so the delivery still owes the
    document, and one worker pass writes it at the Undo's version with the restored
    status, owing nothing more."""
    import server.memory.store as memory_repo
    from server.core import pg
    from server.core.ch import get_client
    from server.memory.api.models_crud import MemoryRestoreInput
    from server.memory.app import pg_delivery, restore
    from server.memory.store import lifecycle, pg_memory, rows

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    assert (await call("memory.set", _set(ns, "k", "a fact to retire"))).status_code == 200
    head = rows._hydrate(await _head_row(pg_conn, org, ns))
    retired = rows.build_memory_version_row(
        head, version=rows.version_over(head), status="superseded", superseded_by="other"
    )

    async def _fails(*_: Any, **__: Any) -> int:
        raise RuntimeError("insert into loom.memory_embeddings unavailable")

    monkeypatch.setattr(memory_repo, "unsupersede_embeddings", _fails)
    ch = get_client()
    await ch.connect()
    try:
        await lifecycle.insert_versions_over_heads([retired], [head])
        superseded = rows._hydrate(await _head_row(pg_conn, org, ns))
        version, status = await restore._write_restore(
            MemoryRestoreInput(org=org, namespace=ns, agent="a", memory_key="k"),
            superseded,
            ch=ch,
        )
        seq = await pg_conn.fetchval(
            "SELECT seq FROM loom.memory_revisions WHERE org = $1 AND namespace = $2 "
            "AND version = $3",
            org,
            ns,
            version,
        )
        owed = await pg_conn.fetchval(
            "UPDATE loom.memory_deliveries SET lease_until = now() - interval '1 second' "
            "WHERE org = $1 AND namespace = $2 AND seq = $3 RETURNING targets",
            org,
            ns,
            seq,
        )
        assert owed & pg_memory.SEARCH_DOC
        await pg_delivery._publish(await pg_memory.claim_due(10, scope=(org, ns), refused=[]))
        served = ch_client.query(
            "SELECT version, status FROM loom.memory_embeddings FINAL WHERE org = {o:String} "
            "AND namespace = {n:String} AND memory_key = 'k' AND tombstoned_at IS NULL "
            "ORDER BY version DESC LIMIT 1",
            settings=_SEQUENTIAL,
            parameters={"o": org, "n": ns},
        ).result_rows
        assert [(int(v), str(st)) for v, st in served] == [(version, status)]

        # A retry finding the Undo landed copies no search rows outside a lease.
        copied: list[Any] = []

        async def _copy(*a: Any, **kw: Any) -> int:
            copied.append(a)
            return 0

        monkeypatch.setattr(memory_repo, "unsupersede_embeddings", _copy)
        retried = await restore._restore_superseded(
            MemoryRestoreInput(org=org, namespace=ns, agent="a", memory_key="k"), ch
        )
        assert retried.restored is True and retried.version == version and copied == []
        targets = await pg_conn.fetchval(
            "SELECT targets FROM loom.memory_deliveries WHERE org = $1 AND namespace = $2 "
            "AND seq = $3",
            org,
            ns,
            seq,
        )
        assert targets == 0
    finally:
        await ch.disconnect()
        await pg.close_pool()


@pytest.mark.parametrize(
    "op, change",
    [
        ("memory.set", {"sensitivity": "high"}),
        ("memory.set", {"memory_type": "episodic"}),
        ("memory.bulk_set", {"sensitivity": "high"}),
        ("memory.update", {}),
    ],
)
async def test_a_write_made_unembedded_over_an_embedded_key_retires_its_vectors(
    call: Any, pg_conn: Any, org: str, ch_client: Any, op: str, change: dict[str, Any]
) -> None:
    """A write made 'high' or retyped to a type that is not searchable owes the retirement
    of the old vectors with its commit, retires them with no text, and owes nothing
    after."""
    ns = f"pg-{uuid.uuid4().hex[:8]}"
    assert (await call("memory.set", _set(ns, "k", "an embedded fact"))).status_code == 200
    # Establish the embedded head: the first write answers before its publication.
    await _published(pg_conn, org)
    initial_live = ch_client.query(
        "SELECT count() FROM loom.memory_embeddings FINAL WHERE org = {o:String} "
        "AND namespace = {n:String} AND memory_key = 'k' AND tombstoned_at IS NULL",
        settings=_SEQUENTIAL,
        parameters={"o": org, "n": ns},
    ).result_rows[0][0]
    assert initial_live > 0
    # memory.update takes no level: the detector makes its new value 'high'.
    value = "the ssn is 123-45-6789" if op == "memory.update" else "the same fact, changed"
    body: dict[str, Any] = {**_set(ns, "k", value), **change}
    if op == "memory.bulk_set":
        body = {"namespace": ns, "agent": "a", "entries": [body]}
    elif op == "memory.update":
        body = {"namespace": ns, "memory_key": "k", "value": value}
    response = await call(op, body)
    assert response.status_code == 200
    if op == "memory.update":
        assert response.json()["updated"] is True
    # The retirement rides the write's publication, after its commit answered.
    await _published(pg_conn, org)
    live = ch_client.query(
        "SELECT count() FROM loom.memory_embeddings FINAL WHERE org = {o:String} "
        "AND namespace = {n:String} AND memory_key = 'k' AND tombstoned_at IS NULL",
        settings=_SEQUENTIAL,
        parameters={"o": org, "n": ns},
    ).result_rows[0][0]
    assert live == 0
    # No retirement holds text a redaction would have to purge: every tombstone, read
    # unmerged, since a 'high' write's fence at the same version wins a FINAL read.
    tombstones = ch_client.query(
        "SELECT countIf(content_excerpt != '' OR embedding_dim > 0), count() "
        "FROM loom.memory_embeddings WHERE org = {o:String} AND namespace = {n:String} "
        "AND memory_key = 'k' AND tombstoned_at IS NOT NULL",
        settings=_SEQUENTIAL,
        parameters={"o": org, "n": ns},
    ).result_rows[0]
    assert tombstones[0] == 0 and tombstones[1] > 0
    owed = await pg_conn.fetchval(
        "SELECT count(*) FROM loom.memory_deliveries WHERE org = $1 AND namespace = $2 "
        "AND targets <> 0",
        org,
        ns,
    )
    assert owed == 0


async def test_a_claim_that_lost_its_delivery_moves_no_audit_row(
    call: Any, pg_conn: Any, org: str
) -> None:
    """A fence moved the delivery's token past the claim's: the claim moves nothing and
    leaves the targets to the delivery's holder."""
    from server.core import pg
    from server.memory.store import pg_memory

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    assert (await call("memory.set", _set(ns, "k", "a fact"))).status_code == 200
    await _published(pg_conn, org)
    seq = await pg_conn.fetchval(
        "SELECT seq FROM loom.memory_revisions WHERE org = $1 AND namespace = $2", org, ns
    )
    owed = pg_memory.MEMORY_ROW | pg_memory.AUDIT_ROW
    await pg_conn.execute(
        "INSERT INTO loom.memory_deliveries (org, namespace, seq, targets, lease_token, "
        "lease_until) VALUES ($1, $2, $3, $4, 3, now() + interval '30 seconds')",
        org,
        ns,
        seq,
        owed,
    )
    claim = pg_memory.Claimed(
        org=org,
        namespace=ns,
        seq=int(seq),
        targets=owed,
        lease_token=2,
        attempts=0,
        row={},
        audit={},
        deadline=0.0,
        replaced_lease_s=-2.0,
    )
    try:
        await pg_memory.defer_audits([claim], 10.0)
    finally:
        await pg.close_pool()
    assert not await pg_conn.fetchval(
        "SELECT count(*) FROM loom.audit_outbox WHERE org = $1 AND namespace = $2", org, ns
    )
    targets = await pg_conn.fetchval(
        "SELECT targets FROM loom.memory_deliveries WHERE org = $1 AND namespace = $2 AND seq = $3",
        org,
        ns,
        seq,
    )
    assert targets == owed


async def test_an_erasure_run_again_waits_out_what_an_earlier_run_removed(
    call: Any, pg_conn: Any, org: str, process_ch: None
) -> None:
    """A run that committed its deletes and stopped before its wait leaves only evidence:
    the next run finds nothing to delete and still waits out the publishers it removed. A
    run that removed no held delivery leaves nothing to wait for."""
    from server.core import pg
    from server.erasure.store import steps_pg
    from server.memory.store import pg_memory

    held, idle = (f"pg-{uuid.uuid4().hex[:8]}" for _ in range(2))
    for ns in (held, idle):
        assert (await call("memory.set", _set(ns, "k", "a fact"))).status_code == 200
    await _published(pg_conn, org)
    seq = await pg_conn.fetchval(
        "SELECT seq FROM loom.memory_revisions WHERE org = $1 AND namespace = $2", org, held
    )
    await pg_conn.execute(
        "INSERT INTO loom.memory_deliveries (org, namespace, seq, targets, lease_token, "
        "lease_until) VALUES ($1, $2, $3, $4, 2, now() + interval '20 seconds')",
        org,
        held,
        seq,
        pg_memory.MEMORY_ROW,
    )
    try:
        removed, (first,) = await steps_pg._erase_once(org, [held], None)
        assert removed == 2 and 15 < first <= 20
        removed, (again,) = await steps_pg._erase_once(org, [held], None)
        assert removed == 0 and 15 < again <= first
        assert await steps_pg._erase_once(org, [idle], None) == (2, [])
        assert await steps_pg._erase_once(org, [idle], None) == (0, [])
    finally:
        await pg.close_pool()


async def test_an_erasure_page_outlasts_the_session_idle_limit_across_its_twin_insert(
    call: Any, pg_conn: Any, org: str, process_ch: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A page sits idle in its transaction while its refusals' twin insert runs: one that
    takes longer than the session's own idle limit still commits."""
    from server.core import pg
    from server.erasure.store import steps_pg
    from server.memory.store import refusals

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    assert (await call("memory.set", _set(ns, "k", "a fact"))).status_code == 200
    await _published(pg_conn, org)
    insert = refusals.insert_clickhouse

    async def slow(ch: Any, rows: Any) -> None:
        await asyncio.sleep(2)
        await insert(ch, rows)

    # The erasure's session opens with a half-second limit, which the page raises.
    monkeypatch.setattr(pg, "idle_timeout_ms", lambda: "500")
    monkeypatch.setattr(refusals, "insert_clickhouse", slow)
    try:
        assert await steps_pg._erase_once(org, [ns], None) == (2, [])
    finally:
        await pg.close_pool()


# An erasure's Postgres step in pages of `pg_erasure_page_rows` heads and revisions, each
# run as a saga runs it, so the last page's mark is read from the ledger.


@contextlib.asynccontextmanager
async def _erasure_saga(org: str, scope_type: str, scope_value: str) -> AsyncIterator[str]:
    """The step's process state: a ledger row for the erasure, recorded after the test's
    writes (an open row refuses every commit into its org), its saga and step scopes, and
    the ClickHouse client a user's refusal capture reads."""
    from server.core import pg
    from server.core.ch import get_client
    from server.erasure.store import mutations, pg_ledger

    erasure_id = str(uuid.uuid4())
    ch = get_client()
    await ch.connect()
    try:
        await pg_ledger.record(
            {
                "org": org,
                "id": erasure_id,
                "scope_type": scope_type,
                "scope_value": scope_value,
                "requested_at": datetime.now(UTC),
            }
        )
        with mutations.saga_scope(erasure_id), mutations.step_scope("pg_memory.delete"):
            yield erasure_id
    finally:
        try:
            await ch.disconnect()
        finally:
            await pg.close_pool()


class _PageCrash(Exception):
    """Raised by a spy between two pages."""


def _spy_pages(
    monkeypatch: pytest.MonkeyPatch, after: Any = None
) -> list[tuple[int, list[float], bool]]:
    """Each page's result, recorded once its transaction committed; `after(n)` runs
    then, before page n + 1 begins."""
    from server.erasure.store import steps_pg

    real = steps_pg._erase_page
    pages: list[tuple[int, list[float], bool]] = []

    async def spy(*args: Any) -> tuple[int, list[float], bool]:
        result = await real(*args)
        pages.append(result)
        if after is not None:
            await after(len(pages))
        return result

    monkeypatch.setattr(steps_pg, "_erase_page", spy)
    return pages


async def _memory_rows(pg_conn: Any, org: str, where: str = "true") -> dict[str, int]:
    """The org's heads left, by namespace and key, each with its head and revisions
    counted. A revision whose head is gone is not in it (`_revisions_left`)."""
    found = await pg_conn.fetch(
        "SELECT c.namespace || '/' || c.memory_key AS k, 1 + (SELECT count(*) FROM "
        "loom.memory_revisions r WHERE r.org = c.org AND r.memory_id = c.memory_id) AS n "
        f"FROM loom.memory_current c WHERE c.org = $1 AND {where}",
        org,
    )
    return {r["k"]: r["n"] for r in found}


async def _revisions_left(pg_conn: Any, org: str) -> int:
    found = await pg_conn.fetchval("SELECT count(*) FROM loom.memory_revisions WHERE org = $1", org)
    return int(found)


async def _leased_deliveries(pg_conn: Any, org: str) -> None:
    """A delivery with a 20 s lease on every revision of `org`."""
    from server.memory.store import pg_memory

    await pg_conn.execute(
        "INSERT INTO loom.memory_deliveries (org, namespace, seq, targets, lease_token, "
        "lease_until) SELECT org, namespace, seq, $2, 2, now() + interval '20 seconds' "
        "FROM loom.memory_revisions WHERE org = $1" + _OVER_SETTLED,
        org,
        pg_memory.MEMORY_ROW,
    )


async def test_a_user_erasure_removes_its_scope_in_pages_and_marks_the_last(
    call: Any, pg_conn: Any, org: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """At 3 rows a page, each of the user's 7 memories (a head and a revision) is a page
    of its own, and only the last page marks the step."""
    from server.erasure.store import pg_ledger, steps_pg
    from server.settings import settings

    ns, user = f"pg-{uuid.uuid4().hex[:8]}", f"u-{uuid.uuid4().hex[:6]}"
    for i in range(7):
        body = _set(ns, f"k{i}", f"fact number {i}", user_id=user)
        assert (await call("memory.set", body)).status_code == 200
    await _published(pg_conn, org)
    ids = await pg_conn.fetch("SELECT memory_id FROM loom.memory_current WHERE org = $1", org)
    monkeypatch.setattr(settings, "pg_erasure_page_rows", 3)
    marked: list[bool] = []

    async with _erasure_saga(org, "user_id", user) as erasure_id:

        async def after(_: int) -> None:
            marked.append("pg_memory.delete" in await pg_ledger.pg_steps(org, erasure_id))

        pages = _spy_pages(monkeypatch, after)
        removed, _ = await steps_pg._erase_once(org, None, user)
        assert await pg_ledger.pg_steps(org, erasure_id) == {"pg_memory.delete"}
    assert removed == 14
    assert len(pages) == 7
    assert marked == [False] * (len(pages) - 1) + [True]
    assert [last for *_, last in pages] == marked
    for table in ("memory_current", "memory_revisions", "memory_usage_counters"):
        assert not await pg_conn.fetchval(
            f"SELECT count(*) FROM loom.{table} WHERE org = $1", org
        ), table
    assert not await pg_conn.fetchval(
        "SELECT count(*) FROM loom.memory_deliveries WHERE org = $1", org
    )
    erased = await pg_conn.fetch("SELECT memory_id FROM loom.erased_memories WHERE org = $1", org)
    assert {r["memory_id"] for r in erased} == {r["memory_id"] for r in ids}


@pytest.mark.parametrize("scope", ["user_id", "namespace"])
async def test_an_erasure_holds_no_lock_between_its_pages(
    call: Any, pg_conn: Any, org: str, scope: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Once a page committed, its scope's refusal locks and its tables are free: a commit
    of the org or a migration's ALTER waits at most one page."""
    from server.erasure.store import steps_pg
    from server.memory.store import refusals
    from server.settings import settings

    namespaces = [f"pg-{uuid.uuid4().hex[:8]}" for _ in range(2)]
    user = f"u-{uuid.uuid4().hex[:6]}"
    for ns in namespaces:
        for i in range(2):
            body = _set(ns, f"k{i}", f"fact {i} of {ns}", user_id=user)
            assert (await call("memory.set", body)).status_code == 200
    await _published(pg_conn, org)
    monkeypatch.setattr(settings, "pg_erasure_page_rows", 2)
    names = [refusals._scope("org", org, "")]
    if scope == "user_id":
        names.append(refusals._scope("user_id", org, user))
    else:
        names += [refusals._scope("namespace", org, ns) for ns in namespaces]
    free: list[bool] = []

    async def after(page: int) -> None:
        if page != 1:
            return
        tx = pg_conn.transaction()
        await tx.start()
        try:
            for name in names:
                free.append(
                    await pg_conn.fetchval(
                        "SELECT pg_try_advisory_xact_lock(hashtextextended($1, 0))", name
                    )
                )
            await pg_conn.execute(
                "LOCK TABLE loom.memory_revisions IN ACCESS EXCLUSIVE MODE NOWAIT"
            )
            free.append(True)
        finally:
            await tx.rollback()

    pages = _spy_pages(monkeypatch, after)
    async with _erasure_saga(org, scope, user if scope == "user_id" else namespaces[0]):
        if scope == "user_id":
            await steps_pg._erase_once(org, None, user)
        else:
            await steps_pg._erase_once(org, namespaces, None)
    assert len(pages) == 4
    assert free == [True] * (len(names) + 1)


async def test_an_erasure_stopped_between_pages_is_resumed_from_what_is_left(
    call: Any, pg_conn: Any, org: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A run stopped after its second page committed the first two and marked nothing.
    The rerun removes the rest, marks the step, and still waits out the publishers the
    first two pages removed, which it reads from their evidence."""
    from server.erasure.store import pg_ledger, steps_pg
    from server.settings import settings

    ns, user = f"pg-{uuid.uuid4().hex[:8]}", f"u-{uuid.uuid4().hex[:6]}"
    for i in range(7):
        body = _set(ns, f"k{i}", f"fact number {i}", user_id=user)
        assert (await call("memory.set", body)).status_code == 200
    await _published(pg_conn, org)
    # The pages take memories in no set order, so every revision has a held delivery.
    await _leased_deliveries(pg_conn, org)
    monkeypatch.setattr(settings, "pg_erasure_page_rows", 3)

    async def after(page: int) -> None:
        if page == 2:
            raise _PageCrash

    async with _erasure_saga(org, "user_id", user) as erasure_id:
        pages = _spy_pages(monkeypatch, after)
        with pytest.raises(_PageCrash):
            await steps_pg._erase_once(org, None, user)
        assert await pg_ledger.pg_steps(org, erasure_id) == set()
        assert len(await _memory_rows(pg_conn, org)) == 5
        left = await pg_conn.fetch(
            "SELECT extract(epoch FROM quiet_at - now()) AS s FROM loom.erased_memories "
            "WHERE org = $1",
            org,
        )
        assert len(left) == 2 and all(15 < r["s"] for r in left)
        # The rerun removes no held delivery of its own: a lease above 15 s is the
        # evidence of the first run's pages.
        await pg_conn.execute("DELETE FROM loom.memory_deliveries WHERE org = $1", org)
        removed, leases = await steps_pg._erase_once(org, None, user)
        assert removed == 10
        assert 15 < max(leases) <= 20
        assert await pg_ledger.pg_steps(org, erasure_id) == {"pg_memory.delete"}
    assert len(pages) == 7
    assert not await _memory_rows(pg_conn, org)
    assert not await _revisions_left(pg_conn, org)


async def _consolidated(call: Any, ns: str, key: str, *sources: str) -> None:
    """A consolidated row of another identity, built from `sources` in `ns`."""
    tags = ["consolidated", *(f"src:{k}" for k in sources)]
    body = _set(ns, key, f"a summary of {', '.join(sources)}", tags=tags)
    assert (await call("memory.set", body)).status_code == 200


async def test_a_user_page_removes_the_consolidated_rows_it_fed_before_the_user_rows(
    call: Any, pg_conn: Any, org: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """At one row a page, the first page is the consolidated row the user's only memory
    fed, whole, and none of the user's rows: a page that removed the user's row first
    would leave the summary unfound by every later page."""
    from server.erasure.store import pg_ledger, steps_pg
    from server.settings import settings

    ns, user = f"pg-{uuid.uuid4().hex[:8]}", f"u-{uuid.uuid4().hex[:6]}"
    assert (await call("memory.set", _set(ns, "k", "a fact", user_id=user))).status_code == 200
    await _consolidated(call, ns, "summary", "k")
    await _published(pg_conn, org)
    monkeypatch.setattr(settings, "pg_erasure_page_rows", 1)
    left: list[dict[str, int]] = []

    async def after(page: int) -> None:
        left.append(await _memory_rows(pg_conn, org))
        if page == 1:
            raise _PageCrash

    async with _erasure_saga(org, "user_id", user) as erasure_id:
        _spy_pages(monkeypatch, after)
        with pytest.raises(_PageCrash):
            await steps_pg._erase_once(org, None, user)
        assert left == [{f"{ns}/k": 2}]
        assert not await pg_conn.fetchval(
            "SELECT count(*) FROM loom.memory_revisions WHERE org = $1 AND user_id = '-'", org
        )
        await steps_pg._erase_once(org, None, user)
        assert await pg_ledger.pg_steps(org, erasure_id) == {"pg_memory.delete"}
    assert not await _memory_rows(pg_conn, org)
    assert not await _revisions_left(pg_conn, org)


@pytest.mark.parametrize(("limit", "pages"), [(2, 3), (10, 1)])
async def test_a_consolidated_row_fed_from_two_pages_goes_with_the_first(
    call: Any, pg_conn: Any, org: str, monkeypatch: pytest.MonkeyPatch, limit: int, pages: int
) -> None:
    """A summary of two of the user's memories leaves in the first page; at 2 rows a page
    the memories follow one a page with no dependent left, and at 10 all go in one."""
    from server.erasure.store import steps_pg
    from server.settings import settings

    ns, user = f"pg-{uuid.uuid4().hex[:8]}", f"u-{uuid.uuid4().hex[:6]}"
    for key in ("a", "b"):
        body = _set(ns, key, f"the fact {key}", user_id=user)
        assert (await call("memory.set", body)).status_code == 200
    await _consolidated(call, ns, "summary", "a", "b")
    await _published(pg_conn, org)
    monkeypatch.setattr(settings, "pg_erasure_page_rows", limit)
    left: list[dict[str, int]] = []

    async def after(_: int) -> None:
        left.append(await _memory_rows(pg_conn, org))

    seen = _spy_pages(monkeypatch, after)
    async with _erasure_saga(org, "user_id", user):
        removed, _ = await steps_pg._erase_once(org, None, user)
    assert removed == 6
    assert len(seen) == pages
    assert f"{ns}/summary" not in left[0]
    assert left[-1] == {}
    assert not await _revisions_left(pg_conn, org)
    if pages > 1:
        assert left[0] == {f"{ns}/a": 2, f"{ns}/b": 2}
        assert len(left[1]) == 1


async def test_a_user_page_takes_a_consolidated_row_only_where_the_user_wrote_its_key(
    call: Any, pg_conn: Any, org: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The user holds key a in one namespace and key b in another. A summary built from a
    in the first is the user's dependent; one built from a in the second, where the user
    wrote only b, is not, and stays."""
    from server.erasure.store import steps_pg
    from server.settings import settings

    ns1, ns2 = (f"pg-{uuid.uuid4().hex[:8]}" for _ in range(2))
    user = f"u-{uuid.uuid4().hex[:6]}"
    assert (await call("memory.set", _set(ns1, "a", "fact a", user_id=user))).status_code == 200
    assert (await call("memory.set", _set(ns2, "b", "fact b", user_id=user))).status_code == 200
    await _consolidated(call, ns1, "summary", "a")
    await _consolidated(call, ns2, "summary", "a")
    await _published(pg_conn, org)
    monkeypatch.setattr(settings, "pg_erasure_page_rows", 10)
    pages = _spy_pages(monkeypatch)
    async with _erasure_saga(org, "user_id", user):
        removed, _ = await steps_pg._erase_once(org, None, user)
    assert removed == 6
    assert len(pages) == 1
    assert await _memory_rows(pg_conn, org) == {f"{ns2}/summary": 2}


async def test_a_memory_with_more_revisions_than_a_page_is_removed_whole(
    call: Any, pg_conn: Any, org: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """At 2 rows a page, a memory with 4 revisions is one page of 5 rows: every revision,
    its delivery and the id's evidence go together."""
    from server.erasure.store import steps_pg
    from server.settings import settings

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    for value in ("tea at nine", "coffee at ten", "juice at noon", "water at one"):
        assert (await call("memory.set", _set(ns, "long", value))).status_code == 200
    assert (await call("memory.set", _set(ns, "short", "a fact"))).status_code == 200
    await _published_or_delivered(pg_conn, org)
    assert await _memory_rows(pg_conn, org) == {f"{ns}/long": 5, f"{ns}/short": 2}
    await _leased_deliveries(pg_conn, org)
    ids = {
        r["memory_key"]: r["memory_id"]
        for r in await pg_conn.fetch(
            "SELECT memory_key, memory_id FROM loom.memory_current WHERE org = $1", org
        )
    }
    # Only the long memory's deliveries are held, so its page's leases are its own
    # whichever page comes first: the short page leaves no evidence to wait on.
    await pg_conn.execute(
        "DELETE FROM loom.memory_deliveries WHERE org = $1 AND seq IN (SELECT seq FROM "
        "loom.memory_revisions WHERE org = $1 AND memory_id = $2)",
        org,
        ids["short"],
    )
    monkeypatch.setattr(settings, "pg_erasure_page_rows", 2)
    pages = _spy_pages(monkeypatch)
    async with _erasure_saga(org, "namespace", ns):
        removed, leases = await steps_pg._erase_once(org, [ns], None)
    assert removed == 7
    assert sorted(n for n, *_ in pages) == [2, 5]
    whole = next(page for page in pages if page[0] == 5)
    assert len(whole[1]) == 4 and all(s > 15 for s in whole[1])  # its four deliveries
    assert not await pg_conn.fetchval(
        "SELECT count(*) FROM loom.memory_deliveries WHERE org = $1", org
    )
    assert await pg_conn.fetchval(
        "SELECT quiet_at > now() + interval '15 seconds' FROM loom.erased_memories "
        "WHERE org = $1 AND memory_id = $2",
        org,
        ids["long"],
    )


@pytest.mark.parametrize("scope", ["user_id", "namespace"])
async def test_an_erasure_pages_through_revisions_whose_head_is_gone(
    call: Any, pg_conn: Any, org: str, scope: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Memories of three revisions each whose heads are gone go one a page at 4 rows a
    page, and only the last page marks. A user's scope also takes the user's revisions
    under a pair whose head is another identity's, which stays."""
    from server.erasure.store import pg_ledger, steps_pg
    from server.settings import settings

    ns, user = f"pg-{uuid.uuid4().hex[:8]}", f"u-{uuid.uuid4().hex[:6]}"
    keys = ["k0", "k1", "k2"] + (["shared"] if scope == "user_id" else [])
    for key in keys:
        for i in range(3):
            body = _set(ns, key, f"{key} take {i}", user_id=user)
            assert (await call("memory.set", body)).status_code == 200
    await _published_or_delivered(pg_conn, org)
    assert await _revisions_left(pg_conn, org) == 3 * len(keys)
    await pg_conn.execute(
        "DELETE FROM loom.memory_current WHERE org = $1 AND memory_key <> 'shared'", org
    )
    await pg_conn.execute(
        "UPDATE loom.memory_current SET user_id = 'someone-else' WHERE org = $1", org
    )
    monkeypatch.setattr(settings, "pg_erasure_page_rows", 4)
    marked: list[bool] = []

    async with _erasure_saga(org, scope, user if scope == "user_id" else ns) as erasure_id:

        async def after(_: int) -> None:
            marked.append("pg_memory.delete" in await pg_ledger.pg_steps(org, erasure_id))

        pages = _spy_pages(monkeypatch, after)
        if scope == "user_id":
            removed, _ = await steps_pg._erase_once(org, None, user)
        else:
            removed, _ = await steps_pg._erase_once(org, [ns], None)
    assert removed == 3 * len(keys)
    assert [n for n, *_ in pages] == [3] * len(keys)
    assert marked == [False] * (len(keys) - 1) + [True]
    assert not await _revisions_left(pg_conn, org)
    if scope == "user_id":
        assert await _memory_rows(pg_conn, org) == {f"{ns}/shared": 1}


@pytest.mark.parametrize("then", ["parked", "settled"])
async def test_a_fenced_holder_is_waited_out_after_its_delivery_moves_on(
    call: Any, pg_conn: Any, org: str, then: str
) -> None:
    """The claim after a fence parks the delivery, or publishes and settles it. A park
    keeps the failed claim's lease, which a retried redaction waits out; a settled
    delivery is kept by the sweep until its fence and the insert bound have passed,
    however often it is fenced again."""
    from datetime import UTC, datetime

    from server.core import pg
    from server.memory.store import pg_memory

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    first = (await call("memory.set", _set(ns, "k", "the token is hunter2"))).json()
    await _published(pg_conn, org)
    assert (await call("memory.set", _set(ns, "k", "the token was rotated"))).status_code == 200
    await _published(pg_conn, org)
    seq = await pg_conn.fetchval(
        "SELECT seq FROM loom.memory_revisions WHERE org = $1 AND namespace = $2 AND version = $3",
        org,
        ns,
        first["version"],
    )
    await pg_conn.execute(
        "INSERT INTO loom.memory_deliveries (org, namespace, seq, targets, lease_token, "
        "lease_until) VALUES ($1, $2, $3, $4, 2, now() + interval '30 seconds')",
        org,
        ns,
        seq,
        pg_memory.MEMORY_ROW,
    )

    async def _redact() -> float:
        (left,), _ = await pg_memory.redact(
            (org, ns, "a", "-", "-", "k"),
            first["memory_id"],
            first["version"],
            when=datetime.now(UTC),
            reason_blob="leak",
            head=await _live_head(pg_conn, org, ns),
        )
        return float(left)

    async def _settled_since(*, lease: float, fence: float) -> None:
        """Move the settled delivery's lease end and fence to these seconds from now."""
        await pg_conn.execute(
            "UPDATE loom.memory_deliveries SET lease_until = now() + make_interval(secs => $4), "
            "fenced_until = now() + make_interval(secs => $5) "
            "WHERE org = $1 AND namespace = $2 AND seq = $3",
            org,
            ns,
            seq,
            lease,
            fence,
        )

    async def _kept() -> bool:
        await pg_memory.sweep_settled(1000)
        return bool(
            await pg_conn.fetchval(
                "SELECT count(*) FROM loom.memory_deliveries "
                "WHERE org = $1 AND namespace = $2 AND seq = $3",
                org,
                ns,
                seq,
            )
        )

    try:
        assert 25 < await _redact() <= 30
        # The fence ended the lease: the next claim takes the delivery at once.
        (claim,) = await pg_memory.claim_due(10, scope=(org, ns), refused=[])
        if then == "parked":
            await pg_memory.record_failure([claim], RuntimeError("refused"), park=True)
            # The park keeps the failed claim's lease: its send may still land.
            assert 25 < await _redact() <= 30
            await pg_conn.execute(
                "UPDATE loom.memory_deliveries SET fenced_until = now() - interval '1 hour' "
                "WHERE org = $1 AND namespace = $2 AND seq = $3",
                org,
                ns,
                seq,
            )
            assert await _redact() < 0  # a park long past waits nothing
        else:
            await pg_memory.complete([(org, ns, seq)], claim.targets, tokens=claim.lease_token)
            assert await _kept()
            # A retry fences the delivery again: the sweep still keeps it for the first.
            assert 25 < await _redact() <= 30
            assert await _kept()
            bound = pg.insert_bound_s()
            # Its lease past the insert bound, the fence past but inside it: kept.
            await _settled_since(lease=-(bound + 5), fence=-(bound - 5))
            assert await _kept()
            await _settled_since(lease=-(bound + 5), fence=-(bound + 5))
            assert not await _kept()
    finally:
        await pg.close_pool()


@pytest.mark.parametrize("lease", ["held", "ran_out"])
async def test_a_failed_publish_parks_its_delivery_with_the_time_it_failed(
    call: Any, pg_conn: Any, org: str, lease: str
) -> None:
    """The holder parking a delivery has made its last send: what a later wait covers is
    the time of the failure, or the lease if it ran out before, never the rest of a
    lease it will not use."""
    from server.core import pg
    from server.memory.store import pg_memory

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    assert (await call("memory.set", _set(ns, "k", "a fact"))).status_code == 200
    await _published(pg_conn, org)
    seq = await pg_conn.fetchval(
        "SELECT seq FROM loom.memory_revisions WHERE org = $1 AND namespace = $2", org, ns
    )
    await pg_conn.execute(
        "INSERT INTO loom.memory_deliveries (org, namespace, seq, targets, lease_until) "
        "VALUES ($1, $2, $3, $4, now() - interval '1 second') "
        "ON CONFLICT (org, namespace, seq) DO UPDATE SET targets = EXCLUDED.targets, "
        "lease_until = EXCLUDED.lease_until, lease_token = 1",
        org,
        ns,
        seq,
        pg_memory.MEMORY_ROW,
    )
    try:
        (claim,) = await pg_memory.claim_due(10, scope=(org, ns), refused=[])  # leased for 30 s
        if lease == "ran_out":
            await pg_conn.execute(
                "UPDATE loom.memory_deliveries SET lease_until = now() - interval '10 seconds' "
                "WHERE org = $1 AND namespace = $2 AND seq = $3",
                org,
                ns,
                seq,
            )
        assert await pg_memory.record_failure([claim], RuntimeError("refused"), park=True) == 1
    finally:
        await pg.close_pool()
    kept = await pg_conn.fetchval(
        "SELECT extract(epoch FROM fenced_until - now()) FROM loom.memory_deliveries "
        "WHERE org = $1 AND namespace = $2 AND seq = $3 AND lease_until = 'infinity'",
        org,
        ns,
        seq,
    )
    if lease == "held":
        assert -2 < kept <= 0
    else:
        assert -12 < kept <= -9


async def test_a_parked_delivery_always_keeps_what_a_wait_covers(
    call: Any, pg_conn: Any, org: str
) -> None:
    """A wait reads a parked delivery's `fenced_until`: a park with none is refused."""
    import asyncpg

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    assert (await call("memory.set", _set(ns, "k", "a fact"))).status_code == 200
    seq = await pg_conn.fetchval(
        "SELECT seq FROM loom.memory_revisions WHERE org = $1 AND namespace = $2", org, ns
    )
    await pg_conn.execute(
        "DELETE FROM loom.memory_deliveries WHERE org = $1 AND namespace = $2 AND seq = $3",
        org,
        ns,
        seq,
    )
    with pytest.raises(asyncpg.exceptions.CheckViolationError):
        await pg_conn.execute(
            "INSERT INTO loom.memory_deliveries (org, namespace, seq, targets, lease_until) "
            "VALUES ($1, $2, $3, 1, 'infinity')",
            org,
            ns,
            seq,
        )


async def test_a_settled_delivery_is_neither_renewed_nor_parked_nor_released(
    call: Any, pg_conn: Any, org: str
) -> None:
    """A delivery its holder settled is kept for the insert bound and the sweep owns it:
    that holder, under its own token, neither renews, parks nor releases it."""
    from server.core import pg
    from server.memory.store import pg_memory

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    assert (await call("memory.set", _set(ns, "k", "a fact"))).status_code == 200
    seq = await pg_conn.fetchval(
        "SELECT seq FROM loom.memory_revisions WHERE org = $1 AND namespace = $2", org, ns
    )
    # Settled by the claim that took it over, its publish still marked started, kept for
    # the insert bound.
    await pg_conn.execute(
        "INSERT INTO loom.memory_deliveries (org, namespace, seq, targets, lease_token, "
        "lease_until, held) VALUES ($1, $2, $3, 0, 2, now() + interval '30 seconds', true) "
        "ON CONFLICT (org, namespace, seq) DO UPDATE SET targets = 0, lease_token = 2, "
        "lease_until = EXCLUDED.lease_until, held = true",
        org,
        ns,
        seq,
    )
    claim = pg_memory.Claimed(
        org=org,
        namespace=ns,
        seq=seq,
        targets=pg_memory.MEMORY_ROW,
        lease_token=2,
        attempts=9,
        row={},
        audit={},
        deadline=0.0,
    )
    try:
        assert await pg_memory.renew([claim]) == []
        assert await pg_memory.record_failure([claim], RuntimeError("x"), park=True) == 0
        await pg_memory.release([claim])
    finally:
        await pg.close_pool()
    row = await pg_conn.fetchrow(
        "SELECT lease_until = 'infinity' AS parked, held FROM loom.memory_deliveries "
        "WHERE org = $1 AND namespace = $2 AND seq = $3",
        org,
        ns,
        seq,
    )
    assert (row["parked"], row["held"]) == (False, True)


async def test_a_retry_that_took_over_a_fenced_claim_stores_no_residue(
    call: Any, pg_conn: Any, org: str
) -> None:
    """A request in flight across an erasure is fenced; its client's retry takes the
    claim over and stores its answer. That answer is the retry's, claimed after the
    erasure, so the census does not count it."""
    from server.core import pg
    from server.erasure.store.steps_pg import pg_residue

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    original = _set(ns, "k", "a fact in flight")
    assert (await call("memory.set", original)).status_code == 200
    body, key = {"namespace": ns, "agent": "a", "memory_key": "k"}, uuid.uuid4().hex
    deleted = await call("memory.delete", body, **{"Idempotency-Key": key})
    assert deleted.status_code == 200 and deleted.json()["tombstoned"], deleted.text
    # The request as it was before the erasure: claimed long ago, still running.
    await pg_conn.execute(
        "UPDATE loom.idempotency SET state = 'running', response_body = NULL, "
        "lease_until = now() + interval '1 minute', created_at = now() - interval '1 hour' "
        "WHERE org = $1",
        org,
    )
    r = await call(
        "erasure.request", {"scope_type": "namespace", "scope_value": ns, "requester": "t"}
    )
    assert r.json()["status"] == "completed", r.text
    retry = await call("memory.delete", body, **{"Idempotency-Key": key})
    assert retry.status_code == 200, retry.text
    assert not retry.json()["tombstoned"], retry.text
    assert (
        await pg_conn.fetchval("SELECT state FROM loom.idempotency WHERE org = $1", org) == "done"
    )
    refused = await call("memory.set", original)
    assert refused.status_code == 422 and refused.json()["detail"]["reason"] == "forgotten", (
        refused.text
    )
    try:
        residue = await pg_residue(org, "namespace", ns)
    finally:
        await pg.close_pool()
    assert residue["pg:loom.idempotency"] == 0, residue


@pytest.mark.parametrize("fenced", [True, False])
async def test_an_answer_claimed_before_the_step_is_residue(
    call: Any, pg_conn: Any, org: str, fenced: bool
) -> None:
    """The other direction of the census bound: an answer claimed before the step last ran
    (one it missed) counts, and with no fence row, as when the step never ran, every
    answer does."""
    from server.core import pg
    from server.erasure.store.steps_pg import pg_residue

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    key = uuid.uuid4().hex
    assert (
        await call("memory.set", _set(ns, "k", "a fact"), **{"Idempotency-Key": key})
    ).status_code == 200
    await pg_conn.execute(
        "UPDATE loom.idempotency SET created_at = now() - interval '1 hour' WHERE org = $1", org
    )
    if fenced:
        await pg_conn.execute(
            "INSERT INTO loom.idempotency_fences (org, fenced_at) VALUES ($1, now())", org
        )
    try:
        residue = await pg_residue(org, "namespace", ns)
    finally:
        await pg.close_pool()
    assert residue["pg:loom.idempotency"] == 1, residue


async def test_a_claim_met_by_the_fence_is_retried_and_stamped_after_it(
    call: Any, pg_conn: Any, org: str
) -> None:
    """While an erasure's step holds the org's claim lock, a keyed request is refused at
    once (`IDEMPOTENT_IN_PROGRESS`); once the fence is in, its retry claims above it and
    is no residue."""
    from server.core import pg
    from server.erasure.store.steps_pg import pg_residue

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    body, key = _set(ns, "k", "a fact"), uuid.uuid4().hex
    async with pg_conn.transaction():
        await pg.fence_lock(pg_conn, org)  # the step's fence
        refused = await call("memory.set", body, **{"Idempotency-Key": key})
        await pg_conn.execute(
            "INSERT INTO loom.idempotency_fences (org, fenced_at) VALUES ($1, clock_timestamp())",
            org,
        )
    assert refused.status_code == 503, refused.text
    assert refused.json()["detail"]["code"] == "IDEMPOTENT_IN_PROGRESS", refused.text
    assert (await call("memory.set", body, **{"Idempotency-Key": key})).status_code == 200
    after = await pg_conn.fetchval(
        "SELECT i.created_at > f.fenced_at FROM loom.idempotency i "
        "JOIN loom.idempotency_fences f USING (org) WHERE i.org = $1",
        org,
    )
    assert after is True
    try:
        residue = await pg_residue(org, "namespace", ns)
    finally:
        await pg.close_pool()
    assert residue["pg:loom.idempotency"] == 0, residue


async def test_a_trace_leaves_out_a_candidate_whose_head_moved_on(
    call: Any, pg_conn: Any, org: str
) -> None:
    """Against the real heads: a candidate whose head shows other content than its
    document (a revision not yet published) is left out of memory.search_trace and
    counted; a current one is listed."""
    ns = f"pg-{uuid.uuid4().hex[:8]}"
    for key, value in (
        ("moved", "postgres keeps the heads"),
        ("kept", "postgres keeps the journal"),
    ):
        assert (await call("memory.set", _set(ns, key, value))).status_code == 200
    # The head of `moved` now carries content its search document was not built from.
    await pg_conn.execute(
        "UPDATE loom.memory_current SET content_sha256 = repeat('0', 64) "
        "WHERE org = $1 AND namespace = $2 AND memory_key = 'moved'",
        org,
        ns,
    )
    r = await call("memory.search_trace", {"namespace": ns, "query": "postgres keeps", "top_k": 10})
    assert r.status_code == 200, r.text
    keys = [h["memory_key"] for h in r.json()["results"]]
    assert "kept" in keys and "moved" not in keys
    assert r.json()["stale_dropped"] == 1


async def _live_head(pg_conn: Any, org: str, ns: str) -> tuple[str, int] | None:
    """The namespace's one live head, (memory_id, version), as `memory.redact` checks it."""
    row = await pg_conn.fetchrow(
        "SELECT memory_id, version FROM loom.memory_current WHERE org = $1 AND namespace = $2 "
        "AND row->>'tombstoned_at' IS NULL",
        org,
        ns,
    )
    return (str(row["memory_id"]), int(row["version"])) if row else None


async def _head_row(pg_conn: Any, org: str, ns: str, key: str | None = None) -> dict[str, Any]:
    """The namespace's one head, or the head of `key`."""
    from server.memory.store import pg_memory

    stored = await pg_conn.fetchval(
        "SELECT row FROM loom.memory_current WHERE org = $1 AND namespace = $2 "
        "AND ($3::text IS NULL OR memory_key = $3)",
        org,
        ns,
        key,
    )
    return pg_memory.decode_row(stored)


async def test_redacting_an_older_version_leaves_a_live_head_of_the_same_text(
    call: Any, pg_conn: Any, org: str
) -> None:
    """Redacting a version whose text the live head still shows changes nothing of the
    head: a later write built from the head keeps the text."""
    from server.core import pg
    from server.memory.store import pg_memory

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    first = (await call("memory.set", _set(ns, "k", "the office is in Berlin"))).json()
    pinned = await call("memory.pin", _set(ns, "k", "the office is in Berlin"))
    assert pinned.status_code == 200, pinned.text
    r = await call(
        "memory.redact",
        {"memory_id": first["memory_id"], "version": first["version"], "reason": "old"},
    )
    assert r.json()["redacted"] is True, r.text
    head = await _head_row(pg_conn, org, ns)
    head["version"], head["pinned"] = int(head["version"]) + 10**9, False
    try:
        await pg_memory.commit_versions([head], [{}], writer="human:test", rules={})
    finally:
        await pg.close_pool()
    assert "Berlin" in str((await _head_row(pg_conn, org, ns))["value"])


async def test_a_committed_replay_whose_memory_was_erased_is_not_found(
    call: Any, pg_conn: Any, org: str, process_ch: None
) -> None:
    """A key whose commit an erasure removed answers 404, never 200 with no memory."""
    from server.core import pg
    from server.erasure.store.steps_pg import delete_pg_memory_by_namespace

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    body, key = _set(ns, "k", "a fact"), uuid.uuid4().hex
    assert (await call("memory.set", body, **{"Idempotency-Key": key})).status_code == 200
    # Its answer lost after the commit: the key holds the committed revision only.
    await pg_conn.execute(
        "UPDATE loom.idempotency SET state = 'committed', response_body = NULL, "
        "lease_until = now() WHERE org = $1",
        org,
    )
    try:
        await delete_pg_memory_by_namespace(org, ns)
    finally:
        await pg.close_pool()
    retry = await call("memory.set", body, **{"Idempotency-Key": key})
    assert retry.status_code == 404, retry.text


async def test_a_redacted_head_is_not_served_until_a_new_value_is_written(
    call: Any, pg_conn: Any, org: str
) -> None:
    """A scrubbed head keeps its hash, so its old search document would still match it:
    search leaves it out and counts it. A new value written over it is served."""
    ns = f"pg-{uuid.uuid4().hex[:8]}"
    first = (await call("memory.set", _set(ns, "k", "the office is in Berlin"))).json()
    # A first write answers at its commit; the old search document must exist before
    # the head is scrubbed, or there is no stale hit for validation to count.
    before = (
        await call(
            "memory.search", {"namespace": ns, "query": "office Berlin", "auto_touch": False}
        )
    ).json()
    assert "k" in [h["memory_key"] for h in before["results"]], before
    assert before["stale_dropped"] == 0, before
    # The head as a profile redaction leaves it: scrubbed in Postgres, its ClickHouse
    # document not yet.
    await pg_conn.execute(
        "UPDATE loom.memory_current SET row = row || jsonb_build_object('redacted_at', "
        "'2026-01-01 00:00:00') WHERE org = $1 AND namespace = $2",
        org,
        ns,
    )
    found = (await call("memory.search", {"namespace": ns, "query": "office Berlin"})).json()
    assert "k" not in [h["memory_key"] for h in found["results"]]
    assert found["stale_dropped"] >= 1
    r = await call(
        "memory.update_by_id", {"memory_id": first["memory_id"], "value": "the office is in Madrid"}
    )
    assert r.status_code == 200, r.text
    found = (await call("memory.search", {"namespace": ns, "query": "office Madrid"})).json()
    assert "k" in [h["memory_key"] for h in found["results"]]


async def test_a_duplicate_is_hidden_by_its_postgres_head_without_a_clickhouse_status_read(
    call: Any,
    pg_conn: Any,
    org: str,
    ch_client: Any,
    control_plane_url: str,
    mint_test_token: Any,
) -> None:
    """A moved key's old row is a `duplicate` of the destination, its search document
    stamped `active` as older writes left it, and the destination has no search document of
    its own, so only the old row can bring it into the pool. A search, namespace-wide or
    under a token narrowed to the row's user, seats the destination in the old row's slot,
    reads the status from the Postgres head, and sends ClickHouse no status read of
    `loom.memory`."""
    ns = f"pg-{uuid.uuid4().hex[:8]}"
    old = "the greenhouse waters alpine strawberries facing the south wall"
    ident = {"namespace": ns, "agent": "a", "user_id": "alice"}
    assert (await call("memory.set", _set(ns, "old", old, user_id="alice"))).status_code == 200
    # The set's flush sends the search document only while the row it wrote is the head,
    # and the move commits `old` again as a duplicate: it waits for the flush.
    await _published(pg_conn, org)
    moved = await call(
        "memory.move",
        {**ident, "from_key": "old", "to_key": "new", "value": "kept in the facilities binder"},
    )
    assert moved.status_code == 200, moved.text
    head = await pg_conn.fetchrow(
        "SELECT row->>'status' AS status FROM loom.memory_current "
        "WHERE org = $1 AND namespace = $2 AND memory_key = 'old'",
        org,
        ns,
    )
    assert head["status"] == "duplicate"
    await _published(pg_conn, org)
    restamp = {"org": org, "ns": ns}
    ch_client.command(
        "INSERT INTO loom.memory_embeddings "
        "SELECT * REPLACE ('active' AS status, version + 1 AS version) FROM ("
        "  SELECT * FROM loom.memory_embeddings FINAL WHERE org = {org:String} "
        "  AND namespace = {ns:String} AND memory_key = 'old' AND tombstoned_at IS NULL)",
        parameters=restamp,
    )
    ch_client.command(
        "DELETE FROM loom.memory_embeddings WHERE org = {org:String} "
        "AND namespace = {ns:String} AND memory_key = 'new'",
        parameters=restamp,
    )
    mirror = ch_client.query(
        "SELECT toString(status) FROM loom.memory_embeddings FINAL WHERE org = {org:String} "
        "AND namespace = {ns:String} AND memory_key = 'old' AND tombstoned_at IS NULL",
        parameters=restamp,
        settings=_SEQUENTIAL,
    ).result_rows
    assert mirror == [("active",)]

    own_user = mint_test_token(
        org=org, namespaces=["*"], roles=["writer"], read_scope="own_user", read_user_id="alice"
    )
    query = {"namespace": ns, "agent": "a", "query": old, "auto_touch": False}
    async with httpx.AsyncClient(base_url=control_plane_url, timeout=120) as c:
        narrowed = await c.post(
            "/v1/memory.search",
            json={"org": org, **query},
            headers={"Authorization": f"Bearer {own_user}"},
        )
    for r in (await call("memory.search", query), narrowed):
        assert r.status_code == 200, r.text
        body = r.json()
        served = [(h["memory_key"], h.get("resolved_from")) for h in body["results"]]
        assert served == [("new", "old")], body
        assert not any("duplicates_unhidden" in d for d in body.get("degraded") or []), body
        ch_client.command("SYSTEM FLUSH LOGS query_log")
        statements = [
            str(q)
            for (q,) in ch_client.query(
                "SELECT query FROM system.query_log WHERE type = 'QueryFinish' "
                "AND event_date >= yesterday() AND position(log_comment, {rid:String}) > 0",
                parameters={"rid": r.headers["X-Request-Id"]},
            ).result_rows
        ]
        assert statements, "the request's statements are tagged with its id"
        assert not [s for s in statements if "AS row_status" in s], statements


async def test_a_redaction_waits_for_a_commit_holding_its_namespace(
    call: Any, pg_conn: Any, org: str, holding: Holding
) -> None:
    """A redaction takes the namespace's generation right after the key's heads, before
    it changes anything: while a commit holds it, the redaction waits, so no commit lands
    between its statements."""
    from datetime import UTC, datetime

    from server.memory.store import pg_memory

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    first = (await call("memory.set", _set(ns, "k", "the token is hunter2"))).json()
    assert (await call("memory.set", _set(ns, "k", "the token was rotated"))).status_code == 200
    live = await _live_head(pg_conn, org, ns)
    # A commit in the namespace, holding its generation.
    await pg_conn.execute(
        "SELECT 1 FROM loom.scope_generations WHERE org = $1 AND scope = $2 FOR UPDATE",
        org,
        ns,
    )
    redacting = asyncio.create_task(
        pg_memory.redact(
            (org, ns, "a", "-", "-", "k"),
            first["memory_id"],
            first["version"],
            when=datetime.now(UTC),
            reason_blob="leak",
            head=live,
        )
    )
    holding.tasks.append(redacting)
    await eventually(
        lambda: _blocked_by(holding.watcher, pg_conn.get_server_pid()),
        description="the redaction waits for the namespace's generation row",
    )
    await holding.tx.commit()
    await asyncio.wait_for(redacting, timeout=10)
    scrubbed = await pg_conn.fetchval(
        "SELECT row->>'value' FROM loom.memory_revisions WHERE org = $1 AND namespace = $2 "
        "AND version = $3",
        org,
        ns,
        first["version"],
    )
    assert "hunter2" not in scrubbed


async def test_erasing_a_namespace_leaves_its_restored_copy_writable(
    call: Any, pg_conn: Any, org: str
) -> None:
    """A namespace restored from another's snapshot keeps its memory ids: erasing the
    source leaves the copy's memories writable and out of the source's census."""
    from server.core import pg
    from server.erasure.store.steps_pg import pg_residue

    source, copy = f"pg-{uuid.uuid4().hex[:8]}", f"pg-{uuid.uuid4().hex[:8]}"
    assert (await call("memory.set", _set(source, "k", "a fact to copy"))).status_code == 200
    snapshot = await call("namespace.snapshot", {"namespace": source})
    assert snapshot.status_code == 200, snapshot.text
    restored = await call(
        "namespace.restore", {"target_namespace": copy, "payload": snapshot.json()}
    )
    assert restored.status_code == 200, restored.text
    r = await call(
        "erasure.request", {"scope_type": "namespace", "scope_value": source, "requester": "t"}
    )
    assert r.json()["status"] == "completed", r.text
    again = await call("memory.set", _set(copy, "k", "the copy is written again"))
    assert again.status_code == 200, again.text
    try:
        residue = await pg_residue(org, "namespace", source)
    finally:
        await pg.close_pool()
    assert residue["pg:loom.memory_current"] == residue["pg:loom.memory_revisions"] == 0


async def test_a_restore_leaves_out_the_memories_an_erasure_removed_while_evidence_lasts(
    call: Any, pg_conn: Any, org: str
) -> None:
    """A restore skips recent erasures and still refuses them after evidence expiry."""
    from server.core import pg
    from server.memory.store import pg_memory
    from server.settings import settings

    ns, erased_user = f"pg-{uuid.uuid4().hex[:8]}", f"u-{uuid.uuid4().hex[:6]}"
    first = await call("memory.set", _set(ns, "k1", "the erased user's fact", user_id=erased_user))
    second = await call("memory.set", _set(ns, "k2", "another user's fact", user_id="other"))
    assert first.status_code == 200 and second.status_code == 200, (first.text, second.text)
    snapshot = await call("namespace.snapshot", {"namespace": ns})
    assert snapshot.status_code == 200, snapshot.text

    async def _erase() -> None:
        r = await call(
            "erasure.request",
            {"scope_type": "user_id", "scope_value": erased_user, "requester": "t"},
        )
        assert r.json()["status"] == "completed", r.text

    async def _restore(snapshot_id: str) -> Any:
        payload = {**snapshot.json(), "snapshot_id": snapshot_id}
        r = await call("namespace.restore", {"target_namespace": ns, "payload": payload})
        assert r.status_code == 200, r.text
        return r.json()

    async def _get(key: str, user: str) -> Any:
        got = await call(
            "memory.get", {"namespace": ns, "agent": "a", "memory_key": key, "user_id": user}
        )
        assert got.status_code == 200, got.text
        return got.json()

    async def _age_evidence() -> None:
        await pg_conn.execute(
            "UPDATE loom.erased_memories "
            "SET erased_at = now() - make_interval(hours => $3 + 1) "
            "WHERE org = $1 AND namespace = $2",
            org,
            ns,
            settings.pg_erasure_evidence_hours,
        )

    await _erase()
    rejected = await call(
        "memory.reject", {"namespace": ns, "agent": "a", "memory_key": "k2", "user_id": "other"}
    )
    assert rejected.status_code == 200, rejected.text
    sid = snapshot.json()["snapshot_id"]
    restored = await _restore(sid)
    assert restored["restored"] is True and restored["counts"]["erased_skipped"] == 1
    assert (await _restore(sid.upper()))["restored"] is False  # a replay, in any spelling
    assert (await _get("k1", erased_user)).get("found") is False
    back = await _get("k2", "other")
    assert back["memory_id"] == second.json()["memory_id"]
    assert back["value"] == "another user's fact"

    mid = first.json()["memory_id"]
    try:
        await _age_evidence()
        assert await pg_memory.erased_ids(org, ns, [mid]) == set()  # expired, not yet swept
        # A replay is done; the memory stays out of that snapshot's restore.
        replay = await _restore(sid)
        assert replay["restored"] is False and replay["counts"]["erased_skipped"] == 1
        assert (await _get("k1", erased_user)).get("found") is False
        payload = {**snapshot.json(), "snapshot_id": str(uuid.uuid4())}
        again = await call("namespace.restore", {"target_namespace": ns, "payload": payload})
        assert again.status_code == 422, again.text
        assert again.json()["detail"]["reason"] == "forgotten"
        assert (await _get("k1", erased_user)).get("found") is False
        await pg_memory.sweep_erasure_evidence(10_000)
    finally:
        await pg.close_pool()
    left = await pg_conn.fetchval(
        "SELECT count(*) FROM loom.erased_memories WHERE org = $1 AND namespace = $2", org, ns
    )
    assert left == 0


async def test_deleting_a_decision_retires_its_record(call: Any, org: str, ch_client: Any) -> None:
    """A decision's record goes with its writer's row, judged by the heads the authority
    holds: the deleted writer's record is retired at once."""
    ns = f"pg-{uuid.uuid4().hex[:8]}"
    made = await call(
        "decision.record",
        {
            "namespace": ns,
            "agent": "a",
            "category": "storage",
            "scenario": "which store holds live memory",
            "reasoning": "one authority",
            "outcome": "postgres",
        },
    )
    assert made.status_code == 200, made.text
    key = made.json()["memory_key"]
    gone = await call("memory.delete", {"namespace": ns, "agent": "a", "memory_key": key})
    assert gone.status_code == 200 and gone.json()["tombstoned"] is True, gone.text
    status = ch_client.query(
        "SELECT status FROM loom.memory_records FINAL "
        "WHERE org = {o:String} AND namespace = {n:String} AND memory_key = {k:String}",
        settings=_SEQUENTIAL,
        parameters={"o": org, "n": ns, "k": key},
    ).result_rows
    assert [r[0] for r in status] == ["tombstoned"]


async def test_a_decision_deleted_without_its_publish_loses_its_record_when_delivered(
    call: Any, pg_conn: Any, org: str, ch_client: Any
) -> None:
    """A decision's tombstone committed with nothing after it (its writer's answer lost)
    owes its record's retirement, which the delivery worker does once it publishes it
    (here through a search's barrier); a decision recorded again before an old tombstone
    is delivered keeps its new record."""
    from server.core import pg
    from server.memory.store import inserts, pg_memory, rows

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    decision = {
        "namespace": ns,
        "agent": "a",
        "category": "storage",
        "scenario": "which store holds live memory",
        "reasoning": "one authority",
    }

    async def record(outcome: str) -> tuple[str, str]:
        made = await call("decision.record", {**decision, "outcome": outcome})
        assert made.status_code == 200, made.text
        return str(made.json()["memory_key"]), str(made.json()["record_id"])

    async def delete_unpublished(key: str) -> None:
        stored = await pg_conn.fetchval(
            "SELECT row FROM loom.memory_current WHERE org = $1 AND namespace = $2 "
            "AND memory_key = $3",
            org,
            ns,
            key,
        )
        head = rows._hydrate(pg_memory.decode_row(stored))
        now = datetime.now(UTC).replace(tzinfo=None)
        tombstone = rows.build_memory_version_row(
            head, version=rows.next_version(), tombstoned_at=now
        )
        try:
            await inserts.insert_memory_versions([tombstone], publish_now=False)
        finally:
            await pg.close_pool()

    def statuses(key: str) -> dict[str, str]:
        """Each record of the key by its id, with its status."""
        return {
            str(r[0]): str(r[1])
            for r in ch_client.query(
                "SELECT toString(record_id), status FROM loom.memory_records FINAL "
                "WHERE org = {o:String} AND namespace = {n:String} AND memory_key = {k:String}",
                settings=_SEQUENTIAL,
                parameters={"o": org, "n": ns, "k": key},
            ).result_rows
        }

    async def deliver() -> None:
        found = await call("memory.search", {"namespace": ns, "query": "live memory"})
        assert found.status_code == 200, found.text

    key, first = await record("postgres")
    await delete_unpublished(key)
    assert statuses(key) == {first: "active"}  # nothing retired it before its publication
    owed = await pg_conn.fetchval(
        "SELECT targets FROM loom.memory_deliveries WHERE org = $1 AND namespace = $2 "
        "ORDER BY seq DESC LIMIT 1",
        org,
        ns,
    )
    assert owed & pg_memory.DECISION_RECORD, owed
    await deliver()
    assert statuses(key) == {first: "tombstoned"}
    chain = await call("decision.chain", {"namespace": ns, "agent": "a", "memory_key": key})
    assert chain.status_code == 200 and chain.json().get("seed_decision") is None, chain.text

    # Deleted again unpublished, then recorded anew before the old tombstone is delivered.
    again, _ = await record("still postgres")
    await delete_unpublished(again)
    _, newest = await record("postgres, again")
    await deliver()
    # The new record survives the old tombstone, and is the key's only active one.
    assert [rid for rid, status in statuses(key).items() if status == "active"] == [newest]


async def _one_decision_record(call: Any, ns: str) -> str:
    made = await call(
        "decision.record",
        {
            "namespace": ns,
            "agent": "a",
            "category": "storage",
            "scenario": "which store holds live memory",
            "reasoning": "one authority",
            "outcome": "postgres",
        },
    )
    assert made.status_code == 200, made.text
    return str(made.json()["memory_key"])


def _record_rows(ch_client: Any, org: str, ns: str, key: str) -> list[tuple[str, int]]:
    return [
        (str(r[0]), int(r[1]))
        for r in ch_client.query(
            "SELECT status, version FROM loom.memory_records FINAL WHERE org = {o:String} "
            "AND namespace = {n:String} AND memory_key = {k:String}",
            settings=_SEQUENTIAL,
            parameters={"o": org, "n": ns, "k": key},
        ).result_rows
    ]


@pytest.mark.usefixtures("pg_authority")
async def test_a_records_retirement_copies_only_records_below_its_version(
    call: Any, org: str, ch_client: Any
) -> None:
    """Under Postgres the retirement reads its live writers apart from the copy, so it
    copies only records below the version it drew before that read: a record written since
    is kept even when its writer is not among the writers read."""
    from server.core.ch import get_client
    from server.memory.store import records

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    key = await _one_decision_record(call, ns)
    [(status, version)] = _record_rows(ch_client, org, ns, key)
    assert status == "active"
    ch = get_client()
    await ch.connect()
    try:
        # Written at the version the retirement drew: not older, so kept.
        await records.tombstone_decision_records(org, ns, [key], version=version, ch=ch, live=[])
        assert [s for s, _ in _record_rows(ch_client, org, ns, key)] == ["active"]
        await records.tombstone_decision_records(
            org, ns, [key], version=version + 1, ch=ch, live=[]
        )
        assert [s for s, _ in _record_rows(ch_client, org, ns, key)] == ["tombstoned"]
    finally:
        await ch.disconnect()


@pytest.mark.usefixtures("pg_authority")
async def test_a_records_retirement_past_its_start_deadline_copies_nothing(
    call: Any, org: str, ch_client: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A retirement that would start after its deadline is refused by the server, so it
    never lands after an erasure waited out its publisher."""
    import time

    from server.core import rmt_carry
    from server.core.ch import get_client
    from server.core.errors import BackendUnavailableError
    from server.memory.store import records

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    key = await _one_decision_record(call, ns)
    [(_, version)] = _record_rows(ch_client, org, ns, key)
    monkeypatch.setattr(rmt_carry, "send_deadline", lambda: time.time() - 60)
    ch = get_client()
    await ch.connect()
    try:
        with pytest.raises(BackendUnavailableError, match="too late"):
            await records.tombstone_decision_records(
                org, ns, [key], version=version + 1, ch=ch, live=[]
            )
    finally:
        await ch.disconnect()
    assert [s for s, _ in _record_rows(ch_client, org, ns, key)] == ["active"]


async def test_a_restore_whose_publication_goes_pending_is_published_by_the_worker(
    call: Any, pg_conn: Any, org: str, ch_client: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A restore of more than one batch whose first publication fails commits the rest
    for the delivery worker, at once claimable; a delivery pass then publishes every
    memory to ClickHouse and leaves nothing owed."""
    from server.core import pg
    from server.core.ch import get_client
    from server.identity.api.models import _SnapshotMemoryRow
    from server.memory.app import snapshot_rows
    from server.memory.app.pg_delivery import deliver_namespace
    from server.settings import settings

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    memories = [
        _SnapshotMemoryRow(
            memory_id=str(uuid.uuid4()),
            agent="a",
            user_id="-",
            session_id="-",
            run_id="-",
            memory_key=f"k{i}",
            memory_type="semantic",
            value=f'"fact {i}"',
            confidence=1.0,
            source_trace="",
            pinned=False,
        )
        for i in range(5)
    ]
    rows = snapshot_rows.checked_rows(
        snapshot_rows.restore_rows(
            memories, org=org, target_namespace=ns, rebind_agent=None, version_base=1, actor="t"
        )
    )
    from server.memory.store import inserts

    real = inserts.insert_memory_versions
    failed: list[int] = []

    async def _refused_once(rows: Any, **kwargs: Any) -> int:
        # The first batch's publication: its flush's insert into loom.memory.
        if kwargs.get("published") and not failed:
            failed.append(1)
            raise TimeoutError("ClickHouse did not answer")
        return await real(rows, **kwargs)

    monkeypatch.setattr(settings, "pg_restore_batch_rows", 2)
    monkeypatch.setattr(inserts, "insert_memory_versions", _refused_once)
    ch = get_client()
    await ch.connect()
    try:
        assert await snapshot_rows.insert_version_rows(rows, ch=ch) is True
        monkeypatch.setattr(inserts, "insert_memory_versions", real)
        # Only the refused batch may still hold its writer's lease; the rest are due at once.
        leased = await pg_conn.fetchval(
            "SELECT count(*) FROM loom.memory_deliveries WHERE org = $1 AND namespace = $2 "
            "AND targets <> 0 AND lease_until > now()",
            org,
            ns,
        )
        assert leased <= 2
        owed = -1
        for _ in range(40):  # the refused batch waits out its lease; the server may help
            await deliver_namespace(org, ns)
            owed = await pg_conn.fetchval(
                "SELECT count(*) FROM loom.memory_deliveries "
                "WHERE org = $1 AND namespace = $2 AND targets <> 0",
                org,
                ns,
            )
            if not owed:
                break
            await asyncio.sleep(0.5)
        assert owed == 0
    finally:
        await ch.disconnect()
        await pg.close_pool()
    heads = await pg_conn.fetchval(
        "SELECT count(*) FROM loom.memory_current WHERE org = $1 AND namespace = $2", org, ns
    )
    assert heads == 5
    landed = ch_client.query(
        "SELECT count() FROM loom.memory FINAL WHERE org = {o:String} AND namespace = {n:String}",
        settings=_SEQUENTIAL,
        parameters={"o": org, "n": ns},
    ).result_rows
    assert landed[0][0] == 5


@pytest.mark.parametrize(
    ("scope_type", "published"), [("namespace", False), ("user_id", False), ("namespace", True)]
)
async def test_an_erasure_keeps_the_audit_row_clickhouse_never_got(
    call: Any, pg_conn: Any, org: str, ch_client: Any, scope_type: str, published: bool
) -> None:
    """A revision whose audit row is still owed (here parked, as after ClickHouse refused
    it) is erased at once: the audit row goes to the outbox, due once no publisher of it
    can still land it, and the delivery pass publishes it to ClickHouse once (a row a
    publisher already landed is not written again)."""
    from server.core import pg
    from server.core.ch import get_client
    from server.memory.app.pg_delivery import publish_audit_outbox

    ns, user = f"pg-{uuid.uuid4().hex[:8]}", f"u-{uuid.uuid4().hex[:6]}"
    assert (await call("memory.set", _set(ns, "k", "a fact", user_id=user))).status_code == 200
    await _published(pg_conn, org)
    seq = await pg_conn.fetchval(
        "SELECT seq FROM loom.memory_revisions WHERE org = $1 AND namespace = $2", org, ns
    )
    row_hash = await pg_conn.fetchval(
        "SELECT audit->>'row_hash' FROM loom.memory_revisions WHERE org = $1 AND namespace = $2",
        org,
        ns,
    )
    if not published:  # a hash ClickHouse has never seen: the published row is this one
        row_hash = uuid.uuid4().hex
        await pg_conn.execute(
            "UPDATE loom.memory_revisions "
            "SET audit = jsonb_set(audit, '{row_hash}', to_jsonb($4::text)) "
            "WHERE org = $1 AND namespace = $2 AND seq = $3",
            org,
            ns,
            seq,
            row_hash,
        )
    await pg_conn.execute(
        "INSERT INTO loom.memory_deliveries (org, namespace, seq, targets, lease_until, "
        "fenced_until) VALUES ($1, $2, $3, 4, 'infinity', now() - interval '1 hour')",
        org,
        ns,
        seq,
    )
    value = ns if scope_type == "namespace" else user
    before = await pg_conn.fetchval("SELECT now()")
    r = await call(
        "erasure.request", {"scope_type": scope_type, "scope_value": value, "requester": "t"}
    )
    assert r.json()["status"] == "completed", r.text
    assert not await pg_conn.fetchval(
        "SELECT count(*) FROM loom.memory_revisions WHERE org = $1 AND namespace = $2", org, ns
    )
    # Due once no publisher of it can still land it, then published by a delivery pass.
    assert await pg_conn.fetchval(
        "SELECT due_at >= $2::timestamptz + make_interval(secs => $3) "
        "FROM loom.audit_outbox WHERE org = $1",
        org,
        before,
        pg.insert_bound_s(),
    )
    await pg_conn.execute("UPDATE loom.audit_outbox SET due_at = now() WHERE org = $1", org)
    ch = get_client()
    await ch.connect()
    try:
        await publish_audit_outbox(100)  # the server's own pass may take it first
    finally:
        await ch.disconnect()
        await pg.close_pool()
    await _until(pg_conn, "SELECT count(*) = 0 FROM loom.audit_outbox WHERE org = $1", org)
    published = ch_client.query(
        "SELECT count() FROM loom.audit_log WHERE org = {o:String} AND namespace = {n:String} "
        "AND row_hash = {h:String}",
        settings=_SEQUENTIAL,
        parameters={"o": org, "n": ns, "h": row_hash},
    ).result_rows
    assert published[0][0] == 1


async def test_a_redaction_leaves_the_restored_copy_of_its_version_alone(
    call: Any, pg_conn: Any, org: str
) -> None:
    """A namespace restored from another's snapshot keeps the memory's id under fresh
    versions: redacting the source's version scrubs the source alone, never the copy."""
    source, copy = f"pg-{uuid.uuid4().hex[:8]}", f"pg-{uuid.uuid4().hex[:8]}"
    assert (await call("memory.set", _set(source, "k", "first text"))).status_code == 200
    second = await call("memory.set", _set(source, "k", "second text"))
    assert second.status_code == 200, second.text
    snapshot = await call("namespace.snapshot", {"namespace": source})
    restored = await call(
        "namespace.restore", {"target_namespace": copy, "payload": snapshot.json()}
    )
    assert restored.status_code == 200, restored.text
    assert (await call("memory.set", _set(source, "k", "third text"))).status_code == 200
    out = second.json()
    r = await call("memory.redact", {"memory_id": out["memory_id"], "version": out["version"]})
    assert r.json()["redacted"] is True, r.text
    got = await call("memory.get", {"namespace": copy, "agent": "a", "memory_key": "k"})
    assert got.json()["value"] == "second text", got.text
    head = await _head_row(pg_conn, org, copy)
    assert "second text" in str(head["value"]) and head.get("redacted_at") is None


async def test_an_outbox_row_clickhouse_keeps_refusing_is_parked_and_retried_by_hand(
    call: Any, pg_conn: Any, org: str, control_plane_url: str
) -> None:
    """An audit row ClickHouse refuses LOOM_PG_DELIVERY_MAX_ATTEMPTS times is parked
    by the claim after its last one's bound, counted in /v1/health, and published once
    the documented reset makes it due, its window queued for the audit verifier first."""
    from server.core import pg
    from server.core.ch import get_client
    from server.memory.app.pg_delivery import publish_audit_outbox
    from server.settings import settings

    ns, row_hash = f"pg-{uuid.uuid4().hex[:8]}", uuid.uuid4().hex
    # A value no audit_log column takes: every insert of it is refused.
    audit = {"org": org, "namespace": ns, "row_hash": row_hash, "event_type": ["refused"]}
    await pg_conn.execute(
        "INSERT INTO loom.audit_outbox (org, namespace, row_hash, audit, due_at, attempts) "
        "VALUES ($1, $2, $3, $4::jsonb, now(), $5)",
        org,
        ns,
        row_hash,
        {**audit, "ts": "2026-01-01T00:00:00+00:00"},
        settings.pg_delivery_max_attempts - 1,
    )
    ch = get_client()
    await ch.connect()
    try:
        await publish_audit_outbox(100)  # or the server's own pass
        await _until(
            pg_conn,
            "SELECT attempts >= $2 AND last_error <> '' FROM loom.audit_outbox WHERE org = $1",
            org,
            settings.pg_delivery_max_attempts,
        )
        # Its last send can land until its claim's bound: it stays owed, not parked.
        assert await pg_conn.fetchval(
            "SELECT due_at < 'infinity' FROM loom.audit_outbox WHERE org = $1", org
        )
        await pg_conn.execute(
            "UPDATE loom.audit_outbox SET due_at = now() - interval '1 second' WHERE org = $1",
            org,
        )
        await publish_audit_outbox(100)
        await _until(
            pg_conn,
            "SELECT due_at = 'infinity' AND last_error <> '' FROM loom.audit_outbox WHERE org = $1",
            org,
        )
        async with httpx.AsyncClient(base_url=control_plane_url, timeout=10) as c:
            health = (await c.get("/v1/health?include=postgres")).json()
            assert health["postgres"]["parked_audits"] >= 1
        # The fix the operator makes, then the reset docs/operations/postgres.md gives.
        await pg_conn.execute(
            'UPDATE loom.audit_outbox SET audit = audit || \'{"event_type": "memory.revision"}\' '
            "WHERE org = $1",
            org,
        )
        # Every refused attempt queued the window too: only a later requeue row is the retry's.
        (before,) = await ch.query_all("SELECT toUnixTimestamp64Milli(now64(3)) AS ms")
        await pg_conn.execute(
            "UPDATE loom.audit_outbox SET attempts = 0, due_at = now() WHERE org = $1", org
        )
        await publish_audit_outbox(100)
        await _until(pg_conn, "SELECT count(*) = 0 FROM loom.audit_outbox WHERE org = $1", org)
        # Its 2026-01-01 window, which the verifier may have passed, was queued.
        queued = await ch.query_all(
            "SELECT subject FROM loom.audit_log WHERE org = '-' AND namespace = '-' "
            "AND event_type = 'audit.verify_requeue' "
            "AND toUnixTimestamp64Milli(ts) >= {ms:Int64}",
            params={"ms": before["ms"]},
        )
        assert any(1767225600 in json.loads(r["subject"])["starts"] for r in queued)
    finally:
        await ch.disconnect()
        await pg.close_pool()


async def _until(pg_conn: Any, sql: str, *args: Any) -> None:
    """Wait for `sql` to answer true: a delivery pass of the server under test may be
    the one that does the work."""
    for _ in range(100):
        if await pg_conn.fetchval(sql, *args):
            return
        await asyncio.sleep(0.2)
    raise AssertionError(f"never true: {sql}")


async def test_an_id_op_on_a_restored_source_reads_the_source(
    call: Any, pg_conn: Any, org: str
) -> None:
    """A namespace restored from another's snapshot keeps the memory ids under newer
    versions: an op addressing the source by id still finds the source's row, and a
    lookup by id alone finds neither."""
    source, copy = f"pg-{uuid.uuid4().hex[:8]}", f"pg-{uuid.uuid4().hex[:8]}"
    out = (await call("memory.set", _set(source, "k", "a fact to copy"))).json()
    snapshot = await call("namespace.snapshot", {"namespace": source})
    restored = await call(
        "namespace.restore", {"target_namespace": copy, "payload": snapshot.json()}
    )
    assert restored.status_code == 200, restored.text
    r = await call(
        "memory.outcome",
        {"namespace": source, "memory_id": out["memory_id"], "outcome": "positive"},
    )
    assert r.json()["recorded"] is True, r.text
    # By id alone, the id two namespaces hold is not chosen between.
    by_id = await call("memory.get_by_id", {"memory_id": out["memory_id"]})
    assert by_id.json()["found"] is False, by_id.text


@pytest.mark.usefixtures("process_ch")
async def test_list_and_bulk_get_serve_what_the_authority_holds(
    call: Any, pg_conn: Any, org: str
) -> None:
    """A row deleted or rewritten in the authority but not in ClickHouse is not read back
    by memory.list (either order, or a recovery listing, which shows a published delete);
    a redacted head both stores hold is. memory.bulk_get answers the authority's heads, a
    rewrite not yet published included and a 'high' head past its window left out."""
    from server.core import pg
    from server.memory.store import inserts, pg_memory, rows

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    for key in ("kept", "gone", "redacted", "deleted", "rewritten", "scrubbed"):
        r = await call("memory.set", _set(ns, key, f"the {key} fact"))
        assert r.status_code == 200, r.text
    high = _set(ns, "retained", "the badge pin", sensitivity="high", ttl_seconds=1)
    assert (await call("memory.set", high)).status_code == 200
    # Another identity's live row of a key whose newest head is 'high' and expires.
    assert (
        await call("memory.set", {**_set(ns, "shared", "b's note"), "agent": "b"})
    ).status_code == 200
    shared = _set(ns, "shared", "a's secret", sensitivity="high", ttl_seconds=1)
    assert (await call("memory.set", shared)).status_code == 200
    # A head scrubbed in place, as a profile redaction leaves one, in both stores.
    stored = await pg_conn.fetchval(
        "SELECT row FROM loom.memory_current WHERE org = $1 AND namespace = $2 "
        "AND memory_key = 'redacted'",
        org,
        ns,
    )
    head = rows._hydrate(pg_memory.decode_row(stored))
    scrubbed = rows.build_memory_version_row(
        head,
        version=rows.next_version(),
        redacted_at=datetime.now(UTC).replace(tzinfo=None, microsecond=0),
    )
    stored = await pg_conn.fetchval(
        "SELECT row FROM loom.memory_current WHERE org = $1 AND namespace = $2 "
        "AND memory_key = 'rewritten'",
        org,
        ns,
    )
    head = rows._hydrate(pg_memory.decode_row(stored))
    rewrite = rows.build_memory_version_row(
        head, version=rows.next_version(), value='"the rewritten fact, again"'
    )
    try:
        await inserts.insert_memory_versions([scrubbed], publish_now=False)
    finally:
        await pg.close_pool()
    # A search's barrier publishes it to ClickHouse first.
    assert (await call("memory.search", {"namespace": ns, "query": "fact"})).status_code == 200
    try:
        await inserts.insert_memory_versions([rewrite], publish_now=False)
    finally:
        await pg.close_pool()
    # Parked, so no barrier publishes it: ClickHouse keeps the older row.
    await pg_conn.execute(
        "UPDATE loom.memory_deliveries SET lease_until = 'infinity', fenced_until = now() "
        "WHERE org = $1 AND namespace = $2 AND seq = (SELECT max(seq) FROM "
        "loom.memory_revisions WHERE org = $1 AND namespace = $2 AND row->>'memory_key' = "
        "'rewritten')",
        org,
        ns,
    )
    await asyncio.sleep(1.5)  # past the 'high' row's retention window
    for key in ("deleted", "scrubbed"):
        r = await call("memory.delete", {"namespace": ns, "agent": "a", "memory_key": key})
        assert r.status_code == 200, r.text
    # A published delete redacted in the authority whose ClickHouse scrub has not run.
    await pg_conn.execute(
        "UPDATE loom.memory_current SET row = row || jsonb_build_object('redacted_at', "
        "'2026-01-01 00:00:00') WHERE org = $1 AND namespace = $2 AND memory_key = 'scrubbed'",
        org,
        ns,
    )
    await pg_conn.execute(
        # A delete as the authority commits it: a newer version, deleted.
        "UPDATE loom.memory_current SET version = version + 1, row = row || jsonb_build_object("
        "'tombstoned_at', '2026-01-01T00:00:00', 'status', 'tombstoned', "
        "'version', version + 1) "
        "WHERE org = $1 AND namespace = $2 AND memory_key = 'gone'",
        org,
        ns,
    )
    for order in ({}, {"sort_by": "score"}):
        listed = (await call("memory.list", {"namespace": ns, "agent": "a", **order})).json()
        keys = {e["memory_key"] for e in listed["entries"]}
        assert {"kept", "redacted"} <= keys and not {"gone", "deleted", "rewritten"} & keys, listed
    recovery = {"namespace": ns, "agent": "a", "include_tombstoned": True}
    listed = (await call("memory.list", recovery)).json()
    deleted = {e["memory_key"]: e for e in listed["entries"] if e.get("tombstoned_at")}
    # A published delete, and one the authority holds that ClickHouse does not, listed as
    # the authority holds it; not the delete whose redaction ClickHouse lacks.
    assert {"deleted", "gone"} <= set(deleted) and "scrubbed" not in deleted, listed
    assert deleted["gone"]["status"] == "tombstoned", listed
    asked = ["kept", "gone", "redacted", "rewritten", "retained"]
    got = (
        await call("memory.bulk_get", {"namespace": ns, "agent": "a", "memory_keys": asked})
    ).json()
    assert sorted(got["results"]) == ["kept", "redacted", "rewritten"], got
    assert sorted(got["missing"]) == ["gone", "retained"], got
    assert got["results"]["rewritten"]["value"] == "the rewritten fact, again", got
    # Under an open agent axis the expired 'high' head hides no other identity's live row.
    body = {"namespace": ns, "agent": "*", "memory_keys": ["shared"]}
    got = (await call("memory.bulk_get", body)).json()
    assert got["results"]["shared"]["value"] == "b's note", got


async def test_parked_heads_page_in_the_deliveries_key_order(
    call: Any, pg_conn: Any, org: str
) -> None:
    """Live heads whose memory row is parked come a page at a time after a (namespace,
    seq) cursor; a head no longer live, or whose parked revision it no longer is (the key
    written since), does not."""
    from server.core import pg
    from server.memory.store import pg_memory

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    for key in ("a", "b", "c", "d"):
        assert (await call("memory.set", _set(ns, key, f"the {key} fact"))).status_code == 200
    await _published(pg_conn, org)
    seqs = await pg_conn.fetch(
        "SELECT seq, row->>'memory_key' AS key FROM loom.memory_revisions "
        "WHERE org = $1 AND namespace = $2 ORDER BY seq",
        org,
        ns,
    )
    park = (
        "INSERT INTO loom.memory_deliveries AS d (org, namespace, seq, targets, lease_until, "
        "fenced_until) VALUES ($1, $2, $3, $4, $5::text::timestamptz, now()) "
        "ON CONFLICT (org, namespace, seq) DO UPDATE SET targets = EXCLUDED.targets, "
        "lease_until = EXCLUDED.lease_until, fenced_until = EXCLUDED.fenced_until"
    )
    for r in seqs:
        await pg_conn.execute(park, org, ns, r["seq"], 1, "infinity")
    await pg_conn.execute(
        "UPDATE loom.memory_current SET row = jsonb_set(row, '{tombstoned_at}', "
        "to_jsonb('2026-01-01T00:00:00'::text)) WHERE org = $1 AND namespace = $2 "
        "AND memory_key = 'c'",
        org,
        ns,
    )
    assert (await call("memory.set", _set(ns, "d", "the d fact, again"))).status_code == 200
    try:
        first = await pg_memory.parked_heads(org, ns, after=None, limit=1)
        second = await pg_memory.parked_heads(org, ns, after=(ns, first[0].seq), limit=1)
        last = await pg_memory.parked_heads(org, ns, after=(ns, second[0].seq), limit=1)
        ids = {
            r["memory_key"]: str(r["memory_id"])
            for r in await pg_conn.fetch(
                "SELECT memory_key, memory_id FROM loom.memory_current "
                "WHERE org = $1 AND namespace = $2",
                org,
                ns,
            )
        }
        assert [h.memory_id for h in first + second] == [ids["a"], ids["b"]]
        assert [h.value_text for h in first] == [json.dumps("the a fact")]
        assert last == []
    finally:
        await pg.close_pool()
        for r in seqs:
            await pg_conn.execute(park, org, ns, r["seq"], 0, "-infinity")


async def test_an_org_blacklist_sweep_reaches_a_head_clickhouse_keeps_refusing(
    call: Any, pg_conn: Any, org: str
) -> None:
    """A head whose delivery is parked is not in ClickHouse to match: the sweep judges
    the authority's head itself, and tombstones it when it matches."""
    ns = f"pg-{uuid.uuid4().hex[:8]}"
    secret = f"tok-{uuid.uuid4().hex[:10]}"
    assert (await call("memory.set", _set(ns, "k", "nothing to refuse"))).status_code == 200
    await _published(pg_conn, org)
    # The authority's head carries the secret and its delivery is parked: ClickHouse
    # holds only the older text.
    await pg_conn.execute(
        "UPDATE loom.memory_current SET row = jsonb_set(row, '{value}', to_jsonb($3::text)) "
        "WHERE org = $1 AND namespace = $2",
        org,
        ns,
        json.dumps(f"the key is {secret}"),
    )
    seq = await pg_conn.fetchval(
        "SELECT max(seq) FROM loom.memory_revisions WHERE org = $1 AND namespace = $2", org, ns
    )
    park = (
        "INSERT INTO loom.memory_deliveries AS d (org, namespace, seq, targets, lease_until, "
        "fenced_until) VALUES ($1, $2, $3, $4, $5::text::timestamptz, now()) "
        "ON CONFLICT (org, namespace, seq) DO UPDATE SET targets = EXCLUDED.targets, "
        "lease_until = EXCLUDED.lease_until, fenced_until = EXCLUDED.fenced_until"
    )
    await pg_conn.execute(park, org, ns, seq, 1, "infinity")
    try:
        added = await call(
            "blacklist.add", {"namespace": ns, "pattern": secret, "scope": "org", "sweep": True}
        )
        assert added.status_code == 200, added.text
        assert added.json()["swept"] == 1, added.text
        assert (await _head_row(pg_conn, org, ns)).get("tombstoned_at") is not None
    finally:
        await pg_conn.execute(park, org, ns, seq, 0, "-infinity")


async def test_an_org_blacklist_sweep_tombstones_a_source_and_its_restored_copy(
    call: Any, pg_conn: Any, org: str
) -> None:
    """A sweep names each row's namespace: the copy a restore made under the same ids
    is tombstoned with the source, neither skipped as ambiguous."""
    source, copy = f"pg-{uuid.uuid4().hex[:8]}", f"pg-{uuid.uuid4().hex[:8]}"
    secret = f"tok-{uuid.uuid4().hex[:10]}"
    assert (await call("memory.set", _set(source, "k", f"the key is {secret}"))).status_code == 200
    snapshot = await call("namespace.snapshot", {"namespace": source})
    restored = await call(
        "namespace.restore", {"target_namespace": copy, "payload": snapshot.json()}
    )
    assert restored.status_code == 200, restored.text
    added = await call(
        "blacklist.add",
        {"namespace": source, "pattern": secret, "scope": "org", "sweep": True},
    )
    assert added.status_code == 200, added.text
    for ns in (source, copy):
        head = await _head_row(pg_conn, org, ns)
        assert head.get("tombstoned_at") is not None, ns


async def test_a_rollback_is_the_authoritys_head_above_the_one_it_replaces(
    call: Any, pg_conn: Any, org: str, ch_client: Any
) -> None:
    """namespace.rollback under Postgres: a key changed since `as_of` is reinstated above
    its head, and a key born since is deleted, both in the authority. The reinstated
    head's search document lands with the publish: nothing is owed once it answers, so no
    search waits on it."""
    ns = f"pg-{uuid.uuid4().hex[:8]}"
    assert (await call("memory.set", _set(ns, "k", "as it was"))).status_code == 200
    await asyncio.sleep(1.5)
    as_of = datetime.now(UTC)
    await asyncio.sleep(1.5)
    assert (await call("memory.set", _set(ns, "k", "changed since"))).status_code == 200
    assert (await call("memory.set", _set(ns, "born", "born since"))).status_code == 200
    changed = int((await _head_row(pg_conn, org, ns, "k"))["version"])
    body = {"namespace": ns, "as_of": as_of.isoformat(), "dry_run": False}
    rolled = await call("namespace.rollback", body)
    assert rolled.status_code == 200, rolled.text
    assert (rolled.json()["reinstate"], rolled.json()["remove"]) == (1, 1), rolled.text
    head = await _head_row(pg_conn, org, ns, "k")
    assert head["value"] == '"as it was"' and int(head["version"]) > changed
    born = await _head_row(pg_conn, org, ns, "born")
    assert born.get("tombstoned_at") is not None
    documents = ch_client.query(
        "SELECT version FROM loom.memory_embeddings FINAL WHERE org = {o:String} "
        "AND namespace = {n:String} AND memory_key = 'k' AND tombstoned_at IS NULL",
        settings=_SEQUENTIAL,
        parameters={"o": org, "n": ns},
    ).result_rows
    assert documents == [(int(head["version"]),)]
    owed = await pg_conn.fetchval(
        "SELECT count(*) FROM loom.memory_deliveries WHERE org = $1 AND namespace = $2 "
        "AND targets <> 0",
        org,
        ns,
    )
    assert owed == 0


async def test_a_rollback_to_a_high_version_retires_the_embedded_heads_vectors(
    call: Any, pg_conn: Any, org: str, ch_client: Any
) -> None:
    """Reinstating a 'high' version over an embedded head: the publish retires the head's
    vectors with no text, and nothing is owed after."""
    ns = f"pg-{uuid.uuid4().hex[:8]}"
    high = {**_set(ns, "k", "a secret note"), "sensitivity": "high"}
    assert (await call("memory.set", high)).status_code == 200
    await asyncio.sleep(1.5)
    as_of = datetime.now(UTC)
    await asyncio.sleep(1.5)
    assert (await call("memory.set", _set(ns, "k", "an embedded fact"))).status_code == 200
    body = {"namespace": ns, "as_of": as_of.isoformat(), "dry_run": False}
    rolled = await call("namespace.rollback", body)
    assert rolled.status_code == 200 and rolled.json()["reinstate"] == 1, rolled.text
    assert (await _head_row(pg_conn, org, ns, "k"))["sensitivity"] == "high"
    live = ch_client.query(
        "SELECT count() FROM loom.memory_embeddings FINAL WHERE org = {o:String} "
        "AND namespace = {n:String} AND memory_key = 'k' AND tombstoned_at IS NULL",
        settings=_SEQUENTIAL,
        parameters={"o": org, "n": ns},
    ).result_rows[0][0]
    assert live == 0
    texts = ch_client.query(
        "SELECT countIf(content_excerpt != '' OR embedding_dim > 0) "
        "FROM loom.memory_embeddings WHERE org = {o:String} AND namespace = {n:String} "
        "AND memory_key = 'k' AND tombstoned_at IS NOT NULL",
        settings=_SEQUENTIAL,
        parameters={"o": org, "n": ns},
    ).result_rows[0][0]
    assert texts == 0
    owed = await pg_conn.fetchval(
        "SELECT count(*) FROM loom.memory_deliveries WHERE org = $1 AND namespace = $2 "
        "AND targets <> 0",
        org,
        ns,
    )
    assert owed == 0


async def test_a_finding_never_cites_a_row_the_authority_moved_past(
    call: Any, pg_conn: Any, org: str
) -> None:
    """A report cites a sampled row only while the authority serves it: a newer version
    committed with its delivery parked (no barrier waits for it) leaves the finding
    ClickHouse's row raised, uncited, and memory.get serves the newer version."""
    from server.core import pg
    from server.memory.store import pg_memory, rows
    from server.memory.store.pg_publish import audit_row_for

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    blob = json.dumps({"service": "billing", "owner": "payments-team"})
    written = await call("memory.set", _set(ns, "billing/owner", blob))
    assert written.status_code == 200, written.text
    before = await call("namespace.audit", {"namespace": ns, "sample_limit": 5})
    cited = next(f for f in before.json()["findings"] if f["code"] == "double_encoded_values")
    assert [e["version"] for e in cited["evidence"]] == [written.json()["version"]]

    newer = {**await _head_row(pg_conn, org, ns), "version": rows.next_version()}
    try:
        await pg_memory.commit_versions(
            [newer], [audit_row_for(newer, request_id="", writer="")], writer="human:test", rules={}
        )
    finally:
        await pg.close_pool()
    # Parked by hand, as `pg_memory.record_failure` parks one: no barrier waits for it
    # and no worker claims it.
    await pg_conn.execute(
        "UPDATE loom.memory_deliveries "
        "SET fenced_until = LEAST(lease_until, now()), lease_until = 'infinity' "
        "WHERE org = $1 AND namespace = $2 AND targets <> 0",
        org,
        ns,
    )

    after = (await call("namespace.audit", {"namespace": ns, "sample_limit": 5})).json()
    found = next(f for f in after["findings"] if f["code"] == "double_encoded_values")
    assert found["count"] == 1 and found["evidence"] == []
    assert after["coverage"]["complete"] is True
    got = await call("memory.get", {"namespace": ns, "agent": "a", "memory_key": "billing/owner"})
    assert got.json()["version"] == newer["version"]


# The session cut: how long the reports are read, how long of that the sessions are
# ended, and how often.
_READ_S, _CUT_S, _CUT_EVERY_S = 3.0, 2.0, 0.1
# Every client session of the test database but the test's own. The test's role is the
# server's, so it may end the server's sessions.
_END_SESSIONS = (
    "SELECT count(*) FILTER (WHERE pg_terminate_backend(pid)) FROM pg_stat_activity "
    "WHERE datname = current_database() AND backend_type = 'client backend' "
    "AND pid <> pg_backend_pid()"
)
# The reports whose `coverage` says whether every rule ran.
_COVERED = ("namespace.audit", "namespace.validate")


def _unread(op: str, answer: dict[str, Any]) -> set[str]:
    """What a report's answer names as not read: its `skipped` lines, the worklist's
    kinds that are not listed, the inventory's incomplete sections and populations, or
    the sections of `curator.status` that say why they are unavailable."""
    if op == "namespace.worklist":
        return {json.dumps(kind, sort_keys=True) for kind in answer["not_listed"]}
    if op == "namespace.inventory":
        rows = [(s["plane"], s) for s in answer["sections"]]
        rows += [(p["population"], p) for p in answer["populations"]]
        return {name for name, row in rows if not row["complete"]}
    if op == "curator.status":
        sections = {k: v for k, v in answer.items() if isinstance(v, dict)}
        return {name for name, section in sections.items() if section.get("unavailable")}
    return {str(line) for line in answer["skipped"]}


@pytest.mark.recovery
async def test_reports_answer_or_refuse_while_the_authoritys_sessions_are_cut_and_recover(
    call: Any, pg_conn: Any, org: str, ch_client: Any
) -> None:
    """While the authority's sessions are ended every 100 ms, each of the six reports
    answers 200 or a 503 that names the authority (never a 500, never another code). A
    200 either equals the answer from before the cut or names something it could not
    read that the answer before the cut read, and an audit or a validation that names
    one does not report complete coverage. Once the cut ends, every report answers as
    before."""
    from server.core import pg

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    blob = json.dumps({"service": "billing", "owner": "payments-team"})
    cited = await call("memory.set", _set(ns, "billing/owner", blob))
    proposed = await call("memory.set", _set(ns, "billing/rota", "a proposed fact", proposed=True))
    assert cited.status_code == 200 and proposed.status_code == 200, (cited.text, proposed.text)
    await _published(pg_conn, org)
    # The audit's summary counts the two writes: no later answer counts one more.
    await sets_ledgered(ch_client, org, 2)
    # This process holds no pooled session for the cut to end under a later test.
    await pg.close_pool()

    kept: dict[str, dict[str, Any]] = {}
    for op in REPORTS:
        first, second = [timeless(op, await answered(call, op, ns)) for _ in range(2)]
        assert first == second, (op, differing(first, second))
        kept[op] = second
    finding = next(
        f for f in kept["namespace.audit"]["findings"] if f["code"] == "double_encoded_values"
    )
    assert [e["version"] for e in finding["evidence"]] == [cited.json()["version"]]
    assert [i["memory_key"] for i in kept["namespace.worklist"]["items"]] == ["billing/rota"]
    assert all(kept[op]["coverage"]["complete"] is True for op in _COVERED)

    loop = asyncio.get_running_loop()
    started = loop.time()
    seen: dict[str, list[httpx.Response]] = {op: [] for op in REPORTS}

    async def read(op: str) -> None:
        body = {"namespace": ns, **REPORTS[op]}
        while loop.time() < started + _READ_S:
            seen[op].append(await past_rate_limit(lambda: call(op, body)))

    async def cut() -> int:
        ended = 0
        while loop.time() < started + _CUT_S:
            ended += int(await pg_conn.fetchval(_END_SESSIONS))
            await asyncio.sleep(_CUT_EVERY_S)
        return ended

    ended, *_ = await asyncio.gather(cut(), *(read(op) for op in REPORTS))
    assert ended >= 1, "no session of the server was ended: nothing was cut"
    for op, responses in seen.items():
        assert responses, op
        for r in responses:
            if r.status_code != 200:
                assert r.status_code == 503, (op, r.status_code, r.text[:500])
                refusal(r)
                continue
            answer = timeless(op, r.json())
            if _unread(op, answer) - _unread(op, kept[op]):
                assert op not in _COVERED or answer["coverage"]["complete"] is False, op
                continue
            assert answer == kept[op], (op, differing(answer, kept[op]))

    end = loop.time() + ANSWER_WITHIN_S
    while True:
        after = {op: timeless(op, await answered(call, op, ns)) for op in REPORTS}
        changed = {op: differing(after[op], kept[op]) for op in REPORTS if after[op] != kept[op]}
        if not changed:
            break
        assert loop.time() < end, f"after the cut the reports differ in {changed}"
        await asyncio.sleep(0.2)


@pytest.mark.usefixtures("pg_authority")
async def test_a_revision_delivered_late_is_stamped_and_one_delivered_at_once_is_not(
    call: Any, pg_conn: Any, org: str
) -> None:
    """A completion stamps `delivered_at` only on a revision it delivers more than
    LATE_DELIVERY_S after its commit, here one a claim took over from a writer that
    stopped an hour ago, replacing an older stamp (a revision a restore's reconcile owes
    again is delivered a second time by a claim, and its horizon starts again from
    then); the payload clearing counts an unstamped revision delivered that long after
    `committed_at`."""
    ns = f"pg-{uuid.uuid4().hex[:8]}"
    assert (await call("memory.set", _set(ns, "k", "published at once"))).status_code == 200
    await _published(pg_conn, org)
    async with pg_conn.transaction():
        seq = await pg_conn.fetchval(
            "UPDATE loom.scope_generations SET generation = generation + 1 "
            "WHERE org = $1 AND scope = $2 RETURNING generation",
            org,
            ns,
        )
        await pg_conn.execute(
            "INSERT INTO loom.memory_revisions (org, namespace, seq, user_id, memory_id, "
            "version, content_sha256, actor, source_class, committed_at, delivered_at, row, "
            "audit) "
            "SELECT org, namespace, $3, user_id, memory_id, version + 1, content_sha256, actor, "
            "source_class, now() - interval '1 hour', now() - interval '2 days', "
            "jsonb_set(row, '{version}', to_jsonb(version + 1)), audit "
            "FROM loom.memory_revisions WHERE org = $1 AND namespace = $2 "
            "ORDER BY seq DESC LIMIT 1",
            org,
            ns,
            seq,
        )
        await pg_conn.execute(
            "INSERT INTO loom.memory_deliveries (org, namespace, seq, targets, lease_until) "
            "VALUES ($1, $2, $3, 3, now() - interval '1 second')",
            org,
            ns,
            seq,
        )
    # The next admission in the namespace takes the delivery over and publishes it.
    assert (await call("memory.set", _set(ns, "k2", "a second fact"))).status_code == 200
    await _published(pg_conn, org)
    stamps = await pg_conn.fetch(
        "SELECT seq, coalesce(delivered_at > now() - interval '1 hour', false) AS stamped "
        "FROM loom.memory_revisions WHERE org = $1 AND namespace = $2 ORDER BY seq",
        org,
        ns,
    )
    assert [(r["seq"] == seq, r["stamped"]) for r in stamps] == [
        (False, False),
        (True, True),
        (False, False),
    ]


@pytest.mark.usefixtures("pg_authority")
async def test_a_writer_finishing_its_own_delivery_late_stamps_it(
    pg_conn: Any, org: str, call: Any
) -> None:
    """The DELETE arm: a delivery its writer completes under its own token, more than
    LATE_DELIVERY_S after the commit, is deleted and its revision stamped, replacing an
    older stamp."""
    from server.core import pg
    from server.memory.store import pg_memory

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    assert (await call("memory.set", _set(ns, "k", "published at once"))).status_code == 200
    await _published(pg_conn, org)
    (seq,) = await pg_conn.fetchrow(
        "SELECT seq FROM loom.memory_revisions WHERE org = $1 AND namespace = $2", org, ns
    )
    await pg_conn.execute(
        "UPDATE loom.memory_revisions SET committed_at = now() - interval '3 days', "
        "delivered_at = now() - interval '2 days' WHERE org = $1 AND namespace = $2",
        org,
        ns,
    )
    await pg_conn.execute(
        "INSERT INTO loom.memory_deliveries (org, namespace, seq, targets, lease_until) "
        "VALUES ($1, $2, $3, 1, now() + interval '1 minute')" + _OVER_SETTLED,
        org,
        ns,
        seq,
    )
    try:
        await pg_memory.complete([(org, ns, seq)], 1)
    finally:
        await pg.close_pool()
    assert await pg_conn.fetchval(
        "SELECT delivered_at > now() - interval '1 hour' FROM loom.memory_revisions "
        "WHERE org = $1 AND namespace = $2",
        org,
        ns,
    )
    assert not await pg_conn.fetchval(
        "SELECT count(*) FROM loom.memory_deliveries WHERE org = $1 AND namespace = $2",
        org,
        ns,
    )


@pytest.mark.usefixtures("pg_authority")
async def test_the_clearing_read_walks_its_index_in_order(pg_conn: Any, monkeypatch: Any) -> None:
    """`clearable_revisions` reads `memory_revisions_payload` in its key's order: with
    sequential scans and sorts priced out, the plan is an index scan with no Sort, which
    a read whose order or cut left the index key could not get."""
    import json
    from datetime import UTC, datetime

    from server.core import pg
    from server.memory.store import pg_memory

    sent: list[tuple[str, tuple[Any, ...]]] = []

    async def _fetch(sql: str, *args: Any) -> list[Any]:
        sent.append((sql, args))
        return []

    monkeypatch.setattr(pg, "fetch", _fetch)
    after = (datetime(2026, 1, 1, tzinfo=UTC), "o", "n", 1)
    await pg_memory.clearable_revisions(3600.0, after, 500)
    ((sql, args),) = sent
    async with pg_conn.transaction():
        await pg_conn.execute("SET LOCAL enable_seqscan = off")
        await pg_conn.execute("SET LOCAL enable_sort = off")
        await pg_conn.execute("SET LOCAL enable_bitmapscan = off")
        plan = await pg_conn.fetchval(f"EXPLAIN (FORMAT JSON) {sql}", *args)
    if isinstance(plan, str):
        plan = json.loads(plan)

    def nodes(node: dict[str, Any]) -> list[dict[str, Any]]:
        return [node] + [n for child in node.get("Plans", []) for n in nodes(child)]

    walked = nodes(plan[0]["Plan"])
    assert any(
        n["Node Type"] == "Index Scan" and n.get("Index Name") == "memory_revisions_payload"
        for n in walked
    ), walked
    assert not [n for n in walked if n["Node Type"] in ("Sort", "Incremental Sort")], walked


@pytest.mark.usefixtures("pg_authority")
async def test_a_cleared_head_is_sent_from_its_head_row_and_a_cleared_older_version_parks(
    call: Any, pg_conn: Any, ch_client: Any, org: str
) -> None:
    """A cleared revision that is still its key's head is held and claimed with the head's
    row (the same version); one superseded has nothing to send: `hold` leaves it out, and
    a delivery it owes anyway (one held as a pass cleared it) parks at its claim with that
    reason instead of failing every pass."""
    from server.core import pg
    from server.core.ch import get_client
    from server.memory.app import pg_delivery
    from server.memory.store import pg_memory

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    assert (await call("memory.set", _set(ns, "k", "the first version"))).status_code == 200
    # Publish the initial head before the next write can supersede it.
    await _published(pg_conn, org)
    head = (await call("memory.set", _set(ns, "k", "the second version"))).json()
    await _published(pg_conn, org)
    await pg_conn.execute(
        "DELETE FROM loom.memory_deliveries WHERE org = $1 AND namespace = $2", org, ns
    )
    old_seq, head_seq = [
        int(r["seq"])
        for r in await pg_conn.fetch(
            "UPDATE loom.memory_revisions SET row = NULL WHERE org = $1 AND namespace = $2 "
            "RETURNING seq",
            org,
            ns,
        )
    ]
    if old_seq > head_seq:
        old_seq, head_seq = head_seq, old_seq

    async def _deliveries() -> dict[int, Any]:
        rows = await pg_conn.fetch(
            "SELECT seq, lease_until = 'infinity' AS parked, last_error "
            "FROM loom.memory_deliveries WHERE org = $1 AND namespace = $2",
            org,
            ns,
        )
        return {int(r["seq"]): (r["parked"], r["last_error"]) for r in rows}

    try:
        assert await pg_memory.hold([(org, ns, old_seq), (org, ns, head_seq)], [1, 1]) == 1
        assert set(await _deliveries()) == {head_seq}
        await pg_conn.execute(
            "INSERT INTO loom.memory_deliveries (org, namespace, seq, targets, lease_until) "
            "VALUES ($1, $2, $3, 1, now() - interval '1 s') "
            "ON CONFLICT (org, namespace, seq) DO UPDATE SET lease_until = EXCLUDED.lease_until",
            org,
            ns,
            old_seq,
        )
        await pg_conn.execute(
            "UPDATE loom.memory_deliveries SET lease_until = now() - interval '1 s' "
            "WHERE org = $1 AND namespace = $2",
            org,
            ns,
        )
        (claimed,) = await pg_memory.claim_due(10, scope=(org, ns), refused=[])
        head_row = await pg_conn.fetchval(
            "SELECT row FROM loom.memory_current WHERE org = $1 AND namespace = $2", org, ns
        )
        assert claimed.seq == head_seq
        assert claimed.row == pg_memory.decode_row(head_row)
        assert int(claimed.row["version"]) == int(head["version"])
        assert "the second version" in claimed.row["value"]
        assert (await _deliveries())[old_seq] == (True, pg_memory.PAYLOAD_CLEARED)
        # ClickHouse without the head, as a restore that lacks it: the head's claim
        # publishes it again and completes (the settle arm: the claim's token is not the
        # writer's).
        key = {"o": org, "n": ns}
        ch_client.command(
            "DELETE FROM loom.memory WHERE org = {o:String} AND namespace = {n:String}",
            parameters=key,
        )
        ch = get_client()
        await ch.connect()
        try:
            await pg_delivery._publish([claimed])
        finally:
            await ch.disconnect()
        settled = await pg_conn.fetchval(
            "SELECT targets = 0 AND settled FROM loom.memory_deliveries "
            "WHERE org = $1 AND namespace = $2 AND seq = $3",
            org,
            ns,
            head_seq,
        )
        assert settled is True
        landed = ch_client.query(
            "SELECT version, value FROM loom.memory FINAL "
            "WHERE org = {o:String} AND namespace = {n:String}",
            settings=_SEQUENTIAL,
            parameters=key,
        ).result_rows
        assert [(int(v), "the second version" in str(value)) for v, value in landed] == [
            (int(head["version"]), True)
        ]
    finally:
        await pg_conn.execute(
            "DELETE FROM loom.memory_deliveries WHERE org = $1 AND namespace = $2", org, ns
        )
        await pg.close_pool()


@pytest.mark.usefixtures("pg_authority")
async def test_an_unstamped_revision_waits_out_the_late_delivery_allowance(
    call: Any, pg_conn: Any, org: str
) -> None:
    """An unstamped revision counts as delivered up to 15 minutes after its commit: it is
    offered only once its commit is past the horizon plus that allowance."""
    from server.core import pg
    from server.memory.store import pg_memory
    from server.memory.store.payload_horizon import effective_horizon_minutes

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    assert (await call("memory.set", _set(ns, "k", "a fact to clear"))).status_code == 200
    await _published(pg_conn, org)
    await pg_conn.execute(
        "DELETE FROM loom.memory_deliveries WHERE org = $1 AND namespace = $2", org, ns
    )
    horizon_s = effective_horizon_minutes() * 60.0

    async def offered_after_commit_minutes_ago(minutes: float) -> bool:
        await pg_conn.execute(
            "UPDATE loom.memory_revisions SET delivered_at = NULL, "
            "committed_at = now() - make_interval(secs => $3) "
            "WHERE org = $1 AND namespace = $2",
            org,
            ns,
            horizon_s + minutes * 60,
        )
        found = await pg_memory.clearable_revisions(horizon_s, None, 100_000)
        return any((c.org, c.namespace) == (org, ns) for c in found)

    try:
        assert pg_memory.LATE_DELIVERY_S == 15 * 60
        assert not await offered_after_commit_minutes_ago(5)
        assert await offered_after_commit_minutes_ago(20)
    finally:
        await pg.close_pool()


@pytest.mark.usefixtures("pg_authority")
async def test_a_revision_past_the_horizon_that_clickhouse_holds_loses_its_payload(
    call: Any, pg_conn: Any, org: str
) -> None:
    """Past the horizon, a revision ClickHouse's history holds (a redacted one included,
    its content hash kept) loses its payload and keeps its metadata; a redaction of it
    afterwards marks its columns. One ClickHouse lacks keeps its payload, and so do a
    profile revision and one still owing its delivery, which are never offered; one
    stamped as delivered recently is not offered until its stamp is past the horizon
    too."""
    from server.core import pg
    from server.core.ch import get_client
    from server.memory.store import history, pg_memory
    from server.memory.store.payload_horizon import effective_horizon_minutes

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    first = (await call("memory.set", _set(ns, "k", "the token is hunter2"))).json()
    # Publish the initial head before revisions can hand its delivery to the worker.
    await _published(pg_conn, org)
    second = (await call("memory.set", _set(ns, "k", "the token was rotated"))).json()
    assert (await call("memory.set", _set(ns, "k", "the token is in the vault"))).status_code == 200
    for key in ("k2", "kp", "ko", "kd"):
        assert (await call("memory.set", _set(ns, key, f"the {key} fact"))).status_code == 200
    await _published(pg_conn, org)
    redact = {"memory_id": first["memory_id"], "version": first["version"], "reason": "leak"}
    assert (await call("memory.redact", redact)).json()["redacted"] is True
    await _published(pg_conn, org)
    # The delivery pass's sweep, done here: the settled deliveries are gone.
    await pg_conn.execute(
        "DELETE FROM loom.memory_deliveries WHERE org = $1 AND namespace = $2 AND settled",
        org,
        ns,
    )
    await pg_conn.execute(
        "UPDATE loom.memory_revisions SET committed_at = committed_at - interval '30 days' "
        "WHERE org = $1 AND namespace = $2",
        org,
        ns,
    )
    # kd's revision as delivered just now, long after its commit: the horizon counts from
    # the stamp.
    await pg_conn.execute(
        "UPDATE loom.memory_revisions SET delivered_at = now() "
        "WHERE org = $1 AND namespace = $2 AND memory_key = 'kd'",
        org,
        ns,
    )
    # k2's revision as ClickHouse's history does not hold it; kp's as a profile revision;
    # ko's still owing a delivery, parked.
    await pg_conn.execute(
        "UPDATE loom.memory_revisions SET content_sha256 = repeat('0', 64) "
        "WHERE org = $1 AND namespace = $2 AND memory_key = 'k2'",
        org,
        ns,
    )
    await pg_conn.execute(
        "UPDATE loom.memory_revisions SET row = row || "
        """'{"agent": "-", "memory_type": "profile"}'::jsonb """
        "WHERE org = $1 AND namespace = $2 AND memory_key = 'kp'",
        org,
        ns,
    )
    await pg_conn.execute(
        "INSERT INTO loom.memory_deliveries "
        "(org, namespace, seq, targets, lease_until, fenced_until) "
        "SELECT org, namespace, seq, 1, 'infinity', now() FROM loom.memory_revisions "
        "WHERE org = $1 AND namespace = $2 AND memory_key = 'ko'",
        org,
        ns,
    )
    metadata = (
        "SELECT seq, memory_id, version, content_sha256, actor, source_class, user_id, "
        "agent, session_id, memory_key, status, redacted_at, redaction_reason, committed_at, "
        "delivered_at, request_id, audit FROM loom.memory_revisions "
        "WHERE org = $1 AND namespace = $2 AND memory_key = 'k' ORDER BY seq"
    )
    metadata_before = [dict(r) for r in await pg_conn.fetch(metadata, org, ns)]
    history_before = (
        await call("memory.history", {"namespace": ns, "agent": "a", "memory_key": "k"})
    ).json()["rows"]
    horizon_s = effective_horizon_minutes() * 60.0

    async def offered(after: Any = None) -> list[pg_memory.Clearable]:
        return [
            c
            for c in await pg_memory.clearable_revisions(horizon_s, after, 100_000)
            if (c.org, c.namespace) == (org, ns)
        ]

    ch = get_client()
    await ch.connect()
    try:
        found = await offered()
        assert [c.memory_key for c in found] == ["k", "k", "k", "k2"]
        # A pass resuming past the first one reads the rest.
        assert await offered(found[0].cursor) == found[1:]
        held = await history.versions_held(found)
        assert [c.memory_key for c in held] == ["k", "k", "k"]
        assert await pg_memory.clear_payloads(horizon_s, held) == 3
        assert [c.memory_key for c in await offered()] == ["k2"]
        # Once its stamp is past the horizon too, kd is offered and cleared.
        await pg_conn.execute(
            "UPDATE loom.memory_revisions SET delivered_at = now() - interval '30 days' "
            "WHERE org = $1 AND namespace = $2 AND memory_key = 'kd'",
            org,
            ns,
        )
        late = [c for c in await offered() if c.memory_key == "kd"]
        assert len(late) == 1
        assert await pg_memory.clear_payloads(horizon_s, await history.versions_held(late)) == 1
    finally:
        await ch.disconnect()
        await pg.close_pool()
    # A cleared revision keeps its metadata, and ClickHouse serves its content.
    assert [dict(r) for r in await pg_conn.fetch(metadata, org, ns)] == metadata_before
    key = {"namespace": ns, "agent": "a", "memory_key": "k"}
    assert (await call("memory.history", key)).json()["rows"] == history_before
    # A redaction of a cleared version (not the head) marks its columns; its payload stays
    # cleared.
    redact = {"memory_id": second["memory_id"], "version": second["version"], "reason": "leak"}
    redacted = (await call("memory.redact", redact)).json()
    assert redacted["redacted"] is True, redacted
    kept = await pg_conn.fetch(
        "SELECT memory_key, row IS NULL AS cleared, redacted_at IS NOT NULL AS redacted "
        "FROM loom.memory_revisions WHERE org = $1 AND namespace = $2 ORDER BY seq",
        org,
        ns,
    )
    assert [tuple(r) for r in kept] == [
        ("k", True, True),
        ("k", True, True),
        ("k", True, False),
        ("k2", False, False),
        ("kp", False, False),
        ("ko", False, False),
        ("kd", True, False),
    ]
    # ClickHouse's history, the only copy of the cleared version's content, serves it
    # scrubbed: every other field and every other version as before.
    after = (await call("memory.history", key)).json()["rows"]
    assert [r["version"] for r in after] == [r["version"] for r in history_before]
    scrubbed = ("value", "redaction_reason", "redacted_at", "content_sha256")
    for b, a in zip(history_before, after, strict=True):
        if b["version"] != second["version"]:
            assert a == b
            continue
        assert {k: v for k, v in a.items() if k not in scrubbed} == {
            k: v for k, v in b.items() if k not in scrubbed
        }
        assert a["value"] == "[REDACTED]" and a["redaction_reason"].startswith("leak")
        assert a["redacted_at"] and a["content_sha256"] != b["content_sha256"]


async def test_exact_head_locks_bound_a_large_absent_batch(pg_conn: Any, org: str) -> None:
    """Absent keys sharing an identity do not exhaust the commit's statement budget."""
    from server.core.hashing import sha256_value
    from server.memory.store import pg_memory
    from server.memory.store.rows import (
        IDENTITY_COLUMNS,
        MemoryRow,
        build_first_version_row,
        build_memory_version_row,
        written_now,
    )

    namespace = "head-locks"
    prefix = "gate-delivery-" + "1" * 32
    first_key = prefix + "-0"
    template = pg_memory.encode_row(
        build_memory_version_row(
            MemoryRow.from_snapshot(
                build_first_version_row(
                    {
                        "org": org,
                        "namespace": namespace,
                        "agent": "bench",
                        "memory_key": first_key,
                        "memory_type": "semantic",
                        "value": json.dumps(""),
                        "version": 1,
                        "content_sha256": sha256_value(""),
                        "actor": "process:head-lock-test",
                        "source_class": "asserted",
                    },
                    now=written_now(),
                )
            )
        )
    )
    assert pg_memory._LOCK_HEADS.count("loom.memory_current") == 1
    query = pg_memory._LOCK_HEADS.replace("loom.memory_current", "pg_temp.head_lock_candidates")
    async with pg_conn.transaction():
        await pg_conn.execute(
            "CREATE TEMP TABLE head_lock_candidates "
            "(LIKE loom.memory_current INCLUDING ALL) WITH (fillfactor = 90) ON COMMIT DROP"
        )
        # One statement builds full persisted rows without per-row network calls.
        inserted = await pg_conn.execute(
            "WITH keys AS ("
            " SELECT i, $2::text || '-' || i::text AS key, "
            "lpad(to_hex(i + 1), 32, '0')::uuid AS id FROM generate_series(0, 15699) AS i"
            "), prefixes AS ("
            " SELECT *, 'Cell trigger measurement ' || key || ': ' AS prefix FROM keys"
            "), payloads AS ("
            " SELECT *, prefix || left(repeat('abcdefghijklmnopqrstuvwxyz ', 4096), "
            "4096 - length(prefix)) AS payload FROM prefixes"
            "), stored AS ("
            " SELECT *, to_json(payload)::text AS value, "
            "encode(sha256(convert_to(to_json(payload)::text, 'UTF8')), 'hex') AS hash "
            "FROM payloads) "
            "INSERT INTO pg_temp.head_lock_candidates "
            "(org, namespace, agent, user_id, session_id, memory_key, memory_id, "
            "version, seq, content_sha256, row) "
            "SELECT $1::jsonb->>'org', $1::jsonb->>'namespace', $1::jsonb->>'agent', "
            "$1::jsonb->>'user_id', $1::jsonb->>'session_id', key, id, 1, i + 1, hash, "
            "$1::jsonb || jsonb_build_object('memory_key', key, 'memory_id', id::text, "
            "'value', value, 'content_sha256', hash) FROM stored",
            template,
            prefix,
        )
        assert inserted == "INSERT 0 15700"
        await pg_conn.execute("ANALYZE pg_temp.head_lock_candidates")
        await pg_conn.execute("SET LOCAL statement_timeout = 5000")
        await pg_conn.execute("SET LOCAL lock_timeout = 2000")
        expected = {}
        for index in (2, 10, 1):
            key = f"{prefix}-{index}"
            start = f"Cell trigger measurement {key}: "
            payload = start + ("abcdefghijklmnopqrstuvwxyz " * 4096)[: 4096 - len(start)]
            row = {
                **template,
                "memory_key": key,
                "memory_id": str(uuid.UUID(int=index + 1)),
                "value": json.dumps(payload),
                "content_sha256": sha256_value(payload),
            }
            identity = pg_memory.identity_key(row)
            expected[identity] = {**dict(zip(IDENTITY_COLUMNS, identity, strict=True)), "row": row}
        matched = await pg_conn.fetch(query, *pg_memory._key_arrays(list(expected)))
        # Each locked head carries its typed columns and seq beside its identity and row.
        locked = [{c: row[c] for c in (*IDENTITY_COLUMNS, "row")} for row in matched]
        assert locked == [expected[key] for key in sorted(expected)]
        identity = next(iter(expected))
        changed = [
            tuple(
                "different-" + value if position == axis else value
                for position, value in enumerate(identity)
            )
            for axis in range(6)
        ]
        assert await pg_conn.fetch(query, *pg_memory._key_arrays(sorted(changed))) == []
        absent_prefix = "gate-delivery-" + "2" * 32
        absent = sorted(
            (org, namespace, "bench", "-", "-", f"{absent_prefix}-{index}") for index in range(2500)
        )
        arguments = pg_memory._key_arrays(absent)
        plan = await pg_conn.fetchval("EXPLAIN (FORMAT JSON) " + query, *arguments)
        try:
            assert await pg_conn.fetch(query, *arguments) == []
        except Exception as error:  # The synthetic plan must not replace the native failure.
            error.add_note("Synthetic head-lock plan before query: " + json.dumps(plan))
            raise


async def test_an_episodic_batch_preserves_occurrences_and_replays_once(
    call: Any, pg_conn: Any, org: str
) -> None:
    ns = f"append-{uuid.uuid4().hex[:8]}"
    item = json.dumps({"role": "user", "content": "again"})
    body = {
        "namespace": ns,
        "agent": "a",
        "user_id": "u",
        "session_id": "s",
        "entries": [{"memory_key": k, "value": item} for k in ("first", "second")],
    }
    headers = {"Idempotency-Key": f"append-{uuid.uuid4().hex}"}
    first = await call("memory.append_batch", body, **headers)
    assert first.status_code == 200, first.text
    replay = await call("memory.append_batch", body, **headers)
    assert replay.status_code == 200, replay.text
    assert replay.json()["written"] == first.json()["written"]
    assert [r["memory_key"] for r in first.json()["written"]] == ["first", "second"]
    stored = await pg_conn.fetch(
        "SELECT row, seq FROM loom.memory_current WHERE org = $1 AND namespace = $2 ORDER BY seq",
        org,
        ns,
    )
    assert len(stored) == 2
    from server.memory.store import pg_memory

    for key, entry in zip(("first", "second"), stored, strict=True):
        row = pg_memory.decode_row(entry["row"])
        assert tuple(row[c] for c in ("org", "namespace", "agent", "user_id", "session_id")) == (
            org,
            ns,
            "a",
            "u",
            "s",
        )
        assert row["memory_key"] == key and row["memory_type"] == "episodic"
        assert json.loads(row["value"]) == item
        assert row["source_class"] == "asserted" and row["actor"] == "process:test-suite"
        assert len(row["content_sha256"]) == 64
        got = await call(
            "memory.get", {k: v for k, v in body.items() if k != "entries"} | {"memory_key": key}
        )
        assert got.status_code == 200 and got.json()["value"] == item, got.text
    assert (
        await pg_conn.fetchval(
            "SELECT count(*) FROM loom.memory_revisions WHERE org = $1 AND namespace = $2", org, ns
        )
        == 2
    )


async def test_a_blacklisted_second_append_item_leaves_no_first_item(
    call: Any, pg_conn: Any, org: str
) -> None:
    ns = f"append-{uuid.uuid4().hex[:8]}"
    blocked = f"refuse-{uuid.uuid4().hex}"
    policy = await call("blacklist.add", {"namespace": ns, "pattern": blocked})
    assert policy.status_code == 200, policy.text
    response = await call(
        "memory.append_batch",
        {
            "namespace": ns,
            "agent": "a",
            "user_id": "u",
            "session_id": "s",
            "entries": [
                {"memory_key": "first", "value": "keep separate"},
                {"memory_key": "second", "value": blocked},
            ],
        },
    )
    assert response.status_code == 422, response.text
    assert response.json()["detail"]["code"] == "VALIDATION_FAILED"
    for table in ("memory_current", "memory_revisions", "memory_deliveries"):
        assert (
            await pg_conn.fetchval(
                f"SELECT count(*) FROM loom.{table} WHERE org = $1 AND namespace = $2", org, ns
            )
            == 0
        )


async def test_concurrent_appends_refuse_the_whole_losing_batch(
    call: Any, pg_conn: Any, org: str
) -> None:
    ns = f"append-{uuid.uuid4().hex[:8]}"

    async def append(own: str) -> httpx.Response:
        return await call(
            "memory.append_batch",
            {
                "namespace": ns,
                "agent": "a",
                "user_id": "u",
                "session_id": "s",
                "entries": [
                    {"memory_key": "contended", "value": own},
                    {"memory_key": own, "value": own},
                ],
            },
        )

    left, right = await asyncio.gather(append("left"), append("right"))
    assert sorted([left.status_code, right.status_code]) == [200, 422], (left.text, right.text)
    winner = "left" if left.status_code == 200 else "right"
    heads = await pg_conn.fetch(
        "SELECT memory_key FROM loom.memory_current WHERE org = $1 AND namespace = $2", org, ns
    )
    assert {r["memory_key"] for r in heads} == {"contended", winner}
    assert (
        await pg_conn.fetchval(
            "SELECT count(*) FROM loom.memory_revisions WHERE org = $1 AND namespace = $2", org, ns
        )
        == 2
    )


@pytest.mark.parametrize("refused", ["viewer", "namespace", "user"])
async def test_append_batch_enforces_the_writer_namespace_and_user_gates(
    control_plane_url: str, mint_test_token: Any, org: str, refused: str
) -> None:
    ns = f"append-{uuid.uuid4().hex[:8]}"
    token = mint_test_token(
        org=org,
        namespaces=["elsewhere" if refused == "namespace" else ns],
        roles=["viewer" if refused == "viewer" else "writer"],
        read_user_id="alice" if refused == "user" else None,
    )
    async with httpx.AsyncClient(base_url=control_plane_url) as client:
        response = await client.post(
            "/v1/memory.append_batch",
            headers={"Authorization": f"Bearer {token}"},
            json={
                "org": org,
                "namespace": ns,
                "agent": "a",
                "user_id": "bob",
                "entries": [{"memory_key": "first", "value": "private"}],
            },
        )
    assert response.status_code == 403, response.text


async def test_append_respects_the_deployments_storage_authority(call: Any) -> None:
    from server.core import pg

    ns = f"append-{uuid.uuid4().hex[:8]}"
    response = await call(
        "memory.append_batch",
        {
            "namespace": ns,
            "agent": "a",
            "entries": [{"memory_key": "first", "value": "not committed"}],
        },
    )
    assert response.status_code == (200 if pg.enabled() else 422), response.text
    got = await call("memory.get", {"namespace": ns, "agent": "a", "memory_key": "first"})
    assert got.status_code == 200 and got.json()["found"] is pg.enabled(), got.text


async def test_user_erasure_covers_every_appended_occurrence(
    call: Any, pg_conn: Any, org: str
) -> None:
    ns = f"append-{uuid.uuid4().hex[:8]}"
    user = f"u-{uuid.uuid4().hex[:8]}"
    for who in (user, "someone-else"):
        response = await call(
            "memory.append_batch",
            {
                "namespace": ns,
                "agent": "a",
                "user_id": who,
                "session_id": "s",
                "entries": [{"memory_key": key, "value": "again"} for key in ("first", "second")],
            },
        )
        assert response.status_code == 200, response.text
    erased = await call(
        "erasure.request",
        {
            "scope_type": "user_id",
            "scope_value": user,
            "requester": "t",
        },
    )
    assert erased.status_code == 200 and erased.json()["status"] == "completed", erased.text
    for table in ("loom.memory_current", "loom.memory_revisions"):
        users = await pg_conn.fetch(
            f"SELECT user_id FROM {table} WHERE org = $1 AND namespace = $2", org, ns
        )
        assert [row["user_id"] for row in users] == ["someone-else", "someone-else"], table
    got = await call(
        "memory.get",
        {
            "namespace": ns,
            "agent": "a",
            "user_id": user,
            "session_id": "s",
            "memory_key": "first",
        },
    )
    assert got.status_code == 200 and not got.json()["found"], got.text


def _land_late(ch_client: Any, table: str, org: str, ns: str, user: str, text: str) -> None:
    """A memory row (copied into `loom.memory_versions` by its view) or a search document
    of the scope, as a delivery's send lands it."""
    identity = [org, ns, "a", user, "-", "late", "fact"]
    columns = ["org", "namespace", "agent", "user_id", "session_id", "memory_key", "memory_type"]
    if table == "loom.memory_versions":
        ch_client.insert(
            "loom.memory",
            [[*identity, json.dumps(text), 1]],
            column_names=[*columns, "value", "version"],
        )
        return
    vector = [0.0] * 3072
    ch_client.insert(
        "loom.memory_embeddings",
        [[*identity, "m", vector, 3072, vector, 3072, text]],
        column_names=[
            *columns,
            "embedding_model",
            "embedding",
            "embedding_dim",
            "memory_key_embedding",
            "memory_key_embedding_dim",
            "content_excerpt",
        ],
    )


@pytest.mark.usefixtures("process_ch")
@pytest.mark.parametrize("landed", ["before", "after"])
@pytest.mark.parametrize("table", ["loom.memory_versions", "loom.memory_embeddings"])
@pytest.mark.parametrize("kind", ["namespace", "user_id"])
async def test_an_erasure_refuses_what_a_delivery_landed_after_its_refusal_step(
    call: Any, pg_conn: Any, org: str, ch_client: Any, kind: str, table: str, landed: str
) -> None:
    """A memory row or search document of the scope, landed before or after the refusal
    step, is refused once `pg_memory.delete` and `memory.refusals.delivered` have run, and
    not before: the refusal step reads neither table under this authority. The unit order
    test pins `memory.refusals.delivered` right after `pg_memory.delete`."""
    from server.core import pg
    from server.erasure.app.saga_steps import NAMESPACE_STEPS, USER_STEPS, authority_steps

    ns, user = f"pg-{uuid.uuid4().hex[:8]}", f"u-{uuid.uuid4().hex[:8]}"
    text = f"a fact that landed late {uuid.uuid4().hex}"
    scope = user if kind == "user_id" else ns
    steps = authority_steps(USER_STEPS if kind == "user_id" else NAMESPACE_STEPS)
    count = (
        "SELECT count(*) FROM loom.memory_refusals WHERE org = $1 AND scope_kind = $2 "
        "AND scope_value = $3"
    )
    try:
        assert steps[0][0] == "memory.refusals"
        if landed == "before":
            _land_late(ch_client, table, org, ns, user, text)
        assert await steps[0][1](org, scope) == 0
        assert await pg_conn.fetchval(count, org, kind, scope) == 0
        if landed == "after":
            _land_late(ch_client, table, org, ns, user, text)
        run = dict(steps)
        await run["pg_memory.delete"](org, scope)
        await run["memory.refusals.delivered"](org, scope)
    finally:
        await pg.close_pool()
    recorded = await pg_conn.fetchval(count, org, kind, scope)
    assert recorded > 0
    target = "future" if kind == "user_id" else ns
    returned = await call("memory.set", _set(target, "again", text, user_id=user, classify=False))
    assert returned.status_code == 422, returned.text
    assert returned.json()["detail"]["reason"] == "forgotten"


class _HeldInsert:
    """A ClickHouse client whose first insert into `table` sets `entered`, then waits for
    `release` before it is sent."""

    def __init__(self, client: Any, table: str) -> None:
        self.client, self.table = client, table
        self.entered, self.release = asyncio.Event(), asyncio.Event()

    def __getattr__(self, name: str) -> Any:
        return getattr(self.client, name)

    async def insert(self, table: str, *args: Any, **kwargs: Any) -> Any:
        if table == self.table and not self.entered.is_set():
            self.entered.set()
            await self.release.wait()
        return await self.client.insert(table, *args, **kwargs)


@pytest.mark.usefixtures("process_ch")
@pytest.mark.parametrize("table", ["loom.memory", "loom.memory_embeddings"])
async def test_a_refusal_step_does_not_wait_for_a_delivery_send_and_the_next_capture_records_it(
    call: Any, pg_conn: Any, org: str, ch_client: Any, table: str
) -> None:
    """A flush's send of the user's memory row or search document, held inside its insert,
    does not hold up the refusal step: a delivery's send takes no fence for its drain to
    wait out. The send lands after the step, `memory.refusals.delivered` records it once
    `pg_memory.delete` has run, and its text is refused. The search document's excerpt is a
    text the memory row does not carry, and the capture pages the held document besides the
    user's memory rows."""
    from server.core import pg
    from server.core.ch import get_client
    from server.erasure.app.saga_steps import USER_STEPS, authority_steps
    from server.memory.store import pg_batch, rows

    ns, user = f"pg-{uuid.uuid4().hex[:8]}", f"u-{uuid.uuid4().hex[:8]}"
    text = f"a fact a held send carries {uuid.uuid4().hex}"
    excerpt = f"an excerpt only the held document carries {uuid.uuid4().hex}"
    refused = excerpt if table == "loom.memory_embeddings" else text
    # Another user's memory, so the held send carries the erased user's only copy.
    made = await call("memory.set", _set(ns, "k", text, user_id="someone-else", classify=False))
    assert made.status_code == 200, made.text
    await _published(pg_conn, org)
    head = await _head_row(pg_conn, org, ns)
    committed = await _commit({**_copy(head, org, ns), "user_id": user})
    documents: list[dict[str, Any]] = []
    if table == "loom.memory_embeddings":
        model, vector = ch_client.query(
            "SELECT embedding_model, embedding FROM loom.memory_embeddings FINAL "
            "WHERE org = {o:String} AND namespace = {n:String} AND memory_key = 'k'",
            parameters={"o": org, "n": ns},
            settings=_SEQUENTIAL,
        ).result_rows[0]
        documents = [
            rows.search_document_row(
                committed.rows[0],
                embedding_model=model,
                embedding=list(vector),
                key_embedding=[],
                key_text="",
                excerpt=excerpt,
            )
        ]
    held = _HeldInsert(get_client(), table)
    steps = dict(authority_steps(USER_STEPS))
    sending = asyncio.create_task(pg_batch.submit(committed, documents=documents, ch=held))
    try:
        await asyncio.wait_for(held.entered.wait(), timeout=30)
        # Well inside the write limit a drain waits on a held fence.
        assert await asyncio.wait_for(steps["memory.refusals"](org, user), timeout=20) == 0
        assert not sending.done()
        held.release.set()
        await asyncio.wait_for(sending, timeout=30)
        await steps["pg_memory.delete"](org, user)
        recorded = await steps["memory.refusals.delivered"](org, user)
    finally:
        held.release.set()
        await asyncio.gather(sending, return_exceptions=True)
        await pg.close_pool()
    assert recorded > 0
    if table == "loom.memory_embeddings":
        landed, versions = ch_client.query(
            "SELECT (SELECT count() FROM loom.memory_embeddings WHERE org = {o:String} "
            "AND user_id = {u:String} AND content_excerpt = {e:String}), "
            "(SELECT count() FROM loom.memory_versions WHERE org = {o:String} "
            "AND user_id = {u:String})",
            parameters={"o": org, "u": user, "e": excerpt},
            settings=_SEQUENTIAL,
        ).result_rows[0]
        # The held document landed, and the capture paged it beside the memory rows.
        assert landed == 1 and recorded == versions + 1
    returned = await call(
        "memory.set", _set("future", "again", refused, user_id=user, classify=False)
    )
    assert returned.status_code == 422, returned.text
    assert returned.json()["detail"]["reason"] == "forgotten"


async def test_a_member_deleted_in_postgres_ahead_of_clickhouse_skips_the_cluster(
    call: Any, pg_conn: Any, org: str
) -> None:
    """A delete the authority holds and ClickHouse has not received leaves the member a
    candidate in ClickHouse's copy. Fails when `memory.consolidate_apply` decides the
    cluster from that copy: the summary would be written from a memory its writer
    deleted."""
    from server.memory.store import pg_memory

    ns = f"pg-{uuid.uuid4().hex[:8]}"
    notes = {"k1": "on Monday", "k2": "on Thursday", "k3": "on Sunday"}
    for key, day in notes.items():
        body = _set(ns, key, f"The office plant is watered {day}.", entities=["plant"])
        made = await call("memory.set", {**body, "classify": False})
        assert made.status_code == 200, made.text
    # The third fact conflicts with the first, so its request commits the row again as
    # `conflicted`. A flush that read the head before that mark is refused the search
    # document and sends it once more onto the marked row; one refused again leaves it to
    # the delivery worker, which the server under test may not run.
    await _published_or_delivered(pg_conn, org)

    async def previewed() -> dict[str, Any] | None:
        dry = {"dry_run": True, "min_age_seconds": 0, "similarity_threshold": 0.3}
        answer = await call("memory.consolidate", {"namespace": ns, "agent": "a", **dry})
        assert answer.status_code == 200, answer.text
        out = answer.json()
        return dict(out["consolidated"][0]) if out["examined"] == 3 else None

    cluster = await eventually(previewed, max_wait=60, description="three rows to be candidates")
    assert sorted(cluster["merged_keys"]) == sorted(notes)

    async with contextlib.AsyncExitStack() as cleanup:
        # The hour-leased delivery must not outlive the test.
        cleanup.push_async_callback(
            pg_conn.execute,
            "DELETE FROM loom.memory_deliveries WHERE org = $1 AND namespace = $2",
            org,
            ns,
        )
        # The delete is committed and is the head; its delivery is owed and leased for an
        # hour, so nothing lands it in ClickHouse during the test.
        deleted = {"tombstoned_at": "2026-01-01T00:00:00"}
        await _unpublished(
            pg_conn, org, ns, "k2", deleted, pg_memory.MEMORY_ROW, timedelta(hours=1)
        )
        answer = await call(
            "memory.consolidate_apply", {"namespace": ns, "agent": "a", "clusters": [cluster]}
        )
        assert answer.status_code == 200, answer.text
        [result] = answer.json()["clusters"]
        assert (result["status"], result["reason"], result["retired_keys"]) == (
            "skipped",
            "changed",
            [],
        )
        # The authority's heads: the two live members, the deleted one and no summary.
        heads = await pg_conn.fetch(
            "SELECT memory_key, row->>'tombstoned_at' IS NULL AS live FROM loom.memory_current "
            "WHERE org = $1 AND namespace = $2 ORDER BY memory_key",
            org,
            ns,
        )
        assert [(h["memory_key"], h["live"]) for h in heads] == [
            ("k1", True),
            ("k2", False),
            ("k3", True),
        ]
        runs = await call("consolidations.list", {"namespace": ns})
        assert runs.status_code == 200 and runs.json()["rows"] == [], runs.text


# A namespace's write stamp (`server/core/write_stamps.py`).

_STAMP_SQL = "SELECT stamp FROM loom.namespace_write_stamps WHERE org = $1 AND namespace = $2"


async def _until_lock_waited(holder: Any, waiter: asyncio.Task[Any]) -> None:
    """Wait until another session waits on a lock `holder` holds. `waiter` is the task
    meant to wait: should it end first, its own error is raised."""
    pid = holder.get_server_pid()
    for _ in range(200):
        if waiter.done():
            waiter.result()
            raise AssertionError("the task ended without waiting on the held lock")
        if await _blocked_by(holder, pid):
            return
        await asyncio.sleep(0.05)
    raise AssertionError("no session waited on the held lock")


async def test_a_published_write_raises_its_namespaces_stamp_at_its_clear(
    call: Any, pg_conn: Any, org: str
) -> None:
    ns = f"stamp-{uuid.uuid4().hex[:8]}"
    made = await call("memory.set", _set(ns, "k", "a stamped fact", classify=False))
    assert made.status_code == 200, made.text
    await _published(pg_conn, org)
    committed = await pg_conn.fetchval(
        "SELECT max(committed_at) FROM loom.memory_revisions WHERE org = $1 AND namespace = $2",
        org,
        ns,
    )
    stamp = await pg_conn.fetchval(_STAMP_SQL, org, ns)
    assert stamp is not None and stamp >= committed
    assert await pg_conn.fetchval(_STAMP_SQL, org, f"{ns}-other") is None


async def test_a_commit_only_write_is_stamped_once_its_delivery_clears(
    call: Any, pg_conn: Any, org: str, process_ch: None
) -> None:
    """A revision committed with no publication leaves the stamp where it was; the
    delivery a search's barrier makes raises it."""
    from server.core import pg
    from server.memory.store import inserts, pg_memory, rows

    ns = f"stamp-{uuid.uuid4().hex[:8]}"
    made = await call("memory.set", _set(ns, "k", "first fact", classify=False))
    assert made.status_code == 200, made.text
    await _published(pg_conn, org)
    # Aged past the slack first, so a raise at this commit would show.
    aged = await pg_conn.fetchval(
        "UPDATE loom.namespace_write_stamps SET stamp = stamp - interval '1 hour' "
        "WHERE org = $1 AND namespace = $2 RETURNING stamp",
        org,
        ns,
    )
    assert aged is not None
    stored = await pg_conn.fetchval(
        "SELECT row FROM loom.memory_current WHERE org = $1 AND namespace = $2", org, ns
    )
    head = rows._hydrate(pg_memory.decode_row(stored))
    tombstone = rows.build_memory_version_row(
        head, version=rows.next_version(), tombstoned_at=datetime.now(UTC).replace(tzinfo=None)
    )
    try:
        await inserts.insert_memory_versions([tombstone], publish_now=False)
    finally:
        await pg.close_pool()
    assert await pg_conn.fetchval(_STAMP_SQL, org, ns) == aged
    before = await pg_conn.fetchval("SELECT statement_timestamp()")
    found = await call("memory.search", {"namespace": ns, "query": "first fact"})
    assert found.status_code == 200, found.text
    await _published(pg_conn, org)
    assert await pg_conn.fetchval(_STAMP_SQL, org, ns) >= before


async def test_a_direct_record_write_raises_no_stamp(call: Any, pg_conn: Any, org: str) -> None:
    """loom.memory_records has no delivery: on one ClickHouse server its insert is visible
    at its acknowledgement, so it raises no stamp and leaves no marker."""
    ns = f"stamp-{uuid.uuid4().hex[:8]}"
    schema = {
        "namespace": ns,
        "name": "prefs",
        "fields": [{"name": "owner", "type": "string", "required": True}],
        "created_by": "stamp-test",
    }
    assert (await call("memory_schema.register", schema)).status_code == 200
    body = {
        "namespace": ns,
        "agent": "a",
        "user_id": "u",
        "schema_name": "prefs",
        "memory_key": "weekly",
        "fields": {"owner": {"value": "alice"}},
    }
    written = await call("memory.record.write", body)
    assert written.status_code == 200, written.text
    assert await pg_conn.fetchval(_STAMP_SQL, org, ns) is None
    marked = "SELECT count(*) FROM loom.memory_unconfirmed WHERE org = $1 AND namespace = $2"
    assert await pg_conn.fetchval(marked, org, ns) == 0


async def test_a_parked_delivery_leaves_the_stamp_and_a_stubs_publication_raises_it(
    call: Any, pg_conn: Any, org: str, process_ch: None
) -> None:
    """Past its attempts, a delivery owing its memory row is parked by its claim and
    clears nothing; one owing only its search document publishes a stub, whose clear
    raises the stamp."""
    from server.core import pg
    from server.memory.app import pg_delivery
    from server.memory.store import pg_memory
    from server.settings import settings

    ns = f"stamp-{uuid.uuid4().hex[:8]}"
    for key in ("k0", "k1"):
        made = await call("memory.set", _set(ns, key, f"fact {key}", classify=False))
        assert made.status_code == 200, made.text
    await _published(pg_conn, org)
    seqs = [
        r["seq"]
        for r in await pg_conn.fetch(
            "SELECT seq FROM loom.memory_revisions WHERE org = $1 AND namespace = $2 ORDER BY seq",
            org,
            ns,
        )
    ]
    old = datetime.now(UTC) - timedelta(hours=1)
    await pg_conn.execute(
        "UPDATE loom.namespace_write_stamps SET stamp = $3 WHERE org = $1 AND namespace = $2",
        org,
        ns,
        old,
    )

    async def owe(seq: int, targets: int) -> None:
        await pg_conn.execute(
            "INSERT INTO loom.memory_deliveries "
            "(org, namespace, seq, targets, lease_until, attempts, held) "
            "VALUES ($1, $2, $3, $4, now() - interval '1 second', $5, false)",
            org,
            ns,
            seq,
            targets,
            settings.pg_delivery_max_attempts,
        )

    try:
        await owe(seqs[0], pg_memory.MEMORY_ROW)
        assert await pg_memory.claim_due(10, scope=(org, ns), refused=[]) == []  # parked
        assert await pg_conn.fetchval(_STAMP_SQL, org, ns) == old
        await owe(seqs[1], pg_memory.SEARCH_DOC)
        claims = await pg_memory.claim_due(10, scope=(org, ns), refused=[])
        assert [c.seq for c in claims] == [seqs[1]]
        before = await pg_conn.fetchval("SELECT statement_timestamp()")
        landed, _ = await pg_delivery.publish_claims(claims, worker=False, refused=[])
        assert landed == 1
    finally:
        await pg.close_pool()
    assert await pg_conn.fetchval(_STAMP_SQL, org, ns) >= before


async def test_crossed_stamp_sets_both_commit_and_one_within_the_slack_is_left(
    pg_conn: Any, org: str
) -> None:
    """Two transactions raising {a, b} and {b, a} both commit, and a stamp within the
    slack is left as it is."""
    from server.core import pg, write_stamps

    a, b, fresh = (f"{p}-{uuid.uuid4().hex[:6]}" for p in ("A", "b", "f"))

    async def stamp(pairs: list[tuple[str, str]]) -> None:
        async with pg.transaction():
            assert write_stamps.note(pairs)
            await asyncio.sleep(0.05)  # both open before either raises

    try:
        async with pg.transaction():
            pass  # the pool is open before the fresh stamp is taken
        now = await pg_conn.fetchval(
            "INSERT INTO loom.namespace_write_stamps VALUES ($1, $2, clock_timestamp()) "
            "RETURNING stamp",
            org,
            fresh,
        )
        await asyncio.gather(stamp([(org, a), (org, b), (org, fresh)]), stamp([(org, b), (org, a)]))
    finally:
        await pg.close_pool()
    assert await pg_conn.fetchval(_STAMP_SQL, org, a) >= now
    assert await pg_conn.fetchval(_STAMP_SQL, org, b) >= now
    assert await pg_conn.fetchval(_STAMP_SQL, org, fresh) == now


async def test_a_raise_that_waits_on_a_later_raise_keeps_the_later_stamp(
    pg_conn: Any, org: str
) -> None:
    """A raise whose snapshot shows an old stamp waits on the lock of a raise to a later
    time; once that commits, the later stamp stands."""
    from server.core import pg, write_stamps

    ns = f"stamp-{uuid.uuid4().hex[:8]}"
    old = datetime.now(UTC) - timedelta(hours=1)
    later = datetime.now(UTC) + timedelta(hours=1)
    await pg_conn.execute(
        "INSERT INTO loom.namespace_write_stamps VALUES ($1, $2, $3)", org, ns, old
    )

    async def raise_one() -> None:
        async with pg.transaction() as conn:
            await write_stamps.raise_stamps(conn, [(org, ns)])

    raised: asyncio.Task[None] | None = None
    try:
        async with pg_conn.transaction():
            await pg_conn.execute(
                "UPDATE loom.namespace_write_stamps SET stamp = $3 "
                "WHERE org = $1 AND namespace = $2",
                org,
                ns,
                later,
            )
            raised = asyncio.create_task(raise_one())
            await _until_lock_waited(pg_conn, raised)
        await raised
    finally:
        if raised is not None and not raised.done():
            raised.cancel()
            await asyncio.gather(raised, return_exceptions=True)
        await pg.close_pool()
    assert await pg_conn.fetchval(_STAMP_SQL, org, ns) == later


async def test_an_erasure_leaves_the_namespaces_stamp(call: Any, pg_conn: Any, org: str) -> None:
    ns = f"stamp-{uuid.uuid4().hex[:8]}"
    made = await call("memory.set", _set(ns, "k", "a fact to erase", user_id="alice"))
    assert made.status_code == 200, made.text
    await _published(pg_conn, org)
    stamp = await pg_conn.fetchval(_STAMP_SQL, org, ns)
    assert stamp is not None
    erased = await call(
        "erasure.request", {"scope_type": "user_id", "scope_value": "alice", "requester": "t"}
    )
    assert erased.status_code == 200 and erased.json()["status"] == "completed", erased.text
    assert await pg_conn.fetchval(_STAMP_SQL, org, ns) == stamp


async def test_a_set_flagged_a_conflict_leaves_its_writers_document_at_the_flagged_version(
    call: Any, pg_conn: Any, org: str, ch_client: Any
) -> None:
    """A set of a new key judged a conflict is flagged right after its commit, which can
    fall between its flush's read of the key's head and its send. Twenty such sets in a
    row, on a server that runs no delivery worker: each leaves the key's search document
    in ClickHouse at the flagged version, embedded, and no delivery owed. Fails when a
    flush whose send is refused over a moved head hands its document over without reading
    the head again: the document then waits for a delivery worker to embed its text."""
    owed_sql = (
        "SELECT targets, attempts FROM loom.memory_deliveries "
        "WHERE org = $1 AND namespace = $2 AND NOT settled"
    )

    async def sent(op: str, body: dict[str, Any]) -> httpx.Response:
        # Sixty calls on one credential: a rate limit's refusal is waited out.
        return await past_rate_limit(lambda: call(op, body))

    lost: list[str] = []
    for _ in range(20):
        ns = f"mark-{uuid.uuid4().hex[:8]}"

        async def flushed(leased: str = "", ns: str = ns) -> bool:
            return not await pg_conn.fetch(owed_sql + leased, org, ns)

        registered = await sent(
            "namespace.register",
            {"namespace": ns, "owner_email": "w@example.com", "conflict_threshold": 0.60},
        )
        assert registered.status_code == 200, registered.text
        peer = await sent("memory.set", _set(ns, "style", "Always use 2-space indentation"))
        assert peer.status_code == 200, peer.text
        await eventually(flushed, description="the peer's document published")
        flagged = await sent(
            "memory.set",
            _set(ns, "style_v2", "Always use 2-space indentation throughout the project"),
        )
        assert flagged.status_code == 200, flagged.text
        assert flagged.json()["conflict_verdict"] == "conflict", flagged.json()
        # Every delivery is settled or handed over: none is left under a lease.
        await eventually(
            lambda flushed=flushed: flushed(" AND lease_until > now()"),
            max_wait=60.0,
            description="the namespace's flushes ended",
        )
        head = await pg_conn.fetchrow(
            "SELECT version, row->>'status' AS status FROM loom.memory_current "
            "WHERE org = $1 AND namespace = $2 AND memory_key = 'style_v2'",
            org,
            ns,
        )
        assert head["status"] == "conflicted", dict(head)
        owed = await pg_conn.fetch(owed_sql, org, ns)
        documents = ch_client.query(
            "SELECT version, embedding_dim > 0, status FROM loom.memory_embeddings FINAL "
            "WHERE org = {o:String} AND namespace = {n:String} AND memory_key = 'style_v2' "
            "AND tombstoned_at IS NULL",
            settings=_SEQUENTIAL,
            parameters={"o": org, "n": ns},
        ).result_rows
        if owed or documents != [(int(head["version"]), True, "conflicted")]:
            lost.append(f"{ns}: owed {[tuple(d) for d in owed]}, documents {documents}")
    assert not lost, f"{len(lost)} of 20 sets left no document at the flagged version: {lost}"
