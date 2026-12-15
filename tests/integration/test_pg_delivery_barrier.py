"""The reads of the owed memory deliveries and their partial index, on a Postgres database
of the test's own."""

from __future__ import annotations

import contextlib
import json
import os
import uuid
from collections.abc import AsyncIterator
from datetime import datetime
from types import SimpleNamespace
from typing import Any

import pytest

from server.core import pg
from server.memory.store import pg_memory
from tests.integration._pg_database import own_database

pytestmark = pytest.mark.asyncio

# The database is the test's own, so fixed org names cannot meet another test's rows.
ORG, OTHER = "acme", "other"
# Per org and namespace: (settled, parked, owed targets): the settled and parked rows are
# what the barrier and the admission reads skip. The other org owes other namespaces, at
# other generations, so a read that lost an org filter would answer differently.
_DELIVERIES = {
    ORG: {
        "a": (400, 40, [pg_memory.MEMORY_ROW, pg_memory.SEARCH_DOC]),
        "b": (400, 40, [pg_memory.AUDIT_ROW]),
        "c": (400, 40, [pg_memory.SEARCH_DOC]),
    },
    OTHER: {
        "a": (300, 20, [pg_memory.AUDIT_ROW]),
        "b": (300, 20, [pg_memory.SEARCH_DOC]),
        "c": (300, 20, [pg_memory.AUDIT_ROW]),
    },
}


async def _seed(conn: Any) -> dict[tuple[str, str], int]:
    generations = {}
    for org, namespaces in _DELIVERIES.items():
        for namespace, (settled, parked, owed) in namespaces.items():
            total = settled + parked + len(owed)
            await conn.execute(
                "INSERT INTO loom.memory_revisions (org, namespace, seq, user_id, memory_id, "
                "version, content_sha256, actor, source_class, audit) "
                "SELECT $1, $2, s, '-', gen_random_uuid(), 1, 'x', 'a', 'derived', '{}'::jsonb "
                "FROM generate_series(1, $3::bigint) s",
                org,
                namespace,
                total,
            )
            # Settled: taken over, waiting for the sweep. Parked: an endless lease.
            await conn.execute(
                "INSERT INTO loom.memory_deliveries (org, namespace, seq, targets, lease_token, "
                "lease_until, fenced_until) "
                "SELECT $1, $2, s, 0, 2, now(), NULL FROM generate_series(1, $3::bigint) s "
                "UNION ALL SELECT $1, $2, s, 3, 1, 'infinity', now() "
                "FROM generate_series($3::bigint + 1, $3::bigint + $4) s",
                org,
                namespace,
                settled,
                parked,
            )
            for i, targets in enumerate(owed, start=settled + parked + 1):
                await conn.execute(
                    "INSERT INTO loom.memory_deliveries (org, namespace, seq, targets, "
                    "lease_until) VALUES ($1, $2, $3, $4, now() + interval '30 seconds')",
                    org,
                    namespace,
                    i,
                    targets,
                )
            await conn.execute(
                "INSERT INTO loom.scope_generations (org, scope, generation) VALUES ($1, $2, $3)",
                org,
                namespace,
                total,
            )
            generations[org, namespace] = total
    await conn.execute("ANALYZE loom.memory_deliveries")
    await conn.execute("ANALYZE loom.scope_generations")
    return generations


@pytest.fixture(scope="module")
async def seeded() -> AsyncIterator[tuple[Any, dict[tuple[str, str], int]]]:
    """A connection to the seeded database, and each namespace's generation."""
    import asyncpg

    async with own_database() as dsn:
        conn = await asyncpg.connect(dsn)
        try:
            await pg.init_connection(conn)  # jsonb as the server's pool decodes it
            generations = await _seed(conn)
            # asyncpg prepares each statement, and Postgres may serve it with the generic
            # plan; EXPLAIN (GENERIC_PLAN) shows that plan, run on the statement's text
            # through a function because the statement carries $n placeholders.
            await conn.execute(
                "CREATE FUNCTION pg_temp.generic_plan(q text) RETURNS SETOF text "
                "LANGUAGE plpgsql AS $f$ BEGIN "
                "RETURN QUERY EXECUTE 'EXPLAIN (GENERIC_PLAN) ' || q; END $f$"
            )
            yield conn, generations
        finally:
            await conn.close()


@pytest.fixture
def sent(seeded: tuple[Any, Any], monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """The statements the reads send, run on the seeded database."""
    conn, _ = seeded
    statements: list[str] = []

    async def fetch(sql: str, *args: Any) -> list[Any]:
        statements.append(sql)
        rows = await conn.fetch(sql, *args)
        # One row per scope: another org's generation would add a second.
        scopes = [(r.get("org"), r["scope"]) for r in rows if "scope" in r.keys()]
        assert len(set(scopes)) == len(scopes), rows
        return rows

    async def fetchval(sql: str, *args: Any) -> Any:
        statements.append(sql)
        return await conn.fetchval(sql, *args)

    monkeypatch.setattr(pg, "fetch", fetch)
    monkeypatch.setattr(pg, "fetchval", fetchval)
    return statements


async def _read_through_the_index(conn: Any, sent: list[str]) -> None:
    assert sent
    for sql in sent:
        plan = await conn.fetch("SELECT * FROM pg_temp.generic_plan($1)", sql)
        text = "\n".join(r[0] for r in plan)
        assert "memory_deliveries_owed" in text, text


async def test_the_barrier_reads_the_owed_deliveries_through_their_index(
    seeded: tuple[Any, dict[tuple[str, str], int]], sent: list[str]
) -> None:
    conn, generations = seeded
    searched = pg_memory.SEARCHED

    async def behind(org: str, namespaces: Any, owed: int = searched) -> dict[str, int]:
        # With a window, so the statement carries the write stamps' clause too.
        seen = await pg_memory.barrier(org, namespaces, owed, 20.0)
        assert not seen.fresh  # no namespace holds a stamp
        return seen.behind

    assert await behind(ORG, None) == {"a": generations[ORG, "a"], "c": generations[ORG, "c"]}
    assert await behind(ORG, ["a", "b"]) == {"a": generations[ORG, "a"]}
    assert await behind(ORG, None, pg_memory.MEMORY_ROW) == {"a": generations[ORG, "a"]}
    assert await behind(OTHER, None) == {"b": generations[OTHER, "b"]}
    await _read_through_the_index(conn, sent)
    for sql in sent:
        plan = await conn.fetch("SELECT * FROM pg_temp.generic_plan($1)", sql)
        assert "namespace_write_stamps_pkey" in "\n".join(r[0] for r in plan)


async def test_the_barrier_sees_a_stamp_within_the_window_in_a_namespace_it_reads(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import asyncpg

    from server.core import write_stamps

    searched = pg_memory.SEARCHED
    async with own_database() as dsn:
        conn = await asyncpg.connect(dsn)
        try:
            # The statement a cleared delivery's transaction sends before its commit.
            await write_stamps.raise_stamps(conn, [(ORG, "b")])
            monkeypatch.setattr(pg, "fetch", conn.fetch)
            for namespaces in (["a", "b"], None):
                seen = await pg_memory.barrier(ORG, namespaces, searched, 20.0)
                assert seen == pg_memory.Barrier({}, True)
            assert not (await pg_memory.barrier(ORG, ["a"], searched, 20.0)).fresh
            assert not (await pg_memory.barrier(OTHER, None, searched, 20.0)).fresh
            assert not (await pg_memory.barrier(ORG, ["b"], searched, 0.0)).fresh
            # Past the window and its second of slack, the stamp no longer counts.
            await conn.execute(
                "UPDATE loom.namespace_write_stamps SET stamp = now() - interval '25 seconds'"
            )
            assert not (await pg_memory.barrier(ORG, ["b"], searched, 20.0)).fresh
        finally:
            await conn.close()


async def test_the_watermark_capture_reads_the_owed_deliveries_through_their_index(
    seeded: tuple[Any, dict[tuple[str, str], int]], sent: list[str]
) -> None:
    conn, generations = seeded
    # The watermark stops below the first owed revision; "b" owes only its audit row.
    settled, parked, _ = _DELIVERIES[ORG]["a"]
    assert (await pg_memory.capture(ORG, "a"))[0][ORG, "a"] == settled + parked
    assert (await pg_memory.capture(ORG, "b"))[0][ORG, "b"] == generations[ORG, "b"]
    await _read_through_the_index(conn, sent)


async def test_the_search_backlog_reads_the_owed_deliveries_through_their_index(
    seeded: tuple[Any, dict[tuple[str, str], int]], sent: list[str]
) -> None:
    conn, generations = seeded
    settled, parked, _ = _DELIVERIES[ORG]["a"]
    assert await pg_memory.search_backlog(ORG, "a", generations[ORG, "a"])
    assert not await pg_memory.search_backlog(ORG, "a", settled + parked)
    assert not await pg_memory.search_backlog(ORG, "b", generations[ORG, "b"])
    await _read_through_the_index(conn, sent)


async def test_a_keys_owed_revisions_are_read_through_the_index_once(
    seeded: tuple[Any, dict[tuple[str, str], int]], sent: list[str]
) -> None:
    """Namespace "a" owes one memory row, at version 1, and one search document. The lookup
    finds the first by its key, and a help claim for its seq takes it alone, though the
    other is due too; rolled back, so the other tests see the seeded rows."""
    conn, generations = seeded
    settled, parked, _ = _DELIVERIES[ORG]["a"]
    owing = settled + parked + 1
    key, through, owed = ("ag", "us", "se", "k"), generations[ORG, "a"], pg_memory.MEMORY_ROW
    transaction = conn.transaction()
    await transaction.start()
    try:
        # A distinct value per identity field, so a field read against another's
        # placeholder finds nothing; a trigger copies the payload's fields to their columns.
        await conn.execute(
            "UPDATE loom.memory_revisions SET user_id = 'us', "
            'row = \'{"agent": "ag", "session_id": "se", "memory_key": "k"}\' '
            "WHERE org = $1 AND namespace = 'a' AND seq IN ($2::bigint, $2::bigint + 1)",
            ORG,
            owing,
        )
        assert await pg_memory.owed_seqs(ORG, "a", through, owed, key) == [owing]
        assert await pg_memory.owed_seqs(ORG, "a", through, owed, key, except_version=1) == []
        assert await pg_memory.owed_seqs(ORG, "a", through, owed, ("se", "us", "ag", "k")) == []
        assert await pg_memory.owed_seqs(ORG, "a", through, owed, ("ag", "us", "se", "x")) == []
        assert await pg_memory.owed_seqs(ORG, "b", generations[ORG, "b"], owed, key) == []
        assert await pg_memory.search_backlog(ORG, "a", through, owed, seqs=[owing])
        assert not await pg_memory.search_backlog(ORG, "a", through, owed, seqs=[owing + 1])
        assert not await pg_memory.search_backlog(ORG, "a", through, owed, seqs=[1])
        await conn.execute(
            "UPDATE loom.memory_deliveries SET lease_until = now() - interval '1 second' "
            "WHERE org = $1 AND namespace = 'a' AND seq IN ($2::bigint, $2::bigint + 1)",
            ORG,
            owing,
        )
        claims = await pg_memory.claim_due(10, scope=(ORG, "a"), seqs=[owing], refused=[])
    finally:
        await transaction.rollback()
    assert [(c.org, c.namespace, c.seq) for c in claims] == [(ORG, "a", owing)], claims
    await _read_through_the_index(conn, sent)


async def test_the_identity_dedup_reads_the_owed_deliveries_through_their_index(
    seeded: tuple[Any, dict[tuple[str, str], int]], sent: list[str]
) -> None:
    conn, _ = seeded
    # A bulk write's identity dedup: "a" owes one memory row, "b" none.
    everyone = SimpleNamespace(narrowed=False)
    keepers = await pg_memory.unpublished_keepers(ORG, "a", "", "-", ["x"], scope=everyone)
    assert len(keepers) == 1, keepers
    assert await pg_memory.unpublished_keepers(ORG, "b", "", "-", ["x"], scope=everyone) == []
    await _read_through_the_index(conn, sent)


async def test_the_scoped_claim_reads_the_owed_deliveries_through_their_index(
    seeded: tuple[Any, dict[tuple[str, str], int]], sent: list[str]
) -> None:
    conn, _ = seeded
    # The claim a search's wait runs on its namespace, with every org's owed deliveries
    # due and carrying a payload (one without is parked, not returned); rolled back, so
    # the other tests see the seeded rows.
    transaction = conn.transaction()
    await transaction.start()
    try:
        await conn.execute(
            "UPDATE loom.memory_deliveries SET lease_until = now() - interval '1 second' "
            "WHERE NOT settled AND lease_until <> 'infinity'"
        )
        await conn.execute(
            "UPDATE loom.memory_revisions r SET row = '{}'::jsonb FROM loom.memory_deliveries d "
            "WHERE (r.org, r.namespace, r.seq) = (d.org, d.namespace, d.seq) "
            "AND NOT d.settled AND d.lease_until <> 'infinity'"
        )
        claims = await pg_memory.claim_due(10, scope=(ORG, "a"), refused=[])
    finally:
        await transaction.rollback()
    settled, parked, owed = _DELIVERIES[ORG]["a"]
    first = settled + parked + 1
    assert [(c.org, c.namespace, c.seq) for c in claims] == [
        (ORG, "a", seq) for seq in range(first, first + len(owed))
    ], claims
    await _read_through_the_index(conn, sent)


def _deliveries_read(plan: Any) -> float:
    """The memory_deliveries rows a plan read, kept or filtered out, and the entries a
    bitmap scan of one of its indexes collected, over all its loops."""
    read = 0.0
    if plan.get("Relation Name") == "memory_deliveries":
        read = plan["Actual Rows"] + plan.get("Rows Removed by Filter", 0)
    elif plan.get("Index Name", "").startswith("memory_deliveries"):
        read = plan["Actual Rows"]  # a Bitmap Index Scan, which names no table
    read *= plan["Actual Loops"]
    return read + sum(_deliveries_read(child) for child in plan.get("Plans", []))


async def test_the_barrier_reads_one_owed_delivery_of_a_namespace_far_behind(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import asyncpg

    async with own_database() as dsn:
        conn = await asyncpg.connect(dsn)
        try:
            # Many namespaces with settled deliveries; ns1 also owes a long backlog after
            # them. A plan that hashes the owed deliveries reads all of that backlog.
            settled, behind = 20, 2000
            generation = settled + behind
            await conn.execute(
                "INSERT INTO loom.scope_generations (org, scope, generation) "
                "SELECT $1, 'ns' || i, $2::bigint FROM generate_series(1, 2000) i",
                ORG,
                generation,
            )
            await conn.execute(
                "INSERT INTO loom.memory_revisions (org, namespace, seq, user_id, memory_id, "
                "version, content_sha256, actor, source_class, audit) "
                "SELECT $1, 'ns' || i, s, '-', gen_random_uuid(), 1, 'x', 'a', 'derived', "
                "'{}'::jsonb FROM generate_series(1, 2000) i, generate_series(1, $2::bigint) s "
                "UNION ALL SELECT $1, 'ns1', s, '-', gen_random_uuid(), 1, 'x', 'a', 'derived', "
                "'{}'::jsonb FROM generate_series($2::bigint + 1, $3::bigint) s",
                ORG,
                settled,
                generation,
            )
            await conn.execute(
                "INSERT INTO loom.memory_deliveries (org, namespace, seq, targets, lease_until) "
                "SELECT $1, 'ns' || i, s, 0, now() "
                "FROM generate_series(1, 2000) i, generate_series(1, $2::bigint) s "
                "UNION ALL SELECT $1, 'ns1', s, $4, now() + interval '30 seconds' "
                "FROM generate_series($2::bigint + 1, $3::bigint) s",
                ORG,
                settled,
                generation,
                pg_memory.SEARCH_DOC,
            )
            await conn.execute("ANALYZE loom.memory_deliveries")
            await conn.execute("ANALYZE loom.scope_generations")
            sent: list[str] = []

            async def fetch(sql: str, *args: Any) -> list[Any]:
                sent.append(sql)
                return await conn.fetch(sql, *args)

            monkeypatch.setattr(pg, "fetch", fetch)
            seen = await pg_memory.barrier(ORG, ["ns1", "ns2"], pg_memory.SEARCHED, 0.0)
            assert seen.behind == {"ns1": generation}
            # A search of listed namespaces probes each one. The whole org's barrier is left
            # to the planner: it reads either every namespace or every owed delivery.
            await conn.execute(f"PREPARE barrier AS {sent[0]}")
            for mode in ("force_custom_plan", "force_generic_plan"):
                await conn.execute(f"SET plan_cache_mode = {mode}")
                explained = await conn.fetchval(
                    "EXPLAIN (ANALYZE, FORMAT JSON) "
                    f"EXECUTE barrier('{ORG}', {pg_memory.SEARCHED}, ARRAY['ns1', 'ns2'])"
                )
                plan = json.loads(explained)[0]["Plan"]
                assert _deliveries_read(plan) <= 1, (mode, explained)
        finally:
            await conn.close()


async def test_a_search_barrier_finds_a_parked_write_through_its_index(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Fails when a parked delivery owing no searched target, one parked with its payload
    # cleared, or one of another namespace or org counts, when a parked write of a
    # namespace read does not, when a live search counts a parked revision that is no
    # longer its key's live head (superseded, or a delete), or when the probe reads past
    # the parked index.
    import asyncpg

    async with own_database() as dsn:
        conn = await asyncpg.connect(dsn)
        try:
            # Parked deliveries of many other orgs, so a probe that reads every parked row
            # (the queue's index on lease_until) would read thousands.
            await conn.execute(
                "INSERT INTO loom.memory_revisions (org, namespace, seq, user_id, memory_id, "
                "version, content_sha256, actor, source_class, audit) "
                "SELECT 'f' || i, 'n', s, '-', gen_random_uuid(), 1, 'x', 'a', 'derived', "
                "'{}'::jsonb FROM generate_series(1, 400) i, generate_series(1, 5) s"
            )
            await conn.execute(
                "INSERT INTO loom.memory_deliveries (org, namespace, seq, targets, "
                "lease_until, fenced_until) SELECT org, namespace, seq, 3, 'infinity', now() "
                "FROM loom.memory_revisions"
            )

            async def revision(org: str, namespace: str, seq: int, memory_id: str) -> None:
                await conn.execute(
                    "INSERT INTO loom.memory_revisions (org, namespace, seq, user_id, "
                    "memory_id, version, content_sha256, actor, source_class, audit) "
                    "VALUES ($1, $2, $3, '-', $4::uuid, $3, 'x', 'a', 'derived', '{}'::jsonb)",
                    org,
                    namespace,
                    seq,
                    memory_id,
                )

            async def head(org: str, namespace: str, seq: int, memory_id: str, **row: Any) -> None:
                await conn.execute(
                    "INSERT INTO loom.memory_current (org, namespace, agent, user_id, "
                    "session_id, memory_key, memory_id, version, seq, content_sha256, row) "
                    "VALUES ($1, $2, 'a', '-', '-', 'k', $3::uuid, $4, $4, 'x', $5::jsonb)",
                    org,
                    namespace,
                    memory_id,
                    seq,
                    json.dumps(row),
                )

            async def owe(
                org: str,
                namespace: str,
                targets: int,
                lease: str,
                error: str = "",
                *,
                live: dict[str, Any] | None = None,
            ) -> str:
                """Revision 1 of a key, owing `targets`; its key's head with `live`'s row
                fields when given."""
                memory_id = str(uuid.uuid4())
                await revision(org, namespace, 1, memory_id)
                await conn.execute(
                    "INSERT INTO loom.memory_deliveries (org, namespace, seq, targets, "
                    f"lease_until, fenced_until, last_error) VALUES ($1, $2, 1, $3, {lease}, "
                    "now(), $4)",
                    org,
                    namespace,
                    targets,
                    error,
                )
                await conn.execute(
                    "INSERT INTO loom.scope_generations (org, scope, generation) "
                    "VALUES ($1, $2, 1)",
                    org,
                    namespace,
                )
                if live is not None:
                    await head(org, namespace, 1, memory_id, **live)
                return memory_id

            row, audit = pg_memory.MEMORY_ROW, pg_memory.AUDIT_ROW
            leased, parked = "now() + interval '30 seconds'", "'infinity'"
            refused = "ClickHouseError code 241"
            await owe(ORG, "p", row, parked, refused, live={})
            await owe(ORG, "q", audit, parked, refused, live={})
            await owe(ORG, "r", row, parked, pg_memory.PAYLOAD_CLEARED)
            await owe(ORG, "s", row, leased, live={})
            await owe(OTHER, "t", row, parked, refused, live={})
            # Revision 1 parked, revision 2 of the same memory published and the head.
            superseded = await owe(ORG, "u", row, parked, refused)
            await revision(ORG, "u", 2, superseded)
            await head(ORG, "u", 2, superseded)
            # A parked delete: the head is the tombstone.
            await owe(ORG, "v", row, parked, refused, live={"tombstoned_at": "2026-01-01"})
            await conn.execute("ANALYZE loom.memory_deliveries")
            await conn.execute(
                "CREATE FUNCTION pg_temp.generic_plan(q text) RETURNS SETOF text "
                "LANGUAGE plpgsql AS $f$ BEGIN "
                "RETURN QUERY EXECUTE 'EXPLAIN (GENERIC_PLAN) ' || q; END $f$"
            )
            sent: list[str] = []

            async def fetch(sql: str, *args: Any) -> list[Any]:
                sent.append(sql)
                return await conn.fetch(sql, *args)

            async def fetchval(sql: str, *args: Any) -> Any:
                sent.append(sql)
                return await conn.fetchval(sql, *args)

            monkeypatch.setattr(pg, "fetch", fetch)
            monkeypatch.setattr(pg, "fetchval", fetchval)

            async def seen(
                namespaces: Any, window_s: float = 0.0, kind: Any = "heads"
            ) -> pg_memory.Barrier:
                owed = pg_memory.SEARCHED if kind == "heads" else pg_memory.MEMORY_ROW
                return await pg_memory.barrier(ORG, namespaces, owed, window_s, parked=kind)

            assert await seen(["p"]) == pg_memory.Barrier({}, False, parked=True)
            assert not (await seen(["q", "r", "u", "v"])).parked
            assert await seen(["s", "t"]) == pg_memory.Barrier({"s": 1}, False)
            assert (await seen(None)).parked
            # With the stamps' clause too, in the same statement.
            assert await seen(["p", "s"], 20.0) == pg_memory.Barrier({"s": 1}, False, True)
            # A search of the history misses a superseded revision or a delete, but not
            # one whose payload was cleared, which the history already holds.
            assert (await seen(["u"], kind="history")).parked
            assert (await seen(["v"], kind="history")).parked
            assert not (await seen(["q", "r"], kind="history")).parked
            # The probe a search sends again after its wait.
            searched = pg_memory.SEARCHED
            assert await pg_memory.parked_in(ORG, ["s", "p"], searched, "heads")
            assert not await pg_memory.parked_in(ORG, ["s", "u", "v"], searched, "heads")
            for sql in sent:
                plan = await conn.fetch("SELECT * FROM pg_temp.generic_plan($1)", sql)
                assert "memory_deliveries_parked" in "\n".join(r[0] for r in plan), plan
            # Not asked for: the statement has no parked probe.
            plain = await pg_memory.barrier(ORG, ["p"], pg_memory.SEARCHED, 0.0)
            assert plain == pg_memory.Barrier({}, False) and "'parked'" not in sent[-1]
        finally:
            await conn.close()


async def test_the_oldest_owed_row_is_of_a_delivery_that_can_still_send_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # The relink sweep begins no later than this commit. Fails when a settled delivery, one
    # owing no memory row, one parked with its payload cleared or one of a refused or
    # deleted org (no claim takes it) holds the sweep back, or when one leased, held by
    # `loom reconcile` or parked out of attempts (an operator's retry sends it) does not.
    import asyncpg

    from server.core import pg_lease
    from server.core.datetimes import to_naive_utc

    async with own_database() as dsn:
        conn = await asyncpg.connect(dsn)
        try:
            monkeypatch.setattr(pg, "fetchval", conn.fetchval)

            async def owe(
                seq: int, hours: float, targets: int, lease: str, error: str = "", org: str = ORG
            ) -> None:
                await conn.execute(
                    "INSERT INTO loom.memory_revisions (org, namespace, seq, user_id, "
                    "memory_id, version, content_sha256, actor, source_class, audit, "
                    "committed_at) VALUES ($1, 'a', $2, '-', gen_random_uuid(), 1, 'x', 'a', "
                    "'derived', '{}'::jsonb, now() - make_interval(secs => $3))",
                    org,
                    seq,
                    hours * 3600,
                )
                await conn.execute(
                    "INSERT INTO loom.memory_deliveries (org, namespace, seq, targets, "
                    f"lease_until, fenced_until, last_error) VALUES ($1, 'a', $2, $3, {lease}, "
                    "now() - interval '1 day', $4)",
                    org,
                    seq,
                    targets,
                    error,
                )

            async def committed(seq: int) -> datetime:
                return to_naive_utc(
                    await conn.fetchval(
                        "SELECT committed_at FROM loom.memory_revisions WHERE seq = $1", seq
                    )
                )

            leased, parked = "now() + interval '30 seconds'", "'infinity'"
            row, doc = pg_memory.MEMORY_ROW, pg_memory.SEARCH_DOC
            assert await pg_memory.oldest_owed_row_commit([]) is None
            await owe(1, 9, 0, "now()")
            await owe(2, 8, doc, leased)
            await owe(3, 7, row, parked, error=pg_memory.PAYLOAD_CLEARED)
            assert await pg_memory.oldest_owed_row_commit([]) is None
            await owe(4, 1, row | doc, leased)
            assert await pg_memory.oldest_owed_row_commit([]) == await committed(4)
            await owe(5, 2, row, parked, error=pg_lease.HELD_BY_RECONCILE)
            assert await pg_memory.oldest_owed_row_commit([]) == await committed(5)
            await owe(6, 3, row, parked, error="ClickHouseError code 241")
            assert await pg_memory.oldest_owed_row_commit([]) == await committed(6)
            await conn.execute(
                "INSERT INTO loom.orgs (org, state, change_seq) VALUES ('gone', 'deleted', 1)"
            )
            await owe(7, 4, row, leased, org="gone")
            await owe(8, 5, row, parked, error="ClickHouseError code 241", org=OTHER)
            assert await pg_memory.oldest_owed_row_commit([OTHER]) == await committed(6)
            assert await pg_memory.oldest_owed_row_commit([]) == await committed(8)
        finally:
            await conn.close()


async def test_an_index_of_that_name_with_another_predicate_refuses_the_boot() -> None:
    import asyncpg

    from server.core.schema import pg_migrate

    async with own_database() as dsn:
        conn = await asyncpg.connect(dsn)
        try:
            await conn.execute("DROP INDEX loom.memory_deliveries_owed")
            await conn.execute(
                "CREATE INDEX memory_deliveries_owed ON loom.memory_deliveries "
                '(org COLLATE "C", namespace COLLATE "C", seq) WHERE NOT settled'
            )

            @contextlib.asynccontextmanager
            async def connect() -> AsyncIterator[Any]:
                yield conn

            with pytest.raises(ValueError, match="different definition.*predicate"):
                await pg_migrate.migrate(connect=connect)
        finally:
            await conn.close()
        # Refused, not dropped: the foreign index is still there. The refusal ended the
        # migration's session, so this reads on a new one.
        conn = await asyncpg.connect(dsn)
        try:
            predicate = await conn.fetchval(
                "SELECT pg_get_expr(indpred, indrelid) FROM pg_index "
                "WHERE indexrelid = 'loom.memory_deliveries_owed'::regclass"
            )
        finally:
            await conn.close()
        assert predicate == "(NOT settled)"


def _delivery_scans(plan: Any) -> list[str]:
    """Each read of memory_deliveries in a plan: its node and the index it reads through.
    A bitmap index scan names its index and no table."""
    found = []
    if plan.get("Relation Name") == "memory_deliveries" or plan.get("Index Name", "").startswith(
        "memory_deliveries"
    ):
        found.append(f"{plan['Node Type']} {plan.get('Index Name', '')}".strip())
    for child in plan.get("Plans", []):
        found += _delivery_scans(child)
    return found


def _reads_the_gap_through_its_indexes(scans: list[str]) -> bool:
    """Each leg through its own partial index and nothing else of memory_deliveries."""
    indexes = {scan.rsplit(" ", 1)[-1] for scan in scans if scan.startswith(("Index", "Bitmap I"))}
    plain = [scan for scan in scans if not scan.startswith(("Index", "Bitmap"))]
    return indexes == {"memory_deliveries_owed", "memory_deliveries_parked"} and not plain


async def test_a_search_reads_its_namespaces_gap_through_the_two_partial_indexes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Fails when the gap read misses an owed or a parked delivery owing a searched target,
    # counts one settled, owing no searched target, past the namespace's generation or of
    # another namespace or org, comes back out of seq order or past its bound, reads a
    # revision's head other than its key's or opens it with a content key other than its
    # own, or reads memory_deliveries other than through memory_deliveries_owed and
    # memory_deliveries_parked (without the parked index the parked leg reads the queue's
    # memory_deliveries_due).
    import asyncpg

    from server.memory.domain.content_keys import seal_row
    from server.memory.store.rows import MemoryRow, build_memory_version_row

    async with own_database() as dsn:
        conn = await asyncpg.connect(dsn)
        try:
            await pg.init_connection(conn)
            # Settled deliveries of many namespaces, so a read that scans the table or the
            # queue's index reads thousands.
            await conn.execute(
                "INSERT INTO loom.memory_revisions (org, namespace, seq, user_id, memory_id, "
                "version, content_sha256, actor, source_class, audit) "
                "SELECT o, 'n' || i, s, '-', gen_random_uuid(), 1, 'x', 'a', 'derived', "
                "'{}'::jsonb FROM unnest(ARRAY[$1, $2]) o, generate_series(1, 200) i, "
                "generate_series(1, 20) s",
                ORG,
                OTHER,
            )
            await conn.execute(
                "INSERT INTO loom.memory_deliveries (org, namespace, seq, targets, lease_until) "
                "SELECT org, namespace, seq, 0, now() FROM loom.memory_revisions"
            )

            def version_row(
                org: str, namespace: str, key: str, version: int, memory_id: str
            ) -> dict[str, Any]:
                head = MemoryRow(
                    memory_id=memory_id,
                    org=org,
                    namespace=namespace,
                    agent="a",
                    user_id="-",
                    session_id="-",
                    memory_key=key,
                    memory_type="semantic",
                    value=f"value {key}",
                    confidence=1.0,
                    version=version,
                    pinned=False,
                    created_at=datetime(2026, 1, 1),
                    expires_at=None,
                )
                return pg_memory.encode_row(build_memory_version_row(head))

            async def current(
                namespace: str, key: str, seq: int, memory_id: str, *, sealed: bool = False
            ) -> None:
                # The key's head at `seq`: version `seq`, as `owe` numbers them; `sealed`
                # under its memory's own content key.
                row = version_row(ORG, namespace, key, seq, memory_id)
                if sealed:
                    content_key = os.urandom(32)
                    await conn.execute(
                        "INSERT INTO loom.content_keys (org, namespace, key_id, key) "
                        "VALUES ($1, $2, $3::uuid, $4)",
                        ORG,
                        namespace,
                        memory_id,
                        content_key,
                    )
                    row = seal_row(row, content_key)
                await conn.execute(
                    "INSERT INTO loom.memory_current (org, namespace, agent, user_id, "
                    "session_id, memory_key, memory_id, version, seq, content_sha256, row) "
                    "VALUES ($1, $2, 'a', '-', '-', $3, $4::uuid, $5, $5, 'x', $6::jsonb)",
                    ORG,
                    namespace,
                    key,
                    memory_id,
                    seq,
                    row,
                )

            ids: dict[int, str] = {}

            async def owe(org: str, namespace: str, seq: int, targets: int, lease: str) -> None:
                ids[seq] = str(uuid.uuid4())
                row = version_row(org, namespace, f"k{seq}", seq, ids[seq])
                await conn.execute(
                    "INSERT INTO loom.memory_revisions (org, namespace, seq, user_id, "
                    "memory_id, version, content_sha256, actor, source_class, audit, row) "
                    "VALUES ($1, $2, $3, '-', $4::uuid, $3, 'x', 'a', 'derived', '{}'::jsonb, "
                    "$5::jsonb)",
                    org,
                    namespace,
                    seq,
                    ids[seq],
                    row,
                )
                await conn.execute(
                    "INSERT INTO loom.memory_deliveries (org, namespace, seq, targets, "
                    f"lease_until, fenced_until) VALUES ($1, $2, $3, $4, {lease}, now())",
                    org,
                    namespace,
                    seq,
                    targets,
                )

            leased, parked = "now() + interval '30 seconds'", "'infinity'"
            doc, row, audit = pg_memory.SEARCH_DOC, pg_memory.MEMORY_ROW, pg_memory.AUDIT_ROW
            await owe(ORG, "n1", 21, doc | audit, leased)
            await owe(ORG, "n1", 22, row, parked)
            await owe(ORG, "n1", 23, audit, leased)  # owes no searched target
            await owe(ORG, "n1", 24, audit, parked)
            await owe(ORG, "n1", 25, row, leased)
            await owe(ORG, "n1", 26, doc, parked)
            await owe(ORG, "n1", 27, doc, leased)
            await owe(ORG, "n1", 40, doc, leased)  # past the generation
            await owe(ORG, "n2", 21, doc, parked)
            await owe(OTHER, "n1", 28, doc, leased)
            # k21 and k22 are their own heads; k25's head is a newer revision of its key,
            # of another id (a delete and a bulk set since), sealed under that id's key;
            # the id of k26 is also under another key, with a newer version there (a
            # namespace restored into itself), which is not k26's head; k27 has no head
            # (erased).
            await current("n1", "k21", 21, ids[21])
            await current("n1", "k22", 22, ids[22])
            await current("n1", "k25", 30, str(uuid.uuid4()), sealed=True)
            await current("n1", "k26", 26, ids[26])
            await current("n1", "k26-restored", 31, ids[26])
            await conn.execute(
                "INSERT INTO loom.scope_generations (org, scope, generation) "
                "SELECT org, namespace, 39 FROM loom.memory_revisions GROUP BY org, namespace"
            )
            await conn.execute("ANALYZE loom.memory_deliveries")
            await conn.execute("ANALYZE loom.memory_revisions")
            await conn.execute("ANALYZE loom.scope_generations")
            sent: list[tuple[str, tuple[Any, ...], list[Any]]] = []

            async def fetch(sql: str, *args: Any) -> list[Any]:
                rows = await conn.fetch(sql, *args)
                sent.append((sql, args, rows))
                return rows

            monkeypatch.setattr(pg, "fetch", fetch)
            gap = await pg_memory.gap(ORG, ["n1", "n3"], 10, 0.0)
            assert gap.over == set() and not gap.fresh and list(gap.rows) == ["n1"]
            assert [g.seq for g in gap.rows["n1"]] == [21, 22, 25, 26, 27]
            assert [
                g.head and (g.head["memory_key"], g.head["version"]) for g in gap.rows["n1"]
            ] == [
                ("k21", 21),
                ("k22", 22),
                ("k25", 30),
                ("k26", 26),
                None,
            ]
            assert [g.row["memory_key"] for g in gap.rows["n1"]] == [
                "k21",
                "k22",
                "k25",
                "k26",
                "k27",
            ]
            assert gap.rows["n1"][2].head["value"] == json.dumps("value k25")
            # Past the cap: the read stops at its bound, in seq order.
            gap = await pg_memory.gap(ORG, ["n1", "n2"], 2, 0.0)
            assert gap.over == {"n1"} and [g.seq for g in gap.rows["n2"]] == [21]
            _, _, rows = sent[-1]
            assert [(r["namespace"], r["seq"]) for r in rows] == [
                ("n1", 21),
                ("n1", 22),
                ("n1", 25),
                ("n2", 21),
            ]
            sql, args, _ = sent[-1]
            await conn.execute(f"PREPARE gap AS {sql}")
            execute = f"EXECUTE gap('{ORG}', ARRAY['n1', 'n2'], {args[2]}, {args[3]})"
            for mode in ("force_custom_plan", "force_generic_plan"):
                await conn.execute(f"SET plan_cache_mode = {mode}")
                plan = await conn.fetchval(f"EXPLAIN (FORMAT JSON) {execute}")
                scans = _delivery_scans(plan[0]["Plan"])
                assert _reads_the_gap_through_its_indexes(scans), (mode, scans)
            # The check catches a parked leg read another way.
            await conn.execute("DEALLOCATE gap")
            await conn.execute("DROP INDEX loom.memory_deliveries_parked")
            await conn.execute(f"PREPARE gap AS {sql}")
            plan = await conn.fetchval(f"EXPLAIN (FORMAT JSON) {execute}")
            assert not _reads_the_gap_through_its_indexes(_delivery_scans(plan[0]["Plan"]))
        finally:
            await conn.close()
