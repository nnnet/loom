"""The regression suites under the Postgres authority, on a live ClickHouse with its Keeper
and a Postgres database of the test's own: every read and write is Postgres's alone, and
a boot copies once the rows a ClickHouse-only deployment left
(docs/architecture/rolling-upgrades.md, "The regression suites in Postgres"). That
deployment is this process with the ClickHouse authority: its suite code is the same.
Skips without LOOM_CH_HOST or LOOM_PG_DSN."""

from __future__ import annotations

import asyncio
import os
import time
import weakref
from collections.abc import AsyncIterator, Iterator
from contextlib import contextmanager
from typing import Any

import pytest

from server.auth import machines
from server.core import pg
from server.core.ch import get_client
from server.erasure.store import steps_ledgers, steps_pg
from server.knowledge.api.models_suites import (
    KnowledgeSuitesAddDraftInput,
    KnowledgeSuitesDismissDraftsInput,
    KnowledgeSuitesGetInput,
    KnowledgeSuitesListInput,
    KnowledgeSuitesPublishInput,
    KnowledgeSuitesResultsInput,
    KnowledgeSuitesSubmitResultsInput,
)
from server.knowledge.app import suite_checks, suite_stores, suites_boot
from server.knowledge.app import suite_drafts as drafts_app
from server.knowledge.app import suite_results as results_app
from server.knowledge.app import suites as suites_app
from server.knowledge.app import worklist as knowledge_worklist
from server.knowledge.domain.suites import PG_TABLES
from server.knowledge.store import pg_suites
from server.memory.domain.worklist import Caller
from server.settings import settings
from tests.integration._pg_database import own_database
from tests.integration._resources import unique_org
from tests.unit.principals import acting_as, principal

pytestmark = pytest.mark.asyncio

KEY = "billing/refunds"
ADDRESS = "https://docs.example.com/handbook/refunds"


@pytest.fixture
async def stores(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[Any]:
    """This process runs the Postgres authority on a database of the test's own; a
    connection to it."""
    import asyncpg

    if not os.environ.get("LOOM_CH_HOST"):
        pytest.skip("LOOM_CH_HOST not set")
    async with own_database() as dsn:
        # A pool an earlier test opened on this loop still points at the shared database.
        await pg.close_pool()
        monkeypatch.setattr(settings, "storage_authority", "postgres")
        monkeypatch.setattr(settings, "pg_dsn", dsn)

        async def every_replica(*_: Any) -> bool:
            return True

        monkeypatch.setattr(machines, "fleet_at", every_replica)
        conn = await asyncpg.connect(dsn)
        await get_client().connect()
        try:
            yield conn
        finally:
            await get_client().disconnect()
            await pg.close_pool()
            await conn.close()


@pytest.fixture
def scope() -> tuple[str, str]:
    return unique_org("suitespg"), "ns"


@contextmanager
def clickhouse_only(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """Run as a ClickHouse-only deployment."""
    with monkeypatch.context() as m:
        m.setattr(settings, "storage_authority", "clickhouse")
        yield


def _admin(org: str, ns: str) -> Any:
    return principal("admin", org=org, namespaces=(ns,), service_account=False)


async def _publish(
    org: str, ns: str, expected: int, case_id: str, *, source_uris: list[str] | None = None
) -> Any:
    body = KnowledgeSuitesPublishInput(
        org=org,
        namespace=ns,
        suite="billing",
        expected_revision=expected,
        memory_keys=[KEY],
        memory_key_prefixes=[],
        source_uris=source_uris,
        cases=[{"case_id": case_id, "kind": "decline", "prompt": "Which law applies?"}],
    )
    with acting_as(_admin(org, ns)):
        return await suites_app.handle_knowledge_suites_publish(body)


async def _submit(
    org: str, ns: str, sha: str, *, candidate: str = "pass", source_uri: str | None = None
) -> Any:
    body = KnowledgeSuitesSubmitResultsInput(
        org=org,
        namespace=ns,
        suite="billing",
        revision=1,
        memory_key=None if source_uri else KEY,
        source_uri=source_uri,
        content_sha256=sha,
        outcomes=[{"case_id": "a", "candidate": candidate}],
        config={"model": "m"},
    )
    with acting_as(_admin(org, ns)):
        return await results_app.handle_knowledge_suites_submit_results(body)


async def _results(org: str, ns: str, sha: str, *, source_uri: str | None = None) -> Any:
    body = KnowledgeSuitesResultsInput(
        org=org,
        namespace=ns,
        memory_key=None if source_uri else KEY,
        source_uri=source_uri,
        content_sha256=sha,
    )
    with acting_as(_admin(org, ns)):
        return await results_app.handle_knowledge_suites_results(body)


async def _add_draft(org: str, ns: str, prompt: str) -> str:
    body = KnowledgeSuitesAddDraftInput(
        org=org, namespace=ns, memory_key=KEY, case={"kind": "decline", "prompt": prompt}
    )
    with acting_as(_admin(org, ns)):
        return (await drafts_app.handle_knowledge_suites_add_draft(body)).case_id


async def _dismiss(org: str, ns: str, case_ids: list[str]) -> int:
    body = KnowledgeSuitesDismissDraftsInput(
        org=org, namespace=ns, suite="billing", case_ids=case_ids
    )
    with acting_as(_admin(org, ns)):
        return (await drafts_app.handle_knowledge_suites_dismiss_drafts(body)).dismissed


async def _get(org: str, ns: str, revision: int = 0) -> Any:
    body = KnowledgeSuitesGetInput(org=org, namespace=ns, suite="billing", revision=revision)
    with acting_as(_admin(org, ns)):
        return await suites_app.handle_knowledge_suites_get(body)


async def _drafts(org: str, ns: str) -> tuple[list[str], int]:
    """The suite's pending drafts as `get` serves them, and their count as `list` does."""
    got = await _get(org, ns)
    with acting_as(_admin(org, ns)):
        listed = await suites_app.handle_knowledge_suites_list(
            KnowledgeSuitesListInput(org=org, namespace=ns)
        )
    return sorted(d.case_id for d in got.drafts), listed.suites[0].pending_drafts


async def _ch_rows(table: str, org: str, ns: str) -> list[dict[str, Any]]:
    return await get_client().query_all(
        f"SELECT * FROM {table} WHERE org = {{org:String}} AND namespace = {{ns:String}}",
        params={"org": org, "ns": ns},
    )


async def _pg_count(conn: Any, table: str, org: str, ns: str) -> int:
    count: int = await conn.fetchval(
        f"SELECT count(*) FROM {table} WHERE org = $1 AND namespace = $2", org, ns
    )
    return count


async def _served(org: str, ns: str) -> list[tuple[str, int, list[str]]]:
    heads = await suite_stores.heads_with_ids(org, ns)
    return [(h["suite"], int(h["revision"]), list(h["case_ids"])) for h in heads]


async def _boot() -> int:
    return await suites_boot.copy_at_boot(get_client())


async def _boot_again(conn: Any) -> int:
    """A boot as if the copy had never ended."""
    await conn.execute("DELETE FROM loom.suites_backfill")
    return await _boot()


async def test_a_publish_lands_in_postgres_alone(stores: Any, scope: tuple[str, str]) -> None:
    org, ns = scope
    out = await _publish(org, ns, 0, "no-legal-advice")
    assert (out.written, out.revision) == (True, 1)
    row = await stores.fetchrow(
        "SELECT revision, case_ids, id, copied FROM loom.suite_revisions "
        "WHERE org = $1 AND namespace = $2",
        org,
        ns,
    )
    assert (row["revision"], row["case_ids"], row["copied"]) == (1, ["no-legal-advice"], False)
    assert await _served(org, ns) == [("billing", 1, ["no-legal-advice"])]
    for table in PG_TABLES:
        assert await _ch_rows(table, org, ns) == []


async def test_the_rows_a_clickhouse_only_deployment_left_are_copied_once_at_boot(
    stores: Any, scope: tuple[str, str], monkeypatch: pytest.MonkeyPatch
) -> None:
    org, ns = scope
    with clickhouse_only(monkeypatch):
        await _publish(org, ns, 0, "a")
        await _submit(org, ns, "c" * 64, candidate="fail")
        await _publish(org, ns, 1, "b")
        kept = await _add_draft(org, ns, "Is a refund due after 30 days?")
        gone = await _add_draft(org, ns, "Is a refund due after 60 days?")
        assert await _dismiss(org, ns, [gone]) == 1
        served = await _served(org, ns)
        result = await _results(org, ns, "c" * 64)
    assert await _boot() >= 6  # and the rows other tests left in the shared ClickHouse
    assert (
        await stores.fetchval(
            "SELECT count(*) FROM loom.suite_revisions WHERE org = $1 AND namespace = $2 "
            "AND NOT copied",
            org,
            ns,
        )
        == 0
    )
    # Postgres alone serves what ClickHouse served.
    assert await _served(org, ns) == served
    assert await _results(org, ns, "c" * 64) == result
    assert await _drafts(org, ns) == ([kept], 1)
    first = await suite_stores.head(org, ns, "billing", 1)
    assert first is not None and '"a"' in first["cases"]
    # The next publish numbers above the copied head.
    assert (await _publish(org, ns, 2, kept)).revision == 3
    assert await _drafts(org, ns) == ([], 0)
    # The copy ended: a boot copies nothing, and a copy run again inserts nothing.
    assert await _boot() == 0
    counts = [await _pg_count(stores, t, org, ns) for t in PG_TABLES.values()]
    await _boot_again(stores)
    assert [await _pg_count(stores, t, org, ns) for t in PG_TABLES.values()] == counts == [3, 1, 3]


async def test_a_boot_cut_short_goes_on_from_the_namespace_its_walk_recorded(
    stores: Any, scope: tuple[str, str], monkeypatch: pytest.MonkeyPatch
) -> None:
    org, ns = scope
    with clickhouse_only(monkeypatch):
        await _publish(org, ns, 0, "a")
        await _publish(org, ns + "-next", 0, "b")
    # An earlier boot copied every namespace up to this one, then stopped.
    await stores.execute(
        "INSERT INTO loom.suites_backfill (walk_started, walk_org, walk_namespace) "
        "VALUES (clock_timestamp(), $1, $2)",
        org,
        ns,
    )
    await _boot()
    assert await _pg_count(stores, "loom.suite_revisions", org, ns) == 0
    assert await _pg_count(stores, "loom.suite_revisions", org, ns + "-next") == 1
    row = await stores.fetchrow("SELECT * FROM loom.suites_backfill")
    assert row["copied_through"] is not None and row["walk_started"] is None


async def test_two_boots_at_once_copy_each_row_once(
    stores: Any, scope: tuple[str, str], monkeypatch: pytest.MonkeyPatch
) -> None:
    org, ns = scope
    with clickhouse_only(monkeypatch):
        await _publish(org, ns, 0, "a")
        await _submit(org, ns, "a" * 64)
    await asyncio.gather(_boot(), _boot())
    assert await _pg_count(stores, "loom.suite_revisions", org, ns) == 1
    assert await _pg_count(stores, "loom.suite_result_sets", org, ns) == 1
    assert await stores.fetchval("SELECT copied_through FROM loom.suites_backfill") is not None


async def test_a_walk_ended_elsewhere_is_never_moved_reopened_or_ended_again(
    stores: Any,
) -> None:
    import asyncpg

    conn = await asyncpg.connect(settings.pg_dsn)
    try:
        walk = await pg_suites.open_walk(conn)
        assert walk is not None and walk.after == ("", "")
        assert await pg_suites.advance_walk(conn, walk, "o", "b")
        assert await pg_suites.advance_walk(conn, walk, "o", "a")  # never back
        assert (await pg_suites.open_walk(conn)) == pg_suites.Walk(walk.started, ("o", "b"))
        await pg_suites.end_walk(conn, walk)
        marker = await conn.fetchval("SELECT copied_through FROM loom.suites_backfill")
        assert marker == walk.started
        assert not await pg_suites.advance_walk(conn, walk, "o", "c")
        # Once the walk has ended, no boot opens another.
        assert await pg_suites.open_walk(conn) is None
    finally:
        await conn.close()


async def test_an_erasure_leaves_no_row_in_either_store_and_no_copy_comes_back(
    stores: Any, scope: tuple[str, str], monkeypatch: pytest.MonkeyPatch
) -> None:
    org, ns = scope
    with clickhouse_only(monkeypatch):
        await _publish(org, ns, 0, "a")
    await _boot()
    await _publish(org, ns, 1, "b")
    # The saga's two steps, in its order: the rows the ClickHouse-only build left, then
    # Postgres's, the copy of those rows included.
    assert await steps_ledgers.delete_knowledge_suites_by_namespace(org, ns) > 0
    assert await steps_pg.delete_pg_suites_by_namespace(org, ns) > 0
    for ch_table, pg_table in PG_TABLES.items():
        assert await _ch_rows(ch_table, org, ns) == []
        assert await _pg_count(stores, pg_table, org, ns) == 0
    await _boot_again(stores)
    assert await _pg_count(stores, "loom.suite_revisions", org, ns) == 0
    assert await _served(org, ns) == []


async def test_a_publish_waits_for_another_writes_lock(stores: Any, scope: tuple[str, str]) -> None:
    org, ns = scope

    async def held() -> None:
        async with suite_stores.writing(org, ns):
            await asyncio.sleep(0.6)

    holder = asyncio.create_task(held())
    await asyncio.sleep(0.2)
    t0 = time.monotonic()
    out = await _publish(org, ns, 0, "a")
    await holder
    assert out.revision == 1 and time.monotonic() - t0 >= 0.3


async def test_two_result_submits_to_one_namespace_do_not_wait_for_each_other(
    stores: Any, scope: tuple[str, str], monkeypatch: pytest.MonkeyPatch
) -> None:
    org, ns = scope
    # a short session for each submit: the test is about the lock, not the session cap,
    # and the loop's places are made afresh with it
    monkeypatch.setattr(settings, "pg_dedicated_max_sessions", 2)
    monkeypatch.setattr(pg, "_class_places_by_loop", weakref.WeakKeyDictionary())
    await _publish(org, ns, 0, "a")
    real = pg_suites.insert
    held = asyncio.Event()

    async def first_held(conn: Any, table: str, rows: list[dict[str, Any]]) -> None:
        if rows[0]["content_sha256"] == "a" * 64:
            held.set()
            # past the lock wait: an exclusive lock would answer the other submit 503
            await asyncio.sleep(pg_suites.SUITES_LOCK_WAIT_MS / 1000 + 1)
        await real(conn, table, rows)

    monkeypatch.setattr(pg_suites, "insert", first_held)
    first = asyncio.create_task(_submit(org, ns, "a" * 64))
    await held.wait()
    t0 = time.monotonic()
    second = await _submit(org, ns, "b" * 64)
    assert time.monotonic() - t0 < pg_suites.SUITES_LOCK_WAIT_MS / 1000
    assert not first.done()
    assert (await first).state == second.state == "satisfied"
    assert await _pg_count(stores, "loom.suite_result_sets", org, ns) == 2


async def test_a_copy_of_many_result_sets_lands_once(stores: Any, scope: tuple[str, str]) -> None:
    org, ns = scope
    n = 100_000
    await get_client().execute(
        "INSERT INTO loom.knowledge_suite_results (org, namespace, suite, memory_key, "
        "content_sha256, suite_revision, case_ids, candidate, baseline, config, runner, "
        "recorded_at) SELECT {org:String}, {ns:String}, 'billing', 'billing/refunds', "
        "hex(number), 1, ['a', 'b'], ['a'], ['a', 'b'], map('model', 'm'), 'ci', "
        "now64(3) - toIntervalMillisecond(number) FROM numbers({n:UInt32})",
        params={"org": org, "ns": ns, "n": n},
    )
    t0 = time.monotonic()
    copied = await _boot()
    took = time.monotonic() - t0
    print(f"copied {copied} suite rows in {took:.1f} s")
    assert copied >= n  # and the rows other tests left in the shared ClickHouse
    assert await _pg_count(stores, "loom.suite_result_sets", org, ns) == n
    await _boot_again(stores)
    assert await _pg_count(stores, "loom.suite_result_sets", org, ns) == n


async def _waiting_suites(org: str, ns: str) -> tuple[int, list[tuple[str, str]]]:
    """What the worklist lists of the namespace's suites whose draft cases wait: the
    count, and each entry's suite and label."""
    total, capped, entries = await knowledge_worklist.suite_drafts_waiting(
        org, ns, 10, Caller("admin", "")
    )
    assert not capped
    return total, [(e.ref, e.label) for e in entries]


async def test_drafts_are_pending_until_dismissed_or_taken(
    stores: Any, scope: tuple[str, str]
) -> None:
    org, ns = scope
    await _publish(org, ns, 0, "a")
    assert await _waiting_suites(org, ns) == (0, [])
    first = await _add_draft(org, ns, "Is a refund due after 30 days?")
    second = await _add_draft(org, ns, "Is a refund due after 60 days?")
    assert await _drafts(org, ns) == (sorted([first, second]), 2)
    # The worklist reads the drafts where they are: one suite, with both of them.
    assert await _waiting_suites(org, ns) == (1, [("billing", "2 draft cases")])
    assert await _dismiss(org, ns, [first]) == 1
    assert await _drafts(org, ns) == ([second], 1)
    assert await _waiting_suites(org, ns) == (1, [("billing", "1 draft case")])
    assert await _dismiss(org, ns, [first]) == 0
    assert (await _publish(org, ns, 1, second)).revision == 2
    assert await _drafts(org, ns) == ([], 0)
    assert await _waiting_suites(org, ns) == (0, [])
    assert await _dismiss(org, ns, [first, second]) == 0
    # two drafts and one dismissal
    assert await _pg_count(stores, "loom.suite_drafts", org, ns) == 3


async def test_result_sets_add_up_and_each_kind_reads_its_own(
    stores: Any, scope: tuple[str, str]
) -> None:
    org, ns = scope
    await _publish(org, ns, 0, "a", source_uris=[ADDRESS])
    sha = "c" * 64
    await _submit(org, ns, sha, candidate="fail")
    await _submit(org, ns, sha)
    await _submit(org, ns, sha, candidate="fail", source_uri=ADDRESS)

    key = await _results(org, ns, sha)
    assert (key.state, key.passed, key.earlier, key.earlier_failed) == ("satisfied", 1, 1, 1)
    document = await _results(org, ns, sha, source_uri=ADDRESS)
    assert (document.state, document.failed, document.earlier) == ("failed", 1, 0)

    # The gates read the same counts, each of its own kind.
    checks = await suite_checks.for_keys(org, ns, [(KEY, sha)])
    assert (checks[(KEY, sha)].state, checks[(KEY, sha)].passed) == ("satisfied", 1)
    checks = await suite_checks.for_documents(org, ns, [(ADDRESS, sha)])
    assert (checks[(ADDRESS, sha)].state, checks[(ADDRESS, sha)].failed) == ("failed", 1)
    assert await pg_suites.newest_counts(org, ns, [ADDRESS], "memory", 10) == []
    [group] = await pg_suites.newest_counts(org, ns, [ADDRESS], "document", 10)
    assert (group["sets"], group["failed"]) == (1, 1)


async def test_a_revision_reads_the_document_selection_in_force_at_it(
    stores: Any, scope: tuple[str, str], monkeypatch: pytest.MonkeyPatch
) -> None:
    org, ns = scope
    with clickhouse_only(monkeypatch):
        await _publish(org, ns, 0, "a", source_uris=[ADDRESS])
        await _publish(org, ns, 1, "b")  # states no selection: revision 1's stays
    await _boot()
    await _publish(org, ns, 2, "c")
    await _publish(org, ns, 3, "d", source_uris=[])
    got = [await _get(org, ns, revision) for revision in (1, 2, 3, 4)]
    assert [(g.cases[0].case_id, g.source_uris) for g in got] == [
        ("a", [ADDRESS]),
        ("b", [ADDRESS]),
        ("c", [ADDRESS]),
        ("d", []),
    ]
    assert (await _get(org, ns)).revision == 4


async def test_an_orgs_deletion_takes_its_suite_rows_batch_by_batch(
    stores: Any, scope: tuple[str, str]
) -> None:
    from server.erasure.store import org_scope

    org, ns = scope
    await _publish(org, ns, 0, "a")
    await _submit(org, ns, "a" * 64)
    await _submit(org, ns, "b" * 64)
    await _add_draft(org, ns, "Is a refund due after 30 days?")
    await _add_draft(org, ns, "Is a refund due after 60 days?")
    held = {t: n for t, n in (await org_scope.pg_counts(org)).items() if "suite_" in t}
    assert held == {
        "pg:loom.suite_revisions": 1,
        "pg:loom.suite_result_sets": 2,
        "pg:loom.suite_drafts": 2,
    }
    # One row a batch, so each batch after the first starts past the last key.
    for batch in (b for b in org_scope.PG_ORG_BATCHES if f"pg:{b.table}" in held):
        n, _, after = await org_scope.delete_pg_batch(stores, org, batch, None, 1)
        while n:
            n, _, after = await org_scope.delete_pg_batch(stores, org, batch, after, 1)
    assert not [t for t in await org_scope.pg_counts(org) if "suite_" in t]
