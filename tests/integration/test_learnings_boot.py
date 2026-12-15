"""The boot's copy of the learnings queue a ClickHouse-only build left
(server/memory/app/learnings_boot.py), on the test's ClickHouse (LOOM_CH_HOST) and a
Postgres database of the test's own (LOOM_PG_DSN): two processes booting together copy
1.4-shaped rows once, one supporter row per key and the earliest where filings raced, a
candidate at its latest version under the version guard, an assistant rule's counters
from its supporter rows, an unbacked rule as a user erasure leaves it, text Postgres
cannot store left out; Postgres then serves the rows, a namespace another process held is
copied once that process stops, a copied candidate's redaction blanks both stores, and an
erasure leaves no row in either. The copy's rate per process is measured and printed."""

from __future__ import annotations

import asyncio
import contextvars
import json
import logging
import os
import time
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable
from datetime import datetime, timedelta
from typing import Any

import pytest

from server.core import instances, pg
from server.core.ch import get_client
from server.erasure.store import steps_ledgers, steps_pg
from server.memory.api.models_learnings import LearningsListInput, LearningsReviewInput
from server.memory.app import learnings as learnings_app
from server.memory.app import learnings_boot
from server.memory.store import learnings as learnings_repo
from server.memory.store import learnings_copies, pg_learnings
from server.settings import settings
from tests.integration._in_process import stores
from tests.integration._pg_database import own_database
from tests.integration._resources import unique_org

pytestmark = pytest.mark.asyncio

AGENT = "support-bot"
T0 = datetime(2026, 1, 5, 9, 0, 0)


@pytest.fixture
async def admin(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[Any]:
    """The Postgres authority on a migrated database of this test's own, the test's
    ClickHouse, and an admin connection to the database."""
    import asyncpg

    if not os.environ.get("LOOM_CH_HOST"):
        pytest.skip("LOOM_CH_HOST not set")
    async with own_database() as dsn:
        await pg.close_pool()
        monkeypatch.setattr(settings, "storage_authority", "postgres")
        monkeypatch.setattr(settings, "pg_dsn", dsn)
        monkeypatch.setattr(pg, "_expected", None)
        conn = await asyncpg.connect(dsn)
        try:
            async with stores():
                yield conn
        finally:
            await conn.close()
            await pg.close_pool()


async def _on_clickhouse[T](monkeypatch: pytest.MonkeyPatch, call: Callable[[], Awaitable[T]]) -> T:
    """`call` as a ClickHouse-only build runs it."""
    with monkeypatch.context() as m:
        m.setattr(pg, "enabled", lambda: False)
        return await call()


def _candidate(org: str, ns: str, cid: uuid.UUID, **cols: Any) -> dict[str, Any]:
    return {
        "org": org,
        "namespace": ns,
        "candidate_id": str(cid),
        "agent": AGENT,
        "memory_key": "rule/escalate",
        "memory_type": "semantic",
        "proposed_value": json.dumps("Escalate refunds over $500."),
        "supporter_count": 0,
        "confidence_avg": 0.0,
        "supporters": [],
        "source_kind": "assistant_turn",
        "status": "pending",
        "proposed_at": T0,
        "version": 1,
        **cols,
    }


def _supporter(
    org: str, ns: str | bytes, cid: uuid.UUID, user: str | bytes, session: str, **cols: Any
) -> dict[str, Any]:
    return {
        "org": org,
        "namespace": ns,
        "agent": AGENT,
        "candidate_id": str(cid),
        "user_id": user,
        "session_id": session,
        "actor": "w1",
        "confidence": 0.5,
        "asked": f"asked by {user}",
        "said": f"said to {user}",
        "created_at": T0,
        **cols,
    }


async def _seed(
    monkeypatch: pytest.MonkeyPatch, candidates: list[dict[str, Any]], supporters: list[Any]
) -> None:
    """What a 1.4 process stored: each candidate version, then each supporter row."""
    for row in candidates:
        await _on_clickhouse(monkeypatch, lambda r=row: learnings_repo.insert_row(r))
    if supporters:
        await get_client().insert(
            "loom.learnings_supporters",
            supporters,
            settings={"async_insert": 0, "wait_for_async_insert": 1},
        )


async def _boot() -> int:
    return await learnings_boot.copy_at_boot(get_client())


async def _restore_to_before_the_copy(admin: Any) -> None:
    """What a Postgres restore to before the copy holds of it: nothing."""
    await admin.execute("DELETE FROM loom.learnings_backfill")
    await admin.execute("DELETE FROM loom.learnings_backfill_scopes")


async def _rows(conn: Any, table: str, org: str) -> list[Any]:
    return await conn.fetch(f"SELECT * FROM loom.{table} WHERE org = $1", org)


async def _counters(conn: Any, org: str, cid: uuid.UUID) -> tuple[int, int, int, float]:
    r = await conn.fetchrow(
        "SELECT support_users, support_sessions, support_writers, support_confidence "
        "FROM loom.learning_candidates WHERE org = $1 AND candidate_id = $2",
        org,
        cid,
    )
    return (r[0], r[1], r[2], round(r[3], 6))


async def _ch_count(table: str, org: str) -> int:
    row = await get_client().query_one(
        f"SELECT count() AS n FROM {table} WHERE org = {{org:String}}", params={"org": org}
    )
    return int(row["n"]) if row else 0


async def test_two_boots_copy_what_clickhouse_holds_once_and_postgres_serves_it(
    admin: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    org = unique_org("lrn-boot")
    rule, unbacked, decided, draft, missing = (uuid.uuid4() for _ in range(5))
    await _seed(
        monkeypatch,
        [
            _candidate(org, "a", rule),
            _candidate(org, "a", unbacked, memory_key="rule/unbacked"),
            _candidate(org, "a", decided, memory_key="rule/decided", status="rejected"),
            _candidate(
                org,
                "a",
                draft,
                memory_key="definition/refund",
                source_kind="curator_draft",
                proposed_value=json.dumps({"term": "Refund"}),
                rationale="drafted",
            ),
            _candidate(org, "b", uuid.uuid4(), source_kind="memory_supporters"),
        ],
        [
            # Two racing filings of one session: the earlier row is the one counted.
            _supporter(org, "a", rule, "u1", "s1", created_at=T0 + timedelta(seconds=5)),
            _supporter(org, "a", rule, "u1", "s1", asked="the first"),
            _supporter(org, "a", rule, "u2", "s2", asked="a NUL \x00 here", confidence=0.7),
            _supporter(org, "a", rule, "u3", "s3", actor="w2", confidence=0.9),
            _supporter(org, "a", rule, "bad\x00user", "s4"),
            # A rule ClickHouse holds no candidate of.
            _supporter(org, "a", missing, "u1", "s1"),
        ],
    )

    # Two processes booting together, each on a long session of its own: each waits, once it
    # holds the first of the org's namespaces it claims, until the other holds one too.
    monkeypatch.setattr(settings, "pg_dedicated_long_max_sessions", 2)
    this_process = instances.instance_id()
    process = contextvars.ContextVar("process", default=this_process)
    monkeypatch.setattr(instances, "instance_id", process.get)
    claimed: dict[str, set[str]] = {"a" * 32: set(), "b" * 32: set()}
    both_hold_one = asyncio.Barrier(2)
    claim = pg_learnings.claim_scope

    async def claim_together(conn: Any, o: str, ns: str, *, wait: bool) -> bool:
        if not await claim(conn, o, ns, wait=wait):
            return False
        if o == org:
            mine = claimed[process.get()]
            mine.add(ns)
            if len(mine) == 1:
                await both_hold_one.wait()
        return True

    async def boot_as(name: str) -> int:
        process.set(name)
        return await _boot()

    monkeypatch.setattr(pg_learnings, "claim_scope", claim_together)
    sent = await asyncio.wait_for(asyncio.gather(*(boot_as(p) for p in claimed)), 60)
    assert all(sent) and sum(sent) >= 8
    # Each held one of the org's two namespaces at once, so neither copied the other's.
    assert sorted(map(len, claimed.values())) == [1, 1]
    assert set.union(*claimed.values()) == {"a", "b"}
    assert await admin.fetchval("SELECT copied_through IS NOT NULL FROM loom.learnings_backfill")
    scopes = await admin.fetch(
        "SELECT namespace, copied_at FROM loom.learnings_backfill_scopes WHERE org = $1 "
        "ORDER BY namespace",
        org,
    )
    assert [s["namespace"] for s in scopes] == ["a", "b"]
    assert all(s["copied_at"] is not None for s in scopes)

    supporters = {
        (r["candidate_id"], r["user_id"]): r for r in await _rows(admin, "learning_supporters", org)
    }
    assert set(supporters) == {(rule, "u1"), (rule, "u2"), (rule, "u3"), (missing, "u1")}
    first = supporters[(rule, "u1")]
    assert (first["asked"], first["said"], first["actor"]) == ("the first", "said to u1", "w1")
    assert first["created_at"].replace(tzinfo=None) == T0
    assert supporters[(rule, "u2")]["asked"] == ""  # stored blank
    assert await _counters(admin, org, rule) == (3, 3, 2, 2.1)

    candidates = {r["candidate_id"]: r for r in await _rows(admin, "learning_candidates", org)}
    assert unbacked not in candidates and missing not in candidates
    assert (candidates[decided]["proposed_value"], candidates[decided]["version"]) == ("", 2)
    assert candidates[decided]["status"] == "rejected"
    assert candidates[draft]["rationale"] == "drafted"
    assert all(r["copied_at"] is not None for r in candidates.values())

    # Postgres serves them: the rule with its support and earliest quotes, and its review.
    (served,) = (
        await learnings_app.handle_learnings_list(
            LearningsListInput(org=org, namespace="a", source_kind="assistant_turn")
        )
    ).rows
    assert served.supporter_count == 3
    review = LearningsReviewInput(
        org=org, namespace="a", candidate_id=str(rule), decision="reject", reason="no"
    )
    assert (await learnings_app.handle_learnings_review(review)).new_status == "rejected"

    # The copy ended: a boot copies nothing.
    assert await _boot() == 0


async def test_a_key_that_is_not_utf8_is_left_out_and_the_next_page_starts_past_it(
    admin: Any, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """A user id and a namespace another client wrote as bytes that are not UTF-8, each the
    last key of a page: the next page starts past it as ClickHouse stores it, so the copy
    ends and copies the rows after it, and Postgres holds neither key."""
    # What ClickHouse holds already is copied first, at the usual pages, so the small pages
    # below read this test's rows only: the boot lists again and copies what it adds.
    await _boot()
    await admin.execute("DELETE FROM loom.learnings_backfill")
    monkeypatch.setattr(learnings_copies, "NAMESPACES_PAGE", 1)
    monkeypatch.setattr(learnings_copies, "SUPPORTERS_PAGE", 2)
    org, rule = unique_org("lrn-boot"), uuid.uuid4()
    await _seed(
        monkeypatch,
        [_candidate(org, "a", rule), _candidate(org, "c", uuid.uuid4())],
        [_supporter(org, "a", rule, "u1", "s1"), _supporter(org, "a", rule, "u3", "s3")],
    )
    # Each inserted alone: the driver sends a column as bytes when its first value is.
    for row in (
        _supporter(org, "a", rule, b"u2\xff", "s2"),
        _supporter(org, b"b\xff", rule, "u1", "s1"),
    ):
        await _seed(monkeypatch, [], [row])
    with caplog.at_level(logging.WARNING, logger="loom.memory.learnings_boot"):
        await asyncio.wait_for(_boot(), 60)
    users = {r["user_id"] for r in await _rows(admin, "learning_supporters", org)}
    assert users == {"u1", "u3"}
    assert await _counters(admin, org, rule) == (2, 2, 1, 1.0)
    scopes = await admin.fetch(
        "SELECT namespace FROM loom.learnings_backfill_scopes WHERE org = $1 ORDER BY 1", org
    )
    assert [r["namespace"] for r in scopes] == ["a", "c"]
    assert "learning_supporters.user_id skipped" in caplog.text
    assert "learnings_backfill_scopes.org/namespace skipped" in caplog.text


async def test_other_text_that_is_not_utf8_is_stored_blank_and_counted(
    admin: Any, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """A rationale and a quote another client wrote as bytes that are not UTF-8: Postgres
    stores each blank, the copy's warning counts them, and a NULL column stays NULL."""
    org, rule, draft = unique_org("lrn-boot"), uuid.uuid4(), uuid.uuid4()
    bad_draft = _candidate(
        org, "a", draft, source_kind="curator_draft", memory_key="definition/x", rationale=b"x\xffy"
    )
    await _seed(monkeypatch, [_candidate(org, "a", rule), bad_draft], [])
    # Inserted alone: the driver sends a column as bytes when its first value is.
    await _seed(monkeypatch, [], [_supporter(org, "a", rule, "u1", "s1", asked=b"q\xff")])
    with caplog.at_level(logging.WARNING, logger="loom.memory.learnings_boot"):
        await _boot()
    candidates = {r["candidate_id"]: r for r in await _rows(admin, "learning_candidates", org)}
    assert candidates[draft]["rationale"] == ""
    assert candidates[draft]["seeded_from_msg_id"] is None
    [supporter] = await _rows(admin, "learning_supporters", org)
    assert (supporter["asked"], supporter["said"]) == ("", "said to u1")
    assert "learning_candidates.rationale blanked" in caplog.text
    assert "learning_supporters.asked blanked" in caplog.text
    assert "seeded_from_msg_id" not in caplog.text


async def test_a_copy_run_again_after_a_stop_mid_namespace_sets_the_same_counters(
    admin: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    org, rule = unique_org("lrn-boot"), uuid.uuid4()
    await _seed(
        monkeypatch,
        [_candidate(org, "a", rule)],
        [_supporter(org, "a", rule, f"u{i}", f"s{i}", actor=f"w{i % 2}") for i in range(5)],
    )
    await _boot()
    once = await _counters(admin, org, rule)
    # A process that stopped after its pages committed, before it recorded the namespace.
    await admin.execute("DELETE FROM loom.learnings_backfill")
    await admin.execute("UPDATE loom.learnings_backfill_scopes SET copied_at = NULL")
    await _boot()
    assert await _counters(admin, org, rule) == once == (5, 5, 2, 2.5)
    assert len(await _rows(admin, "learning_supporters", org)) == 5


async def test_a_lower_clickhouse_version_keeps_the_postgres_row_and_still_marks_it_copied(
    admin: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    org, cid = unique_org("lrn-boot"), uuid.uuid4()
    draft = _candidate(
        org, "a", cid, source_kind="curator_draft", memory_key="definition/x", version=3
    )
    await _seed(monkeypatch, [draft], [])
    await learnings_repo.insert_row({**draft, "version": 5, "status": "rejected"})
    await _boot()
    row = await admin.fetchrow(
        "SELECT version, status, copied_at FROM loom.learning_candidates WHERE org = $1", org
    )
    assert (row["version"], row["status"]) == (5, "rejected")
    assert row["copied_at"] is not None


async def test_a_supporter_without_its_candidate_is_counted_once_the_rule_is_filed_again(
    admin: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """ClickHouse holds (u1, s1) behind a rule it has no candidate of. After the copy, u1
    filing the rule again in s1 counts one user and one session, and learnings.list shows
    that support; u2 filing it instead counts two, and u1's erasure then leaves one and
    keeps the rule."""

    async def copy_then_file(user: str, session: str) -> tuple[str, uuid.UUID]:
        """A copied (u1, s1) behind a rule ClickHouse has no candidate of, then `user`
        filing the rule in `session`."""
        org, cid = unique_org("lrn-boot"), uuid.uuid4()
        await _seed(monkeypatch, [], [_supporter(org, "a", cid, "u1", "s1")])
        await _restore_to_before_the_copy(admin)
        await _boot()
        assert await _rows(admin, "learning_candidates", org) == []
        assert len(await _rows(admin, "learning_supporters", org)) == 1
        async with pg_learnings.locked(org) as conn:
            found = await pg_learnings.find_candidate(org, "a", str(cid), conn=conn)
            filing = _supporter(org, "a", cid, user, session, created_at=T0 + timedelta(seconds=1))
            await pg_learnings.file_rule(
                conn, _candidate(org, "a", cid), filing, found=found is not None
            )
        return org, cid

    async def served(org: str) -> int:
        (row,) = (
            await learnings_app.handle_learnings_list(LearningsListInput(org=org, namespace="a"))
        ).rows
        return row.supporter_count

    org, cid = await copy_then_file("u1", "s1")
    assert await _counters(admin, org, cid) == (1, 1, 1, 0.5)
    assert await served(org) == 1

    org, cid = await copy_then_file("u2", "s2")
    assert await _counters(admin, org, cid) == (2, 2, 1, 1.0)
    assert await served(org) == 2
    assert await steps_pg.delete_pg_learnings_by_user(org, "u1") == 1
    assert await _counters(admin, org, cid) == (1, 1, 1, 0.5)
    row = await learnings_repo.find_candidate(org, "a", str(cid))
    assert row is not None and row["status"] == "pending"


async def test_a_namespace_another_process_holds_is_copied_once_that_process_stops(
    admin: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    import asyncpg

    org = unique_org("lrn-boot")
    kind = {"source_kind": "memory_supporters"}
    await _seed(monkeypatch, [_candidate(org, ns, uuid.uuid4(), **kind) for ns in ("a", "b")], [])
    # Another process mid-copy of (org, "a"): its session holds the namespace's lock.
    other = await asyncpg.connect(settings.pg_dsn)
    await other.execute(f"SELECT pg_advisory_lock({pg_learnings._SCOPE_KEY})", org, "a")
    boot = asyncio.create_task(_boot())
    try:
        for _ in range(200):
            copied = await admin.fetchval(
                "SELECT copied_at IS NOT NULL FROM loom.learnings_backfill_scopes "
                "WHERE org = $1 AND namespace = 'b'",
                org,
            )
            if copied:
                break
            await asyncio.sleep(0.05)
        assert copied and not boot.done()  # waiting for the namespace the other holds
    finally:
        await other.close()  # the process stops: its lock goes with its session
    await asyncio.wait_for(boot, 30)
    assert len(await _rows(admin, "learning_candidates", org)) == 2
    assert await admin.fetchval("SELECT copied_through IS NOT NULL FROM loom.learnings_backfill")


async def test_a_copied_drafts_redaction_and_an_erasure_leave_nothing_in_either_store(
    admin: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    org, cid, rule = unique_org("lrn-boot"), uuid.uuid4(), uuid.uuid4()
    draft = _candidate(
        org,
        "a",
        cid,
        source_kind="curator_draft",
        memory_key="definition/x",
        proposed_value=json.dumps({"term": "Refund"}),
        rationale="drafted",
        evidence="report:abc",
    )
    await _seed(
        monkeypatch, [draft, _candidate(org, "a", rule)], [_supporter(org, "a", rule, "u1", "s1")]
    )
    await _boot()

    await learnings_repo.scrub_private_candidate(org, "a", str(cid))
    blank = await get_client().query_one(
        "SELECT proposed_value, rationale, evidence FROM loom.learnings_queue FINAL "
        "WHERE org = {org:String} AND candidate_id = {cid:UUID}",
        params={"org": org, "cid": str(cid)},
    )
    assert blank is not None and set(blank.values()) == {""}
    row = await admin.fetchrow(
        "SELECT proposed_value, rationale, evidence, version FROM loom.learning_candidates "
        "WHERE org = $1 AND candidate_id = $2",
        org,
        cid,
    )
    assert (row["proposed_value"], row["rationale"], row["evidence"], row["version"]) == (
        "",
        "",
        "",
        2,
    )

    # The erasure's order: ClickHouse's step, then Postgres's.
    assert await steps_ledgers.delete_learnings_queue_by_namespace(org, "a") > 0
    assert await steps_pg.delete_pg_learnings_by_namespace(org, "a") > 0
    for table in ("loom.learnings_queue", "loom.learnings_supporters"):
        assert await _ch_count(table, org) == 0
    for table in ("learning_candidates", "learning_supporters"):
        assert await _rows(admin, table, org) == []
    # A Postgres restore to before the copy copies again, and finds nothing.
    await _restore_to_before_the_copy(admin)
    await _boot()
    for table in ("learning_candidates", "learning_supporters"):
        assert await _rows(admin, table, org) == []


async def test_the_copys_rate_per_process(admin: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    """2,000 rules of one namespace with two supporters each, copied by one process: the
    rows per second it copies, printed for the upgrade page's estimate."""
    org = unique_org("lrn-boot")
    rules = [uuid.uuid4() for _ in range(2000)]
    client = get_client()
    await client.insert(
        "loom.learnings_queue",
        [
            {"evidence": "", **_candidate(org, "a", c, memory_key=f"rule/{i}")}
            for i, c in enumerate(rules)
        ],
        settings={"async_insert": 0, "wait_for_async_insert": 1},
    )
    await client.insert(
        "loom.learnings_supporters",
        [
            _supporter(org, "a", c, f"u{k}", f"s{k}", asked="q" * 200, said="a" * 400)
            for c in rules
            for k in range(2)
        ],
        settings={"async_insert": 0, "wait_for_async_insert": 1},
    )
    started = time.monotonic()
    copied = await _boot()
    elapsed = time.monotonic() - started
    assert copied >= 6000
    assert len(await _rows(admin, "learning_candidates", org)) == 2000
    print(f"learnings copy: {copied} rows in {elapsed:.2f} s, {copied / elapsed:.0f} rows/s")
