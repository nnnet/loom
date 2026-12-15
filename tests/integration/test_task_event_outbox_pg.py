"""The task-event outbox's statements against Postgres, on a database of the test's own
(LOOM_PG_DSN; server/tasks/store/pg_task_outbox.py, migration 054_task_outbox.sql): an
event comes back from a claim whole, a claim takes a row again only once no earlier send
of it can land, a delete and a refusal change nothing a later claim holds, a parked row
holds no cursor and keeps its send's fence, which a retry and an erasure wait out, a
scope's bound and a task's history probe read one index entry beside 10,000 waiting rows
and the backlog reading little more than its count's cap, a claim of 5,000 rows is HOT,
and the erasure step and an org's deletion leave no row."""

from __future__ import annotations

import uuid
from collections.abc import AsyncIterator
from datetime import UTC, datetime
from typing import Any

import pytest

from server.core import pg
from server.erasure.store import org_scope, steps_pg
from server.settings import settings
from server.tasks.store import pg_task_outbox
from tests.integration._pg_database import own_database

pytestmark = pytest.mark.asyncio

ORG = "acme"
BOUND = 80.0


@pytest.fixture
async def dsn(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[str]:
    async with own_database() as target:
        monkeypatch.setattr(settings, "pg_dsn", target)
        monkeypatch.setattr(settings, "storage_authority", "postgres")
        monkeypatch.setattr(pg, "insert_bound_s", lambda: BOUND)
        try:
            yield target
        finally:
            await pg.close_pool()


def _event(seq: int, **over: Any) -> dict[str, Any]:
    row: dict[str, Any] = {
        "org": ORG,
        "inbox": "work",
        "namespace": "team",
        "task_id": uuid.UUID(int=seq),
        "seq": seq,
        "event": "status",
        "from_status": "todo",
        "to_status": "in_progress",
        "actor": "process:bot",
        "agent": "bot",
        "from_subject": "alice@example.com",
        "fence": 1,
        "version": seq,
        "reason": "",
        "patch": '{"a": 1}',
        "note": "a note with a \x00 and \U0001f600",
        "ts": datetime(2030, 1, 2, 3, 4, 5, 678901, tzinfo=UTC),
    }
    row.update(over)
    return row


async def _insert(*events: dict[str, Any]) -> None:
    async with pg.transaction() as conn:
        await pg_task_outbox.insert(conn, list(events))


async def _claim(**over: Any) -> list[pg_task_outbox.Claimed]:
    kw: dict[str, Any] = {"limit": 5000, "lease_s": 30, "after": 0}
    kw.update(over)
    return await pg_task_outbox.claim([], **kw)


async def _age(seconds: float) -> None:
    """Move every lease and fence `seconds` into the past."""
    await pg.execute(
        "UPDATE loom.task_outbox SET lease_until = CASE WHEN lease_until < 'infinity' "
        "THEN lease_until - make_interval(secs => $1) ELSE lease_until END, "
        "fenced_until = fenced_until - make_interval(secs => $1)",
        float(seconds),
    )


async def test_an_event_comes_back_from_its_claim_whole(dsn: str) -> None:
    event = _event(5)
    await _insert(event)
    [claim] = await _claim()
    assert (claim.org, claim.seq, claim.inbox, claim.task_id) == (
        ORG,
        5,
        "work",
        str(event["task_id"]),
    )
    expected = {**event, "task_id": str(event["task_id"])}
    expected |= {"user_id": "-", "session_id": "-", "source_class": ""}
    expected["ts"] = event["ts"].replace(microsecond=678000)  # task_events keeps ms
    assert dict(claim.row) == expected


async def test_a_row_is_claimed_again_only_once_no_earlier_send_can_land(dsn: str) -> None:
    await _insert(_event(1), _event(2), _event(3, org="gone"))
    leased = await pg_task_outbox.claim(["gone"], limit=10, lease_s=30, after=1)
    assert [c.seq for c in leased] == [2]
    assert [c.seq for c in await _claim()] == [1, 3]  # never claimed; 2 is leased
    await _age(30)  # every lease has just ended, and a send may still land
    assert await _claim() == []
    await _age(BOUND)  # and ended the insert bound ago
    assert [c.seq for c in await _claim()] == [1, 2, 3]


async def test_a_delete_and_a_refusal_change_nothing_a_later_claim_holds(dsn: str) -> None:
    await _insert(_event(1), _event(2))
    old = await _claim()
    await _age(30 + BOUND)
    new = await _claim()
    assert [c.seq for c in new] == [1, 2]
    await pg_task_outbox.delete_sent(old)
    refused = Exception("refused")
    assert not await pg_task_outbox.count_refusal(old[0], refused, max_attempts=1)
    row = await pg.fetchrow("SELECT count(*) AS n, max(attempts) AS a FROM loom.task_outbox")
    assert (row["n"], row["a"]) == (2, 0)
    await pg_task_outbox.delete_sent(new[:1])
    assert await pg.fetchval("SELECT array_agg(seq) FROM loom.task_outbox") == [2]


async def test_a_row_refused_to_the_limit_is_parked_and_holds_no_cursor(dsn: str) -> None:
    await _insert(_event(10), _event(20, task_id=uuid.UUID(int=10)))
    for attempt in range(1, 4):
        claims = await _claim()
        assert [c.seq for c in claims] == [10, 20]
        parked = await pg_task_outbox.count_refusal(
            claims[0], ValueError("bad row"), max_attempts=3
        )
        assert parked == (attempt == 3)
        await pg_task_outbox.delete_sent(claims[1:])
        if attempt < 3:
            await _insert(_event(20, task_id=uuid.UUID(int=10)))
            await _age(30 + BOUND)
    row = await pg.fetchrow(
        "SELECT lease_until = 'infinity' AS parked, attempts, last_error, "
        "now() - fenced_until AS fenced FROM loom.task_outbox"
    )
    assert (row["parked"], row["attempts"], row["last_error"]) == (True, 3, "ValueError")
    # The send it counted started before the refusal: the fence is the refusal's now.
    assert row["fenced"].total_seconds() >= 0
    end = await pg_task_outbox.page_end(ORG, inbox="work", from_subject=None, since=0, lag_s=3)
    assert end is not None and end > 10_000  # the lag's end, not the parked row's seq
    [unsent] = await pg_task_outbox.history(ORG, str(uuid.UUID(int=10)), limit=5)
    assert unsent["seq"] == 10  # the history still serves it
    # The retry statement makes it claimable once its parked send can no longer land.
    await pg.execute("UPDATE loom.task_outbox SET attempts = 0, lease_until = NULL WHERE seq = 10")
    assert await _claim() == []
    await _age(BOUND)
    assert [c.seq for c in await _claim()] == [10]


def _rows_read(plan: dict[str, Any]) -> int:
    """The rows each scan of loom.task_outbox produced or filtered out, over its loops."""
    read = 0
    if plan.get("Relation Name") == "task_outbox":
        rows = plan["Actual Rows"] + plan.get("Rows Removed by Filter", 0)
        read += rows * plan["Actual Loops"]
    for child in plan.get("Plans", []):
        read += _rows_read(child)
    return read


async def _plans(monkeypatch: pytest.MonkeyPatch, call: Any) -> list[dict[str, Any]]:
    """The executed plans of the reads `call` sends."""
    sent: list[tuple[str, tuple[Any, ...]]] = []
    fetch = pg.fetch

    async def record(sql: str, *args: Any) -> list[Any]:
        sent.append((sql, args))
        return await fetch(sql, *args)

    monkeypatch.setattr(pg, "fetch", record)
    await call()
    monkeypatch.setattr(pg, "fetch", fetch)
    plans = []
    for sql, args in sent:
        rows = await pg.fetch(f"EXPLAIN (ANALYZE, FORMAT JSON) {sql}", *args)
        plans.append(rows[0][0][0]["Plan"])
    return plans


async def _bulk(n: int, first_seq: int) -> None:
    """`n` waiting rows of one inbox, one poster and one task, from `first_seq` on."""
    row = pg_task_outbox.encode(_event(first_seq))
    await pg.execute(
        "INSERT INTO loom.task_outbox (org, seq, namespace, inbox, from_subject, task_id, row) "
        "SELECT $1, $2 + g, 'team', 'work', 'alice@example.com', $3, $4 "
        "FROM generate_series(0, $5 - 1) g",
        ORG,
        first_seq,
        uuid.UUID(int=first_seq),
        row,
        n,
    )


async def test_the_probes_and_the_backlog_reading_stay_small_beside_waiting_rows(
    dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    await _bulk(10_000, 1_000)
    await pg.execute("ANALYZE loom.task_outbox")
    for scope in (
        {"inbox": "work", "from_subject": None},
        {"inbox": None, "from_subject": "alice@example.com"},
    ):
        [plan] = await _plans(
            monkeypatch,
            lambda scope=scope: pg_task_outbox.page_end(ORG, since=5_000, lag_s=3, **scope),
        )
        assert _rows_read(plan) == 1
    [plan] = await _plans(
        monkeypatch, lambda: pg_task_outbox.history(ORG, str(uuid.UUID(int=1_000)), limit=1)
    )
    assert _rows_read(plan) == 1
    # The backlog reading: the waiting count stops one past its cap, the parked count
    # reads the fenced rows' index (none here) and the oldest one entry.
    [plan] = await _plans(monkeypatch, lambda: pg_task_outbox.backlog(5, ["other"]))
    assert _rows_read(plan) == 6 + 1


async def test_a_claim_of_a_round_is_hot(dsn: str) -> None:
    for start in range(0, 5_000, 500):  # in commits of 500, as writers insert them
        await _bulk(500, 10_000 + start)
    pages = "SELECT seq, (ctid::text::point)[0]::int AS page FROM loom.task_outbox ORDER BY seq"
    before = [tuple(r) for r in await pg.fetch(pages)]
    assert len(await _claim()) == 5_000
    # Each new version on its row's page, and no indexed column changed: HOT updates,
    # which add no index entry.
    assert [tuple(r) for r in await pg.fetch(pages)] == before


async def test_the_erasure_step_and_an_orgs_deletion_leave_no_row(
    dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    waits: list[list[float]] = []

    async def wait_out(left: list[float]) -> None:
        waits.append(left)
        await _age(30 + BOUND)  # the held rows' sends can no longer land

    monkeypatch.setattr(pg, "wait_out", wait_out)
    # A row parked just now: the send it counted may still land, so its fence is waited
    # out, never its lease's 'infinity'.
    await _insert(*(_event(s) for s in range(1, 4)))
    [parked] = await _claim(limit=1)
    assert await pg_task_outbox.count_refusal(parked, ValueError("bad row"), max_attempts=1)
    assert await steps_pg.delete_pg_task_outbox_by_namespace(ORG, "team") == 3
    assert len(waits) == 1 and -5 < waits[0][0] <= 0
    # A held row is waited out; a row parked a bound ago and one never claimed are not.
    await _insert(*(_event(s) for s in range(4, 7)))
    await _insert(_event(7, namespace="other"), _event(8, org="stays"))
    assert [c.seq for c in await _claim(limit=1)] == [4]
    await pg.execute(
        "UPDATE loom.task_outbox SET lease_until = 'infinity', "
        "fenced_until = now() - make_interval(secs => $1) WHERE seq = 5",
        BOUND + 1,
    )
    census = await steps_pg.pg_residue(ORG, "namespace", ["team"])
    assert census["pg:loom.task_outbox"] == 3
    assert await steps_pg.delete_pg_task_outbox_by_namespace(ORG, "team") == 3
    assert len(waits) == 2 and 0 < waits[1][0] <= 30
    assert (await steps_pg.pg_residue(ORG, "namespace", ["team"]))["pg:loom.task_outbox"] == 0
    # The org's deletion waits out the lease of a row a pass holds, as a delivery's.
    await _insert(_event(9, namespace="other"))
    assert [c.seq for c in await _claim(limit=1)] == [7]
    [batch] = [b for b in org_scope.PG_ORG_BATCHES if b.table == "loom.task_outbox"]
    after, lefts = None, []
    while True:
        async with pg.transaction() as conn:
            n, left, after = await org_scope.delete_pg_batch(conn, ORG, batch, after, 1)
        if n:
            lefts.append(left)
        if after is None:
            break
    assert lefts[0] is not None and 0 < lefts[0] <= 30 and lefts[1:] == [None]
    assert "loom.task_outbox" not in await org_scope.pg_counts(ORG)
    assert await pg.fetchval("SELECT array_agg(org) FROM loom.task_outbox") == ["stays"]
