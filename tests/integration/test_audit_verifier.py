"""The audit verifier against a real ClickHouse (and, for the hold, a real Postgres).

Each case writes its rows straight into `loom.audit_log` in an hour of its own long
ago, seeds the verifier's progress row at that hour and runs passes with the clock
just past its windows, so no other case's rows or progress move its walk."""

from __future__ import annotations

import os
import random
import re
import time
import uuid
from datetime import UTC, datetime
from typing import Any

import pytest

from server.insights.domain import audit_verify as v
from server.insights.workers.audit_verifier import run_pass
from server.settings import settings
from tests.integration._resources import unique_org

L = 3600
GRACE = 600
pytestmark = pytest.mark.asyncio


@pytest.fixture(scope="module", autouse=True)
async def _ch_connected():
    from server.core.ch import get_client

    os.environ.get("LOOM_CH_HOST") or pytest.skip("LOOM_CH_HOST not set")
    ch = get_client()
    await ch.connect()
    yield
    await ch.disconnect()


@pytest.fixture(autouse=True)
def _clickhouse_authority(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(settings, "storage_authority", "clickhouse")


def _hour() -> int:
    """A window start of an hour long ago that no other case takes (not `random`'s,
    which a test plugin seeds alike for every case)."""
    return random.SystemRandom().randrange(1_100_000_000, 1_400_000_000) // L * L


def _row(org: str, at: float, i: int = 0, *, rid: str | None = None) -> dict[str, Any]:
    from server.observability.audit import audit_row

    return audit_row(
        "memory.set",
        org,
        "n",
        "a",
        {"i": i},
        request_id=rid if rid is not None else f"r{i}",
        ts=datetime.fromtimestamp(at, tz=UTC),
    )


async def _insert(rows: list[dict[str, Any]]) -> None:
    from server.core.ch import get_client

    await get_client().insert("loom.audit_log", rows)


async def _seed(through: int, **kw: Any) -> None:
    """A progress row at `through`, the checkpoint leg up to date and every requeue row
    other cases wrote merged."""
    from server.core.ch import sequential_reads
    from server.insights.store import audit as audit_repo
    from server.observability import audit

    with sequential_reads():
        requeued = await audit_repo.system_rows_since(v.REQUEUE_EVENT, None)
    p = v.Progress(
        through=through,
        checkpoints_at=time.time(),
        requeued_through=max([ts for ts, _, _ in requeued], default=time.time()),
        requeue_seen=[h for _, h, _ in requeued],
    )
    for k, val in kw.items():
        setattr(p, k, val)
    await audit.emit_strict(
        v.PROGRESS_EVENT, org="-", namespace="-", actor="t", subject=v.encode(p)
    )


async def _progress() -> v.Progress:
    from server.core.ch import sequential_reads
    from server.insights.store import audit as audit_repo

    with sequential_reads():
        subject = await audit_repo.latest_progress(v.PROGRESS_EVENT)
    assert subject is not None
    return v.decode(subject)


async def _recount(start: int) -> int:
    from server.insights.store import audit as audit_repo

    n, _ = await audit_repo.window_stats(
        datetime.fromtimestamp(start, tz=UTC).replace(tzinfo=None),
        datetime.fromtimestamp(start + L, tz=UTC).replace(tzinfo=None),
    )
    return n


def _now_after(window_end: int) -> float:
    """A clock at which every window ending at or before `window_end` is closed and the
    next one is not."""
    return window_end + GRACE + 1


async def test_every_org_is_verified_once_across_passes_past_the_budget(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.insights.workers import audit_verifier as mod

    monkeypatch.setattr(mod, "VERIFY_PAGE_ROWS", 300)
    monkeypatch.setattr(settings, "audit_verify_max_rows_per_pass", 1000)
    x = _hour()
    big_a, big_b = unique_org("avbig"), unique_org("avbig")
    rows = [_row("-", x + 1, i) for i in range(10)]
    rows += [_row(big_a, x + 2 + i % 3000, i) for i in range(1500)]
    rows += [_row(big_b, x + 5 + i % 3000, i) for i in range(1500)]
    await _insert(rows)
    await _seed(x)
    checked, behind = 0, []
    for _ in range(5):
        res = await run_pass(now=_now_after(x + L))
        checked += res.rows_checked
        behind.append(res.behind)
        if not res.behind:
            break
    assert checked == 3010
    assert behind == [True, True, True, False]
    p = await _progress()
    assert p.through == x + L and p.counts[x] == 3010 == await _recount(x)


async def test_identical_rows_across_a_page_boundary_are_each_hashed_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.insights.workers import audit_verifier as mod

    monkeypatch.setattr(mod, "VERIFY_PAGE_ROWS", 4)
    x, org = _hour(), unique_org("avdup")
    same = _row(org, x + 100, 7, rid="dup")
    await _insert([_row(org, x + 1, 1), _row(org, x + 2, 2), *[dict(same) for _ in range(5)]])
    await _seed(x)
    res = await run_pass(now=_now_after(x + L))
    assert res.rows_checked == 7 == await _recount(x)
    assert (await _progress()).counts[x] == 7


async def test_a_late_pass_walks_the_missed_windows_in_one_span() -> None:
    x, org = _hour(), unique_org("avlate")
    await _insert([_row(org, x + k * L + i, i) for k in range(3) for i in range(k + 1)])
    await _seed(x)
    res = await run_pass(now=_now_after(x + 3 * L))
    assert res.rows_checked == 6 and res.windows_closed == 3
    p = await _progress()
    assert p.through == x + 3 * L
    assert [p.counts[x + k * L] for k in range(3)] == [await _recount(x + k * L) for k in range(3)]


async def test_a_tampered_row_is_reported_for_its_org_once(ch_client: Any) -> None:
    from server.observability import audit

    x = _hour()
    org_a, org_b = unique_org("avta"), unique_org("avtb")
    await _insert([_row(org_a, x + 1, 1), _row(org_b, x + 2, 2)])
    ch_client.command(
        "ALTER TABLE loom.audit_log UPDATE subject = '{\"tampered\": true}' "
        "WHERE org = {org:String} SETTINGS mutations_sync = 2",
        parameters={"org": org_b},
    )
    await _seed(x)
    res = await run_pass(now=_now_after(x + L))
    (brk,) = [b for b in res.breaks if b["org"] in (org_a, org_b)]
    assert brk["org"] == org_b and res.new_breaks == 1
    # Verified again (a requeue): the same break is not reported twice.
    await audit.emit_strict(
        v.REQUEUE_EVENT, org="-", namespace="-", actor="t", subject={"starts": [x]}
    )
    again = await run_pass(now=_now_after(x + L))
    assert again.rows_checked == 2 and again.new_breaks == 0
    rows = ch_client.query(
        "SELECT subject FROM loom.audit_log WHERE org = '-' AND namespace = '-' "
        "AND event_type = 'audit.tamper_detected' AND position(subject, {org:String}) > 0",
        parameters={"org": org_b},
    ).result_rows
    assert len(rows) == 1


async def test_a_row_postgres_publishes_behind_the_watermark_is_hashed() -> None:
    from server.core.ch import get_client
    from server.memory.store import pg_publish

    x, org = _hour(), unique_org("avrq")
    await _insert([_row(org, x + 1, 1)])
    await _seed(x)
    await run_pass(now=_now_after(x + L))
    # A parked row retried by hand lands with its first commit's ts, long behind W: its
    # publisher queues the window.
    await pg_publish.insert_audit_rows([_row(org, x + 2, 2)], ch=get_client(), retried=True)
    res = await run_pass(now=_now_after(x + L))
    assert res.rows_checked == 2
    p = await _progress()
    assert p.pending == [] and p.counts[x] == 2
    # Merged once: the next pass has nothing to verify again.
    assert (await run_pass(now=_now_after(x + L))).rows_checked == 0


async def test_the_page_prunes_on_the_sort_key_and_reads_in_order(ch_client: Any) -> None:
    """EXPLAIN of a span page: the primary key carries the bound, a later keyset selects
    fewer granules, and the read is in key order."""
    from server.insights.store import audit as audit_repo

    x = _hour()
    prefix = f"avx-{uuid.uuid4().hex[:6]}"
    ch_client.command(
        "INSERT INTO loom.audit_log (ts, event_type, org, namespace, actor, subject, "
        "request_id, row_hash) SELECT fromUnixTimestamp64Milli(toInt64({x:Int64} * 1000 "
        "+ number % 3600000), 'UTC'), 'memory.set', concat({p:String}, '-', "
        "leftPad(toString(intDiv(number, 2000)), 3, '0')), 'n', 'a', '{}', "
        "toString(number), '' FROM numbers(120000)",
        parameters={"x": x, "p": prefix},
    )

    def explain(after: list[Any] | None) -> str:
        keyset = ""
        params: dict[str, Any] = {"a": x * 1000, "b": (x + L) * 1000}
        if after:
            keyset = f"AND ({audit_repo._KEY_BOUND}) AND {audit_repo._KEYSET}"
            params.update({"k_org": after[0], "k_ns": "n", "k_et": "memory.set", "k_ts": after[1]})
            params.update({"k_rid": "", "k_hash": ""})
        sql = (
            "SELECT * FROM loom.audit_log WHERE ts >= fromUnixTimestamp64Milli({a:Int64}, 'UTC') "
            "AND ts < fromUnixTimestamp64Milli({b:Int64}, 'UTC') "
            f"{keyset} ORDER BY org, namespace, event_type, ts, request_id, row_hash "
            "LIMIT 10000 WITH TIES"
        )
        rows = ch_client.query(f"EXPLAIN indexes = 1, actions = 1 {sql}", parameters=params)
        return "\n".join(str(r[0]) for r in rows.result_rows)

    def selected(plan: str) -> int:
        block = plan[plan.index("PrimaryKey") :]
        return int(re.search(r"Granules: (\d+)/", block).group(1))  # type: ignore[union-attr]

    first = explain(None)
    late = explain([f"{prefix}-050", x * 1000])
    assert "(org in [" in late[late.index("PrimaryKey") :]
    assert selected(late) < selected(first)
    assert "InOrder" in first


# ---- the hold, on a Postgres of its own ------------------------------------------


@pytest.fixture
async def own_pg(monkeypatch: pytest.MonkeyPatch) -> Any:
    from server.core import pg
    from tests.integration._pg_database import own_database

    async with own_database() as dsn:
        # A pool an earlier test opened on this loop still points at the shared database.
        await pg.close_pool()
        monkeypatch.setattr(settings, "pg_dsn", dsn)
        monkeypatch.setattr(settings, "storage_authority", "postgres")
        try:
            yield pg
        finally:
            await pg.close_pool()


async def _owe(
    pg: Any,
    org: str,
    seq: int,
    ts: float | None,
    *,
    lease: str = "now() + interval '1 hour'",
    fence: str = "now()",
    error: str = "",
    targets: int = 4,
) -> None:

    audit = {"migrated": True} if ts is None else _encoded(_row(org, ts, seq))
    memory_id, committed_at = uuid.uuid4(), await pg.fetchval("SELECT now()")
    await pg.execute(
        "INSERT INTO loom.memory_revisions (org, namespace, seq, user_id, memory_id, version, "
        "content_sha256, actor, source_class, row, audit) VALUES ($1, 'n', $2, '-', $3, 1, "
        "'', 'a', 'user', '{}'::jsonb, $4::jsonb)",
        org,
        seq,
        memory_id,
        audit,
    )
    # The journal row the delivery points at, which holds the audit row it sends.
    await pg.execute(
        "INSERT INTO loom.memory_journal (org, namespace, seq, committed_at, user_id, agent, "
        "session_id, memory_key, memory_id, version, content_sha256, actor, source_class, "
        "payload) VALUES ($1, 'n', $2, $3, '-', '', '', '', $4, 1, '', 'a', 'user', "
        "jsonb_build_object('row', '{}'::jsonb, 'audit', $5::jsonb))",
        org,
        seq,
        committed_at,
        memory_id,
        audit,
    )
    await pg.execute(
        "INSERT INTO loom.memory_deliveries (org, namespace, seq, targets, lease_until, "
        f"fenced_until, last_error, committed_at) VALUES ($1, 'n', $2, $3, {lease}, {fence}, "
        "$4, $5)",
        org,
        seq,
        targets,
        error,
        committed_at,
    )


def _encoded(row: dict[str, Any]) -> dict[str, Any]:
    return {k: v.isoformat() if isinstance(v, datetime) else v for k, v in row.items()}


async def test_the_hold_counts_only_rows_postgres_will_still_publish(own_pg: Any) -> None:

    from server.core import pg_lease
    from server.memory.app import pg_delivery

    pg = own_pg
    org = "o"
    x = _hour()
    assert await pg_delivery.oldest_owed_audit_ts() is None
    # Nothing that holds: a migrated revision's audit, a delivery parked long ago, a
    # settled one, a parked outbox row.
    await _owe(pg, org, 1, None)
    await _owe(pg, org, 2, x + 10, lease="'infinity'", fence="now() - interval '1 day'")
    await _owe(pg, org, 3, x + 11, targets=0)
    await pg.execute(
        "INSERT INTO loom.audit_outbox (org, namespace, row_hash, audit, due_at) "
        "VALUES ($1, 'n', 'p', $2::jsonb, 'infinity')",
        org,
        _encoded(_row(org, x + 12, 12)),
    )
    assert await pg_delivery.oldest_owed_audit_ts() is None
    # Each of these holds: an outbox row due later, a leased delivery, one held by
    # reconcile, one parked while its last send may still land.
    await pg.execute(
        "INSERT INTO loom.audit_outbox (org, namespace, row_hash, audit, due_at) "
        "VALUES ($1, 'n', 'q', $2::jsonb, now() + interval '1 hour')",
        org,
        _encoded(_row(org, x + 5 * L, 13)),
    )
    await _owe(pg, org, 4, x + 4 * L)
    await _owe(pg, org, 5, x + 3 * L, lease="'infinity'", error=pg_lease.HELD_BY_RECONCILE)
    await _owe(pg, org, 6, x + 2 * L + 7, lease="'infinity'", fence="now()")
    owed = await pg_delivery.oldest_owed_audit_ts()
    assert owed is not None and owed.timestamp() == x + 2 * L + 7


async def test_a_window_waits_for_the_row_postgres_owes(own_pg: Any) -> None:
    pg = own_pg
    x, org = _hour(), unique_org("avhold")
    row = _row(org, x + L + 5, 2)
    await _insert([_row(org, x + 1, 1)])
    await _owe(pg, org, 1, x + L + 5)
    await _seed(x)
    res = await run_pass(now=_now_after(x + 2 * L))
    assert res.rows_checked == 1 and (await _progress()).through == x + L
    # Published, then settled: the next pass closes the window with the row in it.
    await _insert([row])
    await pg.execute("UPDATE loom.memory_deliveries SET targets = 0 WHERE org = $1", org)
    res = await run_pass(now=_now_after(x + 2 * L))
    assert res.rows_checked == 1 and (await _progress()).through == x + 2 * L


async def test_status_endpoint_lists_audit_verifier(control_plane_url: str) -> None:
    import httpx

    async with httpx.AsyncClient(base_url=control_plane_url, timeout=5.0) as c:
        r = await c.get("/v1/admin/workers.status")
    assert "audit_verifier" in r.json()["workers"]
