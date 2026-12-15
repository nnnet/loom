"""The publish loop on a Postgres database of its own beside the test ClickHouse, with a
head table and a projection of the test's own: rows a job names reach the projection at
their versions, the orgs of a pass are claimed in a few statements whatever their number,
a round over more than 100 partitions goes in blocks the server takes, a ClickHouse outage
delays the jobs and fails none, a round an erasure's fence cut short still completes its
other jobs, and the retention sweep keeps a failed job."""

from __future__ import annotations

import os
import time
from collections.abc import AsyncIterator, Iterator, Sequence
from typing import Any
from uuid import uuid4

import pytest

from server.core import ch, ch_errors, jobs, pg
from server.core.errors import BackendUnavailableError
from server.erasure.store import steps_pg
from server.settings import settings
from server.workers import pg_publish_jobs as loop
from tests.integration._pg_database import own_database
from tests.integration._resources import unique_org

pytestmark = pytest.mark.asyncio

KIND = "test.publish"
_HEADS = """
CREATE TABLE loom.test_heads (
    org text COLLATE "C" NOT NULL,
    id bigint GENERATED ALWAYS AS IDENTITY,
    namespace text COLLATE "C" NOT NULL,
    name text NOT NULL,
    version bigint NOT NULL,
    PRIMARY KEY (org, id)
)
"""
_ROWS = """
SELECT h.org, h.id, h.namespace, h.name, h.version
FROM unnest($1::text[], $2::bigint[]) AS k(org, id)
JOIN loom.test_heads h ON h.org = k.org AND h.id = k.id
"""


@pytest.fixture(autouse=True)
def _needs_clickhouse() -> None:
    os.environ.get("LOOM_CH_HOST") or pytest.skip("LOOM_CH_HOST not set")


def _create_projection(ch_client: Any, partition_by: str = "") -> str:
    """A ReplacingMergeTree projection of the test heads."""
    table = f"loom.test_publish_{uuid4().hex[:10]}"
    ch_client.command(
        f"CREATE TABLE {table} (org String, id UInt64, namespace String, name String, "
        f"version UInt64) ENGINE = ReplacingMergeTree(version) {partition_by} ORDER BY (org, id)"
    )
    return table


@pytest.fixture
def projection(ch_client: Any) -> Iterator[str]:
    """An unpartitioned projection, dropped afterwards."""
    table = _create_projection(ch_client)
    try:
        yield table
    finally:
        ch_client.command(f"DROP TABLE IF EXISTS {table} SYNC")


@pytest.fixture
async def stores(monkeypatch: pytest.MonkeyPatch, projection: str) -> AsyncIterator[str]:
    async with own_database() as dsn:
        monkeypatch.setattr(settings, "pg_dsn", dsn)
        monkeypatch.setattr(settings, "storage_authority", "postgres")
        monkeypatch.setattr(loop, "_partitions", {})
        monkeypatch.setattr(loop, "_after", {})
        await pg.execute(_HEADS)
        client = ch.get_client()
        await client.connect()
        try:
            yield dsn
        finally:
            await client.disconnect()
            await pg.close_pool()


async def _rows(batch: Sequence[jobs.Job], page: int) -> AsyncIterator[list[dict[str, Any]]]:
    keys = sorted({(job.org, int(i)) for job in batch for i in job.payload.get("ids", [])})
    for start in range(0, len(keys), page):
        part = keys[start : start + page]
        async with pg.durable_transaction() as conn:
            rows = await conn.fetch(_ROWS, [org for org, _ in part], [i for _, i in part])
        yield [dict(r) for r in rows]


def _publisher(table: str) -> loop.Publisher:
    return loop.Publisher(KIND, table, _rows)


async def _write(org: str, namespace: str, n: int, *, enqueue: bool = True) -> list[int]:
    """`n` head rows of the namespace, with a job naming them unless `enqueue` is False;
    returns their ids."""
    rows = await pg.fetch(
        "INSERT INTO loom.test_heads (org, namespace, name, version) "
        "SELECT $1, $2, 'name ' || s, 1 FROM generate_series(1, $3::int) s RETURNING id",
        org,
        namespace,
        n,
    )
    ids = [r["id"] for r in rows]
    if enqueue:
        await jobs.enqueue(org, KIND, {"ids": ids}, namespace=namespace)
    return ids


async def _publish(publishers: Sequence[loop.Publisher]) -> loop.PublishRun:
    return await loop.run(publishers, until=loop.budget_end())


async def _heads(orgs: Sequence[str]) -> dict[tuple[str, int], tuple[Any, ...]]:
    rows = await pg.fetch(
        "SELECT org, id, namespace, name, version FROM loom.test_heads WHERE org = ANY($1::text[])",
        list(orgs),
    )
    return {(r[0], r[1]): tuple(r[2:]) for r in rows}


def _projection(ch_client: Any, table: str, orgs: Sequence[str]) -> dict[tuple[str, int], Any]:
    rows = ch_client.query(
        f"SELECT org, id, namespace, name, version FROM {table} FINAL "
        "WHERE org IN {orgs:Array(String)}",
        parameters={"orgs": list(orgs)},
    ).result_rows
    return {(r[0], r[1]): tuple(r[2:]) for r in rows}


async def test_a_pass_publishes_every_orgs_rows_in_a_few_claim_statements(
    stores: str, projection: str, ch_client: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    orgs = [unique_org("publish") for _ in range(200)]
    for org in orgs:
        await _write(org, "ns", 2)
    statements: list[int] = []
    fetch = pg.fetch

    async def counted(sql: str, *args: Any) -> Any:
        rows = await fetch(sql, *args)
        if sql in (jobs._SPREAD_FIRST, jobs._SPREAD_NEXT):
            statements.append(sum(r["id"] is not None for r in rows))
        return rows

    monkeypatch.setattr(pg, "fetch", counted)
    run = await _publish([_publisher(projection)])
    assert (run.claimed, run.completed, run.retried) == (200, 200, 0)
    # The first statement takes every org's job; the rest find none due.
    assert statements[0] == 200 and len(statements) <= 5 and sum(statements) == 200
    heads = await _heads(orgs)
    assert len(heads) == 400 and _projection(ch_client, projection, orgs) == heads
    assert await pg.fetchval("SELECT count(*) FROM loom.jobs WHERE state <> 'done'") == 0


async def test_a_later_version_wins_and_a_deleted_row_sends_nothing(
    stores: str, projection: str, ch_client: Any
) -> None:
    org = unique_org("publish")
    first, second = await _write(org, "ns", 2)
    publisher = _publisher(projection)
    await _publish([publisher])
    await pg.execute(
        "UPDATE loom.test_heads SET name = 'moved', version = 2 WHERE org = $1 AND id = $2",
        org,
        first,
    )
    await pg.execute("DELETE FROM loom.test_heads WHERE org = $1 AND id = $2", org, second)
    await jobs.enqueue(org, KIND, {"ids": [first, second]}, namespace="ns")
    assert (await _publish([publisher])).completed == 1
    sent = _projection(ch_client, projection, [org])
    assert sent[org, first] == ("ns", "moved", 2)
    # The deleted row's projection row stays as sent: removing it is its writer's step.
    assert sent[org, second] == ("ns", "name 2", 1)


async def test_a_round_over_more_than_100_partitions_goes_in_blocks_the_server_takes(
    stores: str, ch_client: Any
) -> None:
    """ClickHouse prints a key of several columns as a tuple; a round of 150 orgs' rows
    under it goes in blocks of at most 100 partitions, where one insert would be refused
    (Code 252, too many partitions for a single insert block)."""
    table = _create_projection(ch_client, "PARTITION BY (org, namespace)")
    try:
        key = ch_client.query(
            "SELECT partition_key FROM system.tables WHERE database = 'loom' AND name = {t:String}",
            parameters={"t": table.split(".", 1)[1]},
        ).result_rows
        assert key == [("(org, namespace)",)]
        orgs = [unique_org("publish") for _ in range(150)]
        for org in orgs:
            await _write(org, "ns", 1)
        run = await _publish([_publisher(table)])
        assert (run.completed, run.retried) == (150, 0)
        assert _projection(ch_client, table, orgs) == await _heads(orgs)
    finally:
        ch_client.command(f"DROP TABLE IF EXISTS {table} SYNC")


async def test_a_clickhouse_outage_delays_the_jobs_and_fails_none(
    stores: str, projection: str, ch_client: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    org = unique_org("publish")
    for namespace in ("a", "b", "c"):
        await _write(org, namespace, 3)
    insert = loop._insert

    async def down(publisher: loop.Publisher, rows: list[dict[str, Any]]) -> None:
        raise BackendUnavailableError("ClickHouse does not answer")

    async def no_answer() -> bool:
        return False

    monkeypatch.setattr(loop, "_insert", down)
    monkeypatch.setattr(ch_errors, "clickhouse_answers", no_answer)
    publisher = _publisher(projection)
    for _ in range(12):  # longer than ten retry delays
        run = await _publish([publisher])
        assert (run.claimed, run.completed, run.retried) == (3, 0, 3)
        due_in = await pg.fetchval(
            "SELECT min(extract(epoch FROM lease_until - now())) FROM loom.jobs "
            "WHERE state = 'ready'"
        )
        assert due_in <= settings.pg_delivery_interval_seconds
        await pg.execute("UPDATE loom.jobs SET lease_until = now() WHERE state = 'ready'")
    monkeypatch.setattr(loop, "_insert", insert)
    run = await _publish([publisher])
    assert (run.completed, run.retried) == (3, 0)
    states = await pg.fetch("SELECT state, attempts FROM loom.jobs")
    assert [(r["state"], r["attempts"]) for r in states] == [("done", 13)] * 3
    assert _projection(ch_client, projection, [org]) == await _heads([org])


async def test_a_round_of_500_jobs_is_one_insert(
    stores: str, projection: str, ch_client: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The size of a full round: 500 jobs of 8 rows each. The time it takes is printed for
    the record (`pytest -s`)."""
    orgs = [unique_org("publish") for _ in range(50)]
    for org in orgs:
        for n in range(10):
            await _write(org, f"ns{n}", 8)
    inserts: list[int] = []
    insert = loop._insert

    async def counted(publisher: loop.Publisher, rows: list[dict[str, Any]]) -> None:
        inserts.append(len(rows))
        await insert(publisher, rows)

    monkeypatch.setattr(loop, "_insert", counted)
    started = time.monotonic()
    run = await _publish([_publisher(projection)])
    seconds = time.monotonic() - started
    assert run.completed == 500 and inserts == [4000]
    assert len(_projection(ch_client, projection, orgs)) == 4000
    print(f"500 jobs, 4000 rows, no partition key: {seconds:.3f} s")


async def test_a_round_an_erasure_fenced_completes_its_other_jobs(
    stores: str, projection: str, ch_client: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    org = unique_org("publish")
    await _write(org, "gone", 3)
    await _write(org, "kept", 1)
    waited: list[list[float]] = []

    async def wait_out(leases: list[float]) -> None:
        waited.append(leases)

    monkeypatch.setattr(pg, "wait_out", wait_out)

    async def rows_then_erase(
        batch: Sequence[jobs.Job], page: int
    ) -> AsyncIterator[list[dict[str, Any]]]:
        # The run read its rows; the erasure's jobs step runs before it sends them.
        async for rows in _rows(batch, page):
            await steps_pg.delete_pg_cell_jobs_by_namespace(org, ["gone"])
            yield rows

    run = await _publish([loop.Publisher(KIND, projection, rows_then_erase)])
    # The fenced job is left; the round completes the other.
    assert (run.claimed, run.completed) == (2, 1)
    # The erasure waited out the run that held the fenced job.
    assert len(waited) == 1 and len(waited[0]) == 1 and waited[0][0] > 0
    assert await pg.fetch("SELECT state FROM loom.jobs WHERE namespace = 'gone'") == []
    assert await pg.fetchval("SELECT state FROM loom.jobs WHERE namespace = 'kept'") == "done"


async def test_the_retention_sweep_keeps_a_failed_publish_job(stores: str) -> None:
    org = unique_org("publish")
    for namespace in ("done", "cancelled", "failed"):
        await jobs.enqueue(org, KIND, {"ids": []}, namespace=namespace)
    _, batch = await jobs.claim_spread(KIND, limit=3, lease_s=60)
    by_ns = {j.namespace: j for j in batch}
    await jobs.complete(by_ns["done"])
    assert await jobs.cancel(org, by_ns["cancelled"].id)
    await jobs.fail(by_ns["failed"], "for good")
    # Every run's lease and the insert bound past.
    await pg.execute("UPDATE loom.jobs SET lease_until = now() - interval '1 hour'")
    assert await jobs.sweep(KIND, 0, limit=10, states=("done", "cancelled")) == 2
    left = await pg.fetch("SELECT namespace FROM loom.jobs")
    assert [r["namespace"] for r in left] == ["failed"]
