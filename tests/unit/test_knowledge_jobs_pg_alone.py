"""Under the Postgres authority every ingestion job is Postgres's: the originals sweep and a
user erasure take the open jobs' originals from Postgres alone, so an ended job whose last
state did not reach ClickHouse (its row there left `processing`) holds no original, and
`knowledge.inspect` counts such a job as one ClickHouse is behind on. Under the ClickHouse
authority the readers keep their statements. The statements run on clickhouse-local against
the real tables."""

from __future__ import annotations

import asyncio
from typing import Any

import pytest

from server.core import pg
from server.erasure.store import steps_memory
from server.knowledge.app import ingest_jobs
from server.knowledge.store import blobs, ingestions, pg_jobs
from tests.unit.ch_fake import RecordingCH
from tests.unit.clickhouse_local import CLICKHOUSE, ddl, run

OLD = "now64(3) - INTERVAL 2 DAY"
SHA = "b" * 64
JOB = "00000000-0000-0000-0000-000000000001"
# Bob's job read alice's original and ended in Postgres; its last state did not reach
# ClickHouse, whose row still reads `processing`.
SETUP = [
    ddl("document_blobs"),
    ddl("documents"),
    ddl("blob_uploads"),
    ddl("knowledge_uploads"),
    ddl("knowledge_ingestions"),
    "INSERT INTO loom.document_blobs (org, namespace, sha256, size, created_at) "
    f"VALUES ('o', 'ns', '{SHA}', 3, {OLD})",
    "INSERT INTO loom.blob_uploads (org, namespace, sha256, user_id, created_at) "
    f"VALUES ('o', 'ns', '{SHA}', 'alice', {OLD})",
    "INSERT INTO loom.knowledge_ingestions (org, namespace, ingestion_id, source_uri, "
    "upload_id, sha256, state, user_id, created_at, updated_at, next_attempt_at, version) "
    f"VALUES ('o', 'ns', '{JOB}', 'files/a.md', '{JOB}', '{SHA}', 'processing', 'bob', "
    "now64(3) - 600, now64(3) - 500, now64(3) - 500, 1)",
]


class _Local:
    async def query_all(self, sql: str, params: dict[str, Any] | None = None, **_: Any) -> Any:
        return run(SETUP, sql, params)


def _go(coro: Any) -> Any:
    return asyncio.run(coro)


def test_the_clickhouse_authority_keeps_its_job_reads(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(pg, "enabled", lambda: False)
    ch = RecordingCH(strict=False)
    _go(blobs.needed("o", "ns", [SHA], ch=ch))
    _go(blobs.unreferenced("o", "ns", 60, 10, ch=ch))
    for call in ch.calls:
        assert ingestions.HELD_SQL in call.sql
    assert "FROM loom.knowledge_ingestions FINAL" in ingestions.HELD_SQL
    assert steps_memory._users_own_originals() == steps_memory._USERS_OWN_ORIGINALS
    assert "loom.knowledge_ingestions" in steps_memory._USERS_OWN_ORIGINALS


def test_under_postgres_no_originals_reader_reads_clickhouse_s_jobs(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(pg, "enabled", lambda: True)

    async def none(*_: Any) -> set[str]:
        return set()

    monkeypatch.setattr(blobs, "owed_originals", none)
    monkeypatch.setattr(blobs, "uploads_holding", none)
    ch = RecordingCH(strict=False)
    _go(blobs.needed("o", "ns", [SHA], ch=ch))
    _go(blobs.unreferenced("o", "ns", 60, 10, ch=ch))
    assert len(ch.calls) == 2
    for call in ch.calls:
        assert "knowledge_ingestions" not in call.sql
        assert "knowledge_uploads" not in call.sql
    assert "knowledge_ingestions" not in steps_memory._users_own_originals()


@pytest.mark.skipif(CLICKHOUSE is None, reason="clickhouse binary not installed")
def test_under_postgres_the_sweep_takes_an_original_only_an_ended_job_s_stale_row_names(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Postgres holds no open job of it and no live document names it: the sweep takes
    it. Under the ClickHouse authority the open row holds it."""
    monkeypatch.setattr(pg, "enabled", lambda: False)
    assert _go(blobs.unreferenced("o", "ns", 60, 10, ch=_Local())) == []
    assert _go(blobs.needed("o", "ns", [SHA], ch=_Local())) == {SHA}
    monkeypatch.setattr(pg, "enabled", lambda: True)

    async def none(*_: Any) -> set[str]:
        return set()

    monkeypatch.setattr(blobs, "owed_originals", none)  # the job ended in Postgres
    monkeypatch.setattr(blobs, "uploads_holding", none)
    assert _go(blobs.unreferenced("o", "ns", 60, 10, ch=_Local())) == [SHA]
    assert _go(blobs.needed("o", "ns", [SHA], ch=_Local())) == set()


@pytest.mark.skipif(CLICKHOUSE is None, reason="clickhouse binary not installed")
def test_under_postgres_a_user_erasure_takes_an_original_another_s_ended_job_read(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Alice's original, which bob's ended job read: under the ClickHouse authority his
    row's `processing` keeps it from her erasure; under Postgres, where his job ended, it is
    hers alone to erase."""
    params = {"org": "o", "uid": "alice"}
    monkeypatch.setattr(pg, "enabled", lambda: False)
    assert run(SETUP, steps_memory._users_own_originals(), params) == []
    monkeypatch.setattr(pg, "enabled", lambda: True)
    assert run(SETUP, steps_memory._users_own_originals(), params) == [
        {"namespace": "ns", "sha": SHA}
    ]

    async def fetch(sql: str, *args: Any) -> list[dict[str, str]]:
        return []  # no open job, delivery or upload of another writer names it

    monkeypatch.setattr(pg, "fetch", fetch)
    ch = _Local()
    assert _go(steps_memory._still_own("o", "alice", [("ns", SHA)], ch)) == [("ns", SHA)]  # type: ignore[arg-type]


def test_under_postgres_inspect_counts_an_ended_job_clickhouse_is_behind_on(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def held(org: str, ns: str, limit: int) -> tuple[dict[str, int], bool]:
        return {JOB: 5}, False  # ended at version 5

    async def projected(org: str, ns: str, ids: list[str]) -> dict[str, int]:
        return {JOB: 3}  # still processing there

    monkeypatch.setattr(pg_jobs, "versions", held)
    monkeypatch.setattr(ingestions, "versions", projected)
    assert _go(ingest_jobs.unprojected("o", "ns")) == (1, False)


def test_the_open_jobs_with_a_cancel_are_read_from_postgres_alone(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    asked: list[int] = []

    async def cancelled_open(org: str, ns: str, limit: int) -> tuple[list[str], bool]:
        asked.append(limit)
        return [JOB], True

    monkeypatch.setattr(pg_jobs, "cancelled_open", cancelled_open)
    monkeypatch.setattr(pg, "enabled", lambda: False)
    assert _go(ingest_jobs.pending_cancels("o", "ns")) == ([], False)
    assert asked == []
    monkeypatch.setattr(pg, "enabled", lambda: True)
    assert _go(ingest_jobs.pending_cancels("o", "ns")) == ([JOB], True)
    assert asked == [ingest_jobs.UNPROJECTED_PAGE]
