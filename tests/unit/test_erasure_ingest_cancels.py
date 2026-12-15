"""A user erasure's ingestion step on clickhouse-local: the user's rows go, and a
cancel the user asked for on another writer's open job still cancels it."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from server.core.ch import sequential_reads_active
from server.erasure.store import steps_memory
from server.knowledge.store import ingestions
from tests.unit.clickhouse_local import CLICKHOUSE, KeptCH, ddl, run

pytestmark = pytest.mark.skipif(CLICKHOUSE is None, reason="clickhouse binary not installed")

_TABLES = (
    "knowledge_uploads",
    "knowledge_ingestions",
    "knowledge_ingest_cancels",
    "datasets",
    "dataset_rows",
)
OTHERS_OPEN, OTHERS_DONE, OWN_OPEN, AGENTS_OPEN = (
    f"00000000-0000-0000-0000-00000000000{n}" for n in (1, 2, 3, 4)
)
# a day ago: inside the 30-day TTL, and not the column's now64(3) default, so the
# comparison below shows the copy keeping it
ASKED = (datetime.now(UTC) - timedelta(days=1)).strftime("%Y-%m-%d %H:%M:%S.123")


class _LocalCH(KeptCH):
    """KeptCH whose mutations run to the end before execute returns, and which records
    whether the cancel copy ran under sequential reads."""

    copied_sequentially: bool | None = None

    async def query_all(self, sql, params=None):
        if "system.mutations" in sql:  # execute ran each mutation to the end
            return [{"mutation_id": "m", "is_done": 1, "parts_to_do": 0, "latest_fail_reason": ""}]
        return await super().query_all(sql, params)

    async def execute(self, sql, params=None, *, settings=None):
        if sql == steps_memory._KEEP_OTHERS_CANCELS:
            self.copied_sequentially = sequential_reads_active()
        await super().execute(sql.replace("mutations_sync = 0", "mutations_sync = 2"), params)


def _job(job_id: str, user_id: str, state: str) -> dict[str, Any]:
    return {
        "org": "o",
        "namespace": "ns",
        "ingestion_id": job_id,
        "source_uri": f"files/{job_id[-1]}.md",
        "upload_id": job_id,
        "sha256": "a" * 64,
        "state": state,
        "user_id": user_id,
        "version": 1,
    }


def _cancel(job_id: str) -> dict[str, Any]:
    return {
        "org": "o",
        "namespace": "ns",
        "ingestion_id": job_id,
        "agent": "bot",
        "user_id": "alice",
        "session_id": "s",
        "actor": "user:alice",
        "requested_at": ASKED,
    }


def test_a_cancel_on_another_writers_open_job_outlives_its_canceller(tmp_path) -> None:
    ch = _LocalCH(tmp_path, *(ddl(t) for t in _TABLES))
    jobs = [_job(OTHERS_OPEN, "bob", "pending"), _job(OTHERS_DONE, "bob", "cancelled")]
    jobs += [_job(OWN_OPEN, "alice", "processing"), _job(AGENTS_OPEN, "-", "processing")]
    cancels = [_cancel(j) for j in (OTHERS_OPEN, OTHERS_DONE, OWN_OPEN, AGENTS_OPEN)]
    asyncio.run(ch.insert("loom.knowledge_ingestions", jobs))
    asyncio.run(ch.insert("loom.knowledge_ingest_cancels", cancels))

    asyncio.run(steps_memory.delete_ingestions_by_user("o", "alice", ch=ch))

    def cancelled(job_id: str) -> bool:
        return asyncio.run(ingestions.cancel_requested("o", "ns", job_id, ch=ch))

    assert ch.copied_sequentially  # a replica behind would copy nothing
    assert cancelled(OTHERS_OPEN) and cancelled(AGENTS_OPEN)
    assert not cancelled(OTHERS_DONE) and not cancelled(OWN_OPEN)
    left = run(
        [], "SELECT * FROM loom.knowledge_ingest_cancels ORDER BY ingestion_id", path=tmp_path
    )
    anonymous = {"org": "o", "namespace": "ns", "agent": "-", "user_id": "-", "session_id": "-"}
    assert left == [
        {**anonymous, "ingestion_id": job, "actor": "", "requested_at": ASKED}
        for job in (OTHERS_OPEN, AGENTS_OPEN)
    ]
    assert run(
        [],
        "SELECT ingestion_id FROM loom.knowledge_ingestions ORDER BY ingestion_id",
        path=tmp_path,
    ) == [
        {"ingestion_id": OTHERS_OPEN},
        {"ingestion_id": OTHERS_DONE},
        {"ingestion_id": AGENTS_OPEN},
    ]


def test_under_postgres_the_step_copies_no_cancel_and_deletes_the_user_s(
    tmp_path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Under the Postgres authority a cancel is the job's `cancel_requested_at`, which names
    no one, and nothing reads this table: the step copies none of the user's cancels and
    deletes them all."""
    from server.core import pg

    monkeypatch.setattr(pg, "enabled", lambda: True)
    ch = _LocalCH(tmp_path, *(ddl(t) for t in _TABLES))
    asyncio.run(ch.insert("loom.knowledge_ingestions", [_job(OTHERS_OPEN, "bob", "pending")]))
    asyncio.run(ch.insert("loom.knowledge_ingest_cancels", [_cancel(OTHERS_OPEN)]))

    asyncio.run(steps_memory.delete_ingestions_by_user("o", "alice", ch=ch))

    assert ch.copied_sequentially is None  # the copy was not sent
    assert run([], "SELECT * FROM loom.knowledge_ingest_cancels", path=tmp_path) == []
