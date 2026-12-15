"""Knowledge uploads under the Postgres authority (`loom.knowledge_uploads`,
server/knowledge/store/pg_uploads.py), on a database of the test's own (LOOM_PG_DSN): an
upload reads back with every field; the originals sweep and another user's erasure keep
what an unexpired upload holds and nothing else; the knowledge erasure step deletes a
namespace's or a user's uploads, which the residue census and the in-use check count; the
retention sweep deletes an upload 7 days past its expiry; and the first boot's step copies
the unexpired ClickHouse uploads page by page, keeping a row Postgres holds already."""

from __future__ import annotations

import uuid
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from server.core import mode_steps, pg
from server.erasure.domain.scopes import Unfinished
from server.erasure.store import steps_memory, steps_pg
from server.knowledge.app import uploads_boot
from server.knowledge.store import ingestions, pg_uploads
from server.settings import settings
from tests.integration._pg_database import own_database

pytestmark = pytest.mark.asyncio


@pytest.fixture
async def dsn(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[str]:
    async with own_database() as target:
        monkeypatch.setattr(settings, "pg_dsn", target)
        monkeypatch.setattr(settings, "storage_authority", "postgres")
        try:
            yield target
        finally:
            await pg.close_pool()


def _upload(**fields: Any) -> dict[str, Any]:
    """An upload as the route builds it, unexpired for an hour."""
    now = datetime.now(UTC).replace(tzinfo=None)
    return {
        "org": "o",
        "namespace": "docs",
        "upload_id": str(uuid.uuid4()),
        "sha256": "a" * 64,
        "size": 12,
        "filename": "notes.md",
        "content_type": "text/markdown",
        "format": "markdown",
        "agent": "ingester",
        "user_id": "alice",
        "session_id": "s1",
        "actor": "user:alice",
        "source_class": "user",
        "created_at": now,
        "expires_at": now + timedelta(hours=1),
        **fields,
    }


async def _upload_ids() -> list[str]:
    rows = await pg.fetch("SELECT upload_id FROM loom.knowledge_uploads ORDER BY upload_id")
    return [str(r["upload_id"]) for r in rows]


async def test_an_upload_reads_back_with_every_field(dsn: str) -> None:
    row = _upload()
    await pg_uploads.insert(row)

    got = await pg_uploads.get("o", "docs", row["upload_id"])

    # What knowledge.ingest reads, as ingestions.get_upload answers it.
    unread = ("org", "namespace", "session_id", "source_class")
    assert got == {k: v for k, v in row.items() if k not in unread}
    stored = await pg.fetchrow("SELECT * FROM loom.knowledge_uploads")
    assert {**dict(stored), "upload_id": str(stored["upload_id"])} == {
        **row,
        "created_at": row["created_at"].replace(tzinfo=UTC),
        "expires_at": row["expires_at"].replace(tzinfo=UTC),
    }
    assert await pg_uploads.get("o", "other", row["upload_id"]) is None
    assert await pg_uploads.get("o\x00", "docs", row["upload_id"]) is None


async def test_the_sweep_keeps_what_the_namespace_s_unexpired_uploads_hold(dsn: str) -> None:
    past = datetime.now(UTC).replace(tzinfo=None) - timedelta(minutes=1)
    await pg_uploads.insert(_upload(sha256="a" * 64))
    await pg_uploads.insert(_upload(sha256="b" * 64, expires_at=past))
    await pg_uploads.insert(_upload(sha256="c" * 64, namespace="elsewhere"))

    held = await pg_uploads.held_among("o", "docs", ["a" * 64, "b" * 64, "c" * 64, "d" * 64])

    assert held == {"a" * 64}
    assert await pg_uploads.held_among("o", "docs", []) == set()
    assert await pg_uploads.held_among("o2", "docs", ["a" * 64]) == set()


async def test_a_user_erasure_keeps_an_original_another_user_s_unexpired_upload_holds(
    dsn: str,
) -> None:
    past = datetime.now(UTC).replace(tzinfo=None) - timedelta(minutes=1)
    await pg_uploads.insert(_upload(sha256="a" * 64, user_id="bob"))
    await pg_uploads.insert(_upload(sha256="b" * 64, user_id="bob", expires_at=past))
    await pg_uploads.insert(_upload(sha256="c" * 64, user_id="alice"))
    await pg_uploads.insert(_upload(sha256="d" * 64, user_id="bob", namespace="elsewhere"))
    pairs = [("docs", "a" * 64), ("docs", "b" * 64), ("docs", "c" * 64), ("docs", "d" * 64)]

    owed = await steps_memory._others_owed_originals("o", "alice", pairs)

    assert owed == {("docs", "a" * 64)}
    # A user Postgres cannot store holds no row: every upload is another's.
    assert await steps_memory._others_owed_originals("o", "al\x00ice", pairs) == {
        ("docs", "a" * 64),
        ("docs", "c" * 64),
    }


async def _no_documents(*_: Any, **__: Any) -> AsyncIterator[list[tuple[str, str]]]:
    return
    yield  # an async generator of no page


async def test_the_knowledge_step_deletes_a_namespace_s_uploads_and_the_census_counts_them(
    dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(steps_pg, "documents_in_clickhouse", _no_documents)
    await pg_uploads.insert(_upload())
    kept = _upload(namespace="elsewhere")
    await pg_uploads.insert(kept)

    assert await steps_pg.pg_holds_namespace("o", "docs")
    assert (await steps_pg.pg_residue("o", "namespace", "docs"))["pg:loom.knowledge_uploads"] == 1
    assert await steps_pg.delete_pg_knowledge_by_namespace("o", "docs") == 1

    assert not await steps_pg.pg_holds_namespace("o", "docs")
    assert (await steps_pg.pg_residue("o", "namespace", "docs"))["pg:loom.knowledge_uploads"] == 0
    assert await _upload_ids() == [kept["upload_id"]]


async def test_the_knowledge_step_deletes_a_user_s_uploads_alone(
    dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(steps_pg, "documents_in_clickhouse", _no_documents)
    await pg_uploads.insert(_upload(user_id="alice"))
    await pg_uploads.insert(_upload(user_id="alice", namespace="elsewhere"))
    kept = _upload(user_id="bob")
    await pg_uploads.insert(kept)

    assert (await steps_pg.pg_residue("o", "user", "alice"))["pg:loom.knowledge_uploads"] == 2
    assert await steps_pg.delete_pg_knowledge_by_user("o", "alice") == 2

    assert (await steps_pg.pg_residue("o", "user", "alice"))["pg:loom.knowledge_uploads"] == 0
    assert await _upload_ids() == [kept["upload_id"]]


async def test_the_retention_sweep_deletes_an_upload_7_days_past_its_expiry(dsn: str) -> None:
    now = datetime.now(UTC).replace(tzinfo=None)
    gone = _upload(expires_at=now - timedelta(days=8))
    young = _upload(expires_at=now - timedelta(days=6))
    live = _upload()
    for row in (gone, young, live):
        await pg_uploads.insert(row)

    assert 86_000 < await pg_uploads.expired_age() < 87_000
    count, latest = await pg_uploads.expire(100)

    assert count == 1
    assert latest == gone["expires_at"].replace(tzinfo=UTC)
    assert sorted(await _upload_ids()) == sorted([young["upload_id"], live["upload_id"]])
    assert await pg_uploads.expired_age() == 0
    assert await pg_uploads.expire(100) == (0, None)


async def test_the_first_boot_copies_the_unexpired_uploads_once_page_by_page(
    dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The step's pages against a ClickHouse table of five uploads, two a page: each
    cursor is JSON Postgres stores, a row Postgres holds already stays as it is, a row
    of an unfinished erasure is left out, and the clear runs once."""
    rows = sorted(
        (_upload(namespace=ns) for ns in ("a", "b", "c", "d", "e")),
        key=lambda r: (r["org"], r["namespace"], r["upload_id"]),
    )
    held = {**rows[1], "filename": "kept.md"}
    await pg_uploads.insert(held)
    clears: list[bool] = []

    async def unexpired(after: Any, limit: int, *, ch: Any) -> list[dict[str, Any]]:
        start = (
            0
            if after is None
            else next(
                i
                for i, r in enumerate(rows)
                if (r["org"], r["namespace"], r["upload_id"]) > tuple(after)
            )
        )
        return rows[start : start + limit]

    async def clear(*, ch: Any) -> None:
        clears.append(True)

    monkeypatch.setattr(ingestions, "unexpired_uploads", unexpired)
    monkeypatch.setattr(ingestions, "clear_uploads", clear)
    monkeypatch.setattr(uploads_boot, "_PAGE", 2)
    left_out = Unfinished(namespaces=frozenset({("o", "c")}))
    step = uploads_boot.mode_step(None, left_out)

    copied = await mode_steps.run_once("queue_carried:knowledge_uploads", step.page, step.clear)
    again = await mode_steps.run_once("queue_carried:knowledge_uploads", step.page, step.clear)

    assert (copied, again, clears) == (3, 0, [True])
    expected = [r["upload_id"] for r in rows if r["namespace"] != "c"]
    assert sorted(await _upload_ids()) == sorted(expected)
    assert (await pg_uploads.get("o", "b", held["upload_id"]) or {})["filename"] == "kept.md"
    assert await mode_steps.open_steps(["queue_carried:knowledge_uploads"]) == []
