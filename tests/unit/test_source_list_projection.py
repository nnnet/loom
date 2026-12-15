"""A list projection reads bounded fields from exactly one admitted live version."""

from __future__ import annotations

import base64
from datetime import UTC, datetime
from unittest.mock import AsyncMock

import pytest

from server.core.seal import SEALED
from server.knowledge.domain.sealed_documents import CONTENT_BYTES, LISTED, seal_document
from server.knowledge.store import source_documents as store
from server.knowledge.store.pg_documents import keep_text
from tests.unit.ch_fake import RecordingCH


@pytest.fixture
def world(monkeypatch):
    row = {
        "org": "acme",
        "namespace": "acl-" + "1" * 24,
        "source_uri": "gdrive:file#11111111-1111-4111-8111-111111111111",
        "version": 11,
        "revision": 0,
        "title": "Title",
        "description": "Description",
        "tags": ["kind:notes"],
        "ingested_at": datetime(2025, 1, 1, tzinfo=UTC),
        "superseded_at": None,
        "blob_path": "",
        "blob_size": 0,
        "blob_content_type": "",
        "original_filename": "",
        "content_preview": "Preview",
    }
    monkeypatch.setattr(store.pg, "enabled", lambda: False)
    ch = RecordingCH().on("FROM loom.documents FINAL", [row])
    ch.install(monkeypatch, "server.knowledge.store.source_documents")
    return row, ch


async def test_clickhouse_projection_uses_materialized_preview_at_exact_identity(world):
    row, ch = world
    result = await store.list_projection("acme", row["namespace"], row["source_uri"], 11, 0)
    assert result == row
    statement = ch.calls[-1]
    assert statement.params == {
        "org": "acme",
        "ns": row["namespace"],
        "uri": row["source_uri"],
        "version": 11,
        "revision": 0,
    }
    assert "version = {version:UInt64}" in statement.sql
    assert "revision = {revision:UInt64}" in statement.sql
    assert "superseded_at IS NULL LIMIT 1" in statement.sql
    selected = statement.sql.split(" FROM ")[0]
    assert "content_preview" in selected
    assert "substring(content" not in selected and ", content," not in selected
    # What `text_owner` reads, as an ordinary list row reads it.
    assert "actor, toString(format) AS format, ingestion_id" in selected
    assert "JSONExtractString(metadata, 'source_name') AS source_name" in selected


async def test_missing_clickhouse_projection_never_fetches_full_content(world, monkeypatch):
    row, _ch = world
    ch = RecordingCH().on("FROM loom.documents FINAL", [])
    ch.install(monkeypatch, "server.knowledge.store.source_documents")
    assert await store.list_projection("acme", row["namespace"], row["source_uri"], 11, 0) is None
    assert len(ch.calls) == 1


# A text, one cut inside a two-byte character at the preview's 220 bytes, and one with a NUL,
# which Postgres stores in base64 (`pg_documents.keep_text`).
@pytest.mark.parametrize("text", ["Preview", "é" * 109 + "aé", "a\x00b"])
async def test_postgres_lists_the_sealed_preview_and_preserves_other_fields(
    world, monkeypatch, text
):
    row, ch = world
    monkeypatch.setattr(store.pg, "enabled", lambda: True)
    saved = {k: v for k, v in row.items() if k != "content_preview"}
    saved["ingested_at"] = row["ingested_at"].isoformat()
    saved["title"] = {"$loom_base64": base64.b64encode(b"a\x00b").decode()}
    saved["content"] = keep_text(text)
    key = bytes(32)
    # What the statement reads: the plain fields and the preview sealed apart, not the text.
    listed = {
        k: v for k, v in seal_document(saved, key).items() if k not in (SEALED, CONTENT_BYTES)
    }
    fetch = AsyncMock(return_value={"row": listed, "content_key": key})
    monkeypatch.setattr(store.pg, "fetchrow", fetch)
    result = await store.list_projection("acme", row["namespace"], row["source_uri"], 11, 0)
    assert result["content_preview"] == text.encode()[:220].decode("utf-8", "replace")
    assert result["title"] == "a\x00b" and result["ingested_at"] == row["ingested_at"]
    assert result["description"] == "Description" and "content" not in result
    assert LISTED not in result
    sql, *args = fetch.await_args.args
    assert args == ["acme", row["namespace"], row["source_uri"], "11", 0, "0"]
    assert "NOT h.deleted" in sql and "h.row ->> 'version' = $4" in sql
    assert "h.revision = $5" in sql and "h.row ->> 'revision' = $6" in sql
    assert "h.row FROM" not in sql and "SELECT h.row," not in sql
    # The preview and description come sealed apart, opened with the key read beside them.
    assert f"'{LISTED}', h.row -> '{LISTED}'" in sql and f"h.row -> '{SEALED}'" not in sql
    assert "'content'" not in sql and "'description'" not in sql
    assert not ch.calls


async def test_missing_postgres_head_never_falls_back_to_clickhouse(world, monkeypatch):
    row, ch = world
    monkeypatch.setattr(store.pg, "enabled", lambda: True)
    monkeypatch.setattr(store.pg, "fetchrow", AsyncMock(return_value=None))
    assert await store.list_projection("acme", row["namespace"], row["source_uri"], 11, 0) is None
    assert not ch.calls
