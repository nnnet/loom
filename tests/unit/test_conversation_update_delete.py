"""Unit tests for conversation.update, the thread metadata it and conversation.create
refuse, conversation.delete's input guard and the embeddings tombstones of compaction (the
delete itself: test_conversation_delete.py).

Boundaries we stub:
  - conversation_repo.fetch_thread       (live row lookup)
  - conversation_repo.insert_thread      (update: RMT-collapsing rewrite)
"""

from __future__ import annotations

import json
from datetime import datetime
from typing import Any

import pytest
from fastapi import HTTPException


@pytest.fixture(autouse=True)
def _saved_write_leases(monkeypatch):
    from tests.unit.claims_fake import held_leases

    held_leases(monkeypatch)


# ============================================================
# conversation.update
# ============================================================


@pytest.mark.asyncio
async def test_update_title_merges_with_existing_metadata(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.knowledge.api.models_conversations import ConversationUpdateInput
    from server.knowledge.app.conversations import handle_conversation_update
    from server.knowledge.store import conversations as conversation_repo

    existing = {
        "thread_id": "t-1",
        "title": "Untitled",
        "metadata": '{"owner":"alice"}',
        "run_id": "run-7",
        "user_id": "alice",
        "agent": "reviewer",
        "created_at": datetime(2026, 5, 18, 10, 0, 0),
        "updated_at": datetime(2026, 5, 18, 10, 0, 0),
    }
    captured: dict[str, Any] = {}

    async def fake_fetch(*a, **kw):
        return existing

    async def fake_insert(row, *, ch=None):
        captured.update(row)

    monkeypatch.setattr(conversation_repo, "fetch_thread", fake_fetch)
    monkeypatch.setattr(conversation_repo, "insert_thread", fake_insert)

    out = await handle_conversation_update(
        ConversationUpdateInput(
            org="clickhouse",
            namespace="finance",
            agent="reviewer",
            thread_id="t-1",
            title="Q1 incident response",
        )
    )
    assert out.updated is True
    assert out.thread_id == "t-1"
    # Title replaced; existing metadata preserved (not overwritten because
    # the caller only passed title).
    assert captured["title"] == "Q1 incident response"
    assert captured["metadata"] == '{"owner":"alice"}'
    assert captured["run_id"] == "run-7"
    assert captured["user_id"] == "alice"
    # created_at carried over from existing.
    assert captured["created_at"] == existing["created_at"]


@pytest.mark.asyncio
async def test_update_metadata_replaces_json(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.knowledge.api.models_conversations import ConversationUpdateInput
    from server.knowledge.app.conversations import handle_conversation_update
    from server.knowledge.store import conversations as conversation_repo

    existing = {
        "thread_id": "t-1",
        "title": "Existing title",
        "metadata": '{"owner":"alice"}',
        "run_id": "-",
        "user_id": "-",
        "agent": "reviewer",
        "created_at": datetime(2026, 5, 18, 10, 0, 0),
        "updated_at": datetime(2026, 5, 18, 10, 0, 0),
    }
    captured: dict[str, Any] = {}

    async def fake_fetch(*a, **kw):
        return existing

    async def fake_insert(row, *, ch=None):
        captured.update(row)

    monkeypatch.setattr(conversation_repo, "fetch_thread", fake_fetch)
    monkeypatch.setattr(conversation_repo, "insert_thread", fake_insert)

    out = await handle_conversation_update(
        ConversationUpdateInput(
            org="clickhouse",
            namespace="finance",
            agent="reviewer",
            thread_id="t-1",
            metadata={"priority": "high"},
        )
    )
    assert out.updated is True
    # Metadata replaced; title preserved.
    assert '"priority"' in captured["metadata"]
    assert captured["title"] == "Existing title"


@pytest.mark.asyncio
async def test_update_thread_missing_returns_updated_false(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.knowledge.api.models_conversations import ConversationUpdateInput
    from server.knowledge.app.conversations import handle_conversation_update
    from server.knowledge.store import conversations as conversation_repo

    async def fake_fetch(*a, **kw):
        return None

    insert_called = {"v": False}

    async def fake_insert(row, *, ch=None):
        insert_called["v"] = True

    monkeypatch.setattr(conversation_repo, "fetch_thread", fake_fetch)
    monkeypatch.setattr(conversation_repo, "insert_thread", fake_insert)

    out = await handle_conversation_update(
        ConversationUpdateInput(
            org="clickhouse",
            namespace="finance",
            agent="reviewer",
            thread_id="ghost",
            title="x",
        )
    )
    assert out.updated is False
    # Soft-fail: don't materialize a new thread on update of missing.
    assert insert_called["v"] is False


@pytest.mark.asyncio
async def test_update_with_no_fields_raises_400() -> None:
    from server.knowledge.api.models_conversations import ConversationUpdateInput
    from server.knowledge.app.conversations import handle_conversation_update

    with pytest.raises(HTTPException) as exc:
        await handle_conversation_update(
            ConversationUpdateInput(
                org="clickhouse",
                namespace="finance",
                agent="reviewer",
                thread_id="t-1",  # nothing else set
            )
        )
    assert exc.value.status_code == 400
    assert exc.value.detail["code"] == "NO_FIELDS_PROVIDED"


_KEYS = {"org": "clickhouse", "namespace": "finance", "agent": "reviewer", "thread_id": "t-1"}
_EXISTING = {**_KEYS, "title": "", "metadata": "{}", "run_id": "-", "user_id": "-"}


def _nested(levels: int) -> dict[str, Any]:
    """Metadata whose deepest value, an empty array, is at level `levels`, the outer object
    being the first."""
    value: list[Any] = []
    for _ in range(levels - 2):
        value = [value]
    return {"x": value}


async def _write(monkeypatch: pytest.MonkeyPatch, op: str, metadata: dict[str, Any]) -> list:
    """The thread rows `op` writes with `metadata`; every read and write is stubbed."""
    from server.knowledge.api.models_conversations import (
        ConversationCreateInput,
        ConversationUpdateInput,
    )
    from server.knowledge.app import conversations
    from server.knowledge.store import conversations as conversation_repo

    written: list[dict[str, Any]] = []

    async def fake_fetch(*a, **kw):
        return _EXISTING

    async def fake_insert(row, *, ch=None):
        written.append(row)

    monkeypatch.setattr(conversation_repo, "fetch_thread", fake_fetch)
    monkeypatch.setattr(conversation_repo, "insert_thread", fake_insert)
    if op == "create":
        await conversations.handle_conversation_create(
            ConversationCreateInput(**_KEYS, metadata=metadata)
        )
    else:
        await conversations.handle_conversation_update(
            ConversationUpdateInput(**_KEYS, metadata=metadata)
        )
    return written


@pytest.mark.parametrize("op", ["create", "update"])
@pytest.mark.parametrize(
    "metadata",
    [
        {"project": "billing", "score": float("nan"), "ticket": "T-1"},
        {"limit": float("inf")},
        {"nested": [{"low": float("-inf")}]},
        {"preview": "abc\ud83d"},
        {"\ud800": 1},
        _nested(1025),
    ],
    ids=["nan", "infinity", "nested", "lone-surrogate", "surrogate-key", "too-deep"],
)
@pytest.mark.asyncio
async def test_thread_metadata_clickhouse_cannot_read_is_a_422_naming_it(
    monkeypatch: pytest.MonkeyPatch, op: str, metadata: dict[str, Any]
) -> None:
    """Fails while such metadata is stored: ClickHouse's JSON functions read none of it, and
    the titler's refusal mark would replace it whole."""
    from server.core.errors import ValidationError

    with pytest.raises(ValidationError) as refused:
        await _write(monkeypatch, op, metadata)
    assert refused.value.status_code == 422
    assert refused.value.extra["field"] == "metadata"
    # The 422 body encodes as UTF-8 JSON.
    json.dumps(refused.value.to_detail(), allow_nan=False, ensure_ascii=False).encode()


@pytest.mark.parametrize("op", ["create", "update"])
@pytest.mark.asyncio
async def test_thread_metadata_clickhouse_reads_is_stored(
    monkeypatch: pytest.MonkeyPatch, op: str
) -> None:
    # The deepest metadata ClickHouse reads: a value at level 1024.
    deep = _nested(1023)
    metadata = {"emoji": "\U0001f600", "tiny": 1e-300, "big": 10**30, "none": None, "deep": deep}
    [row] = await _write(monkeypatch, op, metadata)
    assert json.loads(row["metadata"]) == metadata


# ============================================================
# conversation.delete
# ============================================================


@pytest.mark.asyncio
async def test_delete_confirm_mismatch_raises_400() -> None:
    from server.knowledge.api.models_conversations import ConversationDeleteInput
    from server.knowledge.app.conversations import handle_conversation_delete

    with pytest.raises(HTTPException) as exc:
        await handle_conversation_delete(
            ConversationDeleteInput(
                org="clickhouse",
                namespace="finance",
                agent="reviewer",
                thread_id="t-1",
                confirm_thread_id="t-2",  # mismatch
            )
        )
    assert exc.value.status_code == 400
    assert exc.value.detail["code"] == "CONFIRM_THREAD_ID_MISMATCH"


# ============================================================
# Op registration
# ============================================================


@pytest.mark.asyncio
async def test_update_op_registered_with_writer_role() -> None:
    from server.knowledge.api.ops_conversations import OPERATIONS
    from server.operations.base import Role

    op = next(o for o in OPERATIONS if o.name == "conversation.update")
    assert op.required_role == Role.WRITER
    assert op.idempotent is True
    assert op.audit is False


@pytest.mark.asyncio
async def test_delete_op_registered_with_writer_role_and_audit() -> None:
    """A writer may call it (the handler admits admins and the session's own writers),
    and audit=True puts each delete in loom.audit_log under the hash chain."""
    from server.knowledge.api.ops_conversations import OPERATIONS
    from server.operations.base import Role

    op = next(o for o in OPERATIONS if o.name == "conversation.delete")
    assert op.required_role == Role.WRITER
    assert op.audit is True


@pytest.mark.asyncio
async def test_named_turns_are_tombstoned_in_byte_bounded_slices() -> None:
    """Compaction binds its msg_ids a byte-bounded slice at a time (`chunks`), so
    long ids cannot push one statement past the server's form-field cap, and every id
    is still named."""
    from server.knowledge.store import conversations as repo

    ids = [f"{i:04d}" + "x" * 508 for i in range(300)]  # 512-character ids
    executed: list[tuple[str, dict[str, Any]]] = []

    class _CH:
        async def query_all(self, sql: str, params: dict[str, Any] | None = None):
            return []

        async def execute(self, sql: str, params: dict[str, Any] | None = None, **kw: Any):
            executed.append((sql, params or {}))

    await repo.tombstone_embeddings(
        "o", "n", "a", "t", msg_ids=ids, when=datetime(2026, 9, 1, 12, 0, 0), ch=_CH()
    )
    slices = [p["ids"] for sql, p in executed if "AS tombstoned_at" in sql]
    assert len(slices) > 1
    assert sum(slices, []) == ids
    # Each one binds well under the server's 128 KiB form-field cap.
    assert all(len(str(part).encode()) < 128 << 10 for part in slices)


@pytest.mark.asyncio
async def test_the_tombstone_reads_with_sequential_consistency() -> None:
    """The rows a tombstone copies and its re-read come from sequential reads: a lagging
    replica must not miss a turn appended just before the compaction."""
    from server.core.ch import query_settings
    from server.knowledge.store import conversations as repo

    seen: list[bool] = []

    class _CH:
        async def query_all(self, sql: str, params: dict[str, Any] | None = None):
            seen.append(query_settings().get("select_sequential_consistency") == 1)
            return []

        async def execute(self, sql: str, params: dict[str, Any] | None = None, **kw: Any):
            # The settings the client attaches to the statement it sends.
            seen.append(query_settings().get("select_sequential_consistency") == 1)

    await repo.tombstone_embeddings(
        "o", "n", "a", "t", msg_ids=["m1"], when=datetime(2026, 9, 1, 12, 0, 0), ch=_CH()
    )
    # The reconcile and its re-read.
    assert len(seen) == 2 and all(seen)


@pytest.mark.asyncio
async def test_a_reconcile_that_never_settles_fails_instead_of_looping() -> None:
    """A re-read that keeps finding unheld rows stops after a fixed number of rounds and
    answers OVERLOADED, which the client retries."""
    from server.core.errors import OverloadedError
    from server.knowledge.store import conversations as repo

    class _CH:
        rounds = 0

        async def query_all(self, sql: str, params: dict[str, Any] | None = None):
            return [{"1": 1}]

        async def execute(self, sql: str, params: dict[str, Any] | None = None, **kw: Any):
            _CH.rounds += 1

    with pytest.raises(OverloadedError, match="kept changing"):
        await repo.tombstone_embeddings(
            "o", "n", "a", "t", msg_ids=["m1"], when=datetime(2026, 9, 1, 12, 0, 0), ch=_CH()
        )
    assert _CH.rounds == repo._RECONCILE_ROUNDS
