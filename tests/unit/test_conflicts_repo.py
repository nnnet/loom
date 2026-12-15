"""Unit tests for server/memory/store/conflicts.py."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime
from typing import Any

import pytest

from server.core import ch_params
from server.identity.domain.read_scope import WHOLE_NAMESPACE, ReadFilters
from server.memory.store.conflicts import (
    allowlist_exists,
    allowlist_insert,
    allowlist_list,
    allowlist_remove,
    count_conflict_backlog,
    ids_in_scope,
    list_conflicted,
    lookup_target,
    mark_active_by_ids,
    settle,
)


class StubCH:
    def __init__(self) -> None:
        self.query_one_calls: list[tuple[str, dict[str, Any]]] = []
        self.query_one_returns: list[dict[str, Any] | None] = []
        self.query_all_calls: list[tuple[str, dict[str, Any]]] = []
        self.query_all_returns: list[list[dict[str, Any]]] = []
        self.execute_calls: list[tuple[str, dict[str, Any]]] = []
        self.insert_calls: list[tuple[str, list[dict[str, Any]], dict[str, Any]]] = []

    async def query_one(self, sql, params=None):
        self.query_one_calls.append((sql, params or {}))
        return self.query_one_returns.pop(0) if self.query_one_returns else None

    async def query_all(self, sql, params=None):
        self.query_all_calls.append((sql, params or {}))
        return self.query_all_returns.pop(0) if self.query_all_returns else []

    async def execute(self, sql, params=None):
        self.execute_calls.append((sql, params or {}))

    async def insert(self, table, rows, settings=None):
        self.insert_calls.append((table, rows, settings or {}))


@pytest.mark.asyncio
async def test_conflict_backlog_counts_rows_by_mark_and_provenance() -> None:
    ch = StubCH()
    ch.query_all_returns.append(
        [
            {"judgement": "pending_judgement", "provenance": "plugin_captured", "n": 2},
            {"judgement": "resolver_judged", "provenance": "caller_written", "n": 1},
            {"judgement": "cosine_only", "provenance": "unknown", "n": 3},
        ]
    )

    out = await count_conflict_backlog("o", "n", scope=WHOLE_NAMESPACE, ch=ch)

    assert out["pending_judgement"] == {"plugin_captured": 2, "caller_written": 0, "unknown": 0}
    assert out["resolver_judged"] == {"plugin_captured": 0, "caller_written": 1, "unknown": 0}
    assert out["cosine_only"] == {"plugin_captured": 0, "caller_written": 0, "unknown": 3}
    sql, params = ch.query_all_calls[0]
    assert "FROM loom.memory FINAL" in sql
    assert "FROM loom.memory_embeddings FINAL" in sql
    assert "argMax(tuple(conflict_checked_at), version).1" in sql
    assert "ifNull(e.matched, 0) = 0, 'pending_judgement'" in sql
    assert "USING (org, namespace, agent, user_id, session_id, memory_key, content_sha256)" in sql
    assert "GROUP BY judgement, provenance" in sql
    assert "toUnixTimestamp(e.conflict_checked_at) = 2" in sql
    assert "e.conflict_checked_at > toDateTime(2, 'UTC'), 'pending_judgement'" in sql
    assert "source_trace" not in sql
    assert "m.capture_origin IN ('claude-code', 'codex')" in sql
    assert "capture_sha256 = content_sha256, capture_origin, ''" in sql
    assert "AS provenance" in sql
    assert "m.source_class = 'asserted' AND startsWith(m.actor, 'human:')" in sql
    # The vector side reads the conflicted rows' keys alone, not the namespace.
    assert "AND (agent, user_id, session_id, memory_key) IN (" in sql
    assert params == {"org": "o", "ns": "n"}


@pytest.mark.asyncio
async def test_conflict_backlog_applies_narrow_read_scope() -> None:
    from server.identity.domain.read_scope import ReadFilters

    ch = StubCH()
    await count_conflict_backlog(
        "o", "n", scope=ReadFilters(scope="own_session", user_id="u1", session_id="s1"), ch=ch
    )
    sql, params = ch.query_all_calls[0]
    assert "user_id = {scope_uid:String} AND session_id = {scope_sid:String}" in sql
    assert params == {"org": "o", "ns": "n", "scope_uid": "u1", "scope_sid": "s1"}


@pytest.mark.asyncio
async def test_list_conflicted_filters_and_paginates() -> None:
    ch = StubCH()
    ch.query_all_returns.append([])
    await list_conflicted(
        "clickhouse", "ns", before_version=1000, limit=50, ch=ch, scope=WHOLE_NAMESPACE
    )
    sql, params = ch.query_all_calls[0]
    assert "status = 'conflicted'" in sql
    assert "tombstoned_at IS NULL" in sql
    assert "version < {bv:UInt64}" in sql
    assert "ORDER BY version DESC" in sql
    assert params["bv"] == 1000
    assert params["limit"] == 50


@pytest.mark.asyncio
async def test_ids_in_scope_reads_more_ids_than_one_parameter_carries() -> None:
    """A page's contradicting ids have no cap, and ClickHouse refuses a parameter past
    its field limit: every statement binds a slice that fits, under the same scope, and
    the answer is the visible ids of all of them."""
    ids = [str(uuid.UUID(int=i)) for i in range(2000)]
    assert not ch_params.fits(ids)
    inside = set(ids[::2])

    class _Scoped(StubCH):
        async def query_all(self, sql, params=None):
            await super().query_all(sql, params)
            return [{"mid": i} for i in params["ids"] if i in inside]

    ch = _Scoped()
    scope = ReadFilters(scope="own_user", user_id="u", session_id=None)
    # Given twice and out of order: each id is bound once.
    assert await ids_in_scope(ch, "o", "ns", [*reversed(ids), *ids], scope) == inside
    sent = [params["ids"] for _, params in ch.query_all_calls]
    assert len(sent) > 1 and all(ch_params.fits(part) for part in sent)
    assert [i for part in sent for i in part] == ids
    assert all("u" in params.values() for _, params in ch.query_all_calls)
    assert len({sql for sql, _ in ch.query_all_calls}) == 1


@pytest.mark.asyncio
async def test_ids_in_scope_of_no_id_sends_no_statement() -> None:
    ch = StubCH()
    scope = ReadFilters(scope="own_user", user_id="u", session_id=None)
    assert await ids_in_scope(ch, "o", "ns", [], scope) == set()
    assert ch.query_all_calls == []


@pytest.mark.asyncio
async def test_lookup_target_returns_none_when_missing() -> None:
    ch = StubCH()
    ch.query_one_returns.append(None)
    out = await lookup_target("clickhouse", "ns", "11111111-2222-3333-4444-555555555555", ch=ch)
    assert out is None
    sql, _ = ch.query_one_calls[0]
    assert "tombstoned_at IS NULL" in sql


@pytest.mark.asyncio
async def test_settle_empty_input_short_circuits() -> None:
    """Defensive: an empty IN list would tombstone every row in the
    table. Empty input must NOT touch CH."""
    ch = StubCH()
    wrote = await settle(
        "clickhouse",
        namespace="ns",
        retire=[],
        activate=[],
        audit_note="note",
        when=datetime(2026, 5, 17, tzinfo=UTC),
        ch=ch,
    )
    assert wrote is None and ch.execute_calls == []


@pytest.mark.asyncio
@pytest.mark.parametrize("change", ["none", "winner", "peer", "missing", "unguarded"])
@pytest.mark.parametrize("activate_both", [False, True])
async def test_activation_settlement_guards_reviewed_heads(
    monkeypatch: pytest.MonkeyPatch, change: str, activate_both: bool
) -> None:
    from server.memory.store import lifecycle
    from server.memory.store.rows import MemoryRow, identity_key

    now = datetime(2026, 5, 17, tzinfo=UTC)
    heads = {
        mid: MemoryRow(
            memory_id=mid,
            org="o",
            namespace="n",
            agent="a",
            user_id="-",
            session_id="-",
            memory_key=mid,
            memory_type="semantic",
            value={"text": mid},
            confidence=1.0,
            version=1,
            pinned=False,
            created_at=now,
            expires_at=None,
            status="conflicted",
            content_sha256=mid,
            conflict_with=[other],
        )
        for mid, other in (("winner", "peer"), ("peer", "winner"))
    }
    expected = {mid: head.content_sha256 for mid, head in heads.items()}
    if change in ("winner", "peer"):
        heads[change] = heads[change].model_copy(update={"content_sha256": "newer", "version": 2})
    if change == "missing":
        del heads["peer"]
    before = heads.copy()
    written: list[str] = []

    async def read(_org, _ns, ids, **_kwargs):
        return {mid: heads[mid] for mid in ids if mid in heads}

    async def commit(rows, sources, *, ch, exact, guard_heads):
        assert exact
        assert guard_heads == (
            {} if change == "unguarded" else {identity_key(row): row for row in before.values()}
        )
        for row, source in zip(rows, sources, strict=True):
            written.append(source.memory_id)
            heads[source.memory_id] = source.model_copy(
                update={"status": row["status"], "conflict_with": row["conflict_with"]}
            )

    async def mirror(*args, **kwargs):
        pass

    monkeypatch.setattr(lifecycle, "heads_by_ids", read)
    monkeypatch.setattr(lifecycle, "insert_versions_over_heads", commit)
    monkeypatch.setattr(lifecycle, "mirror_status_to_embeddings", mirror)
    ids = ["winner", "peer"] if activate_both else ["winner"]
    result = await settle(
        "o",
        namespace="n",
        retire=[],
        activate=ids,
        audit_note="allow",
        when=now,
        expected_sha256=None if change == "unguarded" else expected,
        ch=StubCH(),
    )

    if change in ("none", "unguarded"):
        assert result == [] and written == ids
        assert all(heads[mid].status == "active" for mid in ids)
        if not activate_both:
            assert heads["peer"] == before["peer"]
    else:
        assert result is None and written == []
        assert heads == before


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("trace", "written"),
    [
        ("old", "old | resolve:contract:reason:by"),
        # A live row an older build restored keeps memory.delete_version's marker; the
        # resolution's tombstone does not carry it.
        ("memory.delete_version:42", "resolve:contract:reason:by"),
    ],
)
async def test_settle_writes_rmt_versions(
    monkeypatch: pytest.MonkeyPatch, trace: str, written: str
) -> None:
    from server.memory import store as memory_repo
    from server.memory.store import lifecycle

    ch = StubCH()
    captured: dict[str, Any] = {}

    async def fake_write_versions_by_ids(
        org, memory_ids, update, *, ch=None, namespace=None, skip=None, strong=False, **flags
    ):
        captured["flags"] = flags
        row = memory_repo.MemoryRow(
            memory_id=memory_ids[0],  # a row of the side that is tombstoned
            org=org,
            namespace="ns",
            agent="agent",
            user_id="-",
            session_id="-",
            memory_key="k",
            memory_type="semantic",
            value="value",
            confidence=1.0,
            version=1,
            pinned=False,
            created_at=datetime(2026, 5, 17),
            updated_at=datetime(2026, 5, 17),
            expires_at=None,
            source_trace=trace,
        )
        captured["org"] = org
        captured["ids"] = memory_ids
        captured["update"] = update(row)
        return len(memory_ids)

    monkeypatch.setattr(lifecycle, "write_versions_by_ids", fake_write_versions_by_ids)
    await settle(
        "clickhouse",
        namespace="ns",
        retire=["id-1", "id-2"],
        activate=["id-3"],
        audit_note="resolve:contract:reason:by",
        when=datetime(2026, 5, 17, tzinfo=UTC),
        ch=ch,
    )
    assert captured["org"] == "clickhouse"
    # Both sides in one write, whole and over the heads it read.
    assert captured["ids"] == ["id-1", "id-2", "id-3"]
    assert captured["flags"] == {"exact": True, "whole": True, "guard_sha256": None}
    assert captured["update"]["status"] == "tombstoned"
    assert captured["update"]["source_trace"] == written


@pytest.mark.asyncio
async def test_mark_active_by_ids_empty_input_skips_ch() -> None:
    ch = StubCH()
    await mark_active_by_ids("clickhouse", [], namespace="ns", ch=ch)
    assert ch.execute_calls == []


@pytest.mark.asyncio
async def test_allowlist_list_orders_by_recency() -> None:
    ch = StubCH()
    ch.query_all_returns.append([])
    await allowlist_list("clickhouse", "ns", limit=25, ch=ch)
    sql, params = ch.query_all_calls[0]
    assert "ORDER BY allowed_at DESC" in sql
    assert "tombstoned_at IS NULL" in sql
    assert params["lim"] == 25


@pytest.mark.asyncio
async def test_allowlist_exists_returns_true_when_row_present() -> None:
    ch = StubCH()
    ch.query_one_returns.append({"1": 1})
    assert await allowlist_exists("clickhouse", "ns", "a", "b", ch=ch) is True
    ch.query_one_returns.append(None)
    assert await allowlist_exists("clickhouse", "ns", "a", "b", ch=ch) is False


@pytest.mark.asyncio
async def test_allowlist_insert_skips_empty() -> None:
    ch = StubCH()
    await allowlist_insert([], ch=ch)
    assert ch.insert_calls == []


@pytest.mark.asyncio
async def test_allowlist_remove_emits_soft_delete_mutation() -> None:
    ch = StubCH()
    await allowlist_remove(
        "clickhouse",
        "ns",
        "a",
        "b",
        "unallow:x",
        datetime(2026, 5, 17, tzinfo=UTC),
        ch=ch,
    )
    sql, params = ch.execute_calls[0]
    assert "ALTER TABLE loom.conflict_allowlist" in sql
    assert "tombstoned_at = {ts:DateTime}" in sql
    assert "reason = concat(reason, ' | ', {note:String})" in sql
    assert params["a"] == "a"
    assert params["note"] == "unallow:x"
