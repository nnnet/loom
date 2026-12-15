"""Deferred extraction for memory.set_from_messages.

- `defer=true` persists the request and returns `deferred` + `queue_id`
  without touching the extractor; a queue insert failure is a 503, never a
  silent 200.
- The stored payload rebuilds the exact input with `defer` forced off, so the
  worker replays the unchanged inline path.
- Every queue-row transition mirrors every column (ReplacingMergeTree
  contract), claims carry a lease, and failures back off to `pending` until
  `max_attempts` parks the row `failed`.
- `pending_extraction` on search/ask is cached per scope and fail-quiet.

CH-free: the CH client is a stub.
"""

from __future__ import annotations

import asyncio
import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import httpx
import pytest
from fastapi import HTTPException

from server.core.errors import ModelCallDeferred, ModelCallRefused, ProviderUnavailableError
from server.identity.domain.read_scope import WHOLE_NAMESPACE, ReadFilters, replayed_read_scope
from server.llm.gateway import GatewayUnavailable
from server.llm.identity import IdentityUnread
from server.memory.api.models_bulk import MemorySetFromMessagesInput, _Message
from server.memory.app import extraction_queue as q
from server.memory.app import extraction_queue as queue
from server.memory.app import pending_disclosure
from server.memory.workers import extraction_queue as worker
from server.observability import cost_accumulator, degradations
from server.observability.budget import budget_snapshot
from server.workers.status import get_registry
from tests.unit.clickhouse_local import CLICKHOUSE, KeptCH, ddl
from tests.unit.principals import principal


class StubCH:
    def __init__(self) -> None:
        self.inserts: list[tuple[str, list[dict[str, Any]], dict[str, Any]]] = []
        self.query_all_returns: list[list[dict[str, Any]]] = []
        self.query_one_returns: list[dict[str, Any] | None] = []
        self.query_all_calls: list[tuple[str, dict[str, Any]]] = []
        self.query_one_calls: list[tuple[str, dict[str, Any]]] = []

    async def insert(self, table, rows, settings=None):
        self.inserts.append((table, rows, settings or {}))

    async def query_all(self, sql, params=None):
        self.query_all_calls.append((sql, params or {}))
        if "memory_refusals" in sql:
            return []
        if params and "source_version" in params:
            # Transition tests supply a stored source; missing and changed sources have dedicated cases.
            return [{"found": 1}]
        return self.query_all_returns.pop(0) if self.query_all_returns else []

    async def query_one(self, sql, params=None):
        self.query_one_calls.append((sql, params or {}))
        return self.query_one_returns.pop(0) if self.query_one_returns else None


def _input(**kw: Any) -> MemorySetFromMessagesInput:
    base: dict[str, Any] = dict(
        org="o",
        namespace="n",
        agent="a",
        user_id="u1",
        messages=[
            _Message(role="user", content="I moved to Lisbon last week"),
            _Message(role="assistant", content="Noted — Lisbon."),
        ],
        observation_date="2026-09-12",
        extraction_instructions="keep places",
        extra_tags=["from_test"],
    )
    base.update(kw)
    return MemorySetFromMessagesInput(**base)


@pytest.fixture(autouse=True)
def _fresh_state():
    pending_disclosure.reset_cache()
    get_registry().reset()
    yield
    pending_disclosure.reset_cache()
    get_registry().reset()


# ---------------------------------------------------------------- payload


def test_payload_excludes_defer_and_rebuild_forces_inline() -> None:
    payload, n_msgs, chars = q.payload_for(_input(defer=True), scope=WHOLE_NAMESPACE)
    data = json.loads(payload)
    assert "defer" not in data
    assert n_msgs == 2
    assert chars == len("I moved to Lisbon last week") + len("Noted — Lisbon.")

    rebuilt = queue.rebuild_input({"payload": payload})
    assert rebuilt.defer is False
    assert rebuilt.observation_date == "2026-09-12"
    assert rebuilt.extraction_instructions == "keep places"
    assert rebuilt.extra_tags == ["from_test"]
    assert [m.content for m in rebuilt.messages] == [
        "I moved to Lisbon last week",
        "Noted — Lisbon.",
    ]
    assert rebuilt.user_id == "u1"


# ---------------------------------------------------------------- enqueue


@pytest.mark.asyncio
async def test_enqueue_writes_one_full_pending_row() -> None:
    ch = StubCH()
    qid = await q.enqueue(_input(defer=True), scope=WHOLE_NAMESPACE, ch=ch)
    assert len(qid) == 32
    assert len(ch.inserts) == 1
    table, rows, settings = ch.inserts[0]
    assert table == q.TABLE
    assert settings["async_insert"] == 0
    row = rows[0]
    assert tuple(row.keys()) == q.COLUMNS
    assert row["status"] == q.STATUS_PENDING
    assert row["queue_id"] == qid
    assert row["message_count"] == 2
    assert row["attempts"] == 0
    assert row["user_id"] == "u1" and row["session_id"] == "-"


# ---------------------------------------------------------------- handler


@pytest.mark.asyncio
@pytest.mark.usefixtures("no_blacklisted_values")
async def test_handler_defer_short_circuits_before_extraction(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import server.memory.app.extract.handler as mx

    async def _enqueue(input, *, scope, rule_agent="", ch=None):
        assert input.defer is True
        return "abc123"

    async def _boom(*a, **k):
        raise AssertionError("extraction must not run on the defer path")

    monkeypatch.setattr(q, "enqueue", _enqueue)
    monkeypatch.setattr(mx, "_write_source_evidence", _boom)

    out = await mx.handle_memory_set_from_messages(_input(defer=True))
    assert out.deferred is True
    assert out.queue_id == "abc123"
    assert out.written == []
    assert out.tokens_in == 0


@pytest.mark.asyncio
@pytest.mark.usefixtures("no_blacklisted_values")
async def test_handler_defer_enqueue_failure_is_503(monkeypatch: pytest.MonkeyPatch) -> None:
    import server.memory.app.extract.handler as mx

    async def _enqueue(input, *, scope, rule_agent="", ch=None):
        raise RuntimeError("ch down")

    monkeypatch.setattr(q, "enqueue", _enqueue)
    with pytest.raises(HTTPException) as ei:
        await mx.handle_memory_set_from_messages(_input(defer=True))
    assert ei.value.status_code == 503
    assert ei.value.detail["code"] == "EXTRACTION_QUEUE_UNAVAILABLE"


def test_defer_defaults_off() -> None:
    assert _input().defer is False


# ---------------------------------------------------------------- read scope


def _pinned_auth(user: str, read_scope: str = "") -> Any:
    from server.auth.jwt import AuthInfo

    return AuthInfo(
        subject="sa:bot",
        org="o",
        namespaces=("n",),
        roles=("writer",),
        is_service_account=True,
        read_user_id=user,
        read_scope=read_scope,
    )


def _in_context(auth: Any, fn: Any) -> Any:
    """Run `fn()` with `auth` bound and its scope resolved, as the transport does."""
    import contextvars

    from server.auth.context import set_current_auth
    from server.identity.domain.read_scope import (
        bind_request_read_filters,
        resolve_read_filters,
    )

    def go() -> Any:
        set_current_auth(auth)
        bind_request_read_filters(
            auth, resolve_read_filters(requested=None, user_id=None, session_id=None, auth=auth)
        )
        return fn()

    return contextvars.Context().run(go)


def test_payload_stores_the_requests_read_scope() -> None:
    payload, _, _ = q.payload_for(
        _input(), scope=ReadFilters(scope="own_user", user_id="u1", session_id=None)
    )
    assert json.loads(payload)[q.READ_SCOPE_KEY] == {
        "scope": "own_user",
        "user_id": "u1",
        "session_id": None,
    }
    assert q.READ_SCOPE_KEY not in queue.rebuild_input({"payload": payload}).model_dump()


@pytest.mark.asyncio
@pytest.mark.parametrize("legacy", [False, True])
async def test_replay_runs_under_the_stored_scope_and_unbinds_after(
    monkeypatch: pytest.MonkeyPatch,
    legacy: bool,
) -> None:
    import server.memory.app.extract.handler as mx
    from server.identity.app.request_scope import request_scope
    from server.llm import customer
    from server.memory.api.models_bulk import MemorySetFromMessagesOutput
    from server.memory.app.provenance import writer_actor

    seen: list[Any] = []
    before = customer.attribution()

    async def _handler(input, *, rule_agent, replayed):
        # A replay has no token: it never settles capture review again.
        assert replayed is True
        seen.append((request_scope(), customer.attribution(), writer_actor(), rule_agent))
        return MemorySetFromMessagesOutput()

    monkeypatch.setattr(mx, "handle_memory_set_from_messages", _handler)
    payload, _, _ = q.payload_for(
        _input(),
        scope=ReadFilters(scope="own_user", user_id="u1", session_id=None),
        enqueued_by="process:sa:trust:writer",
        rule_agent="writer",
    )
    if legacy:
        data = json.loads(payload)
        data.pop(q.READ_SCOPE_KEY)
        data.pop(q.RULE_AGENT_KEY)
        payload = json.dumps(data)
    await queue.replay_row({"org": "o", "namespace": "n", "user_id": "u1", "payload": payload})
    scope, attribution, actor, rule_agent = seen[0]
    assert scope == (
        WHOLE_NAMESPACE if legacy else ReadFilters(scope="own_user", user_id="u1", session_id=None)
    )
    assert attribution == customer.Attribution("o", "n", "sa:trust:writer", "u1")
    assert actor == "process:sa:trust:writer"
    assert rule_agent == ("" if legacy else "writer")
    assert request_scope().narrowed is False, "the next replay starts unbound"
    assert customer.attribution() == before


@pytest.mark.asyncio
async def test_a_deferred_write_replays_under_its_tokens_capture_origin(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import server.memory.app.extract.handler as mx
    from server.auth.context import current_auth_var
    from server.memory.api.models_bulk import MemorySetFromMessagesOutput
    from server.memory.app.provenance import capture_origin

    token = current_auth_var.set(principal(subject="sa:cc", capture_origin="claude-code"))
    try:
        payload, _, _ = q.payload_for(_input(), scope=WHOLE_NAMESPACE)
    finally:
        current_auth_var.reset(token)
    assert json.loads(payload)[q.CAPTURE_ORIGIN_KEY] == "claude-code"
    assert q.CAPTURE_ORIGIN_KEY not in queue.rebuild_input({"payload": payload}).model_dump()
    seen: list[str] = []

    async def _handler(input, *, rule_agent, replayed):
        seen.append(capture_origin())
        return MemorySetFromMessagesOutput()

    monkeypatch.setattr(mx, "handle_memory_set_from_messages", _handler)
    await queue.replay_row({"org": "o", "namespace": "n", "user_id": "-", "payload": payload})
    plain, _, _ = q.payload_for(_input(), scope=WHOLE_NAMESPACE)
    await queue.replay_row({"org": "o", "namespace": "n", "user_id": "-", "payload": plain})
    assert seen == ["claude-code", ""]
    assert capture_origin() == "", "the next write outside the replay carries none"


def test_a_payload_queued_before_scopes_were_stored_replays_namespace_wide() -> None:
    payload, _, _ = q.payload_for(_input(), scope=WHOLE_NAMESPACE)
    data = json.loads(payload)
    data.pop(q.READ_SCOPE_KEY)
    assert replayed_read_scope(data.get(q.READ_SCOPE_KEY)).narrowed is False


@pytest.mark.parametrize(
    "stored",
    [
        {"scope": "own_user", "user_id": None, "session_id": None},
        {"scope": "own_session", "user_id": "u1", "session_id": None},
        {"scope": "everyone", "user_id": "u1", "session_id": None},
        {"scope": "refused", "user_id": "u1", "session_id": None},
        ["own_user", "u1"],
    ],
)
async def test_an_incomplete_stored_scope_fails_the_row(stored: Any) -> None:
    payload = json.dumps(
        {**json.loads(q.payload_for(_input(), scope=WHOLE_NAMESPACE)[0]), q.READ_SCOPE_KEY: stored}
    )
    with pytest.raises(ValueError):
        await queue.replay_row({"payload": payload})


def test_defer_with_a_scope_that_does_not_resolve_is_refused_not_queued(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import asyncio

    import server.memory.app.extract.handler as mx
    from server.core.errors import IdentityIncompleteError

    async def _enqueue(input, *, scope, rule_agent="", ch=None):
        raise AssertionError("nothing is queued")

    monkeypatch.setattr(q, "enqueue", _enqueue)
    unpinned_own_user = _pinned_auth("", read_scope="own_user")
    with pytest.raises(IdentityIncompleteError):
        _in_context(
            unpinned_own_user,
            lambda: asyncio.run(mx.handle_memory_set_from_messages(_input(defer=True))),
        )


# ---------------------------------------------------------------- lifecycle


def _stored_row(**kw: Any) -> dict[str, Any]:
    payload, n, chars = q.payload_for(_input(), scope=WHOLE_NAMESPACE)
    row = {
        "org": "o",
        "namespace": "n",
        "agent": "a",
        "user_id": "u1",
        "session_id": "-",
        "queue_id": "q1",
        "payload": payload,
        "message_count": n,
        "content_chars": chars,
        "status": q.STATUS_PENDING,
        "attempts": 0,
        "lease_until": datetime(1970, 1, 1, tzinfo=UTC),
        "last_error": "",
        "written": 0,
        "enqueued_at": datetime(2026, 9, 12, 7, 0, tzinfo=UTC),
        "updated_at": datetime(2026, 9, 12, 7, 0, tzinfo=UTC),
        "version": 1,
        "enqueued_by": "",
    }
    row.update(kw)
    return row


@pytest.mark.asyncio
async def test_claim_mirrors_every_column_and_leases() -> None:
    ch = StubCH()
    ch.query_all_returns = [[_stored_row()]]
    before = datetime.now(UTC)
    claimed = await q.claim_batch(limit=5, lease_seconds=600, ch=ch, exclude_orgs=())
    assert len(claimed) == 1
    row = claimed[0]
    assert tuple(row.keys()) == q.COLUMNS
    assert row["status"] == q.STATUS_RUNNING
    assert row["lease_until"] > before
    assert row["payload"] == _stored_row()["payload"]
    assert row["enqueued_at"] == _stored_row()["enqueued_at"]
    assert row["version"] > 1
    # Reclaim predicate: pending OR lease-expired running, oldest first.
    sql, params = ch.query_all_calls[0]
    assert "lease_until < now64(3)" in sql
    assert "ORDER BY enqueued_at ASC" in sql
    assert params["lim"] == 5
    assert ch.inserts[0][0] == q.TABLE and ch.inserts[0][1] == claimed


@pytest.mark.asyncio
async def test_claim_empty_queue_writes_nothing() -> None:
    ch = StubCH()
    assert await q.claim_batch(limit=5, lease_seconds=1, ch=ch, exclude_orgs=()) == []
    assert ch.inserts == []


@pytest.mark.asyncio
async def test_error_backs_off_then_parks_failed() -> None:
    ch = StubCH()
    row = _stored_row(status=q.STATUS_RUNNING)
    st = await q.mark_error(row, error="ExtractionError: boom", max_attempts=3, ch=ch)
    assert st == q.STATUS_PENDING
    written = ch.inserts[-1][1][0]
    assert written["attempts"] == 1
    assert written["last_error"].startswith("ExtractionError")
    assert tuple(written.keys()) == q.COLUMNS

    row2 = _stored_row(status=q.STATUS_RUNNING, attempts=2)
    st = await q.mark_error(row2, error="x", max_attempts=3, ch=ch)
    assert st == q.STATUS_FAILED
    assert ch.inserts[-1][1][0]["attempts"] == 3


@pytest.mark.asyncio
async def test_done_records_written_count() -> None:
    ch = StubCH()
    await q.mark_done(_stored_row(status=q.STATUS_RUNNING), written=7, ch=ch)
    written = ch.inserts[-1][1][0]
    assert written["status"] == q.STATUS_DONE
    assert written["written"] == 7
    assert tuple(written.keys()) == q.COLUMNS


# ---------------------------------------------------------------- worker


@pytest.mark.asyncio
async def test_worker_replays_claimed_rows_and_marks_state(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    ch = StubCH()
    good = _stored_row(queue_id="good")
    bad = _stored_row(queue_id="bad", attempts=2)
    ch.query_all_returns = [[good, bad]]
    monkeypatch.setattr("server.core.ch.get_client", lambda: ch)

    seen: list[MemorySetFromMessagesInput] = []

    async def _fake_handler(inp, **_kw):
        seen.append(inp)
        if inp.messages[0].content.startswith("FAIL"):
            raise RuntimeError("extractor down")

        class _Out:
            written = [1, 2, 3]

        return _Out()

    from server.memory.app.extract import handler as extract_handler_mod

    monkeypatch.setattr(extract_handler_mod, "handle_memory_set_from_messages", _fake_handler)
    bad_payload = json.loads(bad["payload"])
    bad_payload["messages"][0]["content"] = "FAIL now"
    bad["payload"] = json.dumps(bad_payload)

    res = await worker.run_pass(worker.ExtractionQueueConfig(max_attempts=3))

    assert res.done_count == 1 and res.written_memories == 3
    assert res.failures == ["bad: failed"]
    assert all(inp.defer is False for inp in seen)
    statuses = [
        r["status"] for _, rows, _ in ch.inserts for r in rows if r["status"] != q.STATUS_RUNNING
    ]
    assert statuses == [q.STATUS_DONE, q.STATUS_FAILED]
    snap = get_registry().snapshot()["extraction_queue"]
    assert snap["last_outcome"]["done"] == 1
    assert snap["last_outcome"]["failed"] == 1


@pytest.mark.deleted_value_check
async def test_a_replay_with_a_fact_its_writer_deleted_ends_done_with_no_attempt_spent(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The capture's transcript passes intake and one of its two extracted facts states a
    value its writer deleted. The write fence refuses a batch that holds it, on every
    attempt; the replay skips that fact, writes the other and ends done."""
    import server.memory.app.pipeline as pipe
    from server.memory.api.models_bulk import MemoryBulkSetOutput, _BulkSetResult
    from server.memory.app import bulk_set as bulk_set_mod
    from server.memory.app.extract import handler
    from server.memory.store import refusals
    from tests.unit.test_extraction_refused_facts import DeletedValues
    from tests.unit.test_set_from_messages_fail_closed import _stub_projections

    deleted = "User lives in Lisbon."
    policy = DeletedValues(deleted)

    class _CH(StubCH):
        async def query_all(self, sql, params=None):
            if "memory_refusals" in sql:
                return await policy.query_all(sql, params)
            return await super().query_all(sql, params)

    ch = _CH()
    steps = [{"step_id": "loom.llm_extract"}, {"step_id": "loom.bulk_write"}]
    payload, _, _ = q.payload_for(_input(pipeline_steps=steps), scope=WHOLE_NAMESPACE)
    ch.query_all_returns = [[_stored_row(payload=payload, attempts=2)]]
    monkeypatch.setattr("server.core.ch.get_client", lambda: ch)
    monkeypatch.setattr(handler, "get_client", lambda: ch)

    async def _extracted(state: Any, config: Any) -> Any:
        state.extracted_facts = [
            {"key": "user_city", "value": deleted},
            {"key": "user_move", "value": "User moved last week."},
        ]
        return state

    wrote: list[str] = []

    async def _fenced_write(bulk_input: Any, **_kw: Any) -> MemoryBulkSetOutput:
        scope = bulk_input.model_dump(exclude={"entries"})
        await refusals.check_clickhouse(
            ch, [refusals.content_policy_row(scope, e.value) for e in bulk_input.entries]
        )
        keys = [e.memory_key for e in bulk_input.entries]
        wrote.extend(keys)
        return MemoryBulkSetOutput(
            written=[_BulkSetResult(memory_key=key, version=1) for key in keys]
        )

    monkeypatch.setitem(pipe._REGISTRY, "loom.llm_extract", _extracted)
    monkeypatch.setattr(bulk_set_mod, "handle_memory_bulk_set", _fenced_write)
    _stub_projections(monkeypatch)

    res = await worker.run_pass(worker.ExtractionQueueConfig(max_attempts=8))

    assert res.failures == [] and res.written_memories == 1
    assert wrote == ["user_move"]
    done = ch.inserts[-1][1][0]
    assert (done["status"], done["attempts"], done["written"]) == (q.STATUS_DONE, 2, 1)


# ---------------------------------------------------------------- disclosure


@pytest.mark.asyncio
async def test_pending_disclosure_caches_per_scope_and_fails_quiet(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    ch = StubCH()
    ch.query_one_returns = [{"n": 2}]
    n1 = await pending_disclosure.pending_extraction(
        org="o", namespace="n", agent="*", user_id=None, ch=ch
    )
    n2 = await pending_disclosure.pending_extraction(
        org="o", namespace="n", agent="*", user_id=None, ch=ch
    )
    assert (n1, n2) == (2, 2)
    assert len(ch.query_one_calls) == 1  # second call served from cache
    sql, params = ch.query_one_calls[0]
    assert "agent =" not in sql and "user_id =" not in sql  # "*" / None widen

    # A different scope is its own key and narrows by agent + user.
    ch.query_one_returns = [{"n": 1}]
    n3 = await pending_disclosure.pending_extraction(
        org="o", namespace="n", agent="a", user_id="u1", ch=ch
    )
    assert n3 == 1
    sql, params = ch.query_one_calls[1]
    assert "agent =" in sql and params["uid"] == "u1"

    class _Broken:
        async def query_one(self, *a, **k):
            raise RuntimeError("no table")

    pending_disclosure.reset_cache()
    unread = ["memory: pending_count_unread (RuntimeError)"]
    degradations.begin()
    assert (
        await pending_disclosure.pending_extraction(
            org="o", namespace="n", agent="*", user_id=None, ch=_Broken()
        )
        == 0
    )
    assert degradations.current() == unread
    # The remembered failure answers the next search, which names it too.
    degradations.begin()
    assert (
        await pending_disclosure.pending_extraction(
            org="o", namespace="n", agent="*", user_id=None, ch=ch
        )
        == 0
    )
    assert degradations.current() == unread


# ---------------------------------------------------------------- status op


@pytest.mark.asyncio
async def test_extraction_status_counts_pending_and_failed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import server.memory.app.extract.handler as mx
    from server.memory.api.models_bulk import MemoryExtractionStatusInput

    rows = [
        {
            "queue_id": "q1",
            "agent": "a",
            "user_id": "u1",
            "session_id": "-",
            "status": "pending",
            "attempts": 0,
            "message_count": 2,
            "content_chars": 40,
            "written": 0,
            "last_error": "",
            "enqueued_at": None,
            "updated_at": None,
        },
        {
            "queue_id": "q2",
            "agent": "a",
            "user_id": "u1",
            "session_id": "-",
            "status": "running",
            "attempts": 1,
            "message_count": 2,
            "content_chars": 40,
            "written": 0,
            "last_error": "",
            "enqueued_at": None,
            "updated_at": None,
        },
        {
            "queue_id": "q3",
            "agent": "a",
            "user_id": "u1",
            "session_id": "-",
            "status": "failed",
            "attempts": 3,
            "message_count": 2,
            "content_chars": 40,
            "written": 0,
            "last_error": "ExtractionError: x",
            "enqueued_at": None,
            "updated_at": None,
        },
    ]
    rows.append({**rows[1], "queue_id": "q4", "status": "held", "last_error": "held: wait"})
    captured: dict[str, Any] = {}

    async def _list(**kw):
        captured.update(kw)
        return rows

    monkeypatch.setattr(q, "list_status", _list)
    out = await mx.handle_memory_extraction_status(
        MemoryExtractionStatusInput(org="o", namespace="n", user_id="u1", status="")
    )
    assert out.pending == 3 and out.failed == 1
    assert [b.queue_id for b in out.batches] == ["q1", "q2", "q3", "q4"]
    assert captured["queue_id"] is None and captured["status"] is None
    assert captured["agent"] == "*"
    assert captured["scope"] == WHOLE_NAMESPACE  # the handler resolves and passes it


def test_extraction_status_for_a_user_bound_token_lists_only_its_users_batches() -> None:
    import asyncio

    from server.identity.app.request_scope import request_scope

    ch = StubCH()
    _in_context(
        _pinned_auth("u1"),
        lambda: asyncio.run(
            q.list_status(org="o", namespace="n", scope=request_scope(), user_id="u2", ch=ch)
        ),
    )
    sql, params = ch.query_all_calls[0]
    assert "user_id = {scope_uid:String}" in sql and params["scope_uid"] == "u1"


# ------------------------------------------------- ordering


def _dated_row(queue_id: str, namespace: str, date: str, enqueued_at: datetime) -> dict[str, Any]:
    row = _stored_row(queue_id=queue_id, namespace=namespace, enqueued_at=enqueued_at)
    payload = json.loads(row["payload"])
    payload["namespace"] = namespace  # the stored request names the same namespace as the row
    if date:
        payload["observation_date"] = date
    else:
        payload.pop("observation_date", None)
    row["payload"] = json.dumps(payload)
    return row


def test_order_within_namespace_uses_session_date_then_enqueue_time() -> None:
    t0 = datetime(2026, 9, 12, 8, 0, tzinfo=UTC)
    rows = [
        _dated_row("late-session-first-enqueued", "n", "2023-06-01", t0),
        _dated_row("early-session", "n", "2023-05-08", t0.replace(minute=1)),
        _dated_row("undated", "n", "", t0.replace(minute=2)),
        _dated_row("other-ns", "m", "2023-01-01", t0.replace(minute=3)),
        _dated_row("mid-session", "n", "2023-05-20", t0.replace(minute=4)),
    ]
    groups = worker.order_within_namespace(rows)
    assert set(groups) == {("o", "n"), ("o", "m")}
    assert [r["queue_id"] for r in groups[("o", "n")]] == [
        "undated",  # no date: enqueue order is the only signal, never waits behind a dated row
        "early-session",
        "mid-session",
        "late-session-first-enqueued",
    ]
    assert [r["queue_id"] for r in groups[("o", "m")]] == ["other-ns"]


@pytest.mark.asyncio
async def test_worker_is_serial_within_a_namespace_and_parallel_across(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import asyncio

    ch = StubCH()
    t0 = datetime(2026, 9, 12, 8, 0, tzinfo=UTC)
    ch.query_all_returns = [
        [
            _dated_row("n-late", "n", "2023-06-01", t0),
            _dated_row("m-1", "m", "2023-01-01", t0.replace(minute=1)),
            _dated_row("n-early", "n", "2023-05-08", t0.replace(minute=2)),
            _dated_row("m-2", "m", "2023-02-01", t0.replace(minute=3)),
        ]
    ]
    monkeypatch.setattr("server.core.ch.get_client", lambda: ch)

    events: list[tuple[str, str]] = []
    in_flight: dict[str, int] = {"n": 0, "m": 0}
    overlap_seen = {"value": False}

    async def _fake_handler(inp, **_kw):
        ns = inp.namespace
        in_flight[ns] += 1
        assert in_flight[ns] == 1, "two batches of one namespace ran at once"
        if sum(in_flight.values()) > 1:
            overlap_seen["value"] = True
        events.append((ns, inp.observation_date))
        await asyncio.sleep(0.01)
        in_flight[ns] -= 1

        class _Out:
            written = [1]

        return _Out()

    from server.memory.app.extract import handler as extract_handler_mod

    monkeypatch.setattr(extract_handler_mod, "handle_memory_set_from_messages", _fake_handler)

    res = await worker.run_pass(worker.ExtractionQueueConfig(namespace_concurrency=4))

    assert res.done_count == 4 and not res.failures
    # Within each namespace, session-date order regardless of enqueue order.
    assert [d for ns, d in events if ns == "n"] == ["2023-05-08", "2023-06-01"]
    assert [d for ns, d in events if ns == "m"] == ["2023-01-01", "2023-02-01"]
    # The two namespaces overlapped in time.
    assert overlap_seen["value"] is True


@pytest.mark.asyncio
async def test_namespace_concurrency_one_is_fully_serial(monkeypatch: pytest.MonkeyPatch) -> None:
    import asyncio

    ch = StubCH()
    t0 = datetime(2026, 9, 12, 8, 0, tzinfo=UTC)
    ch.query_all_returns = [
        [_dated_row("a", "n", "2023-01-01", t0), _dated_row("b", "m", "2023-01-01", t0)]
    ]
    monkeypatch.setattr("server.core.ch.get_client", lambda: ch)
    active = {"n": 0}

    async def _fake_handler(inp, **_kw):
        active["n"] += 1
        assert active["n"] == 1
        await asyncio.sleep(0.005)
        active["n"] -= 1

        class _Out:
            written = []

        return _Out()

    from server.memory.app.extract import handler as extract_handler_mod

    monkeypatch.setattr(extract_handler_mod, "handle_memory_set_from_messages", _fake_handler)
    res = await worker.run_pass(worker.ExtractionQueueConfig(namespace_concurrency=1))
    assert res.done_count == 2


@pytest.mark.asyncio
async def test_one_group_raising_still_waits_for_every_other_group(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A raise past `_replay_one`'s own except (the `mark_done` insert failing)
    must not end the pass while another namespace is still replaying: the
    pass waits for every group, then fails with the first error."""
    import asyncio

    ch = StubCH()
    t0 = datetime(2026, 9, 12, 8, 0, tzinfo=UTC)
    ch.query_all_returns = [
        [_dated_row("a-1", "a", "2023-01-01", t0), _dated_row("b-1", "b", "2023-01-01", t0)]
    ]
    monkeypatch.setattr("server.core.ch.get_client", lambda: ch)

    async def _fake_handler(inp, **_kw):
        if inp.namespace == "b":
            await asyncio.sleep(0.05)

        class _Out:
            written = [1]

        return _Out()

    from server.memory.app.extract import handler as extract_handler_mod

    monkeypatch.setattr(extract_handler_mod, "handle_memory_set_from_messages", _fake_handler)

    marked: list[str] = []
    real_mark_done = q.mark_done

    async def _mark_done(row, *, written, ch=None):
        if row["namespace"] == "a":
            raise RuntimeError("ch insert failed")
        await real_mark_done(row, written=written, ch=ch)
        marked.append(row["queue_id"])

    monkeypatch.setattr(q, "mark_done", _mark_done)

    with pytest.raises(RuntimeError, match="ch insert failed"):
        await worker.run_pass(worker.ExtractionQueueConfig(namespace_concurrency=4))

    assert marked == ["b-1"], "the pass returned before the slow group finished"
    status = get_registry().snapshot()["extraction_queue"]
    assert status["consecutive_failures"] == 1
    assert "ch insert failed" in status["last_error"]


def test_the_supervisor_pass_reads_its_config_from_settings(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.settings import settings

    monkeypatch.setattr(settings, "extraction_queue_max_batches_per_pass", 5)
    monkeypatch.setattr(settings, "extraction_queue_lease_seconds", 120)
    monkeypatch.setattr(settings, "extraction_queue_max_attempts", 2)
    monkeypatch.setattr(settings, "extraction_queue_namespace_concurrency", 1)
    monkeypatch.setattr(settings, "extraction_queue_prompt_cache_ttl", "5m")
    assert worker._config_from_settings() == worker.ExtractionQueueConfig(
        max_batches_per_pass=5,
        lease_seconds=120,
        max_attempts=2,
        namespace_concurrency=1,
        prompt_cache_ttl="5m",
    )


# ---------------------------------------------------------------- spend


def _ledger(monkeypatch: pytest.MonkeyPatch) -> list[Any]:
    """The ledger events a pass emits, in order."""
    emitted: list[Any] = []
    monkeypatch.setattr(
        "server.observability.events.get_emitter", lambda: SimpleNamespace(emit=emitted.append)
    )
    return emitted


def _session_row(org: str, namespace: str, session: str) -> dict[str, Any]:
    """One claimed request of `session`, whose stored payload names the row's scope."""
    row = _stored_row(
        queue_id=f"q-{session}",
        org=org,
        namespace=namespace,
        agent=f"agent-{session}",
        user_id=f"user-{session}",
        session_id=session,
    )
    payload = json.loads(row["payload"])
    payload.update(org=org, namespace=namespace, session_id=session)
    row["payload"] = json.dumps(payload)
    return row


def _spending(
    monkeypatch: pytest.MonkeyPatch,
    rows: list[dict[str, Any]],
    tokens: dict[str, tuple[int, int]],
    *,
    then: BaseException | None = None,
) -> None:
    """A queue holding `rows`, claimed. Each replay makes one model call that reports
    `tokens[session]` as a provider client does, then raises `then` when given."""
    ch = StubCH()
    ch.query_all_returns = [rows]
    monkeypatch.setattr("server.core.ch.get_client", lambda: ch)

    async def _fake_handler(inp: Any, **_kw: Any) -> Any:
        cost_accumulator.report_llm("fake-echo-1", *tokens[inp.session_id])
        await asyncio.sleep(0.01)  # every other namespace reports before this replay ends
        if then is not None:
            raise then
        return SimpleNamespace(written=[1])

    from server.memory.app.extract import handler as extract_handler_mod

    monkeypatch.setattr(extract_handler_mod, "handle_memory_set_from_messages", _fake_handler)


@pytest.mark.asyncio
async def test_each_replayed_request_bills_its_own_tenant_and_session(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Two namespaces replay at once. Each request's spend lands on its own ledger row,
    and the pass, which the supervisor bills to no tenant, keeps none of it."""
    emitted = _ledger(monkeypatch)
    rows = [_session_row("org-a", "one", "s1"), _session_row("org-b", "two", "s2")]
    _spending(monkeypatch, rows, {"s1": (1000, 100), "s2": (7000, 700)})

    with cost_accumulator.isolated_op() as of_the_pass:
        res = await worker.run_pass(worker.ExtractionQueueConfig(namespace_concurrency=2))

    assert res.done_count == 2 and len(emitted) == 2
    assert {(e.operation, e.kind) for e in emitted} == {("worker.extraction_queue", "worker")}
    billed = {
        (e.org, e.namespace, e.agent, e.user_id, e.session_id): (
            e.input_tokens,
            e.output_tokens,
            e.llm_calls,
        )
        for e in emitted
    }
    assert billed == {
        ("org-a", "one", "agent-s1", "user-s1", "s1"): (1000, 100, 1),
        ("org-b", "two", "agent-s2", "user-s2", "s2"): (7000, 700, 1),
    }
    assert (of_the_pass.llm_calls, of_the_pass.llm_input_tokens) == (0, 0)


@pytest.mark.asyncio
@pytest.mark.parametrize("error", [RuntimeError("extractor down"), asyncio.CancelledError()])
async def test_a_replay_that_ends_early_after_a_model_call_still_bills_its_session(
    monkeypatch: pytest.MonkeyPatch, error: BaseException
) -> None:
    emitted = _ledger(monkeypatch)
    _spending(monkeypatch, [_session_row("org-a", "one", "s1")], {"s1": (300, 30)}, then=error)

    run = worker.run_pass(worker.ExtractionQueueConfig(max_attempts=8))
    if isinstance(error, asyncio.CancelledError):
        with pytest.raises(asyncio.CancelledError):
            await run
    else:
        assert (await run).failures == ["q-s1: pending"]

    (event,) = emitted
    identity = (event.org, event.namespace, event.agent, event.user_id, event.session_id)
    assert identity == ("org-a", "one", "agent-s1", "user-s1", "s1")
    assert (event.input_tokens, event.output_tokens, event.llm_calls) == (300, 30, 1)


@pytest.mark.skipif(CLICKHOUSE is None, reason="clickhouse binary not installed")
@pytest.mark.asyncio
async def test_a_replays_stored_row_is_spend_of_its_namespace_and_its_user(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """The row as the ledger table stores it, read by the statement the daily caps and
    `cost.budget_status` share."""
    emitted = _ledger(monkeypatch)
    monkeypatch.setitem(cost_accumulator.PRICE_PER_1K_TOKENS, "fake-echo-1", (0.001, 0.005))
    _spending(monkeypatch, [_session_row("org-a", "one", "s1")], {"s1": (1000, 100)})
    await worker.run_pass(worker.ExtractionQueueConfig())

    tables = ("agent_events", "agent_events_private", "agent_spend_hourly", "namespaces")
    ch = KeptCH(tmp_path, *(ddl(t) for t in tables))
    (row,) = (event.to_row() for event in emitted)
    del row["args"]  # empty, the column's default: the local insert cannot type an empty map
    await ch.insert("loom.agent_events", [row])

    monkeypatch.setattr("server.core.ch.get_client", lambda: ch)

    async def spent(user_id: str) -> tuple[float, float]:
        read = await budget_snapshot("org-a", "one", user_id=user_id, for_status=True)
        return read.spent, read.user_spent

    assert await spent("user-s1") == (0.0015, 0.0015)
    assert await spent("someone-else") == (0.0015, 0.0)


@pytest.mark.asyncio
async def test_a_replay_that_made_no_model_call_writes_no_ledger_row(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    emitted = _ledger(monkeypatch)
    _replaying(monkeypatch, ModelCallRefused("refused", hold_s=600.0, gateway_status=429))
    res = await worker.run_pass(worker.ExtractionQueueConfig(max_attempts=3))
    assert (res.skipped, emitted) == (1, [])


# ---------------------------------------------------------------- prompt cache lifetime


class _Messages:
    """Stands in for the shared HTTP client: records each Messages API request body."""

    def __init__(self) -> None:
        self.sent: list[dict[str, Any]] = []

    async def post(self, url: str, *, json: dict[str, Any], **_kw: Any) -> httpx.Response:
        self.sent.append(json)
        reply = {
            "content": [{"type": "text", "text": "{}"}],
            "usage": {"input_tokens": 1, "output_tokens": 1},
        }
        return httpx.Response(200, json=reply, request=httpx.Request("POST", url))


async def _replayed_and_inline_cache_controls(
    monkeypatch: pytest.MonkeyPatch, cfg: worker.ExtractionQueueConfig
) -> list[dict[str, str]]:
    """The cache breakpoint of a model call one replay of a pass under `cfg` makes, then
    of the same call made outside the worker."""
    from server.llm import anthropic as anthropic_mod
    from server.llm import traits
    from server.memory.app.extract import handler as extract_handler_mod

    traits.reset_for_tests()
    monkeypatch.setenv("ANTHROPIC_API_KEY", "test-key")
    http = _Messages()
    monkeypatch.setattr(anthropic_mod, "_http_client", lambda: http)
    _ledger(monkeypatch)
    ch = StubCH()
    ch.query_all_returns = [[_session_row("org-a", "one", "s1")]]
    monkeypatch.setattr("server.core.ch.get_client", lambda: ch)
    client = anthropic_mod.AnthropicLLMClient(model="claude-sonnet-5-5")

    async def _extracts(inp: Any, **_kw: Any) -> Any:
        await client.complete("extraction instructions", "one session")
        return SimpleNamespace(written=[1])

    monkeypatch.setattr(extract_handler_mod, "handle_memory_set_from_messages", _extracts)
    assert (await worker.run_pass(cfg)).done_count == 1
    await client.complete("extraction instructions", "an inline call")
    return [body["system"][0]["cache_control"] for body in http.sent]


@pytest.mark.asyncio
async def test_a_replays_model_call_asks_for_the_one_hour_cache_and_a_call_outside_does_not(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A replay that starts more than five minutes after the last one with the same prompt
    prefix would write it again on the provider's five-minute default; every other caller
    keeps that default."""
    cfg = worker.ExtractionQueueConfig()
    assert await _replayed_and_inline_cache_controls(monkeypatch, cfg) == [
        {"type": "ephemeral", "ttl": "1h"},
        {"type": "ephemeral"},
    ]


@pytest.mark.asyncio
async def test_a_pass_configured_for_five_minutes_sends_no_lifetime(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cfg = worker.ExtractionQueueConfig(prompt_cache_ttl="5m")
    assert await _replayed_and_inline_cache_controls(monkeypatch, cfg) == [
        {"type": "ephemeral"},
        {"type": "ephemeral"},
    ]


# ---------------------------------------------------------------- held, backoff, TTL


def _replaying(monkeypatch: pytest.MonkeyPatch, error: BaseException) -> StubCH:
    """A queue holding one claimed row (two attempts spent) whose replay raises `error`."""
    ch = StubCH()
    ch.query_all_returns = [[_stored_row(queue_id="q1", attempts=2)]]
    monkeypatch.setattr("server.core.ch.get_client", lambda: ch)

    async def _fake_handler(inp: Any, **_kw: Any) -> Any:
        raise error

    from server.memory.app.extract import handler as extract_handler_mod

    monkeypatch.setattr(extract_handler_mod, "handle_memory_set_from_messages", _fake_handler)
    return ch


def _status_error(status: int) -> httpx.HTTPStatusError:
    request = httpx.Request("POST", "https://gateway.example/v1/chat/completions")
    response = httpx.Response(status, request=request)
    return httpx.HTTPStatusError(f"{status}", request=request, response=response)


def test_a_failed_attempt_waits_15_s_then_a_minute_then_5_then_30() -> None:
    assert [q.backoff_s(n) for n in range(1, 8)] == [15, 60, 300, 1800, 1800, 1800, 1800]


@pytest.mark.asyncio
async def test_a_failed_attempt_is_claimed_again_only_after_its_backoff() -> None:
    ch = StubCH()
    before = datetime.now(UTC)
    row = _stored_row(status=q.STATUS_RUNNING, attempts=1)
    assert await q.mark_error(row, error="x", max_attempts=8, ch=ch) == q.STATUS_PENDING
    written = ch.inserts[-1][1][0]
    assert written["attempts"] == 2
    assert timedelta(seconds=59) < written["lease_until"] - before <= timedelta(seconds=61)
    last = _stored_row(status=q.STATUS_RUNNING, attempts=7)
    assert await q.mark_error(last, error="x", max_attempts=8, ch=ch) == q.STATUS_FAILED
    assert ch.inserts[-1][1][0]["lease_until"] == datetime(1970, 1, 1, tzinfo=UTC)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "error",
    [
        httpx.ConnectError("no route to the gateway"),
        httpx.ReadTimeout("the gateway did not answer"),
        httpx.RemoteProtocolError("the answer was cut off"),
        GatewayUnavailable("the inference gateway's token could not be renewed"),
        TimeoutError(),
        _status_error(502),
        _status_error(503),
        _status_error(504),
    ],
)
async def test_an_unreachable_provider_spends_no_attempt(
    monkeypatch: pytest.MonkeyPatch, error: BaseException
) -> None:
    ch = _replaying(monkeypatch, error)
    before = datetime.now(UTC)
    res = await worker.run_pass(worker.ExtractionQueueConfig(max_attempts=3))
    written = ch.inserts[-1][1][0]
    assert (res.unreachable, res.failures) == (1, [])
    assert (written["status"], written["attempts"]) == (q.STATUS_PENDING, 2)
    assert written["last_error"].startswith("unreachable: ")
    # the wait the next attempt would have: the third's, 5 minutes
    assert timedelta(seconds=299) < written["lease_until"] - before <= timedelta(seconds=301)


def _given_up(cause: BaseException) -> ProviderUnavailableError:
    """What a model client raises once its retries end on `cause`."""
    error = ProviderUnavailableError("the local model 'm' did not answer after its retries")
    error.__cause__ = cause
    return error


@pytest.mark.asyncio
async def test_a_provider_the_client_gave_up_on_is_judged_by_its_last_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.settings import settings

    ch = _replaying(monkeypatch, _given_up(_status_error(503)))
    res = await worker.run_pass(worker.ExtractionQueueConfig(max_attempts=3))
    assert (res.unreachable, res.failures) == (1, [])
    assert ch.inserts[-1][1][0]["last_error"].startswith("unreachable: PROVIDER_UNAVAILABLE")

    # The local model server's own read timeout spends an attempt, wrapped or not.
    monkeypatch.setattr(settings, "llm_provider", "local")
    monkeypatch.setattr(settings, "local_llm_base_url", "http://localhost:11434/v1")
    local = httpx.Request("POST", "http://localhost:11434/v1/chat/completions")
    _replaying(monkeypatch, _given_up(httpx.ReadTimeout("no reply", request=local)))
    res = await worker.run_pass(worker.ExtractionQueueConfig(max_attempts=3))
    assert res.unreachable == 0 and res.failures == ["q1: failed"]


@pytest.mark.asyncio
async def test_a_local_model_that_times_out_spends_an_attempt(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.settings import settings

    monkeypatch.setattr(settings, "llm_provider", "local")
    monkeypatch.setattr(settings, "local_llm_base_url", "http://localhost:11434/v1")
    local = httpx.Request("POST", "http://localhost:11434/v1/chat/completions")
    ch = _replaying(monkeypatch, httpx.ReadTimeout("no reply within the timeout", request=local))
    res = await worker.run_pass(worker.ExtractionQueueConfig(max_attempts=3))
    written = ch.inserts[-1][1][0]
    assert res.unreachable == 0 and res.failures == ["q1: failed"]
    assert (written["status"], written["attempts"]) == (q.STATUS_FAILED, 3)


@pytest.mark.asyncio
async def test_a_local_root_written_with_a_default_port_still_matches_its_timeout(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.settings import settings

    monkeypatch.setattr(settings, "llm_provider", "local")
    monkeypatch.setattr(settings, "local_llm_base_url", "http://Ollama:80/v1")
    sent = httpx.Request("POST", "http://Ollama:80/v1/chat/completions")
    _replaying(monkeypatch, httpx.ReadTimeout("no reply", request=sent))
    res = await worker.run_pass(worker.ExtractionQueueConfig(max_attempts=3))
    assert res.unreachable == 0 and res.failures == ["q1: failed"]


@pytest.mark.asyncio
async def test_a_timeout_raised_without_its_request_spends_none_on_a_local_deployment(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.settings import settings

    monkeypatch.setattr(settings, "llm_provider", "local")
    ch = _replaying(monkeypatch, httpx.ReadTimeout("no reply"))
    res = await worker.run_pass(worker.ExtractionQueueConfig(max_attempts=3))
    assert res.unreachable == 1 and res.failures == []
    assert ch.inserts[-1][1][0]["last_error"].startswith("unreachable: ")


@pytest.mark.asyncio
async def test_a_hosted_models_timeout_on_a_local_deployment_spends_none(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.settings import settings

    monkeypatch.setattr(settings, "llm_provider", "local")
    # One gateway host in front of both, told apart by path.
    monkeypatch.setattr(settings, "local_llm_base_url", "https://gw.example/local/v1")
    hosted = httpx.Request("POST", "https://gw.example/openai/v1/chat/completions")
    ch = _replaying(monkeypatch, httpx.ReadTimeout("no reply", request=hosted))
    res = await worker.run_pass(worker.ExtractionQueueConfig(max_attempts=3))
    assert res.unreachable == 1 and res.failures == []
    assert ch.inserts[-1][1][0]["last_error"].startswith("unreachable: ")


@pytest.mark.asyncio
async def test_a_cancelled_replay_on_a_local_model_spends_an_attempt(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.settings import settings

    monkeypatch.setattr(settings, "llm_provider", "local")
    ch = _replaying(monkeypatch, asyncio.CancelledError())
    with pytest.raises(asyncio.CancelledError):
        await worker.run_pass(worker.ExtractionQueueConfig(max_attempts=8))
    written = ch.inserts[-1][1][0]
    assert (written["status"], written["attempts"]) == (q.STATUS_PENDING, 3)
    assert written["last_error"] == "cancelled"


@pytest.mark.asyncio
async def test_a_cancelled_replay_on_a_hosted_model_spends_none(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    ch = _replaying(monkeypatch, asyncio.CancelledError())
    with pytest.raises(asyncio.CancelledError):
        await worker.run_pass(worker.ExtractionQueueConfig(max_attempts=8))
    assert all(row["status"] == q.STATUS_RUNNING for ins in ch.inserts for row in ins[1])


@pytest.mark.asyncio
async def test_a_pass_the_supervisor_times_out_records_the_attempt_first(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.settings import settings

    monkeypatch.setattr(settings, "llm_provider", "local")
    ch = _replaying(monkeypatch, RuntimeError("unused"))

    async def _slow(inp: Any, **_kw: Any) -> Any:
        await asyncio.sleep(60)

    from server.memory.app.extract import handler as extract_handler_mod

    monkeypatch.setattr(extract_handler_mod, "handle_memory_set_from_messages", _slow)
    with pytest.raises(TimeoutError):
        async with asyncio.timeout(0.05):
            await worker.run_pass(worker.ExtractionQueueConfig(max_attempts=8))
    assert ch.inserts[-1][1][0]["last_error"] == "cancelled"


_STATEMENT = "Code: 241. DB::Exception: Memory limit exceeded. INSERT INTO loom.memory VALUES"


@pytest.mark.asyncio
async def test_a_failed_replay_stores_its_kind_and_logs_the_text(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """last_error reaches memory.extraction_status readers: the error's kind only."""
    ch = _replaying(monkeypatch, RuntimeError(_STATEMENT))
    await worker.run_pass(worker.ExtractionQueueConfig(max_attempts=8))
    assert ch.inserts[-1][1][0]["last_error"] == "RuntimeError"
    assert _STATEMENT in caplog.text


@pytest.mark.asyncio
async def test_an_unreachable_provider_stores_its_kind_and_logs_the_text(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    ch = _replaying(monkeypatch, httpx.ConnectError("no route to 10.0.0.7:8443"))
    await worker.run_pass(worker.ExtractionQueueConfig(max_attempts=8))
    assert ch.inserts[-1][1][0]["last_error"] == "unreachable: ConnectError"
    assert "10.0.0.7:8443" in caplog.text


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "error", [_status_error(500), httpx.UnsupportedProtocol("no such scheme: htps")]
)
async def test_a_failure_of_the_request_itself_still_spends_an_attempt(
    monkeypatch: pytest.MonkeyPatch, error: BaseException
) -> None:
    ch = _replaying(monkeypatch, error)
    res = await worker.run_pass(worker.ExtractionQueueConfig(max_attempts=8))
    written = ch.inserts[-1][1][0]
    assert res.unreachable == 0 and res.failures == ["q1: pending"]
    assert written["attempts"] == 3


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("error", "hold"),
    [
        (ModelCallRefused("refused", hold_s=600.0, gateway_status=429), 600),
        (ModelCallDeferred("wait", hold_s=1.0, gateway_status=429, retry_after_s=1), 1),
        (IdentityUnread("the identity headers could not read namespace o/n"), 30),
    ],
)
async def test_a_held_replay_is_marked_held_with_its_reason_until_its_hold_ends(
    monkeypatch: pytest.MonkeyPatch, error: BaseException, hold: int
) -> None:
    ch = _replaying(monkeypatch, error)
    before = datetime.now(UTC)
    res = await worker.run_pass(worker.ExtractionQueueConfig(max_attempts=3))
    written = ch.inserts[-1][1][0]
    assert (res.skipped, res.failures) == (1, [])
    assert (written["status"], written["attempts"]) == (q.STATUS_RUNNING, 2)
    assert q.status_of(written) == q.STATUS_HELD
    assert written["last_error"] == f"held: {error.code}: {error.message}"
    left = written["lease_until"] - before
    assert timedelta(seconds=hold - 1) < left <= timedelta(seconds=hold + 1)


@pytest.fixture
def at_limit(monkeypatch: pytest.MonkeyPatch) -> Any:
    """Org `o` with a memories limit of 1, counted at 1, its early check run as under the
    Postgres authority (the queue here is the ClickHouse fake)."""
    from server.core import org_quota

    async def counted(org: str, unit: str) -> int:
        return 1

    org_quota.reset()
    monkeypatch.setattr(org_quota, "pg", SimpleNamespace(enabled=lambda: True))
    monkeypatch.setattr(org_quota, "counted_usage", counted)
    org_quota.set_limit("o", org_quota.MEMORIES, 1)
    yield org_quota
    org_quota.reset()


@pytest.mark.asyncio
async def test_a_refusal_after_the_extraction_spends_an_attempt(
    monkeypatch: pytest.MonkeyPatch, at_limit: Any
) -> None:
    from server.core.errors import QuotaExceededError

    # No commit of this process found the org at its limit: the extraction ran, and its
    # facts did not fit.
    error = QuotaExceededError("memories", 1, 0, 3, "2026-01-01T00:00:00+00:00")
    ch = _replaying(monkeypatch, error)
    res = await worker.run_pass(worker.ExtractionQueueConfig(max_attempts=3))
    written = ch.inserts[-1][1][0]
    assert (res.skipped, res.failures) == (0, ["q1: failed"])
    assert (q.status_of(written), written["attempts"]) == (q.STATUS_FAILED, 3)
    assert written["last_error"] == f"QUOTA_EXCEEDED: {error.message}"


@pytest.mark.asyncio
async def test_an_org_with_no_room_makes_no_extraction_call(
    monkeypatch: pytest.MonkeyPatch, at_limit: Any
) -> None:
    ch = _replaying(monkeypatch, AssertionError("the extraction ran"))
    at_limit.hold("o", at_limit.MEMORIES)  # a commit of this process was refused
    res = await worker.run_pass(worker.ExtractionQueueConfig(max_attempts=3))
    written = ch.inserts[-1][1][0]
    assert (res.skipped, res.failures) == (1, [])
    assert written["last_error"].startswith("held: QUOTA_EXCEEDED: this org holds 1 live memories")


class _Queue:
    """loom.memory_extraction_queue as the claim reads it: each row's newest version,
    the waiting rows past their lease, less every enqueuer, namespace and user with
    a request held now, the oldest first, at most `lim`."""

    def __init__(self, rows: list[dict[str, Any]]) -> None:
        self.rows = {r["queue_id"]: r for r in rows}
        self.sql: list[str] = []

    async def query_all(self, sql: str, params: dict[str, Any] | None = None) -> Any:
        params = params or {}
        if "memory_refusals" in sql:
            return []
        if "source_version" in params:
            row = self.rows.get(params["queue_id"])
            return [{"found": 1}] if row and row["version"] == params["source_version"] else []
        self.sql.append(sql)
        now = datetime.now(UTC)
        held = {
            _attribution(r)
            for r in self.rows.values()
            if q.status_of(r) == q.STATUS_HELD and r["lease_until"] >= now
        }
        live = [
            r
            for r in self.rows.values()
            if r["status"] in params["waiting"]
            and r["lease_until"] < now
            and _attribution(r) not in held
        ]
        return [dict(r) for r in sorted(live, key=lambda r: r["enqueued_at"])[: params["lim"]]]

    async def insert(self, table: str, rows: list[dict[str, Any]], settings: Any = None) -> None:
        self.rows.update({r["queue_id"]: r for r in rows})


def _attribution(r: dict[str, Any]) -> tuple[str, str, str, str]:
    return (r["org"], r["namespace"], r["user_id"], r["enqueued_by"] or q.enqueued_actor(r))


def _queued(queue_id: str, by: str, minute: int, **kw: Any) -> dict[str, Any]:
    payload, _, _ = q.payload_for(_input(), scope=WHOLE_NAMESPACE, enqueued_by=by)
    enqueued = datetime(2026, 9, 12, 8, minute, tzinfo=UTC)
    return _stored_row(
        queue_id=queue_id, payload=payload, enqueued_at=enqueued, enqueued_by=by, **kw
    )


@pytest.mark.asyncio
async def test_the_claim_takes_other_work_while_an_enqueuer_is_held() -> None:
    later = datetime.now(UTC) + timedelta(minutes=10)
    table = _Queue(
        [
            _queued(
                "a-held",
                "process:sa:t:agent-a",
                0,
                status=q.STATUS_RUNNING,
                last_error="held: refused",
                lease_until=later,
            ),
            _queued("a-next", "process:sa:t:agent-a", 1),  # the oldest pending
            _queued("b-1", "process:sa:t:agent-b", 2),
            _queued("b-2", "process:sa:t:agent-b", 3),
        ]
    )
    claimed = await q.claim_batch(limit=1, lease_seconds=600, ch=table, exclude_orgs=())
    assert [r["queue_id"] for r in claimed] == ["b-1"]  # not agent-a's, which would be held
    sql = table.sql[0]
    assert "startsWith(last_error, 'held: ') AND lease_until >= now64(3)" in sql
    assert (
        sql.count("if(enqueued_by != '', enqueued_by, JSONExtractString(payload, 'enqueued_by'))")
        == 2
    )
    table.rows["a-held"]["lease_until"] = datetime.now(UTC) - timedelta(seconds=1)
    claimed = await q.claim_batch(limit=3, lease_seconds=600, ch=table, exclude_orgs=())
    assert [r["queue_id"] for r in claimed] == ["a-held", "a-next", "b-2"]  # the hold is over


@pytest.mark.asyncio
@pytest.mark.parametrize("held_column", ["", "process:sa:t:agent-a"])
async def test_a_payload_only_enqueuer_waits_without_holding_another_enqueuer(
    held_column: str,
) -> None:
    from clickhouse_connect.driver.binding import format_query_value

    from tests.unit.clickhouse_local import CLICKHOUSE, ddl, run

    if CLICKHOUSE is None:
        pytest.skip("clickhouse binary not installed")
    a, _, _ = q.payload_for(_input(), scope=WHOLE_NAMESPACE, enqueued_by="process:sa:t:agent-a")
    b, _, _ = q.payload_for(_input(), scope=WHOLE_NAMESPACE, enqueued_by="process:sa:t:agent-b")
    setup = [ddl("memory_extraction_queue"), ddl("memory_refusals"), ddl("erasure_requests")]
    for qid, payload, status, lease, age, column in (
        ("a-held", a, "running", "now64(3) + INTERVAL 10 MINUTE", 3, held_column),
        ("a-next", a, "pending", "toDateTime64(0, 3)", 2, ""),
        ("b-next", b, "pending", "toDateTime64(0, 3)", 1, ""),
    ):
        setup.append(
            "INSERT INTO loom.memory_extraction_queue "
            "(org, namespace, agent, user_id, session_id, queue_id, payload, status, "
            "lease_until, enqueued_at, version, enqueued_by, last_error) VALUES "
            f"('o', 'n', 'a', 'u1', '-', {format_query_value(qid)}, "
            f"{format_query_value(payload)}, {format_query_value(status)}, {lease}, "
            f"now64(3) - INTERVAL {age} MINUTE, 1, {format_query_value(column)}, "
            f"{format_query_value('held: refused' if status == 'running' else '')})"
        )

    class NativeQueue(StubCH):
        async def query_all(self, sql, params=None):
            return run(setup, sql, params)

    ch = NativeQueue()
    claimed = await q.claim_batch(limit=1, lease_seconds=600, ch=ch, exclude_orgs=())
    assert [row["queue_id"] for row in claimed] == ["b-next"]
    assert [row["queue_id"] for row in ch.inserts[0][1]] == ["b-next"]


@pytest.mark.asyncio
async def test_a_request_still_waiting_on_its_last_day_is_dropped_with_a_record(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.memory.app import drops

    ch = StubCH()
    held = _stored_row(queue_id="h", status=q.STATUS_RUNNING, last_error="held: refused")
    ch.query_all_returns = [[held, _stored_row(queue_id="p")]]
    recorded: list[tuple[list[Any], str, str]] = []

    async def write_drops(items: list[Any], stage: str, reason: str, *, ch: Any = None) -> None:
        recorded.append((items, stage, reason))

    monkeypatch.setattr(drops, "write_drops", write_drops)
    assert await q.drop_expiring(ch=ch) == 2
    sql, params = ch.query_all_calls[0]
    assert "toIntervalDay({days:UInt32})" in sql and params["days"] == q.TTL_DAYS - 1
    assert set(params["waiting"]) == {q.STATUS_PENDING, q.STATUS_RUNNING}
    assert recorded == [
        ([("o", "n", "h")], "extraction_queue", "held_past_ttl"),
        ([("o", "n", "p")], "extraction_queue", "waited_past_ttl"),
    ]
    marked = [r for _, rows, _ in ch.inserts for r in rows]
    assert [r["status"] for r in marked] == [q.STATUS_FAILED, q.STATUS_FAILED]
    assert "(held: refused)" in marked[0]["last_error"]


@pytest.mark.asyncio
async def test_a_dropped_request_quotes_its_earlier_error_without_the_text(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A row an older build failed kept `<Kind>: <text>`; the `dropped: ...` reason
    quotes its label and kind, and a Loom error's code and message."""
    from server.memory.app import drops

    text = "Code: 210. Connection refused (ch-internal-7:9440) INSERT INTO loom.memory"
    ch = StubCH()
    ch.query_all_returns = [
        [
            _stored_row(queue_id="a", last_error=f"RuntimeError: {text}"),
            _stored_row(queue_id="b", last_error=f"unreachable: ConnectError: {text}"),
            _stored_row(
                queue_id="c",
                status=q.STATUS_RUNNING,
                last_error="held: MODEL_CALLS_DISABLED: model calls are switched off",
            ),
            _stored_row(queue_id="d", last_error=""),
        ]
    ]

    async def write_drops(items: list[Any], stage: str, reason: str, *, ch: Any = None) -> None:
        return None

    monkeypatch.setattr(drops, "write_drops", write_drops)
    assert await q.drop_expiring(ch=ch) == 4
    quoted = [r["last_error"].rsplit(" (", 1)[1] for _, rows, _ in ch.inserts for r in rows]
    assert quoted == [
        "RuntimeError)",
        "unreachable: ConnectError)",
        "held: MODEL_CALLS_DISABLED: model calls are switched off)",
        "never run)",
    ]


@pytest.mark.asyncio
async def test_held_batches_count_as_not_yet_extracted() -> None:
    ch = StubCH()
    ch.query_one_returns = [{"n": 3}]
    assert await q.pending_count(org="o", namespace="n", ch=ch) == 3
    sql, params = ch.query_one_calls[0]
    assert "status IN {waiting:Array(String)}" in sql and q.STATUS_RUNNING in params["waiting"]


@pytest.mark.asyncio
async def test_a_hold_uses_the_previous_workers_running_lease() -> None:
    ch = StubCH()
    await q.mark_held(_stored_row(), reason="refused", seconds=60, ch=ch)
    stored = ch.inserts[-1][1][0]
    assert stored["status"] == q.STATUS_RUNNING
    assert stored["lease_until"] > datetime.now(UTC)
    ch.query_all_returns = [[stored]]
    public = await q.list_status(
        org="o", namespace="n", status=q.STATUS_HELD, scope=WHOLE_NAMESPACE, ch=ch
    )
    assert public[0]["status"] == q.STATUS_HELD


_OLD_TEXT = "Code: 210. Connection refused (ch-internal-7:9440) INSERT INTO loom.memory"


@pytest.mark.asyncio
async def test_a_status_read_cuts_what_an_older_build_stored() -> None:
    """A build before `caller_text` stored `<Kind>: <text>` (and keeps doing so through a
    rolling upgrade): `list_status` and `list_own_status` return the label and the kind."""
    stored = {
        "a": f"RuntimeError: {_OLD_TEXT}",
        "b": f"unreachable: ConnectError: {_OLD_TEXT}",
        "c": f"held: TimeoutError: {_OLD_TEXT}",
        "d": "held: MODEL_CALLS_DISABLED: model calls are switched off",
        "e": (
            "dropped: still waiting after 29 days, a day before the 30-day TTL "
            f"(RuntimeError: {_OLD_TEXT})"
        ),
        "f": "dropped: still waiting after 29 days, a day before the 30-day TTL (never run)",
        "g": "dropped: model calls switched off, waited over 7 days",
        "h": "Connection refused (ch-internal-7:9440)",
        "i": "",
        "j": "unreachable: ConnectTimeout",  # what this build writes for a bare kind
    }
    shown = {
        "a": "RuntimeError",
        "b": "unreachable: ConnectError",
        "c": "held: TimeoutError",
        "d": "held: MODEL_CALLS_DISABLED: model calls are switched off",
        "e": "dropped: still waiting after 29 days, a day before the 30-day TTL (RuntimeError)",
        "f": stored["f"],
        "g": stored["g"],
        "h": "",
        "i": "",
        "j": "unreachable: ConnectTimeout",
    }
    rows = [
        _stored_row(
            queue_id=qid,
            status=q.STATUS_RUNNING if text.startswith(q.HELD_LABEL) else q.STATUS_FAILED,
            last_error=text,
        )
        for qid, text in stored.items()
    ]
    ch = StubCH()
    ch.query_all_returns = [list(rows), list(rows)]
    public = await q.list_status(org="o", namespace="n", scope=WHOLE_NAMESPACE, ch=ch)
    own = await q.list_own_status(
        org="o",
        namespace="n",
        queue_ids=list(stored),
        enqueued_by="process:sa:a",
        scope=WHOLE_NAMESPACE,
        ch=ch,
    )
    for read in (public, own):
        assert {r["queue_id"]: r["last_error"] for r in read} == shown
        assert {r["queue_id"] for r in read if r["status"] == q.STATUS_HELD} == {"c", "d"}


def test_the_ttl_drop_follows_the_tables_ttl() -> None:
    from pathlib import Path

    ddl = (Path(__file__).resolve().parents[2] / "schemas" / "schema.sql").read_text()
    table = ddl.split("CREATE TABLE IF NOT EXISTS loom.memory_extraction_queue", 1)[1]
    assert f"TTL enqueued_at + toIntervalDay({q.TTL_DAYS})" in table.split(";", 1)[0]


@pytest.mark.asyncio
async def test_the_enqueuer_rides_its_own_column_and_a_hold_fills_an_old_rows() -> None:
    ch = StubCH()
    await q.enqueue(_input(defer=True), scope=WHOLE_NAMESPACE, ch=ch)
    queued = ch.inserts[-1][1][0]
    assert queued["enqueued_by"] == q.enqueued_actor(queued)  # the payload's, once more
    old = {**_queued("old", "process:sa:t:agent-a", 0), "enqueued_by": ""}  # before the column
    await q.mark_held(old, reason="refused", seconds=60, ch=ch)
    assert ch.inserts[-1][1][0]["enqueued_by"] == "process:sa:t:agent-a"


def test_the_lease_is_raised_above_the_pass_deadline_whatever_it_is_set_to(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.settings import settings

    monkeypatch.setattr(settings, "extraction_queue_max_pass_seconds", 3600.0)
    monkeypatch.setattr(settings, "extraction_queue_lease_seconds", 600)
    assert worker._config_from_settings().lease_seconds == 3660
    # Unset, the deadline is four intervals: 240 s at a 60 s interval.
    monkeypatch.setattr(settings, "extraction_queue_max_pass_seconds", 0.0)
    monkeypatch.setattr(settings, "extraction_queue_interval_seconds", 60)
    monkeypatch.setattr(settings, "extraction_queue_lease_seconds", 120)
    assert worker._config_from_settings().lease_seconds == 300


# ------------------------------------------------ rows written after the run closed

RUN = "cc-s1"
CLOSED_AT = datetime(2026, 9, 12, 9, 0)
REPLAYED_AT = datetime(2026, 9, 12, 9, 5)
OWN_USER = ReadFilters(scope="own_user", user_id="u1", session_id=None)


def _memory_id(n: int) -> str:
    return f"00000000-0000-0000-0000-{n:012d}"


def _run(status: str, **metadata: Any) -> dict[str, Any]:
    """The ledger row of RUN: `active`, or closed with the metadata its close stored."""
    return {
        "org": "o",
        "namespace": "n",
        "agent": "a",
        "user_id": "u1",
        "session_id": "-",
        "run_id": RUN,
        "goal": "a session",
        "user_request": "",
        "expected_outcome": "",
        "environment": "",
        "model": "",
        "consumer": "",
        "status": status,
        "started_at": CLOSED_AT - timedelta(hours=1),
        "completed_at": None if status == "active" else CLOSED_AT,
        "duration_ms": 0,
        "final_response": "",
        "confidence": 0.0,
        "memories_used": [],
        "memories_written": [],
        "metadata": json.dumps(metadata),
    }


class _RunWorld:
    """What a replay and a close read and write for RUN: its ledger row, the live heads
    under it, the ids each version write named, each key's embeddings re-emit, and the
    parameters of each retention read."""

    def __init__(self, run: dict[str, Any] | None) -> None:
        self.run = run
        self.heads: dict[str, Any] = {}
        self.revised: list[list[str]] = []
        self.reemitted: dict[str, list[dict[str, Any]]] = {}
        self.versions: dict[str, int] = {}  # the version each key's memory row was written at
        self.retention_reads: list[dict[str, Any]] = []

    def write(self, n: int, **cols: Any) -> str:
        """A head `k<n>` under RUN at confidence 0.8, as a write lands it; its id."""
        from tests.unit.memory_rows import memory_head

        self.heads[_memory_id(n)] = memory_head(
            org="o",
            namespace="n",
            agent="a",
            user_id="u1",
            memory_id=_memory_id(n),
            memory_key=f"k{n}",
            run_id=RUN,
            **{"confidence": 0.8, **cols},
        )
        return _memory_id(n)

    def confidence(self) -> dict[str, float]:
        return {h.memory_key: h.confidence for h in self.heads.values()}

    async def query_one(self, sql: str, params: Any = None) -> dict[str, Any] | None:
        return self.run if "loom.agent_runs" in sql else None

    async def query_all(self, sql: str, params: Any = None) -> list[dict[str, Any]]:
        if "AS locked" not in sql:  # every read but the retention's finds nothing
            return []
        self.retention_reads.append(dict(params))
        ids = params.get("ids")
        return [
            {
                "memory_id": mid,
                "memory_key": h.memory_key,
                "memory_type": h.memory_type,
                "pinned": int(h.pinned),
                "verified_at": h.verified_at,
                "status": h.status,
                "locked": 0,
            }
            for mid, h in self.heads.items()
            if ids is None or mid in ids
        ]

    async def insert(self, table: str, rows: Any, settings: Any = None) -> None:
        if table == "loom.agent_runs":
            self.run = dict(rows[0])

    async def execute(self, sql: str, params: Any = None) -> None:
        return None

    async def write_versions_by_ids(
        self, org: str, ids: list[str], update: Any, *, namespace: str, ch: Any = None
    ) -> int:
        self.revised.append(list(ids))
        for mid in ids:
            changed = dict(update(self.heads[mid]))
            self.versions[self.heads[mid].memory_key] = changed.pop("version")
            self.heads[mid] = self.heads[mid].model_copy(update=changed)
        return len(ids)

    async def reemit_embedding_rows_for_keys(
        self, items: list[tuple[tuple[str, ...], dict[str, Any]]], **_: Any
    ) -> int:
        for identity, overrides in items:
            self.reemitted.setdefault(identity[-1], []).append(overrides)
        return len(items)


@pytest.fixture
def run_world(monkeypatch: pytest.MonkeyPatch) -> Any:
    """`_RunWorld` under the run ledger and the memory store, with the retention's
    settings fixed: half the confidence, never below 0.05, a 7-day expiry."""
    from server.memory import store as memory_repo
    from server.settings import settings
    from server.tasks.app import run as run_handlers

    def world_of(run: dict[str, Any] | None) -> _RunWorld:
        world = _RunWorld(run)
        monkeypatch.setattr(run_handlers, "get_client", lambda: world)
        monkeypatch.setattr(run_handlers, "_now", lambda: REPLAYED_AT)
        monkeypatch.setattr(memory_repo, "write_versions_by_ids", world.write_versions_by_ids)
        monkeypatch.setattr(
            memory_repo, "reemit_embedding_rows_for_keys", world.reemit_embedding_rows_for_keys
        )
        return world

    monkeypatch.setattr(settings, "memory_expiry_demote_factor", 0.5)
    monkeypatch.setattr(settings, "memory_expiry_demote_floor", 0.05)
    monkeypatch.setattr(settings, "memory_run_complete_expire_days", 7)
    return world_of


async def _replay(monkeypatch: pytest.MonkeyPatch, handler: Any, *, run_id: str = RUN) -> int:
    """One replay of a request that named `run_id`, queued by a token narrowed to u1,
    whose handler is `handler()`: it lands its rows and answers its results."""
    import server.memory.app.extract.handler as mx
    from server.memory.api.models_bulk import MemorySetFromMessagesOutput

    async def stub(input: Any, *, rule_agent: str, replayed: bool) -> MemorySetFromMessagesOutput:
        assert input.run_id == run_id
        return MemorySetFromMessagesOutput(written=await handler())

    monkeypatch.setattr(mx, "handle_memory_set_from_messages", stub)
    payload, _, _ = q.payload_for(_input(run_id=run_id), scope=OWN_USER)
    return await queue.replay_row(
        {"org": "o", "namespace": "n", "user_id": "u1", "payload": payload}
    )


def _wrote(world: _RunWorld, n: int, **cols: Any) -> Any:
    """The handler's result for a row `k<n>` it inserted under RUN."""
    from server.memory.api.models_bulk import _BulkSetResult

    return _BulkSetResult(memory_key=f"k{n}", version=7, memory_id=world.write(n, **cols))


def _restated(n: int) -> Any:
    """The handler's result for a fact that repeats row `k<n>`: no row inserted."""
    from server.memory.api.models_bulk import _BulkSetResult

    return _BulkSetResult(memory_key=f"k{n}", version=0)


async def test_rows_replayed_after_a_demoting_close_are_demoted_once(
    monkeypatch: pytest.MonkeyPatch, run_world: Any
) -> None:
    """Fails when a row extracted after `run.complete(retain="demote")` keeps full
    confidence on its memory row or on its embeddings row, or when a row the close
    already demoted, which the extraction restates, is demoted again."""
    world = run_world(_run("completed", retain="demote"))
    world.write(1, confidence=0.4)  # written before the close, which demoted it

    async def handler() -> list[Any]:
        return [_wrote(world, 2), _restated(1)]

    assert await _replay(monkeypatch, handler) == 2
    assert world.confidence() == {"k1": 0.4, "k2": 0.4}
    assert world.reemitted == {"k2": [{"confidence": 0.4, "version": world.versions["k2"]}]}
    # The retention read names the run and the one row this replay inserted, inside
    # the enqueuer's read scope.
    (read,) = world.retention_reads
    assert (read["rid"], read["ids"]) == (RUN, [_memory_id(2)])
    assert "u1" in read.values()


async def test_rows_replayed_after_an_expiring_close_take_the_expiry(
    monkeypatch: pytest.MonkeyPatch, run_world: Any
) -> None:
    """Fails when a row extracted after `run.complete(retain="expire")` gets no expiry
    on its memory row or on its embeddings row, or a row the close reached gets a
    later one."""
    world = run_world(_run("completed", retain="expire"))
    closes_expiry = CLOSED_AT + timedelta(days=7)
    world.write(1, expires_at=closes_expiry, on_expire="demote")

    async def handler() -> list[Any]:
        return [_wrote(world, 2)]

    assert await _replay(monkeypatch, handler) == 1
    expiry = REPLAYED_AT + timedelta(days=7)
    late = world.heads[_memory_id(2)]
    assert (late.expires_at, late.on_expire, late.confidence) == (expiry, "demote", 0.8)
    assert late.expire_reason == f"run {RUN} completed (retain=expire)"
    assert world.heads[_memory_id(1)].expires_at == closes_expiry
    assert world.reemitted == {"k2": [{"expires_at": expiry, "version": world.versions["k2"]}]}


@pytest.mark.parametrize(
    "run",
    [
        _run("active", retain="demote"),  # the key is a client's until a close writes it
        _run("completed", retain="keep"),
        _run("completed", closed_by="idle", retain="keep"),
        _run("completed"),  # closed by a build that records no mode
        None,
    ],
    ids=["active", "kept", "idle close", "no mode recorded", "no such run"],
)
async def test_a_replay_for_an_active_or_kept_run_changes_nothing(
    monkeypatch: pytest.MonkeyPatch, run_world: Any, run: dict[str, Any] | None
) -> None:
    """Fails when a replay revises its rows under a run that nobody closed with `demote`
    or `expire`: a run still active gets its mode from its own close."""
    world = run_world(run)

    async def handler() -> list[Any]:
        return [_wrote(world, 2)]

    assert await _replay(monkeypatch, handler) == 1
    assert world.confidence() == {"k2": 0.8}  # the handler's row landed, as written
    assert (world.revised, world.reemitted, world.retention_reads) == ([], {}, [])


async def test_a_replay_that_names_no_run_reads_none(
    monkeypatch: pytest.MonkeyPatch, run_world: Any
) -> None:
    """Fails when a request with no run id costs a ledger read, or takes the mode of a
    run stored under the sentinel."""
    world = run_world(_run("completed", retain="demote"))
    ledger_reads: list[str] = []
    point_read = world.query_one

    async def counted(sql: str, params: Any = None) -> Any:
        ledger_reads.append(sql)
        return await point_read(sql, params)

    monkeypatch.setattr(world, "query_one", counted)

    async def handler() -> list[Any]:
        return [_wrote(world, 2)]

    assert await _replay(monkeypatch, handler, run_id="-") == 1
    assert world.confidence() == {"k2": 0.8}
    assert (ledger_reads, world.revised) == ([], [])


async def test_a_replay_keeps_a_pinned_late_row(
    monkeypatch: pytest.MonkeyPatch, run_world: Any
) -> None:
    """Fails when the late retention revises a row the close would have retained: a
    pinned or verified row, an observation or a reflection."""
    world = run_world(_run("completed", retain="demote"))

    async def handler() -> list[Any]:
        return [
            _wrote(world, 2, pinned=True),
            _wrote(world, 3, verified_at=CLOSED_AT),
            _wrote(world, 4, memory_type="episodic"),
            _wrote(world, 5, memory_type="reflection"),
            _wrote(world, 6),
        ]

    assert await _replay(monkeypatch, handler) == 5
    assert world.confidence() == {"k2": 0.8, "k3": 0.8, "k4": 0.8, "k5": 0.8, "k6": 0.4}
    assert world.revised == [[_memory_id(6)]]
    assert world.reemitted == {"k6": [{"confidence": 0.4, "version": world.versions["k6"]}]}


async def test_a_replay_whose_run_closes_mid_handler_demotes_once(
    monkeypatch: pytest.MonkeyPatch, run_world: Any
) -> None:
    """Fails when the run is read after the handler: a `run.complete(retain="demote")`
    that lands while the handler runs demotes the row the handler has written, and the
    replay would then demote it a second time."""
    from server.memory import store as memory_repo
    from server.tasks.api.models_run import RunCompleteInput
    from server.tasks.app import run as run_handlers

    async def no_event(**_: Any) -> None:
        return None

    monkeypatch.setattr(memory_repo, "record_usage_event", no_event)
    world = run_world(_run("active"))

    async def handler() -> list[Any]:
        written = [_wrote(world, 2)]
        closed = await run_handlers.handle_run_complete(
            RunCompleteInput(
                org="o",
                namespace="n",
                run_id=RUN,
                status="completed",
                outcome="none",
                retain="demote",
            )
        )
        assert (closed.retain, closed.demoted) == ("demote", 1)
        return written

    assert await _replay(monkeypatch, handler) == 1
    assert world.run is not None
    assert (world.run["status"], json.loads(world.run["metadata"])) == (
        "completed",
        {"retain": "demote"},
    )
    assert world.confidence() == {"k2": 0.4}
    assert world.revised == [[_memory_id(2)]]  # the close's write, and no second one
    assert world.reemitted == {"k2": [{"confidence": 0.4, "version": world.versions["k2"]}]}


async def test_a_late_retention_that_fails_keeps_the_replays_count(
    monkeypatch: pytest.MonkeyPatch, run_world: Any, caplog: pytest.LogCaptureFixture
) -> None:
    """Fails when an error of the late retention fails the replay: its rows are
    written, and a retry would restate them and reach none."""
    from server.memory import store as memory_repo

    world = run_world(_run("completed", retain="demote"))

    async def refused(*_: Any, **__: Any) -> int:
        raise RuntimeError("the insert was refused")

    monkeypatch.setattr(memory_repo, "write_versions_by_ids", refused)

    async def handler() -> list[Any]:
        return [_wrote(world, 2)]

    with caplog.at_level("WARNING", logger="server.memory.app.run_retention"):
        assert await _replay(monkeypatch, handler) == 1
    assert world.confidence() == {"k2": 0.8}
    assert [r.getMessage() for r in caplog.records if r.name.endswith("run_retention")] == [
        f"run retention failed (non-fatal) for run {RUN}: the insert was refused"
    ]
