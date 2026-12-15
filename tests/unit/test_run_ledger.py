"""run.begin / run.complete / run.get / run.list — the agent run ledger.

Handlers run against a scripted fake ClickHouse; usage events are captured
at `memory_repo.record_usage_event`. Pins the run ledger's contract:
one row per run, `started_at` preserved across begin→complete, `used`
events for memories_used (plus `evidence` only on a positive outcome), and
the derived views (written / observed / recalled / cost) read live.
"""

from __future__ import annotations

import asyncio
import json
from datetime import datetime, timedelta
from typing import Any
from unittest.mock import patch

import pytest
from pydantic import ValidationError

from server.core.datetimes import naive_utc_now_ms
from server.core.errors import NotFoundError
from server.identity.domain.read_scope import WHOLE_NAMESPACE, ReadFilters
from server.tasks.api.models_run import (
    RunBeginInput,
    RunCode,
    RunCommit,
    RunCompleteInput,
    RunGetInput,
    RunListInput,
    RunPending,
)
from server.tasks.store import runs as runs_store
from tests.unit.clickhouse_local import CLICKHOUSE, LocalCH, ddl

T0 = datetime(2026, 9, 11, 12, 0, 0)


class _FakeCH:
    """Scripted CH: `one` and `all` are FIFO answers; every call is recorded."""

    def __init__(self) -> None:
        self.one: list[dict[str, Any] | None] = []
        self.all: list[list[dict[str, Any]]] = []
        self.calls: list[tuple[str, str, dict[str, Any]]] = []
        self.inserted: list[tuple[str, list[dict[str, Any]]]] = []

    async def query_one(self, sql, params=None):
        self.calls.append(("one", sql, params or {}))
        if "FROM loom.run_state" in sql:
            return None  # the scripts hold run rows; no run has live state
        return self.one.pop(0) if self.one else None

    async def query_all(self, sql, params=None):
        self.calls.append(("all", sql, params or {}))
        if "FROM loom.run_intents" in sql:
            return []  # nor intents
        return self.all.pop(0) if self.all else []

    async def insert(self, table, rows, settings=None):
        self.inserted.append((table, rows))

    async def execute(self, sql, params=None):
        self.calls.append(("execute", sql, params or {}))
        if self.execute_error is not None:
            raise self.execute_error

    execute_error: Exception | None = None


def _run_row(**over: Any) -> dict[str, Any]:
    row: dict[str, Any] = {
        "org": "o",
        "namespace": "n",
        "agent": "claude",
        "user_id": "-",
        "session_id": "s1",
        "run_id": "r1",
        "goal": "fix CI",
        "user_request": "CI is red",
        "expected_outcome": "",
        "environment": "",
        "model": "",
        "consumer": "",
        "status": "active",
        "started_at": T0,
        "completed_at": None,
        "duration_ms": 0,
        "final_response": "",
        "confidence": 0.0,
        "memories_used": [],
        "memories_written": [],
        "metadata": '{"k": 1}',
    }
    row.update(over)
    return row


@pytest.fixture
def env(monkeypatch):
    from server.memory import store as memory_repo
    from server.tasks.app import run as h
    from server.tasks.app import run_progress

    fake = _FakeCH()
    events: list[dict[str, Any]] = []

    async def record(**kw):
        events.append(kw)

    async def no_decisions(*_: Any, **__: Any) -> dict[str, Any]:
        return {}

    async def no_code(*_: Any, **__: Any) -> RunCode:
        return RunCode()

    async def no_questions(*_: Any, **__: Any) -> list[Any]:
        return []

    monkeypatch.setattr(memory_repo, "record_usage_event", record)
    # run.get's decisions come from the memory plane's own client, its commits from the
    # code plane's.
    monkeypatch.setattr(run_progress, "decisions_for_runs", no_decisions)
    monkeypatch.setattr(run_progress.run_links, "for_run", no_code)
    # And its questions from the task plane's.
    monkeypatch.setattr(run_progress, "questions_for_run", no_questions)
    monkeypatch.setattr(h, "_now", lambda: datetime(2026, 9, 11, 12, 0, 42, 500000))
    with patch.object(h, "get_client", return_value=fake):
        yield fake, events, h


def test_begin_mints_a_run_id_and_inserts_an_active_row(env) -> None:
    fake, _, h = env
    fake.one.append(None)  # no existing row
    out = asyncio.run(
        h.handle_run_begin(
            RunBeginInput(
                org="o",
                namespace="n",
                agent="claude",
                session_id="s1",
                goal="fix CI",
                user_request="CI is red",
                metadata={"pr": 7},
            )
        )
    )
    assert len(out.run_id) == 32 and out.status == "active"
    assert out.run_id in out.next and "run.complete" in out.next and "memories_used" in out.next
    table, rows = fake.inserted[0]
    assert table == "loom.agent_runs" and len(rows) == 1
    r = rows[0]
    assert r["status"] == "active" and r["session_id"] == "s1" and r["goal"] == "fix CI"
    assert r["metadata"] == '{"pr":7}' and r["completed_at"] is None
    assert set(r) == set(runs_store.RUN_COLUMNS)


def test_begin_with_the_run_sentinel_gets_a_server_made_id(env) -> None:
    """`Agent.call` stamps run_id "-" when the call names no run; it is not an id to claim."""
    fake, _, h = env
    out = asyncio.run(
        h.handle_run_begin(
            RunBeginInput(org="o", namespace="n", agent="claude", run_id="-", goal="fix CI")
        )
    )
    assert len(out.run_id) == 32 and out.run_id != "-"
    assert fake.inserted[0][1][0]["run_id"] == out.run_id
    # Nothing claimed, no prior run row read, and a new run reads no live state.
    assert fake.calls == []


def test_the_begin_hint_names_the_run_on_writes_and_the_header_on_reads(env) -> None:
    fake, _, h = env
    out = asyncio.run(
        h.handle_run_begin(RunBeginInput(org="o", namespace="n", agent="claude", goal="fix CI"))
    )
    # A body run_id on a read filters to the run's rows, so the hint names writes for it.
    as_body = next(s for s in out.next.split(". ") if "Pass it as run_id" in s)
    assert "memory.set" in as_body and "observe.record" in as_body
    assert "memory.search" not in as_body and "memory.ask" not in as_body
    assert "X-Loom-Run-Id" in out.next


def test_begin_with_an_existing_run_id_keeps_the_original_start(env) -> None:
    fake, _, h = env
    fake.one.append(_run_row(started_at=T0))
    out = asyncio.run(
        h.handle_run_begin(
            RunBeginInput(
                org="o", namespace="n", agent="claude", run_id="r1", goal="fix CI (retry)"
            )
        )
    )
    assert out.run_id == "r1"
    assert fake.inserted[0][1][0]["started_at"] == T0  # preserved, not now()


# ---- the run row key the server writes: the session's run ----

SESSION_RUN = "mcp-" + "5e" * 20
OTHER_SESSION_RUN = "mcp-" + "0f" * 20


@pytest.fixture
def mcp_session():
    """The call arrives in an MCP session whose reads are labelled SESSION_RUN."""
    from server.observability import run_context

    token = run_context.set_session_run(SESSION_RUN)
    yield
    run_context.session_run_var.reset(token)


def _stored_metadata(fake: _FakeCH) -> dict[str, Any]:
    """The metadata of the last run row written."""
    rows = [rows[0] for table, rows in fake.inserted if table == "loom.agent_runs"]
    return json.loads(rows[-1]["metadata"])


def _begin(h: Any, **fields: Any) -> Any:
    fields = {"org": "o", "namespace": "n", "agent": "claude", "goal": "fix CI", **fields}
    return asyncio.run(h.handle_run_begin(RunBeginInput(**fields)))


def test_begin_over_mcp_records_the_session_run(env, mcp_session) -> None:
    """Over MCP a session's reads carry the session's run, not the id `run.begin`
    answers, so the run's row names that run: it is what ties those reads to the run."""
    fake, _, h = env
    out = _begin(h, metadata={"pr": 7}, role="Planner")
    assert out.run_id != SESSION_RUN
    assert _stored_metadata(fake) == {"pr": 7, "role": "planner", "session_run": SESSION_RUN}


def test_a_client_cannot_set_session_run(env) -> None:
    """Only the server writes `session_run`: one sent on a begin or on a close is dropped,
    and a close leaves the one the begin recorded."""
    fake, _, h = env
    _begin(h, metadata={"session_run": OTHER_SESSION_RUN, "pr": 7})
    assert _stored_metadata(fake) == {"pr": 7}

    fake.one.append(_run_row(metadata=json.dumps({"session_run": SESSION_RUN})))
    asyncio.run(
        h.handle_run_complete(
            RunCompleteInput(
                org="o",
                namespace="n",
                run_id="r1",
                status="completed",
                metadata={"session_run": OTHER_SESSION_RUN, "note": "x"},
            )
        )
    )
    assert _stored_metadata(fake) == {"session_run": SESSION_RUN, "note": "x", "retain": "keep"}


def _closed_with(env, row: dict[str, Any], **fields: Any) -> dict[str, Any]:
    """The metadata a `run.complete` of `row` with `fields` stores."""
    fake, _, h = env
    fake.one.append(row)
    asyncio.run(
        h.handle_run_complete(
            RunCompleteInput(org="o", namespace="n", run_id="r1", status="completed", **fields)
        )
    )
    return _stored_metadata(fake)


def test_a_close_records_the_retain_mode_it_applied(env, monkeypatch) -> None:
    """Fails when a close stores no `retain`, so a row written under the run later cannot
    take the mode, or when a caller's own `retain` key stands in for the mode applied."""
    from server.settings import settings

    assert _closed_with(env, _run_row(), retain="demote") == {"k": 1, "retain": "demote"}
    # The mode applied, not the key the caller sent on the close or stored at the begin.
    theirs = {"metadata": {"retain": "demote"}}
    assert _closed_with(env, _run_row(metadata='{"retain":"expire"}'), **theirs) == {
        "retain": "keep"
    }
    # With no `retain` on the call, the deployment's default is the mode applied.
    monkeypatch.setattr(settings, "memory_run_complete_retain", "expire")
    assert _closed_with(env, _run_row()) == {"k": 1, "retain": "expire"}
    # A close that replaces an earlier one records its own mode.
    closed = _run_row(status="completed", completed_at=T0, metadata='{"retain":"expire"}')
    assert _closed_with(env, closed, retain="keep") == {"retain": "keep"}


def test_a_cut_metadata_keeps_the_mode_the_close_applied(env) -> None:
    """Fails when metadata past the limit drops `retain`: rows written under the run
    after the close would then keep full standing whatever the closer asked."""
    notes = {"notes": "x" * env[2]._METADATA_LIMIT}
    cut = _closed_with(env, _run_row(), retain="demote", metadata=notes)
    assert cut.pop("_truncated") is True and cut.pop("_bytes") > env[2]._METADATA_LIMIT
    assert cut == {"retain": "demote"}


def test_a_cut_metadata_keeps_no_retain_that_is_not_a_mode(env) -> None:
    """Fails when the marker of a cut metadata carries a `retain` that is no mode: a begin
    stores the client's own key, and a value of any size would pass the limit with it."""
    fake, _, h = env
    _begin(h, metadata={"retain": "x" * (h._METADATA_LIMIT + 1)})
    stored = [rows[0] for table, rows in fake.inserted if table == "loom.agent_runs"][-1]
    assert len(stored["metadata"]) < h._METADATA_LIMIT
    cut = json.loads(stored["metadata"])
    assert cut.pop("_truncated") is True and cut.pop("_bytes") > h._METADATA_LIMIT
    assert cut == {}
    # A short value that is no mode goes with the other keys.
    other = {"retain": ["demote"], "notes": "x" * h._METADATA_LIMIT}
    assert set(json.loads(h._metadata_json(other))) == {"_truncated", "_bytes"}


def _closed_retain(env, row: dict[str, Any] | None, run_id: str = "r1") -> str:
    fake, _, h = env
    fake.one.append(row)
    try:
        mode: str = asyncio.run(h.closed_retain("o", "n", run_id))
    finally:
        fake.one.clear()
    return mode


@pytest.mark.parametrize("mode", ["demote", "expire"])
def test_a_closed_run_answers_the_mode_its_close_recorded(env, mode: str) -> None:
    """Fails when the mode a close recorded is not read back for a later write."""
    fake, _, _ = env
    closed = _run_row(status="completed", completed_at=T0, metadata=json.dumps({"retain": mode}))
    assert _closed_retain(env, closed) == mode
    assert fake.calls[-1][2] == {"org": "o", "ns": "n", "rid": "r1"}


def test_a_run_that_recorded_no_acting_mode_answers_none(env) -> None:
    """Fails when a later write is revised under a run nobody closed with `demote` or
    `expire`: one still active (whatever its metadata says), closed with `keep`, closed
    with no mode recorded, closed with a value that is no mode, or missing."""
    fake, _, _ = env
    done = {"status": "completed", "completed_at": T0}
    assert _closed_retain(env, _run_row(metadata='{"retain":"demote"}')) == ""
    assert _closed_retain(env, _run_row(**done, metadata='{"retain":"keep"}')) == ""
    assert _closed_retain(env, _run_row(**done)) == ""
    assert _closed_retain(env, _run_row(**done, metadata='{"retain":["demote"]}')) == ""
    assert _closed_retain(env, None) == ""
    # A request that names no run reads none.
    fake.calls.clear()
    assert _closed_retain(env, None, run_id="-") == "" and fake.calls == []


def test_another_users_closed_run_answers_no_mode() -> None:
    """Fails when a narrowed caller's rows are revised by the close of a run outside its
    read scope: that run answers as a missing one does."""
    from server.identity.domain.read_scope import read_filters_bound
    from server.tasks.app import run as h

    fake = _FakeCH()
    closed = _run_row(
        user_id="u2", status="completed", completed_at=T0, metadata='{"retain":"demote"}'
    )
    fake.one += [closed, closed]
    own = ReadFilters(scope="own_user", user_id="u1", session_id=None)
    with patch.object(h, "get_client", return_value=fake):
        with read_filters_bound(None, own):
            assert asyncio.run(h.closed_retain("o", "n", "r1")) == ""
        with read_filters_bound(None, WHOLE_NAMESPACE):
            assert asyncio.run(h.closed_retain("o", "n", "r1")) == "demote"


def test_a_client_in_an_mcp_session_gets_the_sessions_run_not_the_one_it_sent(
    env, mcp_session
) -> None:
    fake, _, h = env
    _begin(h, metadata={"session_run": OTHER_SESSION_RUN})
    assert _stored_metadata(fake) == {"session_run": SESSION_RUN}


def test_a_resent_begin_keeps_the_session_run(env) -> None:
    """A begin re-sent outside the session (a retry over HTTP) replaces the client's
    metadata and keeps the session run the row names."""
    fake, _, h = env
    fake.one.append(_run_row(metadata=json.dumps({"session_run": SESSION_RUN, "pr": 7})))
    _begin(h, run_id="r1", metadata={"attempt": 2})
    assert _stored_metadata(fake) == {"attempt": 2, "session_run": SESSION_RUN}


def test_a_begin_resent_in_another_session_names_that_session(env, mcp_session) -> None:
    fake, _, h = env
    fake.one.append(_run_row(metadata=json.dumps({"session_run": OTHER_SESSION_RUN})))
    _begin(h, run_id="r1")
    assert _stored_metadata(fake) == {"session_run": SESSION_RUN}


def test_a_resent_begin_keeps_no_session_run_of_another_form(env) -> None:
    """A build that does not reserve the key stores what a client sends there: a value
    that is not a session run id names no session and is not carried on."""
    fake, _, h = env
    fake.one.append(_run_row(metadata=json.dumps({"session_run": "r-of-another-run"})))
    _begin(h, run_id="r1")
    assert _stored_metadata(fake) == {}


def test_truncated_metadata_keeps_the_session_run(env) -> None:
    """Metadata past the limit is replaced by a marker. The marker keeps `implicit`,
    `subject` and a `session_run` of the session-run form; one of another form goes."""
    _, _, h = env
    kept = {"implicit": True, "subject": "sa:t", "session_run": SESSION_RUN}
    cut = json.loads(h._metadata_json({**kept, "notes": "x" * h._METADATA_LIMIT}))
    assert cut.pop("_truncated") is True and cut.pop("_bytes") > h._METADATA_LIMIT
    assert cut == kept

    other_form = {"session_run": "r-of-another-run"}
    cut = json.loads(h._metadata_json({**other_form, "notes": "x" * h._METADATA_LIMIT}))
    assert set(cut) == {"_truncated", "_bytes"}


def test_truncated_metadata_keeps_the_off_record_mark(env) -> None:
    """Fails when metadata past the limit drops a coding plugin's off-the-record mark: the
    run would then fold as hollow on the Runs page. Only the shapes the plugin sends are
    kept."""
    _, _, h = env
    mark = {"off_record": True, "off_record_spans": 2}
    end = {**mark, "session_end_reason": "exit", "notes": "x" * h._METADATA_LIMIT}
    cut = _closed_with(env, _run_row(), metadata=end)
    assert cut.pop("_truncated") is True and cut.pop("_bytes") > h._METADATA_LIMIT
    assert cut == {"retain": "keep", **mark}
    for other in (
        {"off_record": "true", "off_record_spans": True},
        {"off_record": 1, "off_record_spans": -1},
        {"off_record": False, "off_record_spans": 1001},
        {"off_record_spans": 2.0},
    ):
        cut = json.loads(h._metadata_json({**other, "notes": "x" * h._METADATA_LIMIT}))
        assert set(cut) == {"_truncated", "_bytes"}, other


def test_complete_unknown_run_is_not_found(env) -> None:
    fake, _, h = env
    fake.one.append(None)
    with pytest.raises(NotFoundError):
        asyncio.run(
            h.handle_run_complete(
                RunCompleteInput(org="o", namespace="n", run_id="nope", status="completed")
            )
        )
    assert fake.inserted == []


def _complete_r1(h) -> Any:
    return asyncio.run(
        h.handle_run_complete(
            RunCompleteInput(org="o", namespace="n", run_id="r1", status="completed")
        )
    )


def test_complete_drops_the_runs_claim_after_closing_it(env, monkeypatch) -> None:
    fake, _, h = env
    fake.one.append(_run_row())
    _complete_r1(h)
    drops = [c for c in fake.calls if c[0] == "execute" and "agent_run_claims DELETE" in c[1]]
    assert [c[2] for c in drops] == [{"k": '["o", "n", "r1"]'}]
    assert fake.inserted, "the closed row lands before the claim goes"


def test_a_failed_claim_drop_does_not_fail_the_close(env, monkeypatch) -> None:
    fake, _, h = env
    fake.execute_error = RuntimeError("Keeper unavailable")
    fake.one.append(_run_row())
    assert _complete_r1(h).status == "completed"


def test_complete_credits_used_memories_and_positive_evidence(env, monkeypatch) -> None:
    from server.settings import settings

    monkeypatch.setattr(settings, "search_trace_log_enabled", True)
    fake, events, h = env
    fake.one.append(_run_row())  # existing run
    fake.all.append(
        [  # key -> id (dup id)
            {"memory_id": "id-a", "memory_key": "ci:flaky"},
            {"memory_id": "id-a", "memory_key": "ci:flaky"},
            {"memory_id": "id-b", "memory_key": "runner:image"},
        ]
    )
    fake.all.append([{"memory_key": "ci:fix:2026-09-11"}])  # written under run
    fake.one.append({"n": 4})  # observations
    fake.all.append([{"memory_key": "ci:flaky"}, {"memory_key": "x"}])  # recalled
    out = asyncio.run(
        h.handle_run_complete(
            RunCompleteInput(
                org="o",
                namespace="n",
                run_id="r1",
                status="completed",
                final_response="Pinned the runner image.",
                confidence=0.9,
                memories_used=["ci:flaky", "runner:image", "ci:flaky", " "],
            )
        )
    )
    assert out.status == "completed" and out.duration_ms == 42_500  # from started_at
    assert out.used_applied == 2 and out.evidence_applied == 2
    assert out.memories_written == ["ci:fix:2026-09-11"]
    assert out.observations == 4 and out.recalled == 2
    kinds = sorted((e["memory_id"], e["event_type"]) for e in events)
    assert kinds == [("id-a", "evidence"), ("id-a", "used"), ("id-b", "evidence"), ("id-b", "used")]
    assert all(e["agent"] == "claude" for e in events)
    # the terminal row replaces the active one: same run_id + started_at.
    table, rows = fake.inserted[-1]
    r = rows[0]
    assert (r["run_id"], r["started_at"], r["status"]) == ("r1", T0, "completed")
    assert r["memories_used"] == ["ci:flaky", "runner:image"]
    assert r["memories_written"] == ["ci:fix:2026-09-11"]
    assert r["final_response"] == "Pinned the runner image." and r["confidence"] == 0.9
    assert r["completed_at"] is not None and r["metadata"] == '{"k":1,"retain":"keep"}'


def test_failed_run_records_used_and_harm_but_no_evidence(env) -> None:
    """A failed run costs the memories it used: `used` still
    says the agent relied on the row, `harm` says the run ended badly, and no
    `evidence` is earned. Only memories_used are charged — the recalled set
    is never touched."""
    fake, events, h = env
    fake.one.append(_run_row())
    fake.all.append([{"memory_id": "id-a", "memory_key": "ci:flaky"}])
    fake.all.append([])  # written
    fake.one.append({"n": 0})  # observations
    out = asyncio.run(
        h.handle_run_complete(
            RunCompleteInput(
                org="o", namespace="n", run_id="r1", status="failed", memories_used=["ci:flaky"]
            )
        )
    )
    assert out.used_applied == 1 and out.evidence_applied == 0 and out.harm_applied == 1
    assert [e["event_type"] for e in events] == ["used", "harm"]
    assert all(e["memory_id"] == "id-a" and e["agent"] == "claude" for e in events)
    assert out.recalled == -1  # trace log off: absence of telemetry is not zero


def test_complete_labels_the_session_with_the_client_outcome(env) -> None:
    """The client's outcome is the session's label too — written
    as source=client so it outranks a later judged reading. `none` and a run
    without a session write nothing."""
    fake, events, h = env
    fake.one.append(_run_row(confidence=0.0))
    fake.all.append([])  # used keys (none)
    fake.all.append([])  # written
    fake.one.append({"n": 0})  # observations
    asyncio.run(
        h.handle_run_complete(
            RunCompleteInput(org="o", namespace="n", run_id="r1", status="failed")
        )
    )
    labels = [(t, rows[0]) for t, rows in fake.inserted if t == "loom.session_outcomes_by_user"]
    assert len(labels) == 1
    row = labels[0][1]
    assert (row["session_id"], row["outcome"], row["source"], row["run_id"]) == (
        "s1",
        "negative",
        "client",
        "r1",
    )
    assert row["confidence"] == 1.0 and row["agent"] == "claude"

    fake.inserted.clear()
    fake.one.append(_run_row(session_id="-"))
    fake.all.append([])
    fake.all.append([])
    fake.one.append({"n": 0})
    asyncio.run(
        h.handle_run_complete(
            RunCompleteInput(org="o", namespace="n", run_id="r1", status="completed")
        )
    )
    assert all(t != "loom.session_outcomes_by_user" for t, _ in fake.inserted)


def test_cancelled_run_records_used_only(env) -> None:
    """outcome none (cancelled, or the plugin's SessionEnd close): neither
    evidence nor harm — the hook knows the run ended, not how."""
    fake, events, h = env
    fake.one.append(_run_row())
    fake.all.append([{"memory_id": "id-a", "memory_key": "ci:flaky"}])
    fake.all.append([])
    fake.one.append({"n": 0})
    out = asyncio.run(
        h.handle_run_complete(
            RunCompleteInput(
                org="o", namespace="n", run_id="r1", status="cancelled", memories_used=["ci:flaky"]
            )
        )
    )
    assert (out.used_applied, out.evidence_applied, out.harm_applied) == (1, 0, 0)
    assert [e["event_type"] for e in events] == ["used"]
    assert all(
        t != "loom.session_outcomes_by_user" for t, _ in fake.inserted
    )  # `none` labels nothing


def test_outcome_override_and_explicit_duration(env) -> None:
    fake, events, h = env
    fake.one.append(_run_row())
    fake.all.append([{"memory_id": "id-a", "memory_key": "k"}])
    fake.all.append([])
    fake.one.append({"n": 0})
    out = asyncio.run(
        h.handle_run_complete(
            RunCompleteInput(
                org="o",
                namespace="n",
                run_id="r1",
                status="completed",
                memories_used=["k"],
                outcome="none",
                duration_ms=1234,
                weight=3,
            )
        )
    )
    assert out.duration_ms == 1234
    assert [(e["event_type"], e["event_count"]) for e in events] == [("used", 3)]


def test_get_derives_written_observed_recalled_and_run_cost(env) -> None:
    fake, _, h = env
    fake.one.append(
        _run_row(status="completed", completed_at=T0, duration_ms=5, memories_used=["ci:flaky"])
    )
    fake.all.append([{"memory_key": "w1"}, {"memory_key": "w2"}])
    fake.one.append({"n": 3})
    # trace log off -> recalled query is skipped entirely
    fake.one.append({"turns": 12, "cost": 0.4321})
    out = asyncio.run(h.handle_run_get(RunGetInput(org="o", namespace="n", run_id="r1")))
    assert out.found and out.run is not None
    assert out.run.status == "completed" and out.run.memories_used == ["ci:flaky"]
    assert out.run.started_at == "2026-09-11T12:00:00.000Z" and out.run.metadata == {"k": 1}
    assert out.memories_written == ["w1", "w2"] and out.observations == 3
    assert out.recalled == -1 and out.turns == 12 and out.cost_usd == 0.4321
    cost_call = [c for c in fake.calls if "agent_turn_usage" in c[1]][0]
    assert cost_call[2]["sid"] == "s1"


def test_begin_stores_the_budget_and_complete_carries_it(env) -> None:
    fake, _, h = env
    fake.one.append(None)
    asyncio.run(
        h.handle_run_begin(
            RunBeginInput(
                org="o",
                namespace="n",
                agent="claude",
                session_id="s1",
                goal="g",
                budget_usd=1.5,
                budget_seconds=600,
            )
        )
    )
    row = fake.inserted[0][1][0]
    assert row["budget_usd"] == 1.5 and row["budget_seconds"] == 600

    fake.inserted.clear()
    fake.one[:] = [_run_row(budget_usd=1.5, budget_seconds=600)]
    asyncio.run(
        h.handle_run_complete(
            RunCompleteInput(org="o", namespace="n", run_id="r1", status="completed")
        )
    )
    closed = next(rows[0] for table, rows in fake.inserted if table == "loom.agent_runs")
    assert closed["status"] == "completed"
    assert closed["budget_usd"] == 1.5 and closed["budget_seconds"] == 600


def test_the_session_id_is_stored_as_sent(env) -> None:
    # cost.record_turns keys turns by the session id as sent, so the run must too.
    fake, _, h = env
    asyncio.run(
        h.handle_run_begin(
            RunBeginInput(
                org="o", namespace="n", agent="a", goal="g", session_id=" s1 ", budget_usd=1.0
            )
        )
    )
    row = next(rows[0] for table, rows in fake.inserted if table == "loom.agent_runs")
    assert row["session_id"] == " s1 "


def test_a_resent_begin_that_moves_session_drops_the_cost_budget(env) -> None:
    # The cost budget was set for s1's turns, so it does not follow the run to s2.
    fake, _, h = env
    fake.one[:] = [_run_row(budget_usd=1.5, budget_seconds=600)]
    out = asyncio.run(
        h.handle_run_begin(
            RunBeginInput(
                org="o", namespace="n", agent="claude", run_id="r1", goal="g", session_id="s2"
            )
        )
    )
    row = next(rows[0] for table, rows in fake.inserted if table == "loom.agent_runs")
    assert row["session_id"] == "s2" and row["budget_usd"] == 0.0 and row["budget_seconds"] == 600
    assert "budget_usd was dropped" in out.next and "session_id=s2" in out.next


def test_a_resent_begin_without_a_budget_keeps_the_runs_budget(env) -> None:
    fake, _, h = env
    fake.one.append(_run_row(budget_usd=1.5, budget_seconds=600))
    asyncio.run(
        h.handle_run_begin(
            RunBeginInput(org="o", namespace="n", agent="claude", run_id="r1", goal="retry")
        )
    )
    row = next(rows[0] for table, rows in fake.inserted if table == "loom.agent_runs")
    assert row["budget_usd"] == 1.5 and row["budget_seconds"] == 600
    # The session the budget is counted from stays with it.
    assert row["session_id"] == "s1"


def _get_with(env, row: dict[str, Any], cost: float) -> Any:
    fake, _, h = env
    fake.one.append(row)
    fake.all.append([])
    fake.one.append({"n": 0})
    fake.one.append({"turns": 3, "cost": cost})
    return asyncio.run(h.handle_run_get(RunGetInput(org="o", namespace="n", run_id="r1")))


def test_get_names_the_budgets_an_active_run_went_past(env) -> None:
    # _now is 42.5 s after T0.
    out = _get_with(env, _run_row(budget_usd=1.0, budget_seconds=30), cost=1.25)
    assert out.elapsed_seconds == 42
    assert out.over_budget == ["cost", "time"]


def test_get_within_budget_or_without_one_names_nothing(env) -> None:
    within = _get_with(env, _run_row(budget_usd=2.0, budget_seconds=60), cost=1.25)
    assert within.over_budget == []
    no_budget = _get_with(env, _run_row(), cost=99.0)
    assert no_budget.over_budget == [] and no_budget.run.budget_usd == 0.0


def test_a_closed_run_is_timed_on_the_servers_clock(env) -> None:
    # The client reported 10 ms; the server saw the run open for 90 s.
    closed = datetime(2026, 9, 11, 12, 1, 30)
    row = _run_row(status="completed", completed_at=closed, duration_ms=10, budget_seconds=60)
    out = _get_with(env, row, cost=0.0)
    assert out.elapsed_seconds == 90 and out.over_budget == ["time"]


def test_a_cost_budget_needs_a_session() -> None:
    # Refused by the request model, before run.begin claims the run id.
    for blank in ("-", "", " "):
        with pytest.raises(ValidationError, match="session_id"):
            RunBeginInput(
                org="o", namespace="n", agent="a", goal="g", session_id=blank, budget_usd=1.0
            )
    RunBeginInput(org="o", namespace="n", agent="a", goal="g", session_id="s1", budget_usd=1.0)
    RunBeginInput(org="o", namespace="n", agent="a", goal="g", budget_seconds=60)


def _cost_query(fake: Any) -> tuple[str, dict[str, Any]]:
    return [(c[1], c[2]) for c in fake.calls if "agent_turn_usage" in c[1]][0]


def test_cost_counts_the_turns_made_while_the_run_was_open(env) -> None:
    fake, _, _ = env
    closed_at = datetime(2026, 9, 11, 12, 0, 5)
    _get_with(env, _run_row(status="completed", completed_at=closed_at, duration_ms=5000), 0.1)
    sql, params = _cost_query(fake)
    assert "turn_at >= {since" in sql and "turn_at <= {until" in sql
    assert (params["since"], params["until"]) == (T0, closed_at)

    fake.calls.clear()
    _get_with(env, _run_row(), 0.1)  # active: up to now
    _, params = _cost_query(fake)
    assert (params["since"], params["until"]) == (T0, datetime(2026, 9, 11, 12, 0, 42, 500000))


def test_get_reports_the_turns_it_could_not_price(env) -> None:
    fake, _, h = env
    fake.one.append(_run_row(budget_usd=0.01))
    fake.all.append([])
    fake.one.append({"n": 0})
    fake.one.append({"turns": 2, "unpriced": 1, "cost": 0.0})
    out = asyncio.run(h.handle_run_get(RunGetInput(org="o", namespace="n", run_id="r1")))
    # An unpriced turn costs 0, so it cannot trip the cost budget.
    assert out.turns == 2 and out.unpriced_turns == 1 and out.over_budget == []


def test_a_run_without_a_session_reads_no_cost(env) -> None:
    fake, _, h = env
    fake.one.append(_run_row(session_id="-"))
    fake.all.append([])
    fake.one.append({"n": 0})
    out = asyncio.run(h.handle_run_get(RunGetInput(org="o", namespace="n", run_id="r1")))
    assert out.turns == 0 and out.cost_usd == 0.0
    assert not [c for c in fake.calls if "agent_turn_usage" in c[1]]


def test_a_read_of_run_get_that_fails_raises_its_own_error(env, monkeypatch) -> None:
    """The decisions are read beside the run's other reads; a read that fails still
    raises its own error, never a group of them, so the transport maps it as before."""
    fake, _, h = env
    fake.one.append(_run_row())

    async def failing(*_: Any, **__: Any) -> int:
        raise LookupError("written keys")

    monkeypatch.setattr(h.runs_store, "written_keys", failing)
    with pytest.raises(LookupError, match="written keys"):
        asyncio.run(h.handle_run_get(RunGetInput(org="o", namespace="n", run_id="r1")))


def test_a_begin_refuses_a_requirement_id_given_twice(env) -> None:
    fake, _, h = env
    from server.core.errors import ValidationError as Refused

    with pytest.raises(Refused, match="requirement ids must be unique: R1"):
        _begin(h, requirements=[{"id": "R1"}, {"id": "R2"}, {"id": "R1", "text": "again"}])
    # Refused before the claim and the row: nothing is written.
    assert fake.calls == [] and fake.inserted == []


def test_requirements_are_bounded_on_the_wire() -> None:
    for refused in (
        {"id": ""},
        {"id": "has space"},
        {"id": "x" * 41},
        {"id": "R", "text": "t" * 301},
    ):
        with pytest.raises(ValidationError):
            RunBeginInput(org="o", namespace="n", agent="a", goal="g", requirements=[refused])
    with pytest.raises(ValidationError):
        RunBeginInput(
            org="o",
            namespace="n",
            agent="a",
            goal="g",
            requirements=[{"id": f"R{i}"} for i in range(21)],
        )


def test_get_answers_the_stored_summary_requirements_and_decisions(env, monkeypatch) -> None:
    fake, _, h = env
    from server.memory.api.models_decision import DecisionRow
    from server.tasks.app import run_progress

    asked: list[tuple[Any, ...]] = []

    async def decisions(org: str, ns: str, run_ids: list[str], *, per_run: int) -> dict[str, Any]:
        asked.append((org, ns, run_ids, per_run))
        return {"r1": [DecisionRow(memory_key="d1", outcome="pin the image", run_id="r1")]}

    monkeypatch.setattr(run_progress, "decisions_for_runs", decisions)
    row = _run_row(
        summary='{"done":"pinned the image","dropped":["a retry loop"]}',
        requirements='[{"id":"R1","text":"CI is green"},{"id":"R2","text":""}]',
    )
    out = _get_with(env, row, cost=0.0)
    assert out.summary is not None and out.summary.done == "pinned the image"
    assert out.summary.dropped == ["a retry loop"]
    assert [(r.id, r.text, r.covered) for r in out.requirements] == [
        ("R1", "CI is green", False),
        ("R2", "", False),
    ]
    assert [d.memory_key for d in out.decisions] == ["d1"]
    # One read for the run, in its namespace.
    assert asked == [("o", "n", ["r1"], 50)]


def _summary(name: str, latest: str, streak: int, failing: int, **over: Any) -> dict[str, Any]:
    """A row of the summaries read, its times as the driver answers them."""
    epoch = datetime(1970, 1, 1)
    return {
        "namespace": "n",
        "run_id": "r1",
        "name": name,
        "last_ran_at": T0,
        "failures": failing,
        "last_fail": epoch,
        "reqs": [],
        "req_pass": ([], []),
        "latest_result": latest,
        "streak_n": streak,
        "failing_n": failing,
        "failing_since_ms": 0,
        **over,
    }


def test_get_answers_the_runs_checks_their_coverage_and_a_failing_streak(env, monkeypatch) -> None:
    """pytest passed naming R1 after its last failure; ruff failed three times in a row:
    R1 is covered, R2 is not, and the run reads stuck on the repeated failure."""
    from server.tasks.app import run_progress

    ms = lambda at: int((at - datetime(1970, 1, 1)).total_seconds() * 1000)  # noqa: E731
    failing_since = T0 - timedelta(minutes=3)
    rows = [
        _summary("ruff", "fail", 3, 3, failing_since_ms=ms(failing_since), last_fail=T0),
        _summary(
            "pytest",
            "pass",
            1,
            0,
            reqs=["R1"],
            req_pass=(["R1"], [ms(T0)]),
            last_fail=T0 - timedelta(minutes=1),
        ),
    ]
    asked: list[Any] = []

    async def summaries(ch: Any, org: str, pairs: Any, *, concurrency: int = 1) -> Any:
        asked.append((org, pairs))
        return rows

    async def recent(ch: Any, org: str, ns: str, run_id: str, *, limit: int) -> Any:
        asked.append((ns, run_id, limit))
        return [
            {
                "check_id": "c1",
                "name": "ruff",
                "command": "ruff check",
                "result": "fail",
                "summary": "2 errors",
                "requirement": "",
                "source": "ci",
                "subagent": "",
                "ran_at": T0,
                "duration_ms": 120,
                "actor": "svc:ci",
            }
        ]

    async def state(ch: Any, org: str, ns: str, run_id: str) -> dict[str, Any]:
        return {"actor": "human:ana@x.io", "live_signal_at": T0, "turn_open": True}

    monkeypatch.setattr(run_progress.checks_store, "summaries", summaries)
    monkeypatch.setattr(run_progress.checks_store, "recent", recent)
    monkeypatch.setattr(run_progress.state_store, "fetch_state", state)
    row = _run_row(requirements='[{"id":"R1","text":"CI is green"},{"id":"R2","text":""}]')
    out = _get_with(env, row, cost=0.0)
    assert [(r.id, r.covered) for r in out.requirements] == [("R1", True), ("R2", False)]
    assert [(c.name, c.latest, c.streak, c.requirements) for c in out.checks] == [
        ("pytest", "pass", 1, ["R1"]),
        ("ruff", "fail", 3, []),
    ]
    assert out.checks[1].model_dump() == {
        "name": "ruff",
        "latest": "fail",
        "streak": 3,
        "failures": 3,
        "last_ran_at": "2026-09-11T12:00:00.000Z",
        "requirements": [],
    }
    (listed,) = out.check_runs
    assert (listed.check_id, listed.ran_at, listed.actor) == (
        "c1",
        "2026-09-11T12:00:00.000Z",
        "svc:ci",
    )
    assert out.state is not None and (out.state.state, out.state.reason) == (
        "stuck",
        "repeated_failure",
    )
    assert out.state.state_since == "2026-09-11T11:57:00.000Z"
    assert ("o", [("n", "r1")]) in asked and ("n", "r1", 200) in asked


def test_a_failed_check_read_answers_none_and_says_so(env, monkeypatch) -> None:
    from server.observability import degradations
    from server.tasks.app import run_progress

    async def failing(*_: Any, **__: Any) -> Any:
        raise RuntimeError("run_checks unreadable")

    monkeypatch.setattr(run_progress.checks_store, "summaries", failing)
    noted: list[tuple[str, str]] = []
    monkeypatch.setattr(degradations, "partial", lambda p, e, r="": noted.append((p, e)))
    out = _get_with(env, _run_row(requirements='[{"id":"R1"}]'), cost=0.0)
    assert out.found and out.checks == [] and out.check_runs == []
    assert [(r.id, r.covered) for r in out.requirements] == [("R1", False)]
    assert noted == [("run_get", "checks_failed")]


def test_get_reads_a_malformed_or_empty_column_as_none(env) -> None:
    out = _get_with(env, _run_row(summary="{not json", requirements='{"id":"R1"}'), cost=0.0)
    assert out.summary is None and out.requirements == []
    out = _get_with(env, _run_row(summary="", requirements="[]"), cost=0.0)
    assert out.summary is None and out.requirements == [] and out.decisions == []


def test_a_failed_decision_read_answers_none_and_says_so(env, monkeypatch) -> None:
    from server.observability import degradations
    from server.tasks.app import run_progress

    async def failing(*_: Any, **__: Any) -> dict[str, Any]:
        raise RuntimeError("records unreadable")

    monkeypatch.setattr(run_progress, "decisions_for_runs", failing)
    noted: list[tuple[str, str]] = []
    monkeypatch.setattr(degradations, "partial", lambda p, e, r="": noted.append((p, e)))
    out = _get_with(env, _run_row(summary='{"done":"x","dropped":[]}'), cost=0.0)
    assert out.found and out.decisions == [] and out.summary is not None
    assert noted == [("run_get", "decisions_failed")]


def test_a_failed_live_state_read_answers_none_and_says_so(env, monkeypatch) -> None:
    from server.observability import degradations
    from server.tasks.app import run_progress

    async def failing(*_: Any, **__: Any) -> None:
        raise RuntimeError("run_state unreadable")

    monkeypatch.setattr(run_progress.state_store, "fetch_state", failing)
    noted: list[tuple[str, str]] = []
    monkeypatch.setattr(degradations, "partial", lambda p, e, r="": noted.append((p, e)))
    out = _get_with(env, _run_row(), cost=0.0)
    assert out.found and out.state is None and out.own is False
    assert noted == [("run_get", "state_failed")]


def test_get_lists_the_runs_intents_in_its_repository(env, monkeypatch) -> None:
    from server.tasks.app import run_progress

    asked: list[tuple[str, ...]] = []

    async def state(ch: Any, org: str, ns: str, run_id: str) -> dict[str, Any]:
        return {"repo_id": "aaaaaaaaaa", "actor": ""}

    async def for_run(ch: Any, org: str, repo_id: str, ns: str, run_id: str) -> Any:
        asked.append((org, repo_id, ns, run_id))
        seen = {"seen_first": T0, "seen_last": T0 + timedelta(minutes=5)}
        key = {"repo_id": repo_id, "path": "src/a.py", "symbol": "", "source": "edited"}
        return [{**key, "kind": "path", **seen}]

    monkeypatch.setattr(run_progress.state_store, "fetch_state", state)
    monkeypatch.setattr(run_progress.intent_store, "for_run", for_run)
    out = _get_with(env, _run_row(), cost=0.0)
    assert [i.model_dump() for i in out.intents] == [
        {
            "repo_id": "aaaaaaaaaa",
            "path": "src/a.py",
            "symbol": "",
            "source": "edited",
            "kind": "path",
            "first_seen": "2026-09-11T12:00:00.000Z",
            "last_seen": "2026-09-11T12:05:00.000Z",
        }
    ]
    assert not out.intents_expired
    assert asked == [("o", "aaaaaaaaaa", "n", "r1")]


@pytest.mark.parametrize(
    ("days", "stored", "expired"),
    [
        (40, {"repo_id": "aaaaaaaaaa", "actor": ""}, True),
        (1, {"repo_id": "aaaaaaaaaa", "actor": ""}, False),
        (31, {"repo_id": "", "actor": ""}, True),
        (31, None, True),
        (29, None, False),
    ],
    ids=["older", "younger", "no-repository", "no-state", "no-state-younger"],
)
def test_a_run_older_than_its_intents_says_they_expired(
    env, monkeypatch, days: int, stored: dict[str, Any] | None, expired: bool
) -> None:
    """Read from the run's row: a state row expires with the intents, so a run whose
    state is gone, or names no repository, is judged by when it began too."""
    from server.tasks.app import run_progress

    async def state(ch: Any, org: str, ns: str, run_id: str) -> dict[str, Any] | None:
        return stored

    async def for_run(*_: Any, **__: Any) -> list[dict[str, Any]]:
        return []

    monkeypatch.setattr(run_progress.state_store, "fetch_state", state)
    monkeypatch.setattr(run_progress.intent_store, "for_run", for_run)
    started = naive_utc_now_ms() - timedelta(days=days)
    out = _get_with(env, _run_row(started_at=started), cost=0.0)
    assert out.intents == [] and out.intents_expired is expired


def test_a_run_with_no_live_state_lists_its_intents_in_any_repository(env, monkeypatch) -> None:
    """A run an older build began records under the repository its call names: with no
    state to name one, its intents are read in every repository."""
    from server.tasks.app import run_progress

    asked: list[str] = []

    async def for_run(ch: Any, org: str, repo_id: str, ns: str, run_id: str) -> Any:
        asked.append(repo_id)
        seen = {"seen_first": T0, "seen_last": T0}
        return [
            {"repo_id": repo, "path": "src/a.py", "symbol": "", "source": "edited", "kind": "path"}
            | seen
            for repo in ("aaaaaaaaaa", "bbbbbbbbbb")
        ]

    monkeypatch.setattr(run_progress.intent_store, "for_run", for_run)
    started = naive_utc_now_ms() - timedelta(days=31)
    out = _get_with(env, _run_row(started_at=started), cost=0.0)
    # One path in two repositories is two intents, each naming its repository.
    assert [(i.repo_id, i.path, i.kind) for i in out.intents] == [
        ("aaaaaaaaaa", "src/a.py", "path"),
        ("bbbbbbbbbb", "src/a.py", "path"),
    ]
    assert not out.intents_expired
    assert asked == [""]


@pytest.mark.parametrize("repo_id", ["aaaaaaaaaa", ""])
def test_a_code_index_row_is_listed_only_to_a_reader_of_that_index(
    env, monkeypatch, repo_id: str
) -> None:
    """A writer who reads the code index recorded a diff: its callers (one in a group
    member) and its symbol at its file. A viewer of the namespace who cannot read a
    repository's code namespace is listed none of that repository's, as run.intent
    answers none of them: any would show that the repository is indexed. Its files and
    unplaced symbols are listed to anyone, with or without a live state naming the
    repository."""
    from server.tasks.app import repo_ref, run_progress

    async def state(ch: Any, org: str, ns: str, run_id: str) -> dict[str, Any]:
        return {"repo_id": repo_id, "actor": ""}

    rows = [
        ("aaaaaaaaaa", "billing/models.py", "", "path"),
        ("aaaaaaaaaa", "", "pkg.unknown", "symbol"),
        ("aaaaaaaaaa", "billing/models.py", "pkg.Invoice", "symbol"),
        ("aaaaaaaaaa", "billing/api.py", "pkg.Invoice", "radius"),
        ("bbbbbbbbbb", "svc/use.py", "pkg.Invoice", "radius"),
    ]

    async def for_run(*_: Any, **__: Any) -> list[dict[str, Any]]:
        seen = {"seen_first": T0, "seen_last": T0, "source": "edited"}
        return [{"repo_id": r, "path": p, "symbol": s, "kind": k, **seen} for r, p, s, k in rows]

    gated: list[str] = []

    async def readable(org: str, repo: str, *, noted_as: str) -> str:
        gated.append(repo)
        return "code-acme-lib" if repo == "bbbbbbbbbb" else ""

    monkeypatch.setattr(run_progress.state_store, "fetch_state", state)
    monkeypatch.setattr(run_progress.intent_store, "for_run", for_run)
    monkeypatch.setattr(repo_ref, "readable_code_namespace", readable)
    out = _get_with(env, _run_row(), cost=0.0)
    assert [(i.repo_id, i.path, i.symbol, i.kind) for i in out.intents] == [
        rows[0],
        rows[1],
        rows[4],
    ]
    assert sorted(gated) == ["aaaaaaaaaa", "bbbbbbbbbb"], "each repository is gated once"


def test_an_mcp_session_run_reads_no_intents(env, monkeypatch) -> None:
    """A run that records no intents never reads as one whose intents expired."""
    from server.tasks.app import run_progress

    asked: list[str] = []

    async def for_run(ch: Any, org: str, repo_id: str, ns: str, run_id: str) -> Any:
        asked.append(run_id)
        return []

    monkeypatch.setattr(run_progress.intent_store, "for_run", for_run)
    started = naive_utc_now_ms() - timedelta(days=40)
    out = _get_with(env, _run_row(run_id="mcp-" + "a" * 40, started_at=started), cost=0.0)
    assert out.intents == [] and out.intents_expired is False
    assert asked == []


@pytest.mark.parametrize("unread", ["state", "intents"])
def test_intents_that_could_not_be_read_never_read_as_expired(env, monkeypatch, unread) -> None:
    from server.observability import degradations
    from server.tasks.app import run_progress

    async def state(ch: Any, org: str, ns: str, run_id: str) -> dict[str, Any]:
        if unread == "state":
            raise RuntimeError("run_state unreadable")
        return {"repo_id": "aaaaaaaaaa", "actor": ""}

    async def for_run(*_: Any, **__: Any) -> Any:
        raise RuntimeError("run_intents unreadable")

    monkeypatch.setattr(run_progress.state_store, "fetch_state", state)
    monkeypatch.setattr(run_progress.intent_store, "for_run", for_run)
    noted: list[tuple[str, str]] = []
    monkeypatch.setattr(degradations, "partial", lambda p, e, r="": noted.append((p, e)))
    started = naive_utc_now_ms() - timedelta(days=40)
    out = _get_with(env, _run_row(started_at=started), cost=0.0)
    assert out.intents == [] and out.intents_expired is False
    assert noted == [("run_get", f"{unread}_failed")]


def test_get_answers_the_runs_commits_from_the_repository_its_state_names(env, monkeypatch) -> None:
    from server.tasks.app import run_progress

    asked: list[tuple[str, ...]] = []

    async def for_run(org: str, ns: str, run_id: str, repo_id: str) -> RunCode:
        asked.append((org, ns, run_id, repo_id))
        return RunCode(
            commits=[RunCommit(sha="a" * 40, repo_id="abc1234567", state="pending")],
            pending=[RunPending(sha="a" * 40, repo_id="abc1234567", cause="not_merged")],
        )

    async def state(ch: Any, org: str, ns: str, run_id: str) -> dict[str, Any]:
        return {"actor": "human:ana@x.io", "repo_id": "abc1234567"}

    monkeypatch.setattr(run_progress.run_links, "for_run", for_run)
    monkeypatch.setattr(run_progress.state_store, "fetch_state", state)
    out = _get_with(env, _run_row(), cost=0.0)
    assert asked == [("o", "n", "r1", "abc1234567")]
    assert [c.sha for c in out.code.commits] == ["a" * 40]
    assert out.code.pending[0].cause == "not_merged"


def test_a_failed_code_read_answers_empty_and_says_so(env, monkeypatch) -> None:
    from server.observability import degradations
    from server.tasks.app import run_progress

    async def failing(*_: Any, **__: Any) -> RunCode:
        raise RuntimeError("links unreadable")

    monkeypatch.setattr(run_progress.run_links, "for_run", failing)
    noted: list[tuple[str, str]] = []
    monkeypatch.setattr(degradations, "partial", lambda p, e, r="": noted.append((p, e)))
    out = _get_with(env, _run_row(), cost=0.0)
    assert out.found and out.code == RunCode()
    assert noted == [("run_get", "code_failed")]


def test_get_missing_run(env) -> None:
    fake, _, h = env
    fake.one.append(None)
    out = asyncio.run(h.handle_run_get(RunGetInput(org="o", namespace="n", run_id="zz")))
    assert out.found is False and out.run is None


def test_list_filters_and_orders_newest_first(env) -> None:
    fake, _, h = env
    fake.all.append([_run_row(run_id="r2"), _run_row(run_id="r1")])
    fake.one.append({"n": 2})
    out = asyncio.run(
        h.handle_run_list(
            RunListInput(org="o", namespace="n", agent="claude", status="active", limit=2)
        )
    )
    assert [r.run_id for r in out.runs] == ["r2", "r1"]
    kind, sql, params = fake.calls[0]
    assert "FROM loom.agent_runs FINAL" in sql and "ORDER BY started_at DESC" in sql
    assert "agent = {agent:String}" in sql and "status = {status:String}" in sql
    assert "session_id" not in sql.split("WHERE", 1)[1]
    assert params == {
        "org": "o",
        "ns": "n",
        "lim": 2,
        "off": 0,
        "agent": "claude",
        "status": "active",
    }
    # default: no memory-activity clause
    assert "memories_used" not in sql.split("WHERE", 1)[1].split("ORDER BY", 1)[0]


def test_list_memory_activity_is_a_where_clause_not_a_client_slice(env) -> None:
    """The Runs page's fold runs inside the query so LIMIT counts visible
    runs — otherwise the newest 100 of a chatty consumer can all be hollow."""
    fake, _, h = env
    fake.all.append([_run_row(run_id="r9", memories_used=["k"])])
    fake.one.append({"n": 1})
    out = asyncio.run(
        h.handle_run_list(RunListInput(org="o", namespace="n", memory_activity="with", limit=100))
    )
    assert [r.run_id for r in out.runs] == ["r9"]
    # The page and its count run side by side; the page is the statement with an ORDER BY.
    pages = [(sql, params) for _, sql, params in fake.calls if "ORDER BY" in sql]
    sql, params = pages[0]
    clause = sql.split("WHERE", 1)[1].split("ORDER BY", 1)[0]
    assert runs_store.MEMORY_ACTIVE in clause
    assert params == {"org": "o", "ns": "n", "lim": 100, "off": 0}
    # The count beside the page filters the same rows.
    (count,) = [sql for _, sql, _ in fake.calls if "count()" in sql]
    assert runs_store.MEMORY_ACTIVE in count

    fake.all.append([])
    fake.one.append({"n": 0})
    asyncio.run(h.handle_run_list(RunListInput(org="o", namespace="n", memory_activity="without")))
    pages = [sql for _, sql, _ in fake.calls if "ORDER BY" in sql]
    assert len(pages) == 2
    sql = pages[1]
    assert runs_store.HOLLOW in sql.split("WHERE", 1)[1]

    with pytest.raises(ValidationError):
        RunListInput(org="o", namespace="n", memory_activity="hollow")  # type: ignore[arg-type]


@pytest.mark.skipif(CLICKHOUSE is None, reason="needs the clickhouse binary")
def test_list_memory_activity_keeps_off_record_runs() -> None:
    """The fold on the production table: `with` keeps a run that relied on or wrote a
    memory and one a coding plugin marked off the record, also in a cut marker; `without`
    keeps the rest, a mark that is not `true` included. The page and its count agree."""
    rows = [
        # run_id, memories_used, memories_written, metadata
        ("used", "['k']", "[]", "{}"),
        ("written", "[]", "['k']", "{}"),
        ("off", "[]", "[]", '{"off_record":true,"off_record_spans":1}'),
        ("cut", "[]", "[]", '{"_truncated":true,"_bytes":9000,"off_record":true}'),
        ("hollow", "[]", "[]", '{"session_end_reason":"exit"}'),
        ("not-off", "[]", "[]", '{"off_record":false}'),
        ("said-off", "[]", "[]", '{"off_record":"true"}'),
    ]
    values = ", ".join(
        f"('o', 'n', 'a', '{run_id}', 'g', {used}, {written}, '{meta}')"
        for run_id, used, written, meta in rows
    )
    ch = LocalCH(
        ddl("agent_runs"),
        "INSERT INTO loom.agent_runs "
        "(org, namespace, agent, run_id, goal, memories_used, memories_written, metadata) "
        f"VALUES {values}",
    )

    def listed(fold: str) -> tuple[list[str], int]:
        page = asyncio.run(
            runs_store.list_runs(
                ch, "o", "n", where=[fold], params={}, limit=10, offset=0, order_by="started_desc"
            )
        )
        n = asyncio.run(runs_store.count_runs(ch, "o", "n", where=[fold], params={}))
        return sorted(r["run_id"] for r in page), n

    assert listed(runs_store.MEMORY_ACTIVE) == (["cut", "off", "used", "written"], 4)
    assert listed(runs_store.HOLLOW) == (["hollow", "not-off", "said-off"], 3)


def test_run_ops_are_registered_and_run_list_is_mcp_hidden() -> None:
    from server.operations.base import Role
    from server.operations.registry import OPERATIONS_BY_NAME
    from server.operations.toolsets import _MCP_HIDDEN_OPS

    assert OPERATIONS_BY_NAME["run.begin"].required_role == Role.WRITER
    assert OPERATIONS_BY_NAME["run.complete"].idempotent is False
    assert OPERATIONS_BY_NAME["run.get"].required_role == Role.VIEWER
    assert "run.list" in _MCP_HIDDEN_OPS and "run.get" not in _MCP_HIDDEN_OPS


def test_next_hint_only_under_a_run() -> None:
    from server.memory.api.models_common import run_next_hint

    assert run_next_hint(None) == "" and run_next_hint("-") == "" and run_next_hint("") == ""
    hint = run_next_hint("r9")
    assert hint.startswith("run_id=r9") and "run.complete" in hint and "memories_used" in hint


def test_procedural_memories_used_land_a_procedure_run(env, monkeypatch) -> None:
    """A procedure the agent relied on is a procedure the agent ran: the same
    report lands one procedure.record_run row (empty path — loom never guesses
    the steps; ok = the run's outcome) so the evolve worker has a ledger.
    Non-procedural keys and `none` outcomes record nothing."""
    fake, events, h = env
    recorded: list[Any] = []

    async def _record(inp: Any) -> Any:
        recorded.append(inp)
        return type("Out", (), {"memory_key": inp.memory_key, "version": 0, "run_stats": {}})()

    monkeypatch.setattr("server.memory.app.procedure.handle_procedure_record_run", _record)

    fake.one.append(_run_row())
    fake.all.append(
        [
            {
                "mid": "id-a",
                "memory_key": "ci:flaky",
                "memory_type": "semantic",
                "agent": "claude",
                "user_id": "-",
                "session_id": "-",
            },
            {
                "mid": "id-p",
                "memory_key": "proc:deploy",
                "memory_type": "procedural",
                "agent": "ops-bot",
                "user_id": "-",
                "session_id": "-",
            },
        ]
    )
    fake.all.append([])
    fake.one.append({"n": 0})
    out = asyncio.run(
        h.handle_run_complete(
            RunCompleteInput(
                org="o",
                namespace="n",
                run_id="r1",
                status="failed",
                final_response="rollback",
                confidence=0.4,
                memories_used=["ci:flaky", "proc:deploy"],
            )
        )
    )
    assert out.procedure_runs_recorded == 1
    assert out.used_applied == 2 and out.harm_applied == 2
    (inp,) = recorded
    assert inp.memory_key == "proc:deploy" and inp.ok is False and inp.path == []
    assert inp.agent == "ops-bot" and inp.org == "o" and inp.namespace == "n"
    assert inp.note.startswith("run.complete r1")

    # outcome "none": the run says nothing about the procedure → no ledger row.
    recorded.clear()
    fake.one.append(_run_row())
    fake.all.append(
        [
            {
                "mid": "id-p",
                "memory_key": "proc:deploy",
                "memory_type": "procedural",
                "agent": "ops-bot",
                "user_id": "-",
                "session_id": "-",
            }
        ]
    )
    fake.all.append([])
    fake.one.append({"n": 0})
    out = asyncio.run(
        h.handle_run_complete(
            RunCompleteInput(
                org="o",
                namespace="n",
                run_id="r1",
                status="completed",
                outcome="none",
                memories_used=["proc:deploy"],
            )
        )
    )
    assert out.procedure_runs_recorded == 0 and recorded == []


class _SqlCH:
    def __init__(self) -> None:
        self.sql: list[str] = []

    async def query_all(self, sql, params=None):
        self.sql.append(sql)
        return []

    async def query_one(self, sql, params=None):
        self.sql.append(sql)
        return {"n": 0}


def test_a_narrowed_runs_written_keys_and_observations_stay_in_its_scope() -> None:
    only_u = ReadFilters(scope="own_user", user_id="u", session_id=None)
    for scope, bounded in ((only_u, True), (WHOLE_NAMESPACE, False)):
        ch = _SqlCH()
        asyncio.run(runs_store.written_keys(ch, "o", "n", "r", scope=scope))
        asyncio.run(runs_store.observation_count(ch, "o", "n", "r", scope=scope))
        assert all(("scope_uid" in s) is bounded for s in ch.sql), ch.sql


@pytest.mark.parametrize("toolset", ["atomic", "all"])
def test_mcp_offers_the_time_budget_but_not_the_cost_one(toolset: str) -> None:
    # MCP hides session_id, so a model could never satisfy budget_usd's session rule.
    from server.transport import mcp_tools

    tools = asyncio.run(mcp_tools._tools_descriptor(toolset=toolset))
    begin = next(t for t in tools if t["name"] == "loom_run_begin")
    assert "budget_seconds" in begin["inputSchema"]["properties"]
    assert "budget_usd" not in begin["inputSchema"]["properties"]


def test_a_cost_budget_is_kept_to_six_places() -> None:
    # run.get rounds cost to 6 places, so the budget it is compared with is too.
    inp = RunBeginInput(
        org="o", namespace="n", agent="a", goal="g", session_id="s1", budget_usd=1.23456789
    )
    assert inp.budget_usd == 1.234568
    # One that would round to no budget is refused, not read as "keep the old one".
    with pytest.raises(ValidationError):
        RunBeginInput(org="o", namespace="n", agent="a", goal="g", session_id="s1", budget_usd=4e-7)
    smallest = RunBeginInput(
        org="o", namespace="n", agent="a", goal="g", session_id="s1", budget_usd=6e-7
    )
    assert smallest.budget_usd == 0.000001


# ------------------------------------------------------------ the sweep's client leg

IDLE = 14_400
NOW = datetime(2026, 9, 11, 12, 0, 42, 500000)  # the `env` fixture's clock
BEGUN = NOW - timedelta(hours=5)
PICKED_VERSION = 1_789_000_000_000_000_000


def _picked(row: dict[str, Any]) -> dict[str, Any]:
    """`row` as the sweep's candidate read answers it."""
    return {
        **{k: row[k] for k in ("org", "namespace", "run_id")},
        "version": PICKED_VERSION,
    }


def _sweep_client_runs(env, monkeypatch, row: dict[str, Any] | None, last: datetime | None) -> Any:
    """One pass of the client leg over a run begun five hours ago: the candidate read
    picks it, the re-read answers `row`, and the event ledger's newest request under it
    is `last`. Returns how many closed and each close as `_complete` received it."""
    fake, _, h = env
    fake.all.append([_picked(_run_row(started_at=BEGUN))])
    fake.one += [row, {"last": last}]
    closes: list[RunCompleteInput] = []
    complete = h._complete

    async def spy(ch: Any, input: RunCompleteInput, existing: Any, **options: Any) -> Any:
        closes.append(input)
        return await complete(ch, input, existing, **options)

    monkeypatch.setattr(h, "_complete", spy)
    try:
        return asyncio.run(h.close_idle_client_runs(IDLE)), closes
    finally:
        monkeypatch.setattr(h, "_complete", complete)
        fake.one.clear()


def test_the_sweep_closes_a_client_run_no_request_named(env, monkeypatch) -> None:
    fake, events, _ = env
    closed, closes = _sweep_client_runs(env, monkeypatch, _run_row(started_at=BEGUN), None)
    assert closed == 1
    (c,) = closes
    assert (c.status, c.outcome, c.retain) == ("completed", "none", "keep")
    ((table, (written,)),) = fake.inserted
    assert table == "loom.agent_runs"
    assert (written["status"], written["completed_at"]) == ("completed", NOW)
    assert json.loads(written["metadata"]) == {"k": 1, "closed_by": "idle", "retain": "keep"}
    # One second of ns above the version the sweep read: a begin or complete that landed
    # since stands, and the session brief fills since, each one above the row it read, do
    # not.
    assert written["version"] == PICKED_VERSION + 1_000_000_000
    assert events == []  # no outcome: nothing credited
    kind, sql, params = fake.calls[0]
    assert kind == "all" and "ORDER BY rand()" in sql and params == {"idle": IDLE, "lim": 500}
    # The re-read takes the row only while it is still the version the sweep picked.
    assert fake.calls[1][2]["version"] == PICKED_VERSION


def test_the_sweep_leaves_a_run_a_request_named_within_the_window(env, monkeypatch) -> None:
    fake, _, _ = env
    row = _run_row(started_at=BEGUN)
    inside = NOW - timedelta(seconds=IDLE)
    assert _sweep_client_runs(env, monkeypatch, row, inside) == (0, [])
    # A row written since the pick (the re-read finds no such version) is left too.
    assert _sweep_client_runs(env, monkeypatch, None, None) == (0, [])
    assert fake.inserted == []
    # One millisecond outside the window closes it.
    closed, _ = _sweep_client_runs(env, monkeypatch, row, inside - timedelta(milliseconds=1))
    assert closed == 1 and len(fake.inserted) == 1


def test_an_idle_close_lasts_until_the_last_request(env, monkeypatch) -> None:
    fake, _, _ = env
    row = _run_row(started_at=BEGUN)
    _sweep_client_runs(env, monkeypatch, row, BEGUN + timedelta(minutes=30))
    assert fake.inserted[-1][1][0]["duration_ms"] == 30 * 60 * 1000
    # The ledger is read from the run's start on, whatever the token or namespace.
    since = [p for _, sql, p in fake.calls if "maxOrNull(ts)" in sql]
    assert since == [{"org": "o", "rid": "r1", "since": BEGUN}]
    # With no request left in the ledger the close lasts 1 ms: 0 is "from the start until now".
    _sweep_client_runs(env, monkeypatch, row, None)
    assert fake.inserted[-1][1][0]["duration_ms"] == 1


@pytest.mark.skipif(CLICKHOUSE is None, reason="needs the clickhouse binary")
def test_the_sweep_never_closes_a_worker_row_or_an_implicit_run_twice() -> None:
    """The candidate statement on the production table: of the runs begun and last
    written before the window, it takes the client's, never a worker's row or an MCP
    session's implicit run (the first leg's), nor one that is closed or was begun or
    written inside the window."""
    hours = "now64(3) - INTERVAL {} HOUR"
    ns_ago = "toUInt64(toUnixTimestamp64Nano(now64(9) - INTERVAL {} HOUR))"
    rows = [
        # run_id, environment, status, started hours ago, written hours ago
        ("idle", "", "active", 6, 6),
        ("idle-named-mcp", "mcp", "active", 6, 6),
        ("cur-1700000000", "worker", "active", 6, 6),
        ("mcp-" + "0" * 40, "mcp", "active", 6, 6),
        ("closed", "", "completed", 6, 6),
        ("begun-lately", "", "active", 1, 1),
        ("begun-again-lately", "", "active", 6, 1),
    ]
    values = ", ".join(
        f"('o', 'n', 'a', '{run_id}', 'g', '{environment}', '{status}', "
        f"{hours.format(started)}, {ns_ago.format(written)})"
        for run_id, environment, status, started, written in rows
    )
    ch = LocalCH(
        ddl("agent_runs"),
        "INSERT INTO loom.agent_runs "
        "(org, namespace, agent, run_id, goal, environment, status, started_at, version) "
        f"VALUES {values}",
    )
    picked = asyncio.run(runs_store.idle_client_runs(ch, idle_seconds=IDLE, limit=10))
    assert sorted(r["run_id"] for r in picked) == ["idle", "idle-named-mcp"]
    assert all(r["org"] == "o" and r["namespace"] == "n" and r["version"] for r in picked)
    assert len(asyncio.run(runs_store.idle_client_runs(ch, idle_seconds=IDLE, limit=1))) == 1


def test_zero_turns_the_client_leg_off_and_keeps_the_implicit_one(env) -> None:
    fake, _, h = env
    assert asyncio.run(h.close_idle_runs(1800, 0)) == (0, 0)
    (implicit,) = fake.calls
    assert "JSONExtractBool(metadata, 'implicit')" in implicit[1]
    assert implicit[2] == {"idle": 1800, "lim": 500}
    fake.calls.clear()
    assert asyncio.run(h.close_idle_runs(1800, IDLE)) == (0, 0)
    assert [params["idle"] for _, _, params in fake.calls] == [1800, IDLE]
    assert "environment != 'worker'" in fake.calls[1][1]


def test_a_callers_complete_after_an_idle_close_drops_the_mark(env) -> None:
    fake, _, h = env
    fake.one.append(
        _run_row(
            status="completed",
            completed_at=T0,
            duration_ms=1,
            metadata='{"k": 1, "closed_by": "idle"}',
        )
    )
    out = asyncio.run(
        h.handle_run_complete(
            RunCompleteInput(
                org="o", namespace="n", run_id="r1", status="failed", metadata={"pr": 7}
            )
        )
    )
    assert out.status == "failed"
    written = fake.inserted[-1][1][0]
    assert written["status"] == "failed" and "version" not in written  # the clock's version
    assert json.loads(written["metadata"]) == {"k": 1, "pr": 7, "retain": "keep"}
