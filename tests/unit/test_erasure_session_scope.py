"""The session erasure scope: one session's raw turns of one namespace, erased alone.

The request and its ledger round trip, which readers wait for a session saga (memory
intake of that session only), the saga's steps and census, its resume, and the name a
namespace's open session saga keeps in use. CH-free but for the clickhouse-local cases.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
from pydantic import ValidationError

from server.cli import hygiene, instance_export
from server.core.ch import driver_params
from server.core.errors import BackendUnavailableError
from server.core.errors import ValidationError as LoomValidationError
from server.erasure.api.erasure import ErasureExportInput, ErasureRequestInput
from server.erasure.app import handlers, ledger_reads, replay, saga
from server.erasure.app.saga_steps import SESSION_STEPS, authority_steps
from server.erasure.domain.failure_reason import ABANDONED_REASON_PREFIX
from server.erasure.domain.ledger_sql import UNFINISHED_REACHING, unfinished_reaching_params
from server.erasure.domain.scopes import (
    SESSION_TABLES,
    census_scope_type,
    may_cover,
    may_cover_intake,
    parse_session_scope,
)
from server.erasure.store import census as erasure_census
from server.erasure.store import ledger as erasure_ledger
from server.erasure.workers import recovery
from server.identity.store import namespace_census
from server.knowledge.domain.session_refs import NO_SESSION
from server.memory.store import code_links, conflict_resolver, refusals
from tests.unit.clickhouse_local import CLICKHOUSE, KeptCH, LocalCH, ddl
from tests.unit.erasure_saga_stub import saga_runner

ORG = "o"
NS = "team"
# The steps a session saga runs under the ClickHouse authority, these tests' own.
STEP_NAMES = [name for name, _ in authority_steps(SESSION_STEPS)]
needs_clickhouse = pytest.mark.skipif(CLICKHOUSE is None, reason="clickhouse not installed")


def _scope(namespace: str = NS, session_id: str = "s1") -> str:
    return json.dumps({"namespace": namespace, "session_id": session_id}, sort_keys=True)


def _request(scope_value: str, **over: Any) -> ErasureRequestInput:
    return ErasureRequestInput(
        org=ORG, scope_type="session", scope_value=scope_value, requester="r", **over
    )


# ---------------------------------------------------------------- the request


@pytest.mark.parametrize("session_id", ["-", ""])
def test_sentinel_session_id_refused(session_id: str) -> None:
    with pytest.raises(ValidationError, match=NO_SESSION):
        _request(_scope(session_id=session_id))


def test_a_session_scope_holding_a_lone_surrogate_is_refused() -> None:
    """Fails when a scope value UTF-8 cannot encode validates: no ledger row can hold it."""
    with pytest.raises(ValidationError, match="lone surrogate"):
        _request('{"namespace": "team", "session_id": "s\ud800"}')


@pytest.mark.parametrize(
    "scope_value",
    [
        _scope(session_id="s\ud800"),
        _scope(session_id="-\ud800"),
        _scope(namespace=f"{NS}\udfff"),
    ],
    ids=["session id", "a dash and a surrogate", "namespace"],
)
async def test_a_request_for_a_session_spelling_a_lone_surrogate_is_refused(
    monkeypatch: pytest.MonkeyPatch, scope_value: str
) -> None:
    """Fails when `erasure.request` registers a saga for a session id or namespace that
    the scope's own JSON spells as an escape and UTF-8 cannot encode: no statement can
    bind it, so the saga could not finish. The refusal names the field, never the value."""
    begun: list[Any] = []

    async def _begin(input: Any) -> None:
        begun.append(input)

    monkeypatch.setattr(handlers, "begin_erasure", _begin)
    assert scope_value.isascii()
    with pytest.raises(LoomValidationError) as refused:
        await handlers.handle_erasure_request(_request(scope_value))
    detail = refused.value.to_detail()
    assert detail["code"] == "VALIDATION_FAILED" and detail["field"] == "scope_value"
    assert "lone surrogate" in detail["message"] and detail["message"].isascii()
    assert begun == []
    # The parser reads the scope as written, which a stored row needs.
    scope = parse_session_scope(scope_value)
    assert {"namespace": scope.namespace, "session_id": scope.session_id} == json.loads(scope_value)


@pytest.mark.parametrize(
    "scope_value",
    [
        json.dumps({"namespace": NS}),
        json.dumps({"namespace": NS, "session_id": "s1", "purge": False}),
        json.dumps({"namespace": "", "session_id": "s1"}),
        json.dumps({"namespace": NS, "session_id": 7}),
        json.dumps([NS, "s1"]),
        "team/s1",
        _scope(session_id="s" * 257),
        _scope(namespace="acl-" + "a" * 24),
    ],
)
def test_a_session_scope_names_one_session_of_one_namespace(scope_value: str) -> None:
    with pytest.raises(ValidationError, match="session scope_value"):
        _request(scope_value)


def test_a_session_scope_keeps_the_default_external_only() -> None:
    assert _request(_scope()).external
    with pytest.raises(ValidationError, match="external=false"):
        _request(_scope(), external=False)


def test_there_is_no_session_export() -> None:
    with pytest.raises(ValidationError):
        ErasureExportInput(org=ORG, scope_type="session", scope_value=_scope(), requester="r")  # type: ignore[arg-type]


def test_session_input_round_trips_from_ledger_row() -> None:
    """The recovery worker, `loom reconcile` and `erasure-re-verify` rebuild the request
    from its ledger row, and each passes the validator with the scope as written."""
    row = {
        "id": "e1",
        "org": ORG,
        "scope_type": "session",
        "scope_value": _scope(),
        "requester": "human:alice",
        "urgency": "normal",
        "purge": True,
        "mirror_marked": False,
        "requested_at": datetime(2026, 1, 2),
    }
    rebuilt = [
        saga.input_from_ledger_row(row),
        replay._request(row)[0],
        hygiene._re_verify_input(row, skip_external=False),
    ]
    for input in rebuilt:
        assert (input.scope_type, input.scope_value, input.requester) == (
            "session",
            _scope(),
            "human:alice",
        )


def test_a_session_scope_is_counted_as_itself() -> None:
    assert census_scope_type("session") == "session"
    assert census_scope_type("user_id") == "user_id"
    assert census_scope_type("namespace_list") == "namespace"


# ---------------------------------------------------------------- who waits for it


def test_may_cover_false() -> None:
    """A session saga deletes raw turns, which no reader `may_cover` serves waits for."""
    assert not may_cover("session", _scope(), NS)
    assert may_cover("namespace", NS, NS)


@pytest.mark.parametrize(
    ("scope_value", "namespace", "sessions", "covers"),
    [
        (_scope(), NS, {"s1"}, True),
        (_scope(), NS, {"s1", "s2"}, True),
        (_scope(), NS, {"s2"}, False),
        (_scope(), "other", {"s1"}, False),
        (_scope(), NS, set(), False),
        ("{", NS, set(), True),  # unreadable: every row waits
    ],
)
def test_may_cover_intake(
    scope_value: str, namespace: str, sessions: set[str], covers: bool
) -> None:
    assert may_cover_intake("session", scope_value, namespace, sessions) is covers


def test_may_cover_intake_reads_any_other_scope_as_may_cover() -> None:
    assert may_cover_intake("namespace", NS, NS, set())
    assert not may_cover_intake("namespace", "other", NS, {"s1"})
    assert may_cover_intake("user_id", "u", NS, set())


def _policy_row(session_id: str, namespace: str = NS) -> dict[str, Any]:
    identity = {
        "org": ORG,
        "namespace": namespace,
        "agent": "a",
        "user_id": "u",
        "session_id": session_id,
        "memory_key": "k",
    }
    return refusals.content_policy_row(identity, "User drinks green tea.")


async def _open_session_saga(ch: KeptCH, scope_value: str, *, days_ago: float = 0) -> None:
    await ch.execute(
        "INSERT INTO loom.erasure_requests"
        " (id, org, scope_type, scope_value, requester, status, requested_at)"
        " VALUES (generateUUIDv4(), {org:String}, 'session', {v:String}, 'r', 'in_progress',"
        " now() - toIntervalSecond({ago:UInt32}))",
        {"org": ORG, "v": scope_value, "ago": int(days_ago * 86400)},
    )


@needs_clickhouse
async def test_teammate_intake_not_fenced(tmp_path: Path) -> None:
    """While a session saga runs, a write of another session of the namespace, or of
    another namespace, passes; a late write of the session itself (a replay of its turns)
    waits, so the saga leaves no evidence behind."""
    ch = KeptCH(tmp_path, ddl("memory_refusals"), ddl("erasure_requests"))
    await _open_session_saga(ch, _scope())
    await refusals.check_clickhouse(ch, [_policy_row("s2")])
    await refusals.check_clickhouse(ch, [_policy_row("s1", namespace="other")])
    await refusals.check_clickhouse(ch, [_policy_row("-")])
    with pytest.raises(BackendUnavailableError, match="waits for an unfinished erasure"):
        await refusals.check_clickhouse(ch, [_policy_row("s2"), _policy_row("s1")])


@needs_clickhouse
async def test_other_namespace_sagas_never_fill_the_page(tmp_path: Path) -> None:
    """The ClickHouse ledger read leaves out other namespaces' session sagas, so any number
    of them lets a write through."""
    ch = KeptCH(tmp_path, ddl("memory_refusals"), ddl("erasure_requests"))
    await ch.execute(
        "INSERT INTO loom.erasure_requests (id, org, scope_type, scope_value, requester, status)"
        " SELECT generateUUIDv4(number), 'o', 'session',"
        ' concat(\'{"namespace": "other-\', toString(number), \'", "session_id": "s1"}\'),'
        " 'r', 'queued' FROM numbers({n:UInt32})",
        {"n": refusals._ERASURE_ROWS + 1},
    )
    await refusals.check_clickhouse(ch, [_policy_row("s1")])


@needs_clickhouse
async def test_a_finished_session_saga_stops_fencing(tmp_path: Path) -> None:
    """The ledger read filters scope before FINAL and status after it: a saga whose newest
    checkpoint is `completed` holds back nothing, though an older one was `in_progress`."""
    ch = KeptCH(tmp_path, ddl("memory_refusals"), ddl("erasure_requests"))
    await ch.execute(
        "INSERT INTO loom.erasure_requests"
        " (id, org, scope_type, scope_value, requester, status, version)"
        " SELECT toUUID('00000000-0000-0000-0000-000000000001'), {org:String}, 'session',"
        " {v:String}, 'r', status, version"
        " FROM values('status String, version UInt64', ('in_progress', 1), ('completed', 2))",
        {"org": ORG, "v": _scope()},
    )
    await refusals.check_clickhouse(ch, [_policy_row("s1")])


class _PgLedger:
    """A Postgres connection whose ledger read lists the given unfinished erasures, as its
    statement would, and whose refusal table matches nothing."""

    def __init__(self, *erasures: tuple[str, str]) -> None:
        self.erasures = erasures

    async def fetch(self, sql: str, *args: Any) -> list[dict[str, Any]]:
        # Only a session's value is read as JSON, inside its own CASE branch.
        assert "WHEN 'session' THEN scope_value::jsonb->>'namespace' = $2" in sql
        return [{"units": -1, "erasure_type": t, "erasure_value": v} for t, v in self.erasures]


async def test_the_postgres_ledger_read_waits_for_the_session_s_own_rows_only() -> None:
    conn = _PgLedger(("session", _scope()))
    await refusals.check_postgres(conn, [_policy_row("s2")])
    with pytest.raises(BackendUnavailableError, match="waits for an unfinished erasure"):
        await refusals.check_postgres(conn, [_policy_row("s1")])


@needs_clickhouse
async def test_unfinished_reaching_skips_session_rows() -> None:
    """The past-time and code-index readers wait for every scope that may reach their
    namespace but a session's."""
    sagas = [
        ("namespace", NS),
        ("user_id", "u"),
        ("namespace_list", '["team"]'),
        ("session", _scope()),
    ]
    params = unfinished_reaching_params(ORG, NS, "u", 0, 0)
    rows = await LocalCH().query_all(
        "SELECT scope_type FROM (SELECT 'o' AS org, tupleElement(s, 1) AS scope_type,"
        " tupleElement(s, 2) AS scope_value, 'queued' AS status, '' AS failure_reason,"
        " CAST(NULL AS Nullable(DateTime)) AS completed_at"
        " FROM (SELECT arrayJoin({sagas:Array(Tuple(String, String))}) AS s))"
        f" WHERE {UNFINISHED_REACHING}",
        {**params, "sagas": sagas},
    )
    assert sorted(r["scope_type"] for r in rows) == ["namespace", "namespace_list", "user_id"]


@needs_clickhouse
async def test_session_saga_does_not_pause_conflict_resolver(tmp_path: Path) -> None:
    """Nor the projection repair, which reads the same orgs, nor the code-link and
    instruction sweeps: a session saga removes no memory row."""
    ch = KeptCH(tmp_path, ddl("erasure_requests"))
    await _open_session_saga(ch, _scope())
    assert not await conflict_resolver.under_erasure(ORG, ch=ch)  # type: ignore[arg-type]
    assert await code_links.erasing_orgs(ch, [ORG]) == set()  # type: ignore[arg-type]
    await ch.execute(
        "INSERT INTO loom.erasure_requests (id, org, scope_type, scope_value, requester, status)"
        " VALUES (generateUUIDv4(), 'o', 'namespace', 'team', 'r', 'in_progress')"
    )
    assert await conflict_resolver.under_erasure(ORG, ch=ch)  # type: ignore[arg-type]
    assert await code_links.erasing_orgs(ch, [ORG]) == {ORG}  # type: ignore[arg-type]


@needs_clickhouse
async def test_the_answer_cache_and_originals_never_wait_for_a_session_saga(
    tmp_path: Path,
) -> None:
    ch = KeptCH(tmp_path, ddl("erasure_requests"))
    await _open_session_saga(ch, _scope())
    assert await erasure_ledger.unfinished_since(ORG, since_s=0, margin_s=0, ch=ch) == []  # type: ignore[arg-type]


async def test_a_session_saga_never_holds_back_a_collection_write() -> None:
    class _Conn:
        async def fetch(self, sql: str, *args: Any) -> list[dict[str, Any]]:
            assert "scope_type NOT IN ('user_id', 'session')" in sql
            return [{"scope_type": "session", "scope_value": _scope()}]

    assert not await ledger_reads.namespace_erasure_open_on(_Conn(), ORG, NS)


@needs_clickhouse
async def test_an_export_skips_a_straggler_session_checkpoint(tmp_path: Path) -> None:
    """An export refuses an unfinished session delete only for the 6 days its row is read:
    an older `in_progress` checkpoint is one its TTL left behind the terminal row."""
    ch = KeptCH(tmp_path, ddl("erasure_requests"))
    await _open_session_saga(ch, _scope(), days_ago=6 + 1 / 24)
    assert await instance_export._erasures(ch, [ORG]) == []
    await _open_session_saga(ch, _scope(session_id="s2"), days_ago=1)
    [row] = await instance_export._erasures(ch, [ORG])
    assert (row["scope_type"], row["state"]) == ("session", "in_progress")


# ---------------------------------------------------------------- the saga


def test_the_census_owners_are_the_session_steps() -> None:
    owners = erasure_census.step_owners("session")
    assert set(owners) == set(STEP_NAMES)
    assert {t for tables in owners.values() for t in tables} == {
        *SESSION_TABLES,
        "loom.instance_transfer_orgs",
    }


def test_session_census_counts_transfer_orgs() -> None:
    """A stored instance-transfer bundle holds the session's turns too, so the session
    census counts the org's transfer rows, as every scope's does."""
    assert "loom.instance_transfer_orgs" in erasure_census.census_tables("session")


@needs_clickhouse
async def test_the_session_census_counts_the_session_s_rows_only(tmp_path: Path) -> None:
    tables = [*SESSION_TABLES, "loom.instance_transfer_orgs"]
    # The embeddings' Quantized codec is experimental: ClickHouse refuses the table without this.
    ch = KeptCH(
        tmp_path,
        "SET enable_quantized_codec = 1",
        *[ddl(t.removeprefix("loom.")) for t in tables],
    )
    for table, column in SESSION_TABLES.items():
        # An embedding row needs a vector of the codec's width.
        vector = ", embedding" if table == "loom.conversation_embeddings" else ""
        for namespace, session_id in ((NS, "s1"), (NS, "s2"), ("other", "s1")):
            await ch.execute(
                f"INSERT INTO {table} (org, namespace, {column}{vector})"
                " SELECT 'o', {ns:String}, {sid:String}"
                + (", arrayWithConstant(3072, 0.)" if vector else ""),
                {"ns": namespace, "sid": session_id},
            )
    counts = await erasure_census.table_residue(ORG, "session", _scope(), ch=ch)  # type: ignore[arg-type]
    assert {t: counts[t] for t in SESSION_TABLES} == dict.fromkeys(SESSION_TABLES, 1)


def _recorded_steps(monkeypatch: pytest.MonkeyPatch, fail: str = "") -> list[str]:
    """The session steps the saga runs, by name; `fail` raises once."""
    ran: list[str] = []
    failing = {fail}

    def record(name: str, fn: Any) -> tuple[str, Any]:
        async def step(*args: Any) -> int:
            ran.append(name)
            if name in failing:
                failing.discard(name)
                raise RuntimeError("store unavailable")
            return await fn(*args)

        return name, step

    monkeypatch.setattr(saga, "SESSION_STEPS", tuple(record(n, f) for n, f in SESSION_STEPS))
    return ran


async def test_a_session_saga_deletes_its_session(monkeypatch: pytest.MonkeyPatch) -> None:
    run = saga_runner(monkeypatch)
    trace = dict(await run("session", _scope()))
    assert list(trace) == [*STEP_NAMES, "verify.residue"]
    # Deleted, never tombstoned: every session table is deleted from, none updated.
    statements = [s for name in STEP_NAMES for s in trace[name]]
    assert {table for kind, table in statements if kind in ("DELETE", "LIGHTWEIGHT")} >= set(
        SESSION_TABLES
    )
    assert not [table for kind, table in statements if kind == "UPDATE"]


async def test_session_saga_drops_stored_bundles(monkeypatch: pytest.MonkeyPatch) -> None:
    run = saga_runner(monkeypatch)
    trace = dict(await run("session", _scope()))
    dropped = trace["instance_transfers.drop"]
    assert ("LIGHTWEIGHT", "loom.instance_transfer_parts") in dropped
    assert ("DELETE", "loom.instance_transfer_orgs") in dropped


async def test_session_saga_announces_nothing(monkeypatch: pytest.MonkeyPatch) -> None:
    """No `memory.erased` event and no org-wide write mark: no memory row went."""
    announced: list[Any] = []
    bumped: list[Any] = []

    async def _announce(org: str, namespaces: Any, erasure_id: str) -> None:
        announced.extend(namespaces)

    async def _bump(*a: Any) -> None:
        bumped.append(a)

    run = saga_runner(monkeypatch)
    monkeypatch.setattr(saga.webhooks, "announce_erasure", _announce)
    monkeypatch.setattr("server.core.namespace_write_marks.bump", _bump)
    await run("session", _scope())
    assert announced == [] and bumped == []


async def test_failed_step_resumes(monkeypatch: pytest.MonkeyPatch) -> None:
    """A step that fails ends the saga `failed` with the steps before it checkpointed; the
    recovery worker runs the rest and the census."""
    saga_runner(monkeypatch)
    ran = _recorded_steps(monkeypatch, fail="raw_evidence.delete")
    input = _request(_scope())
    input, row, erasure_id, now = await saga.begin_erasure(input)
    out = await saga.run_saga(
        input=input, row=row, erasure_id=erasure_id, requested_at=now, previously_completed=set()
    )
    assert out.status == "failed" and out.steps_completed == ["conversations.tombstone"]
    ran.clear()
    result = recovery.RecoveryResult()
    await recovery._resume_one(
        row=_ledger_row(erasure_id, now, steps_completed=out.steps_completed),
        cfg=recovery.RecoveryConfig(),
        result=result,
    )
    assert ran == ["raw_evidence.delete", "run_ledger.delete", "instance_transfers.drop"]
    assert result.completed == 1


async def test_recovery_resumes_failed_session_saga(monkeypatch: pytest.MonkeyPatch) -> None:
    """A saga whose census found evidence rows runs their owner step again, though its
    checkpoint names it: the session census decides, not the namespace one."""
    saga_runner(monkeypatch)
    ran = _recorded_steps(monkeypatch)
    result = recovery.RecoveryResult()
    await recovery._resume_one(
        row=_ledger_row(
            "00000000-0000-0000-0000-000000000001",
            datetime.now(UTC).replace(tzinfo=None),
            steps_completed=[*STEP_NAMES, "verify.residue"],
            residue=json.dumps({"loom.memory_evidence": 1}),
        ),
        cfg=recovery.RecoveryConfig(),
        result=result,
    )
    assert ran == ["raw_evidence.delete"]
    assert result.completed == 1


class _BindChecked:
    """The saga stub's ClickHouse behind the client's parameter check, which every
    statement passes before it is sent."""

    def __init__(self, stub: Any) -> None:
        self._stub = stub

    async def query_one(self, sql: str, params: Any = None, **kw: Any) -> Any:
        return await self._stub.query_one(sql, driver_params(params), **kw)

    async def query_all(self, sql: str, params: Any = None, **kw: Any) -> Any:
        return await self._stub.query_all(sql, driver_params(params), **kw)

    async def execute(self, sql: str, params: Any = None, **kw: Any) -> None:
        await self._stub.execute(sql, driver_params(params), **kw)


@pytest.mark.parametrize(
    ("scope_type", "scope_value", "unfenced"),
    [
        ("session", _scope(session_id="s\ud800"), (NS, {"s2"})),
        (
            "namespace_list",
            json.dumps({"namespaces": [NS, "gone\ud800"], "purge": True, "external": False}),
            ("other", {"s1"}),
        ),
    ],
    ids=["session", "namespace list"],
)
async def test_a_stored_scope_spelling_a_lone_surrogate_ends_abandoned(
    monkeypatch: pytest.MonkeyPatch,
    scope_type: str,
    scope_value: str,
    unfenced: tuple[str, set[str]],
) -> None:
    """A ledger row whose scope spells a lone surrogate inside its JSON stays readable.
    Fails when its last resume does not count the attempt and write the abandoned row, or
    when the row holds back intake of another session or namespace."""
    run = saga_runner(monkeypatch)
    monkeypatch.setattr("server.core.ch.get_client", lambda: _BindChecked(run.ch))
    written: list[Any] = []

    async def _keep(checkpoint: Any) -> None:
        written.append(checkpoint)

    monkeypatch.setattr(erasure_ledger, "insert_request_checkpoint", _keep)
    assert scope_value.isascii()  # as ClickHouse stores it: the escape, no surrogate
    row = _ledger_row(
        "00000000-0000-0000-0000-000000000002",
        datetime.now(UTC).replace(tzinfo=None),
        steps_completed=[],
    )
    row.update(scope_type=scope_type, scope_value=scope_value, attempts=4)
    result = recovery.RecoveryResult()
    await recovery._resume_one(row=row, cfg=recovery.RecoveryConfig(), result=result)
    assert result.failed_permanently == 1
    assert [(c["status"], c["attempts"], c["steps_completed"]) for c in written] == [
        ("failed", 5, []),
        ("failed", 5, []),
    ]
    assert "VALIDATION_FAILED" in written[0]["failure_reason"]
    assert written[1]["failure_reason"].startswith(ABANDONED_REASON_PREFIX)
    assert not may_cover_intake(scope_type, scope_value, *unfenced)


def _ledger_row(
    erasure_id: str, requested_at: datetime, *, steps_completed: list[str], residue: str = ""
) -> dict[str, Any]:
    return {
        "id": erasure_id,
        "org": ORG,
        "scope_type": "session",
        "scope_value": _scope(),
        "requester": "r",
        "actor": "human:admin",
        "urgency": "normal",
        "purge": True,
        "mirror_marked": False,
        "attempts": 1,
        "steps_completed": steps_completed,
        "requested_at": requested_at,
        "failure_reason": "raw_evidence.delete: store unavailable",
        "residue": residue,
    }


# ---------------------------------------------------------------- the name it keeps


@needs_clickhouse
async def test_open_session_saga_keeps_name_in_use(tmp_path: Path) -> None:
    """A failed session saga of the name, which will still run, keeps it in use for the 6
    days a session row is read; a completed one does not, nor one of another name."""

    async def in_use(status: str, *, days_ago: float, namespace: str = NS) -> bool:
        ch = KeptCH(
            tmp_path / f"{status}-{days_ago}-{namespace}",
            *[ddl(t.removeprefix("loom.")) for t in namespace_census.STATE_TABLES],
        )
        await ch.execute(
            "INSERT INTO loom.erasure_requests"
            " (id, org, scope_type, scope_value, requester, status, requested_at)"
            " VALUES (generateUUIDv4(), 'o', 'session', {v:String}, 'r', {s:String},"
            " now() - toIntervalSecond({ago:UInt32}))",
            {"v": _scope(namespace), "s": status, "ago": int(days_ago * 86400)},
        )
        return await namespace_census.in_use(ORG, NS, [], ch=ch)  # type: ignore[arg-type]

    assert await in_use("failed", days_ago=1)
    # Older than SESSION_ROW_LIVE, though the 7-day TTL still keeps it.
    assert not await in_use("failed", days_ago=6 + 1 / 24)
    assert not await in_use("completed", days_ago=1)
    assert not await in_use("failed", days_ago=1, namespace="other")
