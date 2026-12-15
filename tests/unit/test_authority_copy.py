"""An erasure or a redaction under the ClickHouse authority reaches a `loom authority
migrate` pre-copy (`server/core/authority_copy.py`): the marker says whether one exists,
the removal deletes the namespaces' rows from every table the copy fills and marks them
to be copied again under the per-org lock a copy holds, a process without the copy's
Postgres fails the step, and a census residue in the copy reopens the step."""

from __future__ import annotations

import asyncio
import contextvars
from contextlib import asynccontextmanager
from typing import Any

import pytest

from server.core import authority_copy, pg
from server.erasure.app import saga_steps
from server.erasure.store import census
from server.settings import settings

DEPLOYMENT = "d-1"
COPY = authority_copy.Marker(DEPLOYMENT, "c-1")


class _Conn:
    """A Postgres connection holding this deployment's pre-copy record (`bound`) and
    the id of the copy it holds (`held`)."""

    def __init__(
        self,
        namespaces: list[str] | None = None,
        bound: tuple[str, str] | None = ("migrating", DEPLOYMENT),
        held: str | None = COPY.copy_id,
    ) -> None:
        self.statements: list[tuple[str, tuple[Any, ...]]] = []
        self.namespaces = namespaces or []
        self.bound, self.held = bound, held

    async def execute(self, sql: str, *args: Any) -> str:
        self.statements.append((sql, args))
        return "DELETE 2" if sql.startswith("DELETE") else "UPDATE 1"

    async def fetch(self, sql: str, *args: Any) -> list[dict[str, Any]]:
        self.statements.append((sql, args))
        return [{"namespace": n, "n": 3} for n in self.namespaces]

    async def fetchval(self, sql: str, *args: Any) -> Any:
        self.statements.append((sql, args))
        if "to_regclass('loom.authority')" in sql:
            return self.bound is not None
        if "to_regclass('loom.authority_mover_copy')" in sql:
            return self.held is not None
        if "SELECT copy_id FROM loom.authority_mover_copy" in sql:
            return self.held
        assert sql.startswith("SELECT count(*)")
        return 0

    async def fetchrow(self, sql: str, *args: Any) -> dict[str, str] | None:
        self.statements.append((sql, args))
        assert "FROM loom.authority FOR SHARE" in sql
        if self.bound is None:
            return None
        return {"authority": self.bound[0], "deployment_id": self.bound[1]}

    @asynccontextmanager
    async def transaction(self) -> Any:
        self.statements.append(("BEGIN", ()))
        yield
        self.statements.append(("COMMIT", ()))

    def in_one_transaction(self) -> list[tuple[str, tuple[Any, ...]]]:
        """The statements, once checked to run in one transaction: the binding read, the
        org's lock and what follows hold to one commit."""
        assert [s for s, _ in self.statements].count("BEGIN") == 1
        assert self.statements[0][0] == "BEGIN" and self.statements[-1][0] == "COMMIT"
        return self.statements[1:-1]


def _dedicated(monkeypatch: pytest.MonkeyPatch, conn: _Conn) -> None:
    @asynccontextmanager
    async def dedicated(**_: Any) -> Any:
        yield conn

    monkeypatch.setattr(pg, "dedicated", dedicated)
    monkeypatch.setattr(settings, "pg_dsn", "postgres://copy")


@pytest.mark.asyncio
async def test_a_removal_deletes_the_namespaces_from_every_copied_table_under_the_org_lock(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    conn = _Conn()
    _dedicated(monkeypatch, conn)
    assert await authority_copy.forget(COPY, "o", ["b", "a", "a"]) == 2 * len(
        authority_copy.FORGOTTEN_TABLES
    )
    statements = conn.in_one_transaction()
    sql = [s for s, _ in statements]
    locked = sql.index("SELECT pg_advisory_xact_lock($1, hashtext($2))")
    assert statements[locked][1] == (authority_copy.ORG_LOCK, "o")
    assert all(not s.startswith(("DELETE", "UPDATE")) for s in sql[:locked])
    deleted = [s.split()[2] for s in sql if s.startswith("DELETE")]
    assert deleted == [f"loom.{t}" for t in authority_copy.FORGOTTEN_TABLES]
    assert all(args == ("o", ["a", "b"]) for s, args in statements if s.startswith("DELETE"))
    marked = statements[-1]
    assert "authority_mover_scopes SET fingerprint = $3, parts = ''" in marked[0]
    assert marked[1] == ("o", ["a", "b"], authority_copy.FORGOTTEN)


@pytest.mark.asyncio
async def test_a_users_removal_takes_every_namespace_the_copy_holds_them_in(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    conn = _Conn(namespaces=["n2", "n1"])
    _dedicated(monkeypatch, conn)
    # The user's own rows, not the namespaces' others, which go only to be copied again.
    assert await authority_copy.forget_user(COPY, "o", "u") == 6
    statements = conn.in_one_transaction()
    sql = [s for s, _ in statements]
    union = next(i for i, s in enumerate(sql) if " UNION ALL " in s)
    # Found under the org's lock: a copy in flight that read the user's rows commits first.
    assert sql.index("SELECT pg_advisory_xact_lock($1, hashtext($2))") < union
    assert all(
        f"FROM loom.{t} WHERE org = $1 AND user_id = $2" in sql[union]
        for t in authority_copy.FORGOTTEN_TABLES
    )
    assert statements[-1][1] == ("o", ["n1", "n2"], authority_copy.FORGOTTEN)


@pytest.mark.asyncio
async def test_a_removal_in_a_request_waits_for_a_long_place_as_background_work_does(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Its caller's writes have committed, so the request wait would fail them late."""
    opened: list[tuple[str, float]] = []

    @asynccontextmanager
    async def dedicated(*, session_class: str = "short") -> Any:
        opened.append((session_class, pg.acquire_wait_s()))
        yield _Conn()

    monkeypatch.setattr(pg, "dedicated", dedicated)
    monkeypatch.setattr(settings, "pg_dsn", "postgres://copy")
    monkeypatch.setattr(settings, "pg_acquire_wait_ms", 250)
    monkeypatch.setattr(settings, "pg_statement_timeout_ms", 30_000)
    ctx = contextvars.copy_context()
    ctx.run(pg.answer_request)
    await asyncio.create_task(authority_copy.forget(COPY, "o", ["a"]), context=ctx)
    assert opened == [("long", 30.0)]
    assert ctx.run(pg.acquire_wait_s) == 0.25  # the request's own wait again after it


def test_refusals_stay_in_the_copy_as_under_the_postgres_authority() -> None:
    assert "memory_refusals" not in authority_copy.FORGOTTEN_TABLES
    assert {"memory_current", "memory_revisions", "knowledge_heads"} <= set(
        authority_copy.FORGOTTEN_TABLES
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("bound", "held"),
    [
        (None, None),
        (("postgres", DEPLOYMENT), COPY.copy_id),
        (("migrating", "other"), COPY.copy_id),
        # Another pre-copy of the same deployment: not the one the marker names.
        (("migrating", DEPLOYMENT), "c-2"),
        (("migrating", DEPLOYMENT), None),
    ],
)
async def test_a_postgres_that_is_not_the_marked_copy_loses_nothing(
    monkeypatch: pytest.MonkeyPatch, bound: tuple[str, str] | None, held: str | None
) -> None:
    """Fails when a LOOM_PG_DSN naming another database, a Postgres already the
    authority, or a copy other than the marked one, has rows deleted by an erasure of
    the ClickHouse authority."""
    conn = _Conn(namespaces=["n"], bound=bound, held=held)
    _dedicated(monkeypatch, conn)
    for removal in (
        authority_copy.forget(COPY, "o", ["n"]),
        authority_copy.forget_user(COPY, "o", "u"),
    ):
        with pytest.raises(RuntimeError, match="does not name the `loom authority migrate`"):
            await removal
    assert not [s for s, _ in conn.statements if s.startswith(("DELETE", "UPDATE", "SELECT pg_"))]


@pytest.mark.authority_copy
@pytest.mark.asyncio
async def test_a_value_postgres_cannot_store_reaches_no_connection(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A namespace, org or user with a NUL or a lone surrogate was never copied, and a
    statement binding it would fail the erasure step forever."""

    @asynccontextmanager
    async def dedicated(**_: Any) -> Any:
        raise AssertionError("connected")
        yield

    async def marker(ch: Any = None) -> authority_copy.Marker:
        return COPY

    monkeypatch.setattr(pg, "dedicated", dedicated)
    monkeypatch.setattr(settings, "pg_dsn", "postgres://copy")
    monkeypatch.setattr(authority_copy, "marker", marker)
    assert await authority_copy.forget(COPY, "o", ["a\x00", "b\ud800"]) == 0
    assert await authority_copy.forget(COPY, "o\x00", ["n"]) == 0
    assert await authority_copy.forget_user(COPY, "o", "u\x00") == 0
    zero = dict.fromkeys(authority_copy.residue_tables(), 0)
    assert await authority_copy.residue("o", "namespace", ["a\x00"]) == zero
    assert await authority_copy.residue("o", "user_id", "u\ud800") == zero


@pytest.mark.asyncio
async def test_a_process_without_the_copys_postgres_fails_the_step(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(settings, "pg_dsn", "")
    with pytest.raises(RuntimeError, match="set LOOM_PG_DSN"):
        await authority_copy.forget(COPY, "o", ["n"])


class _MarkerCH:
    def __init__(self, n: int) -> None:
        self.n = n
        self.asked = 0
        self.inserted: list[Any] = []

    async def query_one(self, sql: str, params: Any = None) -> dict[str, Any]:
        self.asked += 1
        assert "FROM loom.authority_copy" in sql
        # A replica sees a marker another one wrote.
        assert sql.endswith("SETTINGS select_sequential_consistency = 1")
        copies = [COPY, authority_copy.Marker(DEPLOYMENT, "c-2")][: self.n]
        return {"m": [(c.deployment_id, c.copy_id) for c in copies]}

    async def insert(self, table: str, rows: list[Any], settings: Any = None) -> None:
        self.inserted.append((table, rows, settings))


@pytest.mark.asyncio
@pytest.mark.authority_copy
async def test_the_marker_counts_only_under_the_clickhouse_authority(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(settings, "storage_authority", "clickhouse")
    assert await authority_copy.marker(_MarkerCH(1)) == COPY
    assert await authority_copy.marker(_MarkerCH(0)) is None
    # Two first passes raced: neither copy is the one, so erasures fail closed.
    with pytest.raises(authority_copy.TwoMarkers, match="c-1, c-2"):
        await authority_copy.marker(_MarkerCH(2))
    monkeypatch.setattr(settings, "storage_authority", "postgres")
    assert await authority_copy.marker(_MarkerCH(1)) is None


@pytest.mark.asyncio
async def test_the_marker_is_written_with_a_quorum() -> None:
    """Fails when the marker is written so that a sequentially consistent read on
    another replica can miss it."""
    ch = _MarkerCH(0)
    await authority_copy.mark(ch, COPY)
    [(table, rows, written)] = ch.inserted
    assert table == authority_copy.MARKER
    assert rows == [{"deployment_id": DEPLOYMENT, "copy_id": COPY.copy_id}]
    assert written == {"insert_quorum": "auto", "insert_quorum_parallel": 0, "async_insert": 0}


def _no_marker(monkeypatch: pytest.MonkeyPatch) -> None:
    from server.core import ch

    monkeypatch.setattr(settings, "storage_authority", "clickhouse")
    monkeypatch.setattr(ch, "get_client", lambda: _MarkerCH(0))


@pytest.mark.asyncio
@pytest.mark.authority_copy
async def test_the_saga_steps_do_nothing_without_a_copy(monkeypatch: pytest.MonkeyPatch) -> None:
    async def forget(*_: Any) -> int:
        raise AssertionError("reached the copy")

    _no_marker(monkeypatch)
    monkeypatch.setattr(authority_copy, "forget", forget)
    monkeypatch.setattr(authority_copy, "forget_user", forget)
    assert await saga_steps._step_forget_copy_by_ns("o", ["n"]) == 0
    assert await saga_steps._step_forget_copy_by_user("o", "u") == 0


@pytest.mark.authority_copy
@pytest.mark.asyncio
async def test_the_saga_steps_reach_the_copy_while_it_exists(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[Any] = []

    async def marker(ch: Any = None) -> authority_copy.Marker:
        return COPY

    async def forget(copy: authority_copy.Marker, org: str, namespaces: Any) -> int:
        calls.append((copy, org, namespaces))
        return 3

    async def forget_user(copy: authority_copy.Marker, org: str, user_id: str) -> int:
        calls.append((copy, org, user_id))
        return 4

    monkeypatch.setattr(authority_copy, "marker", marker)
    monkeypatch.setattr(authority_copy, "forget", forget)
    monkeypatch.setattr(authority_copy, "forget_user", forget_user)
    assert await saga_steps._step_forget_copy_by_ns("o", "n") == 3
    assert await saga_steps._step_forget_copy_by_user("o", "u") == 4
    assert calls == [(COPY, "o", ["n"]), (COPY, "o", "u")]


def test_the_steps_run_after_every_step_that_removes_memory_content() -> None:
    """Only the user saga's last step, or the namespace saga's steps over source
    listings, group members, mirrors and copy rules (no memory content), follow it."""
    after = {
        "user": [n for n, _ in saga_steps.USER_STEPS],
        "namespace": [n for n, _ in saga_steps.NAMESPACE_STEPS],
    }
    for saga, names in after.items():
        later = names[names.index("authority_copy.forget") + 1 :]
        expected = (
            []
            if saga == "user"
            else [
                "knowledge_source_listings.delete",
                "knowledge_group_members.delete",
                "knowledge_mirrors.forget",
                "copy_rules.delete",
            ]
        )
        assert later == expected, saga


@pytest.mark.parametrize("authority", ["postgres", "clickhouse"])
@pytest.mark.asyncio
async def test_a_saga_runs_and_checkpoints_only_its_authoritys_steps(
    monkeypatch: pytest.MonkeyPatch, authority: str
) -> None:
    """Under Postgres the saga skips the copy step: no checkpoint names it and a
    namespace saga reads no mirrors for it. Under ClickHouse it runs and the Postgres
    step is skipped."""
    from server.core import namespace_write_marks
    from server.erasure.app import backends as erasure_backends
    from server.erasure.app import saga
    from server.erasure.store import ledger as erasure_ledger
    from server.erasure.store import pg_ledger as erasure_pg_ledger

    monkeypatch.setattr(settings, "storage_authority", authority)
    ran: list[str] = []
    checkpoints: list[list[str]] = []
    reopened: list[tuple[str, str]] = []
    mirror_reads: list[Any] = []

    def step(name: str) -> Any:
        async def run(*_: Any) -> int:
            ran.append(name)
            return 0

        return name, run

    async def verify(*_: Any) -> int:
        ran.append("verify.residue")
        return 0

    async def record(ck: Any) -> None:
        checkpoints.append(ck["steps_completed"])

    async def mirrors_of(org: str, namespace: Any, **_: Any) -> dict[str, str]:
        mirror_reads.append(namespace)
        return {}

    async def bump(*_: Any) -> None:
        return None

    async def reopen(org: str, erasure_id: str) -> None:
        reopened.append((org, erasure_id))

    steps = tuple(step(n) for n in ("memory.refusals", "pg_memory.delete", "authority_copy.forget"))
    monkeypatch.setattr(saga, "USER_STEPS", steps)
    monkeypatch.setattr(saga, "NAMESPACE_STEPS", steps)
    monkeypatch.setattr(saga, "_step_verify_residue", verify)
    monkeypatch.setattr(erasure_backends, "all_backends", lambda: [])
    monkeypatch.setattr(erasure_ledger, "insert_request_checkpoint", record)
    monkeypatch.setattr(saga_steps, "_mirrors_of", mirrors_of)
    monkeypatch.setattr(namespace_write_marks, "bump", bump)
    monkeypatch.setattr(erasure_pg_ledger, "reopen", reopen)

    skipped = "authority_copy.forget" if authority == "postgres" else "pg_memory.delete"
    expected = [n for n, _ in steps if n != skipped] + ["verify.residue"]
    # A checkpoint per step that runs, `erasure_hold_waits.record` included.
    checkpointed = len(expected) + 1
    row: Any = {"org": "o", "id": "r"}
    # Under Postgres each in_progress checkpoint reopens the saga's ledger row.
    reopens = [("o", "r")] * checkpointed if authority == "postgres" else []

    await saga._saga_user_id("o", "u", completed=set(), row=row, verify={})
    assert ran == expected
    assert len(checkpoints) == checkpointed
    assert all(skipped not in names for names in checkpoints)
    assert reopened == reopens

    ran.clear()
    checkpoints.clear()
    reopened.clear()
    await saga._saga_namespace("o", "ns", completed=set(), row=row, verify={}, external=False)
    assert ran == expected
    assert len(checkpoints) == checkpointed
    assert all(skipped not in names for names in checkpoints)
    assert reopened == reopens
    # One read per step that runs: `erasure_hold_waits.record` and `verify.residue` enter
    # the erased scope too.
    assert len(mirror_reads) == checkpointed


def test_a_residue_in_the_copy_reopens_its_step() -> None:
    residue = {"copy:loom.memory_current": 2, "loom.memory": 0}
    assert census.steps_to_reopen(residue, "user_id") == {"authority_copy.forget"}
    assert census.steps_to_reopen({"copy:loom.memory_current": 0}, "user_id") == set()


@pytest.mark.asyncio
@pytest.mark.authority_copy
async def test_a_census_reads_the_marker_through_the_client_it_was_given(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when a census reads the marker through the process's client: a caller with
    its own client has not connected that one."""
    from server.core import ch as ch_mod

    def unconnected() -> Any:
        raise RuntimeError("ClickHouse client not connected")

    async def nothing(*_: Any, **__: Any) -> dict[str, int]:
        return {}

    monkeypatch.setattr(settings, "storage_authority", "clickhouse")
    monkeypatch.setattr(ch_mod, "get_client", unconnected)
    monkeypatch.setattr(census, "table_residue", nothing)
    monkeypatch.setattr(census, "pg_residue", nothing)
    given = _MarkerCH(0)
    assert await census.residue_census("o", "user_id", "u", ch=given) == {}  # type: ignore[arg-type]
    assert await census.evidence_census("o", "user_id", "u", ch=given) == ({}, {})  # type: ignore[arg-type]
    assert given.asked == 2


@pytest.mark.asyncio
@pytest.mark.authority_copy
async def test_the_residue_counts_the_copy_only_while_it_exists(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _no_marker(monkeypatch)
    assert await authority_copy.residue("o", "user_id", "u") == {}

    async def marker(ch: Any = None) -> authority_copy.Marker:
        return COPY

    monkeypatch.setattr(authority_copy, "marker", marker)
    for scope_type, value, pred, arg in (
        ("namespace", ["n"], "namespace = ANY($2::text[])", ["n"]),
        ("user_id", "u", "user_id = $2", "u"),
    ):
        conn = _Conn()
        _dedicated(monkeypatch, conn)
        out = await authority_copy.residue("o", scope_type, value)
        assert out == dict.fromkeys(authority_copy.residue_tables(), 0)
        statements = conn.in_one_transaction()
        counts = [(s, a) for s, a in statements if s.startswith("SELECT count(*)")]
        assert [s for s, _ in counts] == [
            f"SELECT count(*) FROM loom.{t} WHERE org = $1 AND {pred}"
            for t in authority_copy.FORGOTTEN_TABLES
        ]
        assert all(args == ("o", arg) for _, args in counts)
        # Counted under the org's lock, after any copy in flight commits.
        sql = [s for s, _ in statements]
        assert sql.index("SELECT pg_advisory_xact_lock($1, hashtext($2))") < sql.index(counts[0][0])


class _UnmigratedCH:
    def __init__(self, code: int) -> None:
        self.code = code

    async def query_one(self, sql: str, params: Any = None) -> Any:
        from clickhouse_connect.driver.exceptions import DatabaseError

        raise DatabaseError(f"Code: {self.code}. DB::Exception: no table loom.authority_copy")


@pytest.mark.asyncio
@pytest.mark.authority_copy
async def test_a_schema_before_the_marker_holds_no_copy_and_other_errors_raise(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from clickhouse_connect.driver.exceptions import DatabaseError

    monkeypatch.setattr(settings, "storage_authority", "clickhouse")
    assert await authority_copy.marker(_UnmigratedCH(60)) is None
    with pytest.raises(DatabaseError):
        await authority_copy.marker(_UnmigratedCH(241))
