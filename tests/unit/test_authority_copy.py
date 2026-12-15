"""An erasure, a redaction or an org's deletion under the ClickHouse authority reaches a
`loom authority migrate` pre-copy (`server/core/authority_copy.py`): the marker says whether
one exists; an erasure's removal deletes the namespaces' rows from every scope table and
marks them to be copied again, and an org's removal deletes all the org's rows a batch at a
time, under the per-org lock a copy holds; the org's deletion counts what the copy still
holds of the org; a process without the copy's Postgres fails the step, and a census residue
in the copy reopens the step."""

from __future__ import annotations

import asyncio
import contextlib
import contextvars
import re
from contextlib import asynccontextmanager
from typing import Any

import asyncpg
import pytest

from server.core import authority_copy, cell_ch, pg
from server.core.paths import PG_MIGRATIONS_DIR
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
        counts: dict[str, int] | None = None,
        rows: dict[str, int] | None = None,
        lock_s: float = 0.0,
        batch_s: float = 0.0,
    ) -> None:
        self.statements: list[tuple[str, tuple[Any, ...]]] = []
        self.namespaces = namespaces or []
        self.bound, self.held = bound, held
        self.counts = counts or {}
        # The org's rows each table holds, and its unmarked mover rows, which an org's
        # removal deletes or marks a batch at a time.
        self.rows = rows or {}
        self.removed: dict[str, int] = {}
        # The statement that runs past every statement_timeout: the org's lock a copy in
        # flight holds, a row lock, or a delete too large for the time left.
        self.waits: str | None = None
        # The seconds gone, which the wait for the org's lock and each batch take.
        self.clock = 0.0
        self.lock_s, self.batch_s = lock_s, batch_s
        self.place_waits: list[float | None] = []  # each session's bound on its place
        self.commit_cancelled = False  # the COMMIT raises a cancel and rolls back

    def _sent(self, sql: str, args: tuple[Any, ...]) -> None:
        self.statements.append((sql, args))
        if sql.startswith("SELECT pg_advisory_xact_lock"):
            self.clock += self.lock_s
        if sql.startswith("WITH batch AS"):
            self.clock += self.batch_s
        if self.waits is not None and sql.startswith(self.waits):
            raise asyncpg.exceptions.QueryCanceledError(
                "canceling statement due to statement timeout"
            )

    async def execute(self, sql: str, *args: Any) -> str:
        self._sent(sql, args)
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
        return self.counts.get(sql.split(" FROM loom.")[1].split()[0], 0)

    async def fetchrow(self, sql: str, *args: Any) -> dict[str, Any] | None:
        self._sent(sql, args)
        if sql.startswith("WITH batch AS"):  # a batch of an org's removal
            table = sql.split(" FROM loom.")[1].split()[0]
            n = min(self.rows.get(table, 0), args[1])
            if n:
                self.rows[table] -= n
                self.removed[table] = self.removed.get(table, 0) + n
            # The last key removed, here the count of the table's rows removed so far.
            keys = len(authority_copy._KEYS[table])
            return {"n": n, "last": [str(self.removed[table])] * keys if n else None}
        if sql.startswith("SELECT (SELECT count(*)"):  # an org's count
            return {t: self.counts.get(t, 0) for t in re.findall(r"FROM loom\.(\w+) WHERE", sql)}
        assert "FROM loom.authority FOR SHARE" in sql
        if self.bound is None:
            return None
        return {"authority": self.bound[0], "deployment_id": self.bound[1]}

    @asynccontextmanager
    async def transaction(self) -> Any:
        self.statements.append(("BEGIN", ()))
        try:
            yield
        except BaseException:
            self.statements.append(("ROLLBACK", ()))
            raise
        if self.commit_cancelled:
            self.statements.append(("ROLLBACK", ()))
            raise asyncpg.exceptions.QueryCanceledError("canceling statement due to user request")
        self.statements.append(("COMMIT", ()))

    def in_one_transaction(self) -> list[tuple[str, tuple[Any, ...]]]:
        """The statements, once checked to run in one transaction: the binding read, the
        org's lock and what follows hold to one commit."""
        assert [s for s, _ in self.statements].count("BEGIN") == 1
        assert self.statements[0][0] == "BEGIN" and self.statements[-1][0] == "COMMIT"
        return self.statements[1:-1]

    def transactions(self) -> list[list[tuple[str, tuple[Any, ...]]]]:
        """The statements of each transaction, once checked that each one committed, that
        nothing runs outside one and that each binds to the copy and takes the org's lock
        before it writes."""
        out: list[list[tuple[str, tuple[Any, ...]]]] = []
        inside = False
        for sql, args in self.statements:
            if sql == "BEGIN":
                assert not inside
                out.append([])
                inside = True
            elif sql == "COMMIT":
                assert inside
                inside = False
            else:
                assert inside, f"outside a transaction: {sql}"
                out[-1].append((sql, args))
        assert not inside
        for statements in out:
            texts = [s for s, _ in statements]
            locked = texts.index("SELECT pg_advisory_xact_lock($1, hashtext($2))")
            assert any("FROM loom.authority FOR SHARE" in s for s in texts[:locked])
            assert not _writes([(s, ()) for s in texts[:locked]])
        return out


def _dedicated(monkeypatch: pytest.MonkeyPatch, conn: _Conn) -> list[str]:
    """The class of each session opened, in order."""
    opened: list[str] = []

    @asynccontextmanager
    async def dedicated(*, session_class: str = "short", wait_s: float | None = None) -> Any:
        opened.append(session_class)
        conn.place_waits.append(wait_s)
        yield conn

    monkeypatch.setattr(pg, "dedicated", dedicated)
    monkeypatch.setattr(settings, "pg_dsn", "postgres://copy")
    return opened


@pytest.mark.asyncio
async def test_a_removal_deletes_the_namespaces_from_every_copied_table_under_the_org_lock(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    conn = _Conn()
    _dedicated(monkeypatch, conn)
    assert await authority_copy.forget(COPY, "o", ["b", "a", "a"]) == 2 * len(
        authority_copy.SCOPE_TABLES
    )
    statements = conn.in_one_transaction()
    sql = [s for s, _ in statements]
    locked = sql.index("SELECT pg_advisory_xact_lock($1, hashtext($2))")
    assert statements[locked][1] == (authority_copy.ORG_LOCK, "o")
    assert all(not s.startswith(("DELETE", "UPDATE")) for s in sql[:locked])
    deleted = [s.split()[2] for s in sql if s.startswith("DELETE")]
    assert deleted == [f"loom.{t}" for t in authority_copy.SCOPE_TABLES]
    assert all(args == ("o", ["a", "b"]) for s, args in statements if s.startswith("DELETE"))
    # An erasure's removal has no time bound of its own: until it ends, its step fails and
    # retries.
    assert not any(s.startswith("SET LOCAL statement_timeout") for s in sql)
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
        for t in authority_copy.SCOPE_TABLES
    )
    assert statements[-1][1] == ("o", ["n1", "n2"], authority_copy.FORGOTTEN)
    assert not any(s.startswith("SET LOCAL statement_timeout") for s in sql)


def _batch(table: str, after: bool = False) -> str:
    return authority_copy._batch_sql(table, after)


def _writes(statements: list[tuple[str, tuple[Any, ...]]]) -> list[tuple[str, tuple[Any, ...]]]:
    return [(s, args) for s, args in statements if s.startswith(("DELETE", "UPDATE", "WITH"))]


def test_an_orgs_removal_walks_each_tables_primary_key() -> None:
    """Fails when the org's removal reads a table by other columns than its primary key
    after `org`, in order and with their types: a batch would not start where the one before
    it ended, and would read again every row removed while a pass's long transaction keeps
    them."""
    tables = {*authority_copy.SCOPE_TABLES, *authority_copy.ORG_TABLES}
    assert set(authority_copy._KEYS) == tables | {"authority_mover_scopes"}
    text = "\n".join(f.read_text() for f in sorted(PG_MIGRATIONS_DIR.glob("*.sql")))
    for table, keys in authority_copy._KEYS.items():
        body = re.search(rf"CREATE TABLE IF NOT EXISTS loom\.{table} \((.*?)\n\)[^;]*;", text, re.S)
        assert body, table
        types = dict(re.findall(r"^\s+(\w+) (\w+)", body.group(1), re.M))
        key = re.search(r"PRIMARY KEY \(([^)]*)\)", body.group(1))
        assert key, table
        columns = [c.strip() for c in key.group(1).split(",")]
        assert [("org", "text"), *keys] == [(c, types[c]) for c in columns], table


def test_an_orgs_removal_reads_each_batch_in_key_order_past_the_last_one() -> None:
    first = _batch("memory_revisions")
    assert "WHERE org = $1 ORDER BY org, namespace, seq LIMIT $2" in first
    assert "DELETE FROM loom.memory_revisions d USING batch b WHERE d.org = $1" in first
    # A change joins the batch on its whole key, so it reaches only the batch's rows.
    assert "WHERE d.org = $1 AND d.namespace = b.namespace AND d.seq = b.seq RETURNING 1" in first
    # The next batch starts past the largest key this one removed.
    last = (
        "(SELECT ARRAY[namespace::text, seq::text] FROM batch "
        "ORDER BY namespace DESC, seq DESC LIMIT 1) AS last"
    )
    assert last in first
    after = _batch("memory_revisions", True)
    assert last in after
    assert "AND (namespace, seq) > ($3::text::text, $4::text::bigint) ORDER BY" in after
    # A mover row is marked, not deleted, and one an earlier call marked passed over.
    marking = _batch("authority_mover_scopes", True)
    assert (
        "WHERE org = $1 AND fingerprint <> $3 AND (namespace, source_table, partition_id) "
        "> ($4::text::text, $5::text::text, $6::text::text) ORDER BY" in marking
    )
    assert "UPDATE loom.authority_mover_scopes d SET fingerprint = $3, parts = ''" in marking
    assert (
        "WHERE d.org = $1 AND d.namespace = b.namespace AND d.source_table = b.source_table "
        "AND d.partition_id = b.partition_id RETURNING 1" in marking
    )
    assert "DELETE" not in marking
    first_marking = _batch("authority_mover_scopes")
    assert (
        "WHERE org = $1 AND fingerprint <> $3 "
        "ORDER BY org, namespace, source_table, partition_id LIMIT $2" in first_marking
    )


@pytest.mark.asyncio
async def test_an_orgs_removal_deletes_all_its_rows_and_refusals_a_batch_at_a_time(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when an org's deletion leaves a row of the org in the copy, its refusals above
    all, which no pass removes; when it deletes the refusals after the other tables, so a
    pass meanwhile finds refusals ClickHouse no longer holds for all that time; when it
    leaves a mover row of the org unmarked, so the next pass does not find the org gone, or
    marks them before its last delete, which leaves unmarked a mover row a copy recorded in
    between; when it works outside the org's lock, where a copy in flight could commit the
    org's rows after it; when a transaction deletes more than a batch, which the pass's
    deadline would cut short every pass on a namespace of millions of revisions; when a
    batch does not go on past the last key the one before it removed; or when it holds its
    long Postgres place between transactions."""
    monkeypatch.setattr(settings, "org_delete_batch_rows", 100)
    # The refusals one row short of a batch: that batch is their last.
    rows = {"memory_current": 250, "memory_revisions": 100, "memory_refusals": 99}
    conn = _Conn(rows={**rows, "authority_mover_scopes": 3})
    opened = _dedicated(monkeypatch, conn)
    assert authority_copy.ORG_TABLES == ("memory_refusals",)
    await authority_copy.forget_org(COPY, "o", lambda: 1.0)
    assert all(n == 0 for n in conn.rows.values())
    transactions = conn.transactions()
    # A long place a transaction, free between them for an erasure's or a redaction's
    # removal, which would otherwise wait for the org's whole share of the pass.
    assert opened == ["long"] * len(transactions)
    assert all(
        args == (authority_copy.ORG_LOCK, "o")
        for statements in transactions
        for s, args in statements
        if s.startswith("SELECT pg_advisory_xact_lock")
    )
    # One write a transaction; each table until a batch finds fewer rows than it asks, each
    # batch from the last key the one before it removed (here the rows removed).
    writes = [_writes(statements) for statements in transactions]
    assert all(len(w) == 1 for w in writes)
    tables = (*authority_copy.ORG_TABLES, *authority_copy.SCOPE_TABLES, "authority_mover_scopes")
    batches = {"memory_current": 3, "memory_revisions": 2}
    expected = []
    for t in tables:
        marked = (authority_copy.FORGOTTEN,) if t == "authority_mover_scopes" else ()
        keys = len(authority_copy._KEYS[t])
        for i in range(batches.get(t, 1)):
            after = (str(100 * i),) * keys if i else ()
            expected.append((_batch(t, bool(i)), ("o", 100, *marked, *after)))
    assert [w[0] for w in writes] == expected


def _timeouts(statements: list[tuple[str, tuple[Any, ...]]]) -> list[int]:
    prefix = "SET LOCAL statement_timeout = "
    return [int(s.removeprefix(prefix)) for s, _ in statements if s.startswith(prefix)]


@pytest.mark.asyncio
@pytest.mark.parametrize("last", [0.0, 0.0004, 0.0009])
async def test_an_orgs_removal_out_of_time_stops_between_transactions_and_goes_on_later(
    monkeypatch: pytest.MonkeyPatch, last: float
) -> None:
    """Fails when a removal opens a session or starts a transaction once its caller's time
    ran out, or with less than a millisecond left, which as a timeout would mean none, where
    the worker's deadline would cut the pass short in it; when a transaction's timeout comes
    from the time left before its own start, so its later batches carry the whole call's
    time; or when it reports an org removed whose rows it has not deleted or whose mover
    rows it has not marked."""
    monkeypatch.setattr(settings, "org_delete_batch_rows", 100)
    conn = _Conn(rows={"memory_current": 250, "memory_refusals": 5}, batch_s=0.5)
    opened = _dedicated(monkeypatch, conn)
    with pytest.raises(authority_copy.OutOfTime):
        await authority_copy.forget_org(COPY, "o", lambda: 1.5 + last - conn.clock)
    # The refusals, then two batches; the fourth transaction never began, nor its session,
    # which could wait for a long place past the time.
    assert len(conn.transactions()) == 3 and opened == ["long"] * 3
    assert _timeouts(conn.statements) == [1500] * 3 + [1000] * 3 + [500] * 3
    # Each session waits for its place no longer than the time left when it opens.
    assert conn.place_waits == [1.5, 1.0, 0.5]
    assert conn.rows == {"memory_current": 50, "memory_refusals": 0}
    # The next call goes on from the rows left and finishes.
    conn.statements.clear()
    conn.batch_s = 0.0
    conn.rows["authority_mover_scopes"] = 2
    await authority_copy.forget_org(COPY, "o", lambda: 1.0)
    assert all(n == 0 for n in conn.rows.values())
    current = [w for t in conn.transactions() for w in _writes(t) if "loom.memory_current" in w[0]]
    assert [s for s, _ in current] == [_batch("memory_current")]
    # Out of time after the org's rows, its mover rows wait for the next call.
    conn.statements.clear()
    conn.rows, conn.clock, conn.batch_s = {"authority_mover_scopes": 2}, 0.0, 0.5
    tables = len(authority_copy.SCOPE_TABLES) + len(authority_copy.ORG_TABLES)
    with pytest.raises(authority_copy.OutOfTime):
        await authority_copy.forget_org(COPY, "o", lambda: 0.5 * tables - conn.clock)
    assert conn.rows == {"authority_mover_scopes": 2}
    assert not [s for s, _ in conn.statements if "UPDATE" in s]


@pytest.mark.asyncio
async def test_an_orgs_residue_in_the_copy_counts_each_table_under_the_org_lock(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when the org deletion's count misses the copy's rows of the org, its refusals
    above all, which a pass reading a replica the delete had not reached yet could copy
    back, or counts them outside the lock a copy in flight holds."""
    conn = _Conn(counts={"memory_current": 2, "memory_refusals": 5})
    _dedicated(monkeypatch, conn)
    residue = await authority_copy.org_residue(COPY, "o", lambda: 1.0)
    assert residue == {"copy:loom.memory_current": 2, "copy:loom.memory_refusals": 5}
    statements = conn.in_one_transaction()
    sql = [s for s, _ in statements]
    locked = sql.index("SELECT pg_advisory_xact_lock($1, hashtext($2))")
    # One statement after the lock, which the time left bounds as a whole.
    (counted,) = [s for s in sql if s.startswith("SELECT (SELECT count(*)")]
    assert counted == "SELECT " + ", ".join(
        f"(SELECT count(*) FROM loom.{t} WHERE org = $1) AS {t}"
        for t in (*authority_copy.ORG_TABLES, *authority_copy.SCOPE_TABLES)
    )
    assert sql.index(counted) == len(sql) - 1 and locked < len(sql) - 1


@pytest.mark.asyncio
async def test_an_org_postgres_cannot_store_is_in_no_copy_to_remove(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when the removal or the count of an org whose name Postgres cannot store sends
    it a statement, which would fail the deletion for an org no pass ever copied."""
    conn = _Conn()
    _dedicated(monkeypatch, conn)
    await authority_copy.forget_org(COPY, "o\x00", lambda: 1.0)
    assert await authority_copy.org_residue(COPY, "o\x00", lambda: 1.0) == {}
    assert conn.statements == []


@pytest.mark.asyncio
@pytest.mark.parametrize("step", ["forget_org", "org_residue"])
async def test_an_orgs_removal_and_count_wait_for_its_lock_only_while_time_is_left(
    monkeypatch: pytest.MonkeyPatch, step: str
) -> None:
    """Fails when the org deletion's removal or count waits on the org's lock past its
    caller's time, where a long scope copy in flight would hold the worker past its deadline
    and cut the pass short; when a lock it did not get within that time is not told apart
    from a failure, which counts a round; or when it opens a session, or sends a timeout of
    0 (none), with less than a millisecond left: with up to 1,000 orgs a pass, each would
    wait for a long place past the deadline. Fails too when a long place in use (an
    erasure's removal from the copy) is waited for past the time left."""
    conn = _Conn(rows={"memory_current": 2})
    opened = _dedicated(monkeypatch, conn)
    call = getattr(authority_copy, step)
    await call(COPY, "o", lambda: 1.5)
    for statements in conn.transactions():
        assert statements[0] == ("SET LOCAL statement_timeout = 1500", ())
    assert conn.place_waits and set(conn.place_waits) == {1.5}
    conn.statements.clear()
    conn.waits = "SELECT pg_advisory_xact_lock"
    with pytest.raises(authority_copy.OutOfTime):
        await call(COPY, "o", lambda: 1.5)
    assert conn.statements[-1] == ("ROLLBACK", ())
    assert not _writes(conn.statements)
    # With no time left, nothing reaches Postgres: no session for each org left.
    for no_time in (0.0, 0.0004, 0.0009):
        conn.statements.clear()
        opened.clear()
        with pytest.raises(authority_copy.OutOfTime):
            await call(COPY, "o", lambda t=no_time: t)
        assert conn.statements == [] and opened == []


@pytest.mark.asyncio
@pytest.mark.parametrize("step", ["forget_org", "org_residue"])
async def test_a_statement_after_a_wait_has_only_the_time_the_wait_left(
    monkeypatch: pytest.MonkeyPatch, step: str
) -> None:
    """Fails when the statement after the wait for the org's lock gets the time left before
    the wait: a lock wait that took most of the pass's time, then a batch or a count blocked
    on a row lock, would run the pass past its end by as much again; or when a wait that
    took all of it still sends the batch or the count."""
    conn = _Conn(rows={"memory_current": 2}, lock_s=1.25)
    _dedicated(monkeypatch, conn)
    call = getattr(authority_copy, step)
    with contextlib.suppress(authority_copy.OutOfTime):
        await call(COPY, "o", lambda: 2.0 - conn.clock)
    assert _timeouts(conn.statements)[:3] == [2000, 2000, 750]
    conn.statements.clear()
    conn.clock, conn.lock_s = 0.0, 2.0
    with pytest.raises(authority_copy.OutOfTime):
        await call(COPY, "o", lambda: 2.0 - conn.clock)
    sql = [s for s, _ in conn.statements]
    assert sql[-1] == "ROLLBACK" and sql[-2].startswith("SELECT pg_advisory_xact_lock")


@pytest.mark.asyncio
async def test_a_statement_past_the_time_left_ends_the_removal_as_out_of_time(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when a batch of the removal that runs past the time left (waiting on a row lock
    another session holds, or deleting slower than the time left allows) is not told apart
    from a failure: Postgres cancels it with the same statement timeout as the wait for the
    org's lock, and counting it a round would leave the org stuck after three passes. The
    batch rolls back with it; the batches before it stay."""
    monkeypatch.setattr(settings, "org_delete_batch_rows", 100)
    conn = _Conn(rows={"memory_current": 150, "memory_revisions": 10})
    _dedicated(monkeypatch, conn)
    conn.waits = _batch("memory_revisions")
    with pytest.raises(authority_copy.OutOfTime):
        await authority_copy.forget_org(COPY, "o", lambda: 1.5)
    texts = [s for s, _ in conn.statements]
    assert texts[-1] == "ROLLBACK"
    committed = texts[: len(texts) - texts[::-1].index("COMMIT")]
    assert [s for s in committed if s.startswith("WITH")] == [
        _batch("memory_refusals"),
        _batch("memory_current"),
        _batch("memory_current", True),
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize("step", ["forget_org", "org_residue"])
async def test_a_cancelled_commit_ends_the_removal_as_out_of_time(
    monkeypatch: pytest.MonkeyPatch, step: str
) -> None:
    """Fails when a cancel the COMMIT raises is not told apart from a failure: the
    transaction rolled back, and counting it a round would leave the org stuck after three
    passes. An erasure's removal, with no time bound of its own, keeps the error Postgres
    raised."""
    conn = _Conn(rows={"memory_current": 2})
    _dedicated(monkeypatch, conn)
    conn.commit_cancelled = True
    with pytest.raises(authority_copy.OutOfTime):
        await getattr(authority_copy, step)(COPY, "o", lambda: 1.5)
    # It stopped at the first transaction: no next batch, no second try.
    assert [s for s, _ in conn.statements].count("BEGIN") == 1
    with pytest.raises(asyncpg.exceptions.QueryCanceledError):
        await authority_copy.forget(COPY, "o", ["n1"])


@pytest.mark.asyncio
async def test_an_erasures_removal_keeps_the_timeout_error_postgres_raised(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when a removal with no time bound of its own, an erasure's or a redaction's,
    reports a statement cancelled by a `statement_timeout` the server set as the org
    deletion's time running out, a reason that names nothing the operator can act on."""
    conn = _Conn()
    _dedicated(monkeypatch, conn)
    conn.waits = "SELECT pg_advisory_xact_lock"
    with pytest.raises(asyncpg.exceptions.QueryCanceledError):
        await authority_copy.forget(COPY, "o", ["n1"])


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("step", "statement"),
    [("forget_org", "WITH batch AS"), ("org_residue", "SELECT (SELECT count(*)")],
)
async def test_an_org_deletions_other_errors_are_not_out_of_time(
    monkeypatch: pytest.MonkeyPatch, step: str, statement: str
) -> None:
    """Fails when an error other than a cancel, here a missing privilege, from the org
    deletion's removal or count is reported as its time running out: that counts no round,
    so the org would wait for a next pass forever instead of failing."""
    conn = _Conn(rows={"memory_refusals": 2}, counts={"memory_current": 2})
    _dedicated(monkeypatch, conn)
    sent = conn._sent

    def refuse(sql: str, args: tuple[Any, ...]) -> None:
        sent(sql, args)
        if sql.startswith(statement):
            raise asyncpg.exceptions.InsufficientPrivilegeError("permission denied")

    monkeypatch.setattr(conn, "_sent", refuse)
    with pytest.raises(asyncpg.exceptions.InsufficientPrivilegeError):
        await getattr(authority_copy, step)(COPY, "o", lambda: 1.5)


@pytest.mark.asyncio
async def test_a_removal_in_a_request_waits_for_a_long_place_as_background_work_does(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Its caller's writes have committed, so the request wait would fail them late."""
    opened: list[tuple[str, float, float | None]] = []

    @asynccontextmanager
    async def dedicated(*, session_class: str = "short", wait_s: float | None = None) -> Any:
        opened.append((session_class, pg.acquire_wait_s(), wait_s))
        yield _Conn()

    monkeypatch.setattr(pg, "dedicated", dedicated)
    monkeypatch.setattr(settings, "pg_dsn", "postgres://copy")
    monkeypatch.setattr(settings, "pg_acquire_wait_ms", 250)
    monkeypatch.setattr(settings, "pg_statement_timeout_ms", 30_000)
    ctx = contextvars.copy_context()
    ctx.run(pg.answer_request)
    await asyncio.create_task(authority_copy.forget(COPY, "o", ["a"]), context=ctx)
    assert opened == [("long", 30.0, None)]  # an erasure's removal has no time of its own
    assert ctx.run(pg.acquire_wait_s) == 0.25  # the request's own wait again after it


def test_refusals_stay_in_the_copy_as_under_the_postgres_authority() -> None:
    assert "memory_refusals" not in authority_copy.SCOPE_TABLES
    assert {"memory_current", "memory_revisions", "knowledge_heads"} <= set(
        authority_copy.SCOPE_TABLES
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
        # An abort of another copy of the deployment.
        ((authority_copy.ABORTING, DEPLOYMENT), "c-2"),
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
async def test_a_removal_during_an_unfinished_abort_names_the_abort(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when a removal or an org deletion's count that meets the marked copy
    emptied by an `--abort` that has not finished changes anything there, or tells the
    operator to fix a LOOM_PG_DSN that names the right Postgres instead of running the
    abort again."""
    conn = _Conn(namespaces=["n"], bound=(authority_copy.ABORTING, DEPLOYMENT), held=COPY.copy_id)
    _dedicated(monkeypatch, conn)
    for removal in (
        authority_copy.forget(COPY, "o", ["n"]),
        authority_copy.forget_user(COPY, "o", "u"),
        authority_copy.forget_org(COPY, "o", lambda: 1.0),
        authority_copy.org_residue(COPY, "o", lambda: 1.0),
    ):
        with pytest.raises(RuntimeError, match=r"--abort` of the pre-copy .* run it again"):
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
        # Every copy it names, however many first passes raced.
        assert sql.startswith(
            "SELECT groupUniqArray((deployment_id, copy_id)) AS m FROM loom.authority_copy "
        )
        # A replica sees a marker another one wrote.
        assert sql.endswith(f"SETTINGS select_sequential_consistency = 1, {cell_ch.WHOLE_SETTINGS}")
        copies = [COPY, authority_copy.Marker(DEPLOYMENT, "c-2")][: self.n]
        return {"m": [(c.deployment_id, c.copy_id) for c in copies]}

    async def insert(self, table: str, rows: list[Any], settings: Any = None) -> None:
        self.inserted.append((table, rows, settings))


@pytest.mark.asyncio
@pytest.mark.authority_copy
async def test_the_marker_counts_only_under_the_clickhouse_authority(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when the marker read answers a copy under the Postgres authority (or reads
    ClickHouse there at all), misses the one marker under the ClickHouse authority, or
    answers one of two markers instead of refusing with both, its advice and the
    marker's table in the configured database."""
    monkeypatch.setattr(settings, "storage_authority", "clickhouse")
    assert await authority_copy.marker(_MarkerCH(1)) == COPY
    assert await authority_copy.marker(_MarkerCH(0)) is None
    # Two first passes raced: neither copy is the one, so erasures fail closed.
    with pytest.raises(authority_copy.TwoMarkers) as raised:
        await authority_copy.marker(_MarkerCH(2))
    assert raised.value.marked == [COPY, authority_copy.Marker(DEPLOYMENT, "c-2")]
    assert str(raised.value) == (
        "loom.authority_copy names more than one pre-copy (c-1, c-2): keep the one to move "
        "to, and undo each other one with `loom authority migrate --abort` and LOOM_PG_DSN "
        "naming its Postgres; delete a row by its copy_id only when its Postgres is gone"
    )
    # The table as the operator finds it: in the configured database.
    monkeypatch.setattr(settings, "ch_database", "prod")
    with pytest.raises(authority_copy.TwoMarkers, match=r"^prod\.authority_copy names more"):
        await authority_copy.marker(_MarkerCH(2))
    monkeypatch.setattr(settings, "storage_authority", "postgres")
    unread = _MarkerCH(1)
    assert await authority_copy.marker(unread) is None
    assert unread.asked == 0  # no ClickHouse read in an org deletion's Postgres pass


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
    row: Any = {"org": "o", "id": "r"}
    # Under Postgres each in_progress checkpoint reopens the saga's ledger row.
    reopens = [("o", "r")] * 3 if authority == "postgres" else []

    await saga._saga_user_id("o", "u", completed=set(), row=row, verify={})
    assert ran == expected
    assert len(checkpoints) == 3
    assert all(skipped not in names for names in checkpoints)
    assert reopened == reopens

    ran.clear()
    checkpoints.clear()
    reopened.clear()
    await saga._saga_namespace("o", "ns", completed=set(), row=row, verify={}, external=False)
    assert ran == expected
    assert len(checkpoints) == 3
    assert all(skipped not in names for names in checkpoints)
    assert reopened == reopens
    # One read per step that runs: `verify.residue` enters the erased scope too.
    assert len(mirror_reads) == 3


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
            for t in authority_copy.SCOPE_TABLES
        ]
        assert all(args == ("o", arg) for _, args in counts)
        # Counted under the org's lock, after any copy in flight commits.
        sql = [s for s, _ in statements]
        assert sql.index("SELECT pg_advisory_xact_lock($1, hashtext($2))") < sql.index(counts[0][0])
        # An erasure's count runs to the end, as its removal does.
        assert not any(s.startswith("SET LOCAL statement_timeout") for s in sql)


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
