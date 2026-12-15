"""Only the declared concurrent btree form escapes a migration transaction."""

from __future__ import annotations

import pytest

from server.core import pg
from server.core.schema import pg_online_index

SQL = """-- loom:online-index loom_router.placements_by_cell_org ON loom_router.placements (cell, org)
CREATE INDEX CONCURRENTLY placements_by_cell_org ON loom_router.placements
USING btree (cell COLLATE "C", org COLLATE "C");
"""


def test_the_online_index_declaration_has_one_exact_target() -> None:
    parsed = pg_online_index.parse(SQL)
    assert parsed is not None
    assert parsed.schema == "loom_router"
    assert parsed.name == "placements_by_cell_org"
    assert parsed.table == "placements"
    assert parsed.columns == ("cell", "org")
    assert pg_online_index.parse("CREATE TABLE loom.t (id int);") is None


def _partial(predicate: str) -> str:
    """A partial index on a text column and a bigint one, which takes no collation."""
    return (
        f"-- loom:online-index loom.d_owed ON loom.d (org, seq) WHERE {predicate}\n"
        "CREATE INDEX CONCURRENTLY d_owed ON loom.d\n"
        'USING btree (org COLLATE "C", seq)\n'
        f"WHERE {predicate};\n"
    )


PARTIAL = _partial("NOT settled AND n <> 'x'::text")


def test_a_partial_index_declares_its_predicate() -> None:
    parsed = pg_online_index.parse(PARTIAL)
    assert parsed is not None and parsed.columns == ("org", "seq")
    assert parsed.predicate == "NOT settled AND n <> 'x'::text"
    spaced = pg_online_index.parse(
        PARTIAL.replace("\nWHERE NOT", "\nWHERE  NOT").replace(";", " ;")
    )
    assert spaced is not None and spaced.predicate == parsed.predicate
    plain = pg_online_index.parse(SQL)
    assert plain is not None and plain.predicate is None


def _field_key(key: str, statement_key: str | None = None) -> str:
    """An index on a jsonb field, live rows only."""
    return (
        f"-- loom:online-index loom.d_live ON loom.d (org, {key}) WHERE (row->>'gone') IS NULL\n"
        "CREATE INDEX CONCURRENTLY d_live ON loom.d\n"
        f'USING btree (org COLLATE "C", {statement_key or key} COLLATE "C")\n'
        "WHERE (row->>'gone') IS NULL;\n"
    )


def test_a_key_may_be_one_text_field_of_a_jsonb_column() -> None:
    parsed = pg_online_index.parse(_field_key("(row->>'updated_at')"))
    assert parsed is not None and parsed.columns == ("org", "(row->>'updated_at')")
    assert parsed.predicate == "(row->>'gone') IS NULL" and parsed.needs_print_check
    plain = pg_online_index.parse(SQL)
    assert plain is not None and not plain.needs_print_check


@pytest.mark.parametrize(
    "sql",
    [
        _field_key("(row->'updated_at')"),
        _field_key("(row->>'updated_at'||'x')"),
        _field_key("(row->>updated_at)"),
        _field_key("lower(row->>'updated_at')"),
        _field_key("(row->>'updated_at')", "(row->>'created_at')"),
        _field_key("(row->>'updated_at')", "row"),
    ],
)
def test_any_other_expression_key_is_refused(sql: str) -> None:
    with pytest.raises(ValueError, match="online.index"):
        pg_online_index.parse(sql)


@pytest.mark.parametrize(
    "sql",
    [
        PARTIAL.replace("'x'::text\n", "'y'::text\n", 1),
        PARTIAL.replace("\nWHERE NOT settled AND n <> 'x'::text", ""),
        PARTIAL.replace(" WHERE NOT settled AND n <> 'x'::text\n", "\n", 1),
    ],
)
def test_a_predicate_other_than_its_declaration_is_refused(sql: str) -> None:
    with pytest.raises(ValueError, match="online.index"):
        pg_online_index.parse(sql)


# The predicate is sent as text with no arguments, over the simple query protocol, which
# runs several statements: a `;`, a comment or a quoted name is refused even when the
# declaration and the statement agree.
@pytest.mark.parametrize(
    "predicate", ["NOT settled; SELECT 1", "NOT settled -- c", "NOT settled ->>-- c", 'n <> "x"']
)
def test_a_predicate_holds_no_semicolon_comment_or_double_quote(predicate: str) -> None:
    with pytest.raises(ValueError, match="online.index"):
        pg_online_index.parse(_partial(predicate))


@pytest.mark.parametrize(
    "sql",
    [
        SQL + "SELECT 1;",
        SQL.replace("CREATE INDEX", "CREATE UNIQUE INDEX"),
        SQL.replace('org COLLATE "C"', 'org COLLATE "POSIX"'),
        PARTIAL.replace("seq)\n", 'seq COLLATE "POSIX")\n'),
        SQL.replace("(cell, org)", "(org, cell)"),
        SQL.replace("ON loom_router.placements\n", "ON loom_router.other\n"),
        SQL.replace("USING btree", "USING hash"),
        SQL.replace('org COLLATE "C"', 'lower(org) COLLATE "C"'),
        SQL.replace(");", ") WHERE true;"),
        SQL.replace("-- loom:online-index", "-- loom:online-index-bad"),
        SQL.replace("placements_by_cell_org ON", "other_index ON", 1),
        SQL.replace("(cell, org)", "(cell, cell)"),
        SQL.replace("CONCURRENTLY", ""),
    ],
)
def test_other_online_sql_is_refused(sql: str) -> None:
    with pytest.raises(ValueError, match="online.index"):
        pg_online_index.parse(sql)


class _BusyTable:
    """A connection whose indexed table stays locked for the first `busy` predicate
    prints, and whose catalog row is `row`."""

    def __init__(self, busy: int, row: dict) -> None:
        self.busy = busy
        self.row = row
        self.prints = 0

    def transaction(self):
        return self

    async def start(self):
        return None

    async def rollback(self):
        return None

    async def execute(self, sql, *args):
        import asyncpg

        if sql.startswith("CREATE TEMP TABLE"):
            self.prints += 1
            if self.busy:
                self.busy -= 1
                raise asyncpg.exceptions.LockNotAvailableError("55P03")

    async def fetchrow(self, sql, *args):
        if "online_index_print" in sql:
            return {"printed_columns": self.row["printed_columns"], "predicate": "(NOT settled)"}
        return self.row


def _catalog_row(**changes) -> dict:
    row = {
        "relkind": "i",
        "table_schema": "loom",
        "table_name": "d",
        "amname": "btree",
        "plain": True,
        "columns": ["org", "seq"],
        "printed_columns": ["org", "seq"],
        "collatable": [True, False],
        "collations": ["C", None],
        "options": [0, 0],
        "default_opclasses": [True, True],
        "dependent": False,
        "predicate": "(NOT settled)",
        "indisvalid": True,
        "indisready": True,
        "indislive": True,
    }
    return row | changes


@pytest.mark.asyncio
@pytest.mark.parametrize(("busy", "matched"), [(4, True), (5, False)])
async def test_a_predicate_print_waiting_on_a_lock_is_tried_five_times(
    monkeypatch: pytest.MonkeyPatch, busy: int, matched: bool
) -> None:
    import asyncpg

    async def _no_sleep(_: float) -> None:
        return None

    monkeypatch.setattr(pg, "sleep", _no_sleep)
    index = pg_online_index.parse(_partial("NOT settled"))
    assert index is not None
    conn = _BusyTable(busy, _catalog_row())
    if matched:
        assert await pg_online_index.ready(conn, index) is True
    else:
        with pytest.raises(asyncpg.exceptions.LockNotAvailableError):
            await pg_online_index.ready(conn, index)
    assert conn.prints == 5


class _Building:
    """A connection on which the index is `state` (absent, or matching incomplete) until
    the concurrent build runs, and whose session `lock_timeout` is 5 s."""

    def __init__(self, state: bool | None) -> None:
        self.row = None if state is None else self._row(valid=False)
        self.executed: list[str] = []

    @staticmethod
    def _row(*, valid: bool) -> dict:
        return _catalog_row(
            table_schema="loom_router",
            table_name="placements",
            columns=["cell", "org"],
            collatable=[True, True],
            collations=["C", "C"],
            predicate=None,
            indisvalid=valid,
        )

    async def fetchrow(self, sql, *args):
        return self.row

    async def fetchval(self, sql, *args):
        assert sql == "SHOW lock_timeout"
        return "5s"

    async def execute(self, sql, *args):
        self.executed.append(" ".join([sql, *args]))
        if sql.startswith("CREATE INDEX CONCURRENTLY"):
            self.row = self._row(valid=True)


@pytest.mark.asyncio
@pytest.mark.parametrize("state", [None, False])
async def test_a_build_waits_without_lock_timeout_and_restores_it(state: bool | None) -> None:
    index = pg_online_index.parse(SQL)
    assert index is not None
    conn = _Building(state)
    await pg_online_index.build(conn, index, recorded=False)
    drop = ['DROP INDEX CONCURRENTLY "loom_router"."placements_by_cell_org"']
    assert conn.executed == [
        "SET lock_timeout = 0",
        *(drop if state is False else []),
        index.sql,
        "SELECT set_config('lock_timeout', $1, false) 5s",
    ]


@pytest.mark.asyncio
async def test_a_role_without_temp_is_refused_with_the_grant() -> None:
    import asyncpg

    class _NoTemp(_BusyTable):
        async def execute(self, sql, *args):
            raise asyncpg.exceptions.InsufficientPrivilegeError("42501")

    index = pg_online_index.parse(_partial("NOT settled"))
    assert index is not None
    with pytest.raises(ValueError, match="GRANT TEMP ON DATABASE"):
        await pg_online_index.ready(_NoTemp(0, _catalog_row()), index)


@pytest.mark.asyncio
async def test_an_index_differing_in_its_catalog_fields_is_refused_before_any_print() -> None:
    index = pg_online_index.parse(_partial("NOT settled"))
    assert index is not None
    conn = _BusyTable(0, _catalog_row(columns=["seq", "org"]))
    with pytest.raises(ValueError, match="different definition.*columns"):
        await pg_online_index.ready(conn, index)
    assert conn.prints == 0


@pytest.mark.asyncio
@pytest.mark.parametrize("pending", [True, False])
async def test_ledger_retries_commit_a_wal_fence_even_when_already_recorded(
    tmp_path, pending
) -> None:
    import contextlib

    from server.core import pg
    from server.core.schema import pg_migrate

    path = tmp_path / "001_index.sql"
    path.write_text(SQL)

    class Connection:
        def __init__(self):
            self.statements = []

        def transaction(self):
            return contextlib.nullcontext()

        async def execute(self, sql, *args):
            self.statements.append((sql, args))

    conn = Connection()
    await pg_migrate._record_online(conn, path, "loom_router", pending=pending)
    assert conn.statements[-1] == (pg.DURABLE_MESSAGE, ())
    assert len(conn.statements) == (2 if pending else 1)
    if pending:
        assert conn.statements[0][1] == (path.name, pg_migrate.checksum(path))


@pytest.mark.asyncio
async def test_migrator_preserves_a_borrowed_sessions_statement_budget(tmp_path) -> None:
    import contextlib

    from server.core.schema import pg_migrate

    class Connection:
        def __init__(self):
            self.statements = []

        async def execute(self, sql, *args):
            self.statements.append(sql)

        async def fetch(self, sql):
            return []

        async def fetchval(self, sql, *args):
            self.statements.append(sql)
            return True

    conn = Connection()

    @contextlib.asynccontextmanager
    async def connect():
        yield conn

    assert await pg_migrate.migrate(tmp_path, connect=connect, schema="loom_router") == []
    assert not any("statement_timeout" in sql for sql in conn.statements)
    assert "SET synchronous_commit = 'on'" in conn.statements
    assert conn.statements[-1] == "SELECT pg_advisory_unlock($1)"


@pytest.mark.asyncio
async def test_online_target_must_match_its_ledger_before_connecting(tmp_path) -> None:
    from server.core.schema import pg_migrate

    (tmp_path / "001_index.sql").write_text(SQL)

    def never_connect():
        pytest.fail("invalid target opened a connection")

    with pytest.raises(ValueError, match="ledger schema"):
        await pg_migrate.migrate(tmp_path, schema="loom", connect=never_connect)


@pytest.mark.asyncio
@pytest.mark.parametrize("phase", ["statement", "rollback", "commit"])
async def test_cancellation_closes_before_installed_asyncpg_transaction_unwind(
    tmp_path, phase
) -> None:
    import asyncio
    import contextlib
    from types import SimpleNamespace

    from asyncpg.transaction import Transaction

    from server.core.schema import pg_migrate

    (tmp_path / "001_one.sql").write_text("SELECT stalled_statement;")
    reached = asyncio.Event()
    terminated = asyncio.Event()
    closed = asyncio.Event()

    class Connection:
        _pool_release_ctr = 0
        _top_xact = None
        _protocol = SimpleNamespace(is_in_transaction=lambda: False)

        def is_closed(self):
            return closed.is_set() or terminated.is_set()

        def transaction(self):
            return Transaction(self, None, False, False)

        async def close(self, **kwargs):
            assert kwargs["timeout"] > 0
            assert not terminated.is_set()
            closed.set()

        def terminate(self):
            terminated.set()

        async def fetchval(self, sql, *args):
            return True

        async def fetch(self, sql):
            return []

        async def execute(self, sql, *args):
            if sql == "SELECT stalled_statement;" and phase == "rollback":
                raise ValueError("statement failed before rollback")
            if (
                (sql == "SELECT stalled_statement;" and phase == "statement")
                or (sql.startswith("ROLLBACK") and phase == "rollback")
                or (sql.startswith("COMMIT") and phase == "commit")
            ):
                reached.set()
                # Public close must run independently of transaction unwinding.
                while not closed.is_set():
                    try:
                        await closed.wait()
                    except asyncio.CancelledError:
                        continue

    conn = Connection()

    @contextlib.asynccontextmanager
    async def connect():
        yield conn

    migrating = asyncio.create_task(
        pg_migrate.migrate(tmp_path, connect=connect, schema="loom_router")
    )
    try:
        await asyncio.wait_for(reached.wait(), 1)
        migrating.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(migrating, 1)
        assert closed.is_set() and not terminated.is_set()
    finally:
        closed.set()
        if not migrating.done():
            migrating.cancel()
        await asyncio.gather(migrating, return_exceptions=True)


def test_postgres_journals_declare_online_forms() -> None:
    from server.core.paths import PG_MIGRATIONS_DIR, ROUTER_MIGRATIONS_DIR
    from server.core.schema import pg_migrate

    for directory in (PG_MIGRATIONS_DIR, ROUTER_MIGRATIONS_DIR):
        for path in pg_migrate.migration_files(directory):
            sql = path.read_text()
            parsed = pg_online_index.declared(sql)
            if "CONCURRENTLY" in sql:
                assert parsed is not None, f"{path.name} lacks an online-index declaration"


DROP = """-- loom:drop-online-index loom_router.placements_by_cell_org
DROP INDEX CONCURRENTLY IF EXISTS loom_router.placements_by_cell_org;
"""


def test_a_drop_names_one_index_and_holds_nothing_else() -> None:
    dropped = pg_online_index.declared(DROP)
    assert dropped == pg_online_index.DroppedIndex("loom_router", "placements_by_cell_org")
    assert pg_online_index.parse_drop(SQL) is None
    for sql in (
        DROP.replace("IF EXISTS ", ""),
        DROP.replace("loom_router.placements_by_cell_org;", "loom_router.other;"),
        DROP + "DROP TABLE loom_router.placements;\n",
    ):
        with pytest.raises(ValueError, match="drop-online-index"):
            pg_online_index.parse_drop(sql)


@pytest.mark.parametrize("built", [True, False])
def test_a_drop_needs_an_earlier_file_that_declares_its_index(tmp_path, built: bool) -> None:
    from server.core.schema import pg_migrate

    (tmp_path / "002_drop.sql").write_text(DROP)
    if built:
        (tmp_path / "001_index.sql").write_text(SQL)
        _, indexes = pg_migrate._validated(tmp_path, "loom_router")
        assert pg_migrate._retired(indexes) == {'"loom_router"."placements_by_cell_org"'}
    else:
        with pytest.raises(ValueError, match="002_drop.sql drops an online index"):
            pg_migrate._validated(tmp_path, "loom_router")
