"""Run a statement the server issues on clickhouse-local against the production table
definitions in schemas/schema.sql, for the unit tests that check real SQL. Tests that use
it skip when the `clickhouse` binary is not installed (`CLICKHOUSE` is None). The session
reads and writes `DateTime` in UTC, as the server pins it (`server/core/ch.py`), whatever
the host's zone."""

from __future__ import annotations

import json
import re
import shutil
import subprocess
from contextlib import nullcontext
from datetime import UTC, datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any

from clickhouse_connect.driver.binding import bind_query, format_bind_value

from server.core.ch_params import FIELD_BYTES

ROOT = Path(__file__).resolve().parents[2]
CLICKHOUSE = shutil.which("clickhouse")


def ddl(table: str, database: str = "loom") -> str:
    """The `CREATE TABLE` for `<database>.<table>` as schema.sql has it."""
    schema = (ROOT / "schemas" / "schema.sql").read_text()
    body = schema.split(f"CREATE TABLE IF NOT EXISTS {database}.{table}\n", 1)[1]
    return f"CREATE TABLE {database}.{table}\n" + body.split(";", 1)[0]


def migration(name: str) -> list[str]:
    """The statements of `schemas/migrations/<name>`, split as the runner splits them."""
    from server.core.schema.journal import split_statements

    return split_statements((ROOT / "schemas" / "migrations" / name).read_text())


def view(name: str) -> str:
    """The `CREATE MATERIALIZED VIEW` for `loom.<name>` as schema.sql has it."""
    schema = (ROOT / "schemas" / "schema.sql").read_text()
    head = f"CREATE MATERIALIZED VIEW IF NOT EXISTS loom.{name} "
    return head + schema.split(head, 1)[1].split(";", 1)[0]


def run(
    setup: list[str],
    sql: str,
    params: dict[str, Any] | None = None,
    *,
    path: Path | None = None,
) -> list[dict[str, Any]]:
    """The rows `sql` returns after the `setup` statements, in a fresh `loom` database, or
    in the one kept under `path` so a later call sees what this one wrote. Its
    `{name:Type}` parameters are bound by type, as the server binds them, so a parameter
    whose type does not fit its column fails or matches what it would in production."""
    return _output(setup, sql, params, path=path, fmt="JSONEachRow")


def _raw(sql: str, params: dict[str, Any] | None, *, path: Path) -> bytes:
    """What `sql` prints in the FORMAT it names, in the database kept under `path`."""
    _, bound = bind_query(sql, params or {}, UTC)
    out = subprocess.run(
        [
            CLICKHOUSE or "clickhouse",
            "local",
            "--session_timezone=UTC",
            "--path",
            str(path),
            *(f"--{k}={v}" for k, v in bound.items()),
        ],
        input=sql.encode(),
        capture_output=True,
    )
    if out.returncode != 0:
        raise AssertionError(out.stderr.decode(errors="replace").strip()[-2000:])
    return out.stdout


def _output(
    setup: list[str],
    sql: str,
    params: dict[str, Any] | None,
    *,
    path: Path | None,
    fmt: str,
    settings: dict[str, Any] | None = None,
) -> list[Any]:
    """The parsed lines `sql` prints in `fmt` after the `setup` statements (see `run`),
    under `settings`."""
    script = ";\n".join(["CREATE DATABASE IF NOT EXISTS loom", *setup, sql])
    # The server's own binder, which also keeps a DateTime64 value's fraction; the
    # session is in UTC, as the server's is, since a zone-less one is read in it.
    _, bound = bind_query(script, params or {}, UTC)
    binds = [f"--{k}={v}" for k, v in bound.items()]
    binds += [f"--{k}={v}" for k, v in (settings or {}).items()]
    # Use private storage even when clickhouse-local defaults to a persistent path.
    storage = (
        TemporaryDirectory(prefix="loom-clickhouse-local-")
        if path is None
        else nullcontext(str(path))
    )
    # The script goes on stdin because vector rows can outgrow one argument's limit.
    with storage as data_path:
        out = subprocess.run(
            [
                CLICKHOUSE or "clickhouse",
                "local",
                "--multiquery",
                "--session_timezone=UTC",
                "--path",
                data_path,
                *binds,
            ],
            input=f"{script} FORMAT {fmt}",
            capture_output=True,
            text=True,
        )
    if out.returncode != 0:
        raise AssertionError(out.stderr.strip()[-2000:])
    return [json.loads(line) for line in out.stdout.splitlines() if line.strip()]


# one embedding at the codec's declared width, and the setup its table needs
VECTOR = "[" + ",".join(["0.1"] * 3072) + "]"
EMBEDDINGS = ("SET enable_quantized_codec = 1", ddl("memory_embeddings"))
# loom.shared, the history of its rows and the view that fills it
SHARED = (ddl("shared"), ddl("shared_versions"), view("shared_versions_mv"))


class LocalCH:
    """A ClickHouse client over clickhouse-local that runs the `setup` statements before
    each read, so a test's rows are the whole database."""

    def __init__(self, *setup: str) -> None:
        self.setup = list(setup)

    async def query_all(self, sql: str, params: dict[str, Any] | None = None, **_: Any) -> Any:
        return run(self.setup, sql, params)

    async def query_one(self, sql: str, params: dict[str, Any] | None = None, **_: Any) -> Any:
        rows = run(self.setup, sql, params)
        return rows[0] if rows else None


_CREATED = re.compile(r"\bCREATE TABLE (?:IF NOT EXISTS )?([\w.]+)")
# Side tables a write path inserts into and no KeptCH test reads back.
_UNREAD = {"loom.audit_log", "loom.memory_projection_failures"}


def _unwrap(column_type: str) -> str:
    """The value type inside Nullable(...) or SimpleAggregateFunction(fn, ...), either
    around the other."""
    while column_type.startswith(("SimpleAggregateFunction(", "Nullable(")):
        if column_type.startswith("Nullable("):
            column_type = column_type.removeprefix("Nullable(")[:-1]
        else:
            column_type = column_type.split(", ", 1)[1][:-1]
    return column_type


class KeptCH:
    """A ClickHouse client over clickhouse-local whose database is kept under `path`, so
    each statement sees what the earlier ones wrote. An insert into one of the `_UNREAD`
    side tables is dropped unless the fixture created it; any other statement on a table
    the fixture did not create raises. A read runs under the `settings` it is sent, an
    insert's and a mutation's are ignored, and a row is
    inlined between `$$` quotes, so a value holding `$$` cannot be inserted.
    Explicit asynchronous mutations finish before their local process closes."""

    def __init__(self, path: Path, *setup: str) -> None:
        self.path = path
        self.tables: set[str] = set()
        self.create(*setup)

    def create(self, *statements: str) -> None:
        """Run DDL (with any session `SET` it needs) in one session."""
        created = {m.group(1) for statement in statements for m in _CREATED.finditer(statement)}
        if "loom.memory" in created:
            # Canonical writers read consent and erasure state even when both are empty.
            dependencies = ("memory_refusals", "erasure_requests")
            statements += tuple(
                ddl(table) for table in dependencies if f"loom.{table}" not in created | self.tables
            )
        run(list(statements), "SELECT 1", path=self.path)
        self.tables |= {m.group(1) for s in statements for m in _CREATED.finditer(s)}

    async def execute(
        self, sql: str, params: dict[str, Any] | None = None, *, settings: Any = None
    ) -> None:
        # A local process cannot keep mutating after it exits. Await the mutation here;
        # the store's next poll still reads its real system.mutations receipt.
        sql = re.sub(
            r"\b((?:lightweight_deletes_sync|mutations_sync)\s*=\s*)0\s*$",
            r"\g<1>2",
            sql,
        )
        run([sql], "SELECT 1", params, path=self.path)

    async def insert(
        self,
        table: str,
        rows: list[dict[str, Any]],
        settings: Any = None,
        *,
        required_columns: Any = frozenset(),
    ) -> None:
        # Every column a row names is inserted: there is no projection to keep them from.
        if table in _UNREAD and table not in self.tables:
            return
        for r in rows:
            cols = ", ".join(r)
            data = json.dumps(r, default=str)
            await self.execute(
                f"INSERT INTO {table} ({cols}) SELECT {cols} FROM format(JSONEachRow, $${data}$$)"
            )

    async def query_all(
        self,
        sql: str,
        params: dict[str, Any] | None = None,
        *,
        settings: Any = None,
        external_data: Any = None,
    ) -> list[Any]:
        lines = _output(
            _external_tables(external_data, self.path),
            sql,
            params,
            path=self.path,
            fmt="JSONCompactEachRowWithNamesAndTypes",
            settings=settings,
        )
        names, types, *rows = lines
        # A DateTime column as the driver answers it: a datetime, not JSON text, also
        # inside Nullable or a SimpleAggregateFunction such as max(bumped_at).
        dated = [_unwrap(t).startswith("DateTime") for t in types]
        return [
            {
                k: datetime.fromisoformat(v) if d and isinstance(v, str) else v
                for k, d, v in zip(names, dated, row, strict=True)
            }
            for row in rows
        ]

    async def query_one(self, sql: str, params: dict[str, Any] | None = None) -> Any:
        rows = await self.query_all(sql, params)
        return rows[0] if rows else None

    async def raw_bytes(
        self, sql: str, params: dict[str, Any] | None = None, *, settings: Any = None
    ) -> bytes:
        """What `sql` prints in the FORMAT it names, as bytes (as the server's
        `raw_bytes` answers a RowBinary or RawBLOB read)."""
        return _raw(sql, params, path=self.path)

    def rows_read(self, sql: str, params: dict[str, Any] | None = None) -> int:
        """The rows ClickHouse read to answer `sql`, subqueries included."""
        lines = _output([], sql, params, path=self.path, fmt="JSONEachRowWithProgress")
        return int([line for line in lines if "progress" in line][-1]["progress"]["read_rows"])


def _external_tables(data: Any, path: Path) -> list[str]:
    """The statements that make each file of `data` (the driver's ExternalData) the
    temporary table of its name that ClickHouse makes of an external table, which
    clickhouse-local does not take: written beside the database under `path`, read in."""
    if data is None:
        return []
    statements = []
    for file in data.files:
        written = path / f"{file.name}.external"
        written.write_bytes(file.data)
        statements += [
            f"CREATE TEMPORARY TABLE {file.name} ({file.structure}) ENGINE = Memory",
            f"INSERT INTO {file.name} FROM INFILE '{written}' FORMAT {file.fmt}",
        ]
    return statements


class FieldBoundCH(KeptCH):
    """KeptCH that refuses a read binding a parameter longer than one form field carries
    (`server.core.ch_params.FIELD_BYTES`), as ClickHouse refuses one past its
    `http_max_field_value_size`; `statements` counts the reads."""

    statements = 0

    def _bound(self, params: dict[str, Any] | None) -> None:
        for name, value in (params or {}).items():
            size = len(format_bind_value(value).encode())
            assert size <= FIELD_BYTES, f"{name}: {size} bytes"
        self.statements += 1

    async def query_all(
        self,
        sql: str,
        params: dict[str, Any] | None = None,
        *,
        settings: Any = None,
        external_data: Any = None,
    ) -> list[Any]:
        self._bound(params)
        return await super().query_all(
            sql, params, settings=settings, external_data=external_data
        )

    async def raw_bytes(
        self, sql: str, params: dict[str, Any] | None = None, *, settings: Any = None
    ) -> bytes:
        self._bound(params)
        return await super().raw_bytes(sql, params, settings=settings)
