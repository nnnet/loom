"""The nontransactional Postgres migration forms: a declared concurrent index, and the
concurrent drop of one an earlier file declared."""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Any

from server.core import pg

_ID = r"[a-z_][a-z0-9_]{0,62}"
# A key is a column or one text field of a jsonb column, such as `(row->>'updated_at')`.
_KEY = rf"(?:{_ID}|\({_ID}->>'{_ID}'\))"
# A key may name the C collation; the catalog check asks C of every text key.
_COLLATED_KEY = rf'{_KEY}(?:\s+COLLATE\s+"C")?'
# A partial index's predicate, on one line, words separated by single spaces. It holds no
# `;` or `"`, and a `-` only in `->>`, so no second statement or comment can follow it.
_WORD = r"(?:[A-Za-z0-9_()<>=':]|->>)+"
_PREDICATE = rf"{_WORD}(?: {_WORD})*"
_DECLARATION = re.compile(
    rf"-- loom:online-index (?P<schema>{_ID})\.(?P<name>{_ID}) ON "
    rf"(?P<table_schema>{_ID})\.(?P<table>{_ID}) \((?P<columns>{_KEY}(?:, {_KEY})*)\)"
    rf"(?: WHERE (?P<predicate>{_PREDICATE}))?\n"
)
_CREATE = re.compile(
    rf"CREATE\s+INDEX\s+CONCURRENTLY\s+(?P<name>{_ID})\s+ON\s+"
    rf"(?P<schema>{_ID})\.(?P<table>{_ID})\s+USING\s+btree\s*"
    rf"\((?P<columns>{_COLLATED_KEY}(?:\s*,\s*{_COLLATED_KEY})*)\)"
    rf"(?:\s+WHERE\s+(?P<predicate>{_PREDICATE}))?\s*;\s*"
)


@dataclass(frozen=True)
class OnlineIndex:
    schema: str
    name: str
    table: str
    columns: tuple[str, ...]
    predicate: str | None
    sql: str

    @property
    def qualified(self) -> str:
        return f'"{self.schema}"."{self.name}"'

    @property
    def needs_print_check(self) -> bool:
        """Whether a key or the predicate is checked as the server prints it."""
        return self.predicate is not None or any(map(_is_field_key, self.columns))


def _is_field_key(key: str) -> bool:
    """Whether a declared key is a jsonb field, `(column->>'field')`, not a column."""
    return key.startswith("(")


def parse(sql: str) -> OnlineIndex | None:
    """Refuse malformed directives before a connection or ledger write is made."""
    if "loom:online-index" not in sql:
        return None
    declaration = _DECLARATION.match(sql)
    create = _CREATE.fullmatch(sql[declaration.end() :]) if declaration else None
    if declaration is None or create is None:
        raise ValueError("invalid online-index migration declaration or SQL")
    columns = tuple(declaration["columns"].split(", "))
    actual = tuple(part.split()[0] for part in create["columns"].split(","))
    if (
        declaration["schema"] != declaration["table_schema"]
        or any(declaration[key] != create[key] for key in ("schema", "name", "table", "predicate"))
        or columns != actual
        or len(set(columns)) != len(columns)
    ):
        raise ValueError("online-index SQL does not match its declaration")
    return OnlineIndex(
        declaration["schema"],
        declaration["name"],
        declaration["table"],
        columns,
        declaration["predicate"],
        sql[declaration.end() :],
    )


_DROP = re.compile(
    rf"-- loom:drop-online-index (?P<schema>{_ID})\.(?P<name>{_ID})\n"
    rf"DROP INDEX CONCURRENTLY IF EXISTS (?P=schema)\.(?P=name);\s*"
)


@dataclass(frozen=True)
class DroppedIndex:
    """An online index an earlier file declared, which this file drops concurrently: the
    runner builds it no more and checks it on no boot."""

    schema: str
    name: str

    @property
    def qualified(self) -> str:
        return f'"{self.schema}"."{self.name}"'


def parse_drop(sql: str) -> DroppedIndex | None:
    """Refuse a malformed drop directive before a connection or ledger write is made."""
    if "loom:drop-online-index" not in sql:
        return None
    drop = _DROP.fullmatch(sql)
    if drop is None:
        raise ValueError("invalid drop-online-index migration declaration or SQL")
    return DroppedIndex(drop["schema"], drop["name"])


def declared(sql: str) -> OnlineIndex | DroppedIndex | None:
    """A file's online form: an index it builds, one it drops, or None for an ordinary
    file."""
    return parse_drop(sql) or parse(sql)


_CATALOG = """
SELECT c.relkind::text AS relkind, tn.nspname AS table_schema, t.relname AS table_name,
       am.amname, i.indisvalid, i.indisready, i.indislive,
       NOT i.indisunique AND NOT i.indisexclusion AND i.indnkeyatts = i.indnatts
       AND NOT i.indisreplident AND c.reloptions IS NULL AS plain,
       ARRAY(SELECT a.attname::text FROM unnest(i.indkey) WITH ORDINALITY k(attnum, n)
             LEFT JOIN pg_attribute a ON a.attrelid = t.oid AND a.attnum = k.attnum
             ORDER BY k.n) AS columns,
       ARRAY(SELECT pg_get_indexdef(i.indexrelid, n, false)
             FROM generate_series(1, i.indnatts::int) n) AS printed_columns,
       ARRAY(SELECT co.collname::text FROM unnest(i.indcollation) WITH ORDINALITY k(oid, n)
             LEFT JOIN pg_collation co
             ON co.oid = k.oid AND co.collnamespace = 'pg_catalog'::regnamespace
             ORDER BY k.n) AS collations,
       ARRAY(SELECT v <> 0 FROM unnest(i.indcollation) v) AS collatable,
       ARRAY(SELECT v FROM unnest(i.indoption) v) AS options,
       pg_get_expr(i.indpred, i.indrelid) AS predicate,
       ARRAY(SELECT op.opcdefault FROM unnest(i.indclass) WITH ORDINALITY k(oid, n)
             JOIN pg_opclass op ON op.oid = k.oid ORDER BY k.n) AS default_opclasses,
       EXISTS(SELECT 1 FROM pg_constraint WHERE conindid = c.oid)
       OR EXISTS(SELECT 1 FROM pg_depend WHERE classid = 'pg_class'::regclass
                 AND objid = c.oid AND deptype IN ('e', 'x'))
       OR EXISTS(SELECT 1 FROM pg_inherits WHERE inhrelid = c.oid) AS dependent
FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
LEFT JOIN pg_index i ON i.indexrelid = c.oid
LEFT JOIN pg_class t ON t.oid = i.indrelid
LEFT JOIN pg_namespace tn ON tn.oid = t.relnamespace
LEFT JOIN pg_am am ON am.oid = c.relam
WHERE n.nspname = $1 AND c.relname = $2
"""


async def _server_print(conn: Any, index: OnlineIndex) -> tuple[list[str], str | None]:
    """The declared keys and predicate as this server prints them, from an index on an empty
    copy of the table in a transaction rolled back, so the comparison holds across Postgres
    versions.

    The copy needs ACCESS SHARE on the table, which waits behind another replica's ALTER
    (ACCESS EXCLUSIVE); a wait past `lock_timeout` is retried as an ordinary file's is."""
    import asyncpg

    where = f" WHERE {index.predicate}" if index.predicate else ""

    async def _print() -> tuple[list[str], str | None]:
        tx = conn.transaction()
        await tx.start()
        try:
            await conn.execute(
                f'CREATE TEMP TABLE online_index_print (LIKE "{index.schema}"."{index.table}")'
            )
            await conn.execute(
                f"CREATE INDEX ON online_index_print ({', '.join(index.columns)}){where}"
            )
            row = await conn.fetchrow(
                "SELECT ARRAY(SELECT pg_get_indexdef(indexrelid, n, false) "
                "FROM generate_series(1, indnatts::int) n) AS printed_columns, "
                "pg_get_expr(indpred, indrelid) AS predicate FROM pg_index "
                "WHERE indrelid = 'pg_temp.online_index_print'::regclass"
            )
            return list(row["printed_columns"]), row["predicate"]
        finally:
            await tx.rollback()

    try:
        return await pg.retry_lock_waits(
            f"online-index {index.qualified} key and predicate check", _print
        )
    except asyncpg.exceptions.InsufficientPrivilegeError as e:
        raise ValueError(
            f"online-index {index.qualified}: this role may not create the temporary table "
            "its key and predicate check needs: GRANT TEMP ON DATABASE <database> TO <role>"
        ) from e


async def ready(conn: Any, index: OnlineIndex) -> bool | None:
    """Absent, matching incomplete, or matching ready; foreign objects always refuse."""
    row = await conn.fetchrow(_CATALOG, index.schema, index.name)
    if row is None:
        return None
    expected = {
        "relkind": "i",
        "table_schema": index.schema,
        "table_name": index.table,
        "amname": "btree",
        "plain": True,
        # A field key has no column name: its print is compared below.
        "columns": [None if _is_field_key(c) else c for c in index.columns],
        "collations": ["C" if collatable else None for collatable in row["collatable"]],
        "options": [0] * len(index.columns),
        "default_opclasses": [True] * len(index.columns),
        "dependent": False,
    }
    if not index.needs_print_check:
        expected["predicate"] = None
    differences = {key: row[key] for key, value in expected.items() if row[key] != value}
    # The print costs a DDL transaction: asked only when all else matches.
    if not differences and index.needs_print_check:
        columns, predicate = await _server_print(conn, index)
        expected_print = {"printed_columns": columns, "predicate": predicate}
        differences = {key: row[key] for key, value in expected_print.items() if row[key] != value}
    if differences:
        raise ValueError(
            f"online-index {index.qualified} has a different definition or dependency: "
            f"{differences}"
        )
    return bool(row["indisvalid"] and row["indisready"] and row["indislive"])


async def build(conn: Any, index: OnlineIndex, *, recorded: bool) -> None:
    state = await ready(conn, index)
    if recorded and state is not True:
        raise ValueError(f"recorded online-index {index.qualified} is absent or invalid")
    if state is True:
        return

    # The build waits for the table's writers and every older snapshot, holding a lock that
    # no reader or writer conflicts with, so it waits without the session's `lock_timeout`.
    # A failed build fails the migration, whose owner closes the session: only success
    # restores the timeout.
    timeout = await conn.fetchval("SHOW lock_timeout")
    await conn.execute("SET lock_timeout = 0")
    if state is False:
        await conn.execute(f"DROP INDEX CONCURRENTLY {index.qualified}")
    await conn.execute(index.sql)
    await conn.execute("SELECT set_config('lock_timeout', $1, false)", timeout)
    if await ready(conn, index) is not True:
        raise ValueError(f"online-index {index.qualified} did not become valid and ready")


async def drop(conn: Any, index: DroppedIndex) -> None:
    """Drop the index concurrently, if it is there. As a build does, it waits for the
    table's transactions without the session's `lock_timeout`, which only success
    restores."""
    timeout = await conn.fetchval("SHOW lock_timeout")
    await conn.execute("SET lock_timeout = 0")
    await conn.execute(f"DROP INDEX CONCURRENTLY IF EXISTS {index.qualified}")
    await conn.execute("SELECT set_config('lock_timeout', $1, false)", timeout)
