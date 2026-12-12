"""The 'unmarked' hint rows of the Postgres refusal table: a literal longer than ANCHOR
stored without its 'anchored' mark gets one, written by the table's Postgres writer, and
nothing else does."""

from __future__ import annotations

import ast
import asyncio
import re
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest

from server.memory.domain import refusals as domain
from server.memory.store import refusals

ROOT = Path(__file__).resolve().parents[2]
BACKFILL = ROOT / "schemas" / "pg_migrations" / "031_memory_refusals_unmarked.sql"


class _Conn:
    def __init__(self) -> None:
        self.calls: list[tuple[str, str, Any]] = []

    async def executemany(self, sql: str, rows: Any) -> None:
        self.calls.append(("executemany", sql, list(rows)))

    async def execute(self, sql: str, *args: Any) -> str:
        self.calls.append(("execute", sql, args))
        return "INSERT 0 0"


def _row(kind: str, units: int, digest: str = "d" * 64, **over: Any) -> dict[str, Any]:
    return {
        "org": "o",
        "namespace": "ns",
        "agent": "a",
        "user_id": "u1",
        "session_id": "s",
        "scope_kind": "identity",
        "scope_value": "ns",
        "actor": "user:u1",
        "source_class": "imported",
        "kind": kind,
        "units": units,
        "digest": digest,
        "created_at": datetime(2026, 1, 1, tzinfo=UTC),
        **over,
    }


def _insert(rows: list[dict[str, Any]]) -> list[tuple[str, str, Any]]:
    conn = _Conn()
    asyncio.run(refusals.insert_postgres(conn, rows))
    return conn.calls


def test_a_long_literal_without_its_mark_gets_a_hint() -> None:
    long = domain.ANCHOR + 4
    batch = [_row("value", 0, "v" * 64), _row("literal", long), _row("literal", 3, "s" * 64)]
    calls = _insert(batch)
    assert [c[0] for c in calls] == ["executemany", "execute"]
    sql, args = calls[1][1], calls[1][2]
    assert sql == refusals._UNMARKED
    bound = dict(zip(refusals._HINT_COLUMNS, args, strict=True))
    literal = batch[1]
    assert bound == {c: [literal[c]] for c in refusals._HINT_COLUMNS}


def test_a_marked_or_short_literal_gets_no_hint(monkeypatch: pytest.MonkeyPatch) -> None:
    long = domain.ANCHOR + 4
    marked = [_row("anchored", long), _row("anchor", long, "a" * 64), _row("literal", long)]
    short = [_row("literal", domain.ANCHOR)]
    for batch in (marked, short):
        assert [c[0] for c in _insert(batch)] == ["executemany"]

    conn = _Conn()
    monkeypatch.setattr(refusals, "_writer", lambda: "user:u1")
    text = " ".join(f"word{i}" for i in range(domain.ANCHOR + 4))
    row = {"org": "o", "namespace": "ns", "user_id": "u1", "value": text}
    asyncio.run(refusals.record_postgres(conn, [row]))
    assert [c[0] for c in conn.calls] == ["executemany"]
    kinds = {r[9] for r in conn.calls[0][2]}
    assert {"literal", "anchored", "anchor"} <= kinds


def test_a_mark_under_another_user_leaves_the_literal_unmarked() -> None:
    long = domain.ANCHOR + 1
    batch = [_row("anchored", long, user_id="u2"), _row("literal", long)]
    calls = _insert(batch)
    assert [c[0] for c in calls] == ["executemany", "execute"]
    assert calls[1][2][refusals._HINT_COLUMNS.index("user_id")] == ["u1"]


def test_an_empty_batch_sends_nothing() -> None:
    assert _insert([]) == []


# A Postgres write of the table, in a file that names it: a literal insert, an insert
# into a table named at run time, or a copy. The ClickHouse insert has no INSERT INTO.
_WRITE = re.compile(r"INSERT\s+INTO\s+loom\.(memory_refusals\b|\{)|copy_records_to_table")
# The reviewed writers, by file and name: insert_postgres and the authority mover's
# refusal insert (copy_refusals), which call hint_unmarked, and the hint statement itself.
# The mover's `_scope_insert` names its table at run time, from the scope tables only.
_WRITERS = {
    ("server/memory/store/refusals.py", "insert_postgres"),
    ("server/memory/store/refusals.py", "_UNMARKED"),
    ("server/cli/authority_mover.py", "_INSERT_REFUSALS"),
    ("server/cli/authority_mover.py", "_scope_insert"),
}


def _writes(path: Path) -> set[tuple[str, str]]:
    """Each function, method or module assignment of `path` whose source holds a write."""
    text = path.read_text()
    rel = str(path.relative_to(ROOT))
    found: set[tuple[str, str]] = set()
    nodes = [(n, "") for n in ast.parse(text).body]
    while nodes:
        node, prefix = nodes.pop()
        if isinstance(node, ast.ClassDef):
            nodes += [(n, f"{prefix}{node.name}.") for n in node.body]
            continue
        if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef):
            name = node.name
        elif isinstance(node, ast.Assign | ast.AnnAssign):
            target = node.targets[0] if isinstance(node, ast.Assign) else node.target
            name = ast.unparse(target)
        else:
            continue
        if _WRITE.search(ast.get_source_segment(text, node) or ""):
            found.add((rel, prefix + name))
    return found


def test_every_postgres_writer_of_memory_refusals_is_reviewed() -> None:
    writes: set[tuple[str, str]] = set()
    for path in (ROOT / "server").rglob("*.py"):
        if "memory_refusals" in path.read_text():
            writes |= _writes(path)
    # A new writer leaves long literals without the hint a check reads their lengths
    # through: route it through insert_postgres, or call hint_unmarked and list it here.
    assert writes == _WRITERS


@pytest.mark.parametrize(
    ("path", "writer", "hint"),
    [
        ("server/memory/store/refusals.py", "insert_postgres", "hint_unmarked"),
        ("server/cli/authority_mover.py", "copy_refusals", "refusals.hint_unmarked"),
    ],
)
def test_each_refusal_writer_adds_the_hints(path: str, writer: str, hint: str) -> None:
    tree = ast.parse((ROOT / path).read_text())
    insert = next(
        n for n in ast.walk(tree) if isinstance(n, ast.AsyncFunctionDef) and n.name == writer
    )
    called = {ast.unparse(n.func) for n in ast.walk(insert) if isinstance(n, ast.Call)}
    assert hint in called


def test_the_hint_backfill_uses_the_anchor_constant() -> None:
    sql = BACKFILL.read_text()
    assert domain.ANCHOR == 8
    assert re.search(r"\bunits > 8\b", sql)
    assert "'unmarked'" in sql and "'anchored'" in sql
    assert "ON CONFLICT DO NOTHING" in sql
