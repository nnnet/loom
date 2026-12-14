"""Under the Postgres authority every statement that writes or deletes a memory or
knowledge head applies its change to the org's usage counters (`server.core.usage_counts`)."""

from __future__ import annotations

import ast
import re
from pathlib import Path

SERVER = Path(__file__).resolve().parents[2] / "server"


def _parents(tree: ast.AST) -> dict[ast.AST, ast.AST]:
    return {c: node for node in ast.walk(tree) for c in ast.iter_child_nodes(node)}


def _function(node: ast.AST, parents: dict[ast.AST, ast.AST]) -> str:
    while node in parents and not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
        node = parents[node]
    return getattr(node, "name", "<module>")


# Under the Postgres authority: every statement that writes or deletes a memory or
# knowledge head runs in a function that applies its change to the org's usage counters
# (`usage_counts.apply`), or carries the counters' CTEs itself (`usage_counts.apply_ctes`)
# in a function that settles its answer (`usage_counts.settle`), or is listed here with
# why it needs none.
_PG_HEAD_WRITE = re.compile(
    r"(?:INSERT INTO|UPDATE|DELETE FROM)\s+loom\.(?:(?:memory_current|knowledge_heads)\b|\{table\})"
)
PG_SITES: dict[tuple[str, str], str] = {
    ("memory/store/pg_memory.py", "redact"): (
        "liveness-neutral: a redaction scrubs a head's text and keeps its tombstoned_at"
    ),
    ("cli/authority_mover.py", "copy_scope"): (
        "covered by the recount: the pre-copy Postgres serves no write, and its "
        "org_usage_counts is empty by design"
    ),
    ("cli/authority_mover.py", "_scope_insert"): (
        "the pre-copy's document heads and catalog rows, inserted by copy_scope: covered by "
        "the recount"
    ),
    ("core/authority_copy.py", "_forget"): (
        "covered by the recount: the pre-copy Postgres serves no write"
    ),
    ("erasure/store/steps_pg.py", "scrub_pg_document_people"): (
        "liveness-neutral: a user's erasure rewrites the names in a head's people columns"
        " and keeps its deleted flag"
    ),
    ("core/authority_copy.py", "_batch_sql"): (
        "a deleted org's rows of the pre-copy, which serves no write: covered by the recount"
    ),
    ("cli/cell_control.py", "clear_state"): "the cell's own tables, no head table",
    ("memory/app/reembed.py", "delete_off_model"): "ClickHouse tables, not Postgres heads",
    ("memory/app/reembed.py", "in_database_sql"): "ClickHouse tables, not Postgres heads",
}


def pg_head_writes(root: Path = SERVER) -> dict[tuple[str, str], bool]:
    """(file, function) of every head statement, its text or the module constant that
    holds it → whether the function applies the usage change of each one."""
    found: dict[tuple[str, str], bool] = {}
    for path in sorted(root.rglob("*.py")):
        source = path.read_text()
        tree = ast.parse(source)
        parents = _parents(tree)
        constants = {
            t.id: ast.unparse(node.value)
            for node in tree.body
            if isinstance(node, ast.Assign) and _PG_HEAD_WRITE.search(ast.unparse(node.value))
            for t in node.targets
            if isinstance(t, ast.Name)
        }
        for node in ast.walk(tree):
            if isinstance(node, ast.JoinedStr):
                statement = ast.unparse(node)
            elif isinstance(node, ast.Constant) and isinstance(node.value, str):
                inside = isinstance(parents.get(node), ast.JoinedStr)
                statement = "" if inside else node.value
            elif isinstance(node, ast.Name):
                statement = constants.get(node.id, "")
            else:
                continue
            fn = _function(node, parents)
            if not _PG_HEAD_WRITE.search(statement) or fn == "<module>":
                continue
            outer: ast.AST = node
            while not isinstance(outer, (ast.FunctionDef, ast.AsyncFunctionDef)):
                outer = parents[outer]
            body = ast.get_source_segment(source, outer) or ""
            settled = "usage_counts.apply_ctes(" in statement and "usage_counts.settle(" in body
            applied = "usage_counts.apply(" in body or settled
            site = (str(path.relative_to(root)), fn)
            found[site] = found.get(site, True) and applied
    return found


def test_every_postgres_head_write_applies_its_usage_change() -> None:
    found = pg_head_writes()
    unapplied = {site for site, applied in found.items() if not applied}
    assert unapplied == set(PG_SITES)
    assert {site for site, applied in found.items() if applied} == {
        ("memory/store/pg_memory.py", "_write"),
        ("knowledge/store/pg_documents.py", "commit"),
        ("knowledge/store/pg_documents.py", "drop_unbacked"),
        ("knowledge/store/pg_documents.py", "drop_version"),
        ("erasure/store/steps_pg.py", "_erase_page"),
        ("erasure/store/steps_pg.py", "_erase_knowledge_once"),
    }


def test_the_postgres_census_finds_an_unapplied_head_write(tmp_path: Path) -> None:
    (tmp_path / "w.py").write_text(
        "_ADD = 'INSERT INTO loom.memory_current (org) VALUES ($1)'\n"
        "async def add(conn):\n"
        "    await conn.execute(_ADD, 'o')\n"
        "async def drop(conn, table):\n"
        "    await conn.execute(f'DELETE FROM loom.{table} WHERE org = $1', 'o')\n"
        "async def flip(conn):\n"
        "    await conn.execute('UPDATE loom.knowledge_heads SET deleted = true')\n"
        "    await usage_counts.apply(conn, 'o', 'documents', -1, key='k')\n"
        "_CARRIED = f'WITH {usage_counts.apply_ctes(2)} UPDATE loom.memory_current SET seq = $1'\n"
        "async def carried(conn):\n"
        "    usage_counts.settle('memories', await conn.fetch(_CARRIED, 1))\n"
        "async def settled(conn):\n"
        "    usage_counts.settle('memories', await conn.fetch(_ADD, 'o'))\n"
    )
    assert pg_head_writes(tmp_path) == {
        ("w.py", "add"): False,
        ("w.py", "drop"): False,
        ("w.py", "flip"): True,
        ("w.py", "carried"): True,
        ("w.py", "settled"): False,
    }
