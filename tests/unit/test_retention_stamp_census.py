"""Every row that reaches a table under namespace retention carries its target's
retention stamps (`server/core/retention_stamps.py`).

`ch.insert` stamps the rows it sends. A statement that inserts without it (an
`INSERT … SELECT`, a materialized view) either sets the stamps of its target or copies
rows within one (org, namespace); this census finds every such statement in server/ and
fails on one it does not list.
"""

from __future__ import annotations

import ast
import re
from pathlib import Path

from server.core.retention_stamps import STAMP_COLUMNS, STAMPED_TABLES
from tests.unit.schema_ddl import ddl

ROOT = Path(__file__).resolve().parents[2]
SERVER = ROOT / "server"

# INSERT … SELECT into a stamped table, by (file, function): why its rows carry their
# target's stamps.
STAMPED_SITES = {
    ("server/memory/store/vector_index.py", "<module>"): (
        "the memory index's fill: copies each search document's stamps into the index "
        "row of the same (org, namespace)"
    ),
    ("server/knowledge/store/chunks.py", "copy_revision"): (
        "knowledge.move's copy into another namespace: its REPLACE sets the target's stamps"
    ),
}

# Statements whose target table is computed, by (file, function): what they reach.
COMPUTED_TARGETS = {
    ("server/cli/authority_mover.py", "_staging"): "a Postgres staging table",
    ("server/cli/cell_prepare.py", "write_nonces"): "the lease table",
    ("server/code/store/index/prefix_twin.py", "fill_sql"): "a code index table",
    ("server/core/ch.py", "_fenced_statement"): "ch.insert's own statement, rows stamped",
    ("server/core/chdb.py", "_command_with"): "the embedded client under ch.insert",
    ("server/core/chdb.py", "_fenced_insert"): "the embedded client under ch.insert",
    ("server/core/leases.py", "<module>"): "the lease table",
    ("server/core/namespace_write_marks.py", "<module>"): "the write-mark keys",
    ("server/core/schema/pg_migrate.py", "_record_online"): "the Postgres migration ledger",
    ("server/core/schema/pg_migrate.py", "_apply"): "the Postgres migration ledger",
    ("server/core/schema/table_rebuild.py", "copy_sql"): (
        "a table rebuild's copy into its twin and back: every row keeps its scope and stamps"
    ),
    ("server/core/unconfirmed.py", "<module>"): "the Postgres unconfirmed markers",
    ("server/core/vectors/index/state.py", "sql"): "a vector index's state table",
    ("server/core/vectors/index/state.py", "write_layered_sql"): "a vector index's state table",
    ("server/core/write_stamps.py", "<module>"): "the Postgres write stamps",
    ("server/erasure/store/steps_memory.py", "<module>"): (
        "the alias map, outside namespace retention: a user erasure maps a mention as "
        "itself in its own (org, namespace)"
    ),
    ("server/erasure/store/steps_principals.py", "rewrite_live_rows"): (
        "group, collection tree, directory, document rules and index state rows, "
        "each rewritten in place"
    ),
    ("server/insights/domain/analysis.py", "entity_sql"): "an analyst sandbox table",
    ("server/insights/store/provider_prefix.py", "derive_staged_prefixes"): "provider tables",
    ("server/insights/store/provider_prepared.py", "prepare_live_table"): "provider tables",
    ("server/insights/store/provider_staging.py", "create_snapshot"): "copy of source rows",
    ("server/insights/store/provider_target.py", "_insert_patches"): "provider tables",
    ("server/knowledge/store/blobs.py", "copy_held"): "document blobs",
    ("server/knowledge/store/chunks.py", "_record_supersessions"): "chunk supersessions",
    ("server/knowledge/store/datasets.py", "copy_snapshot"): "dataset rows",
    ("server/knowledge/store/pg_suites.py", "_insert_sql"): "the Postgres suite tables",
    ("server/memory/app/reembed.py", "in_database_sql"): (
        "loom.memory_embeddings re-embedded in place: every row keeps its scope and stamps"
    ),
    ("server/memory/store/graph_relink.py", "_key_links_sql"): (
        "a row-link table, outside namespace retention: each link written again with "
        "its row's sort key in its own (org, namespace)"
    ),
    ("server/memory/store/graph_projections.py", "<module>"): "graph projections",
    ("server/memory/store/pg_memory.py", "_mark_sql"): "the Postgres unconfirmed markers",
    ("server/memory/store/restore_backlog.py", "insert"): (
        "a reconcile's scratch table, outside namespace retention and dropped when it ends"
    ),
    ("server/memory/store/restore_backlog.py", "_insert"): (
        "a reconcile's bulk republication: each row of a stamped target joins its "
        "namespace's stamps (`retention_stamps.stamp_rows`), the audit rows carry none"
    ),
    ("server/memory/store/webhooks.py", "mark_dead"): "webhook attempts",
}

# Materialized views whose target is a stamped table: why they copy the stamps.
STAMPED_VIEWS = {
    "memory_versions_mv": "copies each loom.memory row into the same (org, namespace)",
}


def _text(node: ast.AST) -> str | None:
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return node.value
    if isinstance(node, ast.JoinedStr):
        return "".join(
            v.value if isinstance(v, ast.Constant) else "{" + ast.unparse(v.value) + "}"  # type: ignore[attr-defined]
            for v in node.values
        )
    return None


def _inserts() -> list[tuple[str, str, str, str]]:
    """(file, function, target, statement text) of every `INSERT INTO` in server/."""
    found: list[tuple[str, str, str, str]] = []
    for path in sorted(SERVER.rglob("*.py")):
        rel = str(path.relative_to(ROOT))

        def visit(node: ast.AST, func: str, rel: str = rel) -> None:
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                func = node.name
            text = _text(node)
            if text is not None:
                for m in re.finditer(r"INSERT INTO\s+(\S+)", text):
                    found.append((rel, func, m.group(1).strip("`(\"'"), text))
                return
            for child in ast.iter_child_nodes(node):
                visit(child, func)

        visit(ast.parse(path.read_text()), "<module>")
    return found


def test_every_insert_into_a_stamped_table_is_listed() -> None:
    unlisted = []
    for rel, func, target, _ in _inserts():
        if "{" in target:
            if (rel, func) not in COMPUTED_TARGETS:
                unlisted.append(f"{rel}::{func} -> {target}")
        elif target in STAMPED_TABLES and (rel, func) not in STAMPED_SITES:
            unlisted.append(f"{rel}::{func} -> {target}")
    assert not unlisted, (
        "an INSERT that bypasses ch.insert must set its target's retention stamps: "
        f"list it in STAMPED_SITES or COMPUTED_TARGETS with its reason: {unlisted}"
    )


def test_a_copy_into_another_scope_sets_the_stamps() -> None:
    for rel, func, target, text in _inserts():
        if (rel, func) in STAMPED_SITES and "SELECT *" in text:
            missing = [c for c in STAMP_COLUMNS if f"AS {c}" not in text]
            assert not missing, f"{rel}::{func} copies the source's {missing} into {target}"


def test_the_listed_sites_still_exist() -> None:
    sites = {(rel, func) for rel, func, _, _ in _inserts()}
    assert not (set(STAMPED_SITES) | set(COMPUTED_TARGETS)) - sites


def test_every_view_into_a_stamped_table_is_listed() -> None:
    schema = (ROOT / "schemas" / "schema.sql").read_text()
    views = re.findall(r"CREATE MATERIALIZED VIEW IF NOT EXISTS loom\.(\w+) TO (loom\.\w+)", schema)
    into = {name for name, target in views if target in STAMPED_TABLES}
    assert into == set(STAMPED_VIEWS)
    for name in into:
        select = ddl(name).split("AS SELECT", 1)[1]
        assert all(re.search(rf"\b{c}\b", select) for c in STAMP_COLUMNS[:2]), name
