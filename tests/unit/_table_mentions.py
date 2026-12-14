"""Whether code names a table: in a statement, as a table-name literal or through a table
constant. Shared by the storage layout page's check (`test_storage_layout_rows.py`), which
asks it of a module, and the census of the tables that move to Postgres
(`test_moved_auth_tables.py`), which asks it of each function."""

from __future__ import annotations

import ast
import re
from pathlib import Path

SQL = re.compile(
    r"\b(SELECT|INSERT|FROM|INTO|ALTER|TABLE|JOIN|UPDATE|DELETE|OPTIMIZE|EXCHANGE|RENAME)\b"
)


def code_strings(node: ast.AST) -> list[str]:
    """The string literals under `node`, docstrings and logger names left out."""
    skipped = set()
    for inner in ast.walk(node):
        if isinstance(inner, ast.Module | ast.ClassDef | ast.FunctionDef | ast.AsyncFunctionDef):
            first = inner.body[0] if inner.body else None
            if isinstance(first, ast.Expr) and isinstance(first.value, ast.Constant):
                skipped.add(id(first.value))
        if (
            isinstance(inner, ast.Call)
            and isinstance(inner.func, ast.Attribute | ast.Name)
            and getattr(inner.func, "attr", getattr(inner.func, "id", "")) == "getLogger"
        ):
            skipped.update(id(arg) for arg in inner.args)
    return [
        inner.value
        for inner in ast.walk(node)
        if isinstance(inner, ast.Constant)
        and isinstance(inner.value, str)
        and id(inner) not in skipped
    ]


def module_strings(tree: ast.Module) -> dict[str, str]:
    """Each module-level name bound to a string literal, and the string."""
    values = {}
    for node in tree.body:
        if isinstance(node, ast.Assign):
            targets, value = node.targets, node.value
        elif isinstance(node, ast.AnnAssign) and node.value is not None:
            targets, value = [node.target], node.value
        else:
            continue
        if isinstance(value, ast.Constant) and isinstance(value.value, str):
            values.update({t.id: value.value for t in targets if isinstance(t, ast.Name)})
    return values


def module_constants(tree: ast.Module) -> set[str]:
    """The strings a module assigns to its module-level `...TABLE` names."""
    return {v for name, v in module_strings(tree).items() if name.endswith("TABLE")}


def qualified(table: str) -> str:
    return table if "." in table else f"loom.{table}"


def text_names_table(text: str, table: str) -> bool:
    """Whether a string is a statement on the table or the table's name alone."""
    name = qualified(table)
    if re.search(re.escape(name) + r"(?!\w)", text) and SQL.search(text):
        return True
    return text.strip() in (name, f"{name} FINAL")


def is_postgres_module(path: Path) -> bool:
    """A module with a `pg` part in its file name holds Postgres statements."""
    return "pg" in re.split(r"[_.]", path.name)


def names_table(path: Path, table: str, in_postgres: bool) -> bool:
    """Whether a statement, a table-name literal or a table constant of the module names it."""
    # A table in both stores counts only in a module with no `pg` part in its file name,
    # whichever store the statement is for.
    if in_postgres and is_postgres_module(path):
        return False
    tree = ast.parse(path.read_text())
    if any(text_names_table(text, table) for text in code_strings(tree)):
        return True
    return table.rsplit(".", 1)[-1] in module_constants(tree)
