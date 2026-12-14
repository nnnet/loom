"""Every attempt limit counts over at most an hour, or a day for a kind `DAY_KINDS` lists.

Under the Postgres authority the upgrade's copy carries each kind's rows that long and the
retention sweeps keep them that long (`server/auth/pg_attempts.py`), so a limit whose
window is longer than its kind is kept would count fewer attempts than it saw. The scan
reads every `Attempts(kind, limit, window)` call under server/, its window a literal or a
module constant."""

from __future__ import annotations

import ast
from pathlib import Path

from server.auth.attempts import DAY_KINDS
from server.auth.pg_attempts import DAY_S, HOUR_S

ROOT = Path(__file__).resolve().parents[2]


_OPS = {ast.Add: int.__add__, ast.Sub: int.__sub__, ast.Mult: int.__mul__}


def _seconds(node: ast.AST, constants: dict[str, ast.AST]) -> int | None:
    """An integer literal, a module constant, or arithmetic on them; None otherwise."""
    if isinstance(node, ast.Constant) and isinstance(node.value, int):
        return node.value
    if isinstance(node, ast.Name) and node.id in constants:
        return _seconds(constants[node.id], {})
    if isinstance(node, ast.BinOp) and type(node.op) in _OPS:
        left, right = _seconds(node.left, constants), _seconds(node.right, constants)
        if left is not None and right is not None:
            return _OPS[type(node.op)](left, right)
    return None


def _windows(path: Path, source: str) -> list[tuple[str, str, int | None]]:
    """(where, kind, window seconds; None when not a literal or a module constant) of
    each `Attempts(` call."""
    tree = ast.parse(source)
    constants = {
        t.id: node.value
        for node in tree.body
        if isinstance(node, ast.Assign)
        for t in node.targets
        if isinstance(t, ast.Name)
    }
    found: list[tuple[str, str, int | None]] = []
    for node in ast.walk(tree):
        if not (isinstance(node, ast.Call) and getattr(node.func, "id", "") == "Attempts"):
            continue
        where = f"{path}:{node.lineno}"
        if len(node.args) < 3 or not isinstance(node.args[0], ast.Constant):
            found.append((where, "?", None))
        else:
            found.append((where, str(node.args[0].value), _seconds(node.args[2], constants)))
    return found


def _too_long(found: list[tuple[str, str, int | None]]) -> list[str]:
    wrong = []
    for where, kind, window in found:
        longest = DAY_S if kind in DAY_KINDS else HOUR_S
        if window is None or window > longest:
            wrong.append(f"{where}: {kind!r} counts over {window} s, kept {longest} s")
    return wrong


def test_every_limit_fits_the_rows_its_kind_keeps() -> None:
    found = []
    for path in sorted((ROOT / "server").rglob("*.py")):
        source = path.read_text(encoding="utf-8")
        if "Attempts(" in source:
            found += _windows(path.relative_to(ROOT), source)
    assert len(found) >= 15  # the scan finds the limits
    assert not _too_long(found)


def test_a_longer_window_for_a_kind_day_kinds_lacks_fails() -> None:
    source = 'from server.auth.attempts import Attempts\n_x = Attempts("x", 1, 7200)\n'
    assert _too_long(_windows(Path("m.py"), source))
    day = 'LINK_S = 86400\n_y = Attempts("invite.mail.address", 3, LINK_S)\n'
    assert not _too_long(_windows(Path("m.py"), day))
