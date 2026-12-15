"""Every reader of a memory revision reads the journal (`loom.memory_journal`), never
`loom.memory_revisions`, which its writers fill until the journal replaces it
(storage-authority.md, "The journal and the vector stage"). A statement may still name the
table to write it, and in the definitions listed here, each with its reason. And every
statement that points a delivery at a commit time writes the journal row it points at in
the same statement, the premise of the partition drop's check
(`pg_journal.drop_past`)."""

from __future__ import annotations

import ast
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]

# A statement reading the table names it after FROM or JOIN; a delete's FROM is a write.
_READ = re.compile(r"(?<!DELETE )\b(?:FROM|JOIN)\s+loom\.memory_revisions\b")

_ERASER = "the erasure removes the table's rows, so it finds them there until it is emptied"
_CLEARING = "the payload clearing pass reads the payloads it clears until it is deleted"
_MOVER = "the authority mover copies a scope's revisions into the table and verifies them"
_READERS = {
    ("server/erasure/store/steps_pg.py", "_DEPENDENTS"): _ERASER,
    ("server/memory/domain/pg_followers.py", "DELETE_CONTENT_KEYS_SQL"): _ERASER,
    ("server/erasure/store/steps_pg.py", "_candidates"): _ERASER,
    ("server/erasure/store/steps_pg.py", "_capture_history"): _ERASER,
    ("server/memory/store/pg_memory.py", "clearable_revisions"): _CLEARING,
    ("server/memory/store/pg_memory.py", "clear_payloads"): _CLEARING,
    ("server/memory/store/pg_memory.py", "_POINT_AT_JOURNAL"): (
        "the boot copies the revision of each delivery an older build wrote into the journal"
    ),
    ("server/cli/authority_mover.py", "_ANY_MEMORY"): _MOVER,
    ("server/cli/authority_mover.py", "_TORN_HEADS"): _MOVER,
    ("server/cli/authority_mover.py", "_INSERT_HEADS"): _MOVER,
    ("server/cli/authority_mover.py", "verify_scope"): _MOVER,
}


def _definitions(tree: ast.Module) -> list[tuple[int, int, str]]:
    """Each top-level definition's first and last line and its name."""
    spans = []
    for node in tree.body:
        if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef):
            spans.append((node.lineno, node.end_lineno or node.lineno, node.name))
        elif isinstance(node, ast.Assign | ast.AnnAssign):
            target = node.targets[0] if isinstance(node, ast.Assign) else node.target
            if isinstance(target, ast.Name):
                spans.append((node.lineno, node.end_lineno or node.lineno, target.id))
    return spans


def _readers() -> set[tuple[str, str]]:
    found = set()
    for path in sorted((ROOT / "server").rglob("*.py")):
        text = path.read_text()
        if "memory_revisions" not in text:
            continue
        spans = _definitions(ast.parse(text))
        for match in _READ.finditer(text):
            line = text.count("\n", 0, match.start()) + 1
            name = next((n for first, last, n in spans if first <= line <= last), "<module>")
            found.add((path.relative_to(ROOT).as_posix(), name))
    return found


def test_no_reader_of_a_revision_reads_the_revisions_table() -> None:
    found = _readers()
    assert not found - set(_READERS), sorted(found - set(_READERS))
    # An entry that reads the table no more goes from the list.
    assert not set(_READERS) - found, sorted(set(_READERS) - found)


def test_every_delivery_pointed_at_a_commit_time_has_its_journal_row() -> None:
    """A delivery is written or repointed at a commit time only by a statement that also
    writes the journal row at that time: a commit (`_WRITE`), a hold, the carry-forward
    and the boot's pointing of an older build's deliveries. Nothing else stamps one, so
    nothing new points into a partition once its hour is past the horizon."""
    stamps = re.compile(
        r"INSERT INTO loom\.memory_deliveries(?: AS d)?\s*\([^)]*committed_at"
        r"|SET committed_at|committed_at = EXCLUDED\.committed_at"
    )
    found: dict[tuple[str, str], str] = {}
    for path in sorted((ROOT / "server").rglob("*.py")):
        text = path.read_text()
        spans = _definitions(ast.parse(text))
        lines = text.splitlines()
        for match in stamps.finditer(text):
            line = text.count("\n", 0, match.start()) + 1
            first, last, name = next(s for s in spans if s[0] <= line <= s[1])
            found[(path.relative_to(ROOT).as_posix(), name)] = "\n".join(lines[first - 1 : last])
    assert sorted(found) == [
        ("server/memory/store/pg_journal.py", "_carry_forward"),
        ("server/memory/store/pg_memory.py", "_POINT_AT_JOURNAL"),
        ("server/memory/store/pg_memory.py", "_WRITE"),
        ("server/memory/store/pg_memory.py", "hold"),
    ]
    for where, source in found.items():
        assert "INSERT INTO loom.memory_journal" in source, where
