"""Capture the durable tombstones written by a repair in the current task tree."""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from typing import Any, NamedTuple


class RetiredRow(NamedTuple):
    path: str
    source: str
    model: str
    qualified_name: str
    row_id: str
    version: int


_capture: ContextVar[tuple[str, str, set[RetiredRow]] | None] = ContextVar(
    "code_repair_evidence", default=None
)


@contextmanager
def capture_repair(org: str, ns: str) -> Iterator[set[RetiredRow]]:
    evidence: set[RetiredRow] = set()
    token = _capture.set((org, ns, evidence))
    try:
        yield evidence
    finally:
        _capture.reset(token)


def capture_written_rows(table: str, rows: list[dict[str, Any]]) -> None:
    capture = _capture.get()
    if capture is None or table not in {"code_files", "code_symbols", "code_chunks"}:
        return
    org, ns, evidence = capture
    for row in rows:
        if row.get("tombstoned_at") is None or (row["org"], row["namespace"]) != (org, ns):
            continue
        if table == "code_symbols" and row["tier"] != "treesitter":
            continue
        evidence.add(
            RetiredRow(
                str(row["path"]),
                table,
                str(row["embedding_model"]) if table == "code_chunks" else "",
                str(row["qualified_name"]) if table == "code_symbols" else "",
                str(row.get("chunk_id") or row.get("symbol_id") or ""),
                int(row["version"]),
            )
        )
