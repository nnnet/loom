"""The memory stack's pinned section, on clickhouse-local: FINAL collapses only the
identity's keys that hold a pinned version, and the rows are those whose newest version is
pinned."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from tests.unit.clickhouse_local import CLICKHOUSE, KeptCH, ddl

pytestmark = pytest.mark.skipif(CLICKHOUSE is None, reason="needs the clickhouse binary")


def _row(agent: str, key: str, version: int, pinned: int) -> str:
    return (
        "INSERT INTO loom.memory (org, namespace, agent, user_id, session_id, memory_key,"
        " memory_type, value, version, pinned, status) VALUES"
        f" ('o', 'ns', '{agent}', '-', '-', '{key}', 'semantic', '\"v\"', {version}, {pinned},"
        " 'active')"
    )


class _Seen(KeptCH):
    def __init__(self, *args: Any) -> None:
        super().__init__(*args)
        self.sql: list[str] = []

    async def query_all(self, sql: str, params: dict[str, Any] | None = None, **kw: Any) -> Any:
        self.sql.append(sql)
        return await super().query_all(sql, params, **kw)


async def test_the_stack_pins_only_keys_whose_newest_version_is_pinned(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.memory.api.models_lifecycle import MemoryStackInput
    from server.memory.app import stack

    async def same_rows(_org: str, rows: list[Any]) -> tuple[list[Any], int]:
        return rows, 0

    async def no_guidance(_org: str, rows: list[Any]) -> tuple[list[Any], list[Any], list[Any]]:
        return [None] * len(rows), [None] * len(rows), [None] * len(rows)

    monkeypatch.setattr(stack, "current_file_rows", same_rows)
    monkeypatch.setattr(stack, "recall_guidance_with_events", no_guidance)
    ch = _Seen(tmp_path, ddl("memory"), ddl("memory_usage_totals"), ddl("memory_reinforcement"))
    for row in (
        _row("x", "unpinned-later", 1, 1),
        _row("x", "unpinned-later", 2, 0),
        _row("x", "pinned-later", 1, 0),
        _row("x", "pinned-later", 2, 1),
        _row("x", "pinned", 1, 1),
        _row("x", "never", 1, 0),
        _row("y", "another-agents", 1, 1),
    ):
        await ch.execute(row)
    fill = stack._StackFill(budget=4000)
    await stack._stack_pinned(ch, MemoryStackInput(org="o", namespace="ns", agent="x"), fill)
    assert sorted(e.memory_key for e in fill.entries) == ["pinned", "pinned-later"]
    # The keys are found without FINAL in the identity's own range, and a set past the cap
    # filters without pruning.
    [sql] = [s for s in ch.sql if "pinned = 1" in s]
    _, _, keys = sql.partition("(agent, user_id, session_id, memory_key) IN (")
    subquery = keys.split(")", 1)[0]
    assert "FINAL" not in subquery and "pinned = 1" in subquery
    assert "agent = {agent:String}" in subquery and "session_id = {sid:String}" in subquery
    assert sql.rstrip().endswith("SETTINGS use_index_for_in_with_subqueries_max_values = 10000")
