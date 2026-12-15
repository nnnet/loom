"""A pinned list and its count, on clickhouse-local: FINAL collapses only the keys that hold
a pinned version, and the rows are those whose newest version is pinned."""

from __future__ import annotations

from typing import Any

import pytest

from server.identity.domain.read_scope import WHOLE_NAMESPACE
from server.memory import store as memory_repo
from tests.unit.clickhouse_local import CLICKHOUSE, LocalCH, ddl

pytestmark = pytest.mark.skipif(CLICKHOUSE is None, reason="needs the clickhouse binary")


def _row(key: str, version: int, pinned: int) -> str:
    return (
        "INSERT INTO loom.memory (org, namespace, agent, user_id, session_id, memory_key,"
        " memory_type, value, version, pinned, status) VALUES"
        f" ('o', 'n', 'a', '-', '-', '{key}', 'semantic', '\"v\"', {version}, {pinned}, 'active')"
    )


class _Seen(LocalCH):
    def __init__(self, *setup: str) -> None:
        super().__init__(*setup)
        self.sql: list[str] = []

    async def query_all(self, sql: str, params: dict[str, Any] | None = None, **_: Any) -> Any:
        self.sql.append(sql)
        return await super().query_all(sql, params)

    async def query_one(self, sql: str, params: dict[str, Any] | None = None, **_: Any) -> Any:
        self.sql.append(sql)
        return await super().query_one(sql, params)


@pytest.mark.asyncio
async def test_a_pinned_list_collapses_only_keys_with_a_pinned_version() -> None:
    ch = _Seen(
        ddl("memory"),
        _row("unpinned-later", 1, 1),
        _row("unpinned-later", 2, 0),
        _row("pinned-later", 1, 0),
        _row("pinned-later", 2, 1),
        _row("pinned", 1, 1),
        _row("never", 1, 0),
    )
    ident = memory_repo.Identity(org="o", namespace="n", agent="a", user_id="-", session_id="-")
    rows = await memory_repo.list_by_namespace(
        ident, ch=ch, scope=WHOLE_NAMESPACE, pinned_only=True, order_by="memory_key_asc"
    )
    count = await memory_repo.count_by_namespace(
        ident, ch=ch, scope=WHOLE_NAMESPACE, pinned_only=True
    )
    assert [r.memory_key for r in rows] == ["pinned", "pinned-later"]
    assert count == 2
    # The keys are found without FINAL, and a set past the cap filters without pruning.
    for sql in ch.sql:
        _, _, keys = sql.partition("(agent, user_id, session_id, memory_key) IN (")
        subquery = keys.split(")", 1)[0]
        assert "pinned = 1" in subquery and "FINAL" not in subquery, sql
        assert sql.rstrip().endswith(
            "SETTINGS use_index_for_in_with_subqueries_max_values = 10000"
        ), sql
