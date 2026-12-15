"""The files whose statements keep session state on a Postgres connection, with their count.
What the census cannot see: docs/architecture/storage-authority.md#pooled-connections."""

from __future__ import annotations

import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]

# SQL keywords in capitals, as Loom writes them; a comment's "cursor with hold" is prose. A
# SET outlives its transaction unless it is SET LOCAL, SET TRANSACTION or SET CONSTRAINTS.
_SESSION_STATE = re.compile(
    r"(?:execute\w*|fetch\w*)\(\s*[rRfF]{0,2}(?:\"\"\"|[\"'])\s*SET\s+"
    r"(?!LOCAL\b|TRANSACTION\b|CONSTRAINTS\b)"
    r"|set_config\((?:[^()]|\([^()]*\))*,\s*(?i:false)\s*\)"
    r"|pg_(?:try_)?advisory_lock(?:_shared)?\("
    r"|[\"']\s*LISTEN\s"
    r"|\badd_listener\("
    r"|\bCURSOR\s+WITH\s+HOLD\b"
)

# Each statement counted here runs on a connection outside the pool. A file may use the
# pool too (pg_migrate reads `pending()` through `pg.fetch`), so the count is pinned.
_DEDICATED = {
    "server/cli/authority_mover.py": 1,  # the pre-copy pass lock (`pg.dedicated`)
    "server/cli/cell_attach_pg.py": 4,  # the attach session (`connect_dedicated`)
    "server/cli/cell_restore.py": 2,  # the restore session (`connect_dedicated`)
    "server/core/schema/pg_migrate.py": 4,  # the migration session (`pg.dedicated`)
    "server/core/schema/pg_online_index.py": 2,  # the migration session (`pg.dedicated`)
    "server/core/usage_counts.py": 1,  # the recount lock (`pg.dedicated`)
    # The boot copy's walker lock (`pg.migration_session`)
    "server/core/vectors/index/pg_state.py": 1,
    # The boot's carry of the transfer ledger (`pg.migration_session`)
    "server/identity/store/pg_transfers.py": 1,
    "server/knowledge/store/pg_source_lock.py": 3,  # the source lease (`pg.lock_session`)
    "server/memory/store/pg_journal.py": 2,  # the journal partitions' drops (`pg.dedicated`)
}


def test_only_dedicated_connections_keep_session_state() -> None:
    found: dict[str, int] = {}
    for path in (ROOT / "server").rglob("*.py"):
        if n := len(_SESSION_STATE.findall(path.read_text(encoding="utf-8"))):
            found[str(path.relative_to(ROOT))] = n
    assert found == _DEDICATED


def test_the_pattern_sees_each_kind_of_session_state() -> None:
    for sql in (
        'await conn.execute("SET lock_timeout = 1")',
        'await conn.execute("""SET lock_timeout = 1""")',
        'await conn.fetchval("SET lock_timeout = 1")',
        'await conn.executemany("SET lock_timeout = $1", rows)',
        'await conn.execute(r"SET lock_timeout = 1")',
        'await conn.execute(rf"SET lock_timeout = {ms}")',
        'await conn.execute(F"SET lock_timeout = {ms}")',
        "SELECT set_config('x', $1, false)",
        "SELECT set_config('x', $1, FALSE)",
        "SELECT set_config('x', format('%s', $1), false)",
        "SELECT pg_advisory_lock($1)",
        "SELECT pg_try_advisory_lock_shared($1)",
        '"LISTEN changes"',
        'conn.add_listener("c", cb)',
        "DECLARE c CURSOR WITH HOLD FOR SELECT 1",
    ):
        assert _SESSION_STATE.search(sql), sql
    for sql in (
        'await conn.execute("SET LOCAL lock_timeout = 1")',
        "SELECT set_config('x', $1, true)",
        "SELECT set_config('x', format('%s', $1), true)",
        "SELECT pg_advisory_xact_lock($1)",
        "UPDATE t SET a = 1",
        'await conn.execute("SET TRANSACTION ISOLATION LEVEL SERIALIZABLE")',
        'await conn.execute("SET CONSTRAINTS ALL DEFERRED")',
        "DECLARE c CURSOR FOR SELECT 1",
        "DECLARE c CURSOR WITHOUT HOLD FOR SELECT 1",
    ):
        assert not _SESSION_STATE.search(sql), sql
