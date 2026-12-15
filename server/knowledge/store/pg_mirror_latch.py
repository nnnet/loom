"""The knowledge mirror latch under the Postgres authority: the one row of
`loom.knowledge_mirror_latch` in Postgres
(schemas/pg_migrations/052_knowledge_mirror_latch.sql).

A missing row and a NULL `set_at` both read absent. A proof (`read`, `ensure`) waits for the
process's proof connection (`pg.latch_proof_place`), which no request takes, and reports
each part to its `stage`: `gate` as it starts to wait, `channel` once it holds the place,
and then the statement it sends. `ensure` sets the row in a transaction whose commit writes
a logical message, so it waits for the synchronous standbys whether or not it wrote: a row
another commit left on the primary alone (a cancelled standby wait) is on the standbys once
`ensure` answers. The boot copy (`server/knowledge/app/latch_boot.py`) reads and sets
`keeper_copied_at` the same way.

What clears the latch keeps the row: it sets `set_at = NULL, keeper_copied_at = COALESCE(
keeper_copied_at, now())` in one upsert, so no later boot copies a KeeperMap latch back over
the erasure.
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

from server.core import pg

_READ = "SELECT set_at IS NOT NULL AS latched FROM loom.knowledge_mirror_latch WHERE id = 0"
# A snapshot that holds the latch set writes nothing; otherwise ON CONFLICT decides a race
# with another writer, and a row set meanwhile stays as it is.
_SET = """
INSERT INTO loom.knowledge_mirror_latch AS l (id, set_at)
SELECT 0, now()
WHERE NOT EXISTS (
    SELECT FROM loom.knowledge_mirror_latch WHERE id = 0 AND set_at IS NOT NULL
)
ON CONFLICT (id) DO UPDATE SET set_at = excluded.set_at
WHERE l.set_at IS NULL
"""
_COPIED = (
    "SELECT keeper_copied_at IS NOT NULL AS copied FROM loom.knowledge_mirror_latch WHERE id = 0"
)
# One statement: a copy whose KeeperMap read went stale (another boot copied, and an
# eraser cleared the latch since) matches no row and writes nothing.
_COPY = """
INSERT INTO loom.knowledge_mirror_latch AS l (id, set_at, keeper_copied_at)
VALUES (0, CASE WHEN $1 THEN now() END, now())
ON CONFLICT (id) DO UPDATE
SET set_at = COALESCE(l.set_at, excluded.set_at), keeper_copied_at = excluded.keeper_copied_at
WHERE l.keeper_copied_at IS NULL
"""


def _flag(row: Any, column: str) -> bool:
    """A missing row reads False; a value that is not a boolean refuses."""
    if row is None:
        return False
    value = row[column]
    if type(value) is not bool:
        raise ValueError(f"loom.knowledge_mirror_latch read {column} of the wrong shape")
    return value


async def read(*, stage: Callable[[str], None]) -> bool:
    """Whether the latch is set: one primary-key read on the proof connection. It needs no
    standby wait: a set it reads refuses, and an absence misses only a commit whose writer
    has not been answered."""
    stage("gate")
    async with pg.latch_proof_place():
        stage("channel")
        async with pg.connection() as conn:
            stage("read")
            return _flag(await conn.fetchrow(_READ), "latched")


async def ensure(*, stage: Callable[[str], None]) -> None:
    """Set the latch, on the proof connection; returns once the standbys hold it set."""
    stage("gate")
    async with pg.latch_proof_place():
        stage("channel")
        async with pg.durable_transaction() as conn:
            stage("set")
            await conn.execute(_SET)
            # The logical message and the commit's standby wait follow.
            stage("commit")


async def set_latch() -> None:
    """Set the latch outside a proof, on a request place (`loom reconcile` after a
    Postgres restore); returns once the standbys hold it set."""
    async with pg.durable_transaction() as conn:
        await conn.execute(_SET)


async def copied() -> bool:
    """Whether a boot copied the KeeperMap latch, read in a transaction whose commit waits
    for the standbys: a marker left on the primary alone is not trusted."""
    async with pg.durable_transaction() as conn:
        return _flag(await conn.fetchrow(_COPIED), "copied")


async def copy(keeper_set: bool) -> None:
    """Record the KeeperMap latch a boot read, unless a boot recorded one already: the row
    keeps a latch it holds set and takes `keeper_set`, and its marker is set."""
    async with pg.durable_transaction() as conn:
        await conn.execute(_COPY, keeper_set)
