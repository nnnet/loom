"""The copy of the KeeperMap knowledge mirror latch, run before a process serves under the
Postgres authority, and its repair after a Postgres restore.

Under the Postgres authority the latch is a Postgres row
(`server/knowledge/store/pg_mirror_latch.py`). A deployment upgraded from 1.4, or moved
from the ClickHouse authority, may hold it set in its KeeperMap row, which no build writes
or deletes under the Postgres authority. A boot that finds the row's marker unset reads the
KeeperMap latch by one ordered proof and records it with the marker in one statement; a
boot that finds the marker set sends nothing to ClickHouse. No process of a build that
reads the KeeperMap latch serves beside this one under the Postgres authority, the first
release after 1.4 being a full stop (docs/architecture/rolling-upgrades.md, "The mirror
latch in Postgres").

A Postgres restore takes back a latch set after the restore point, and no other store
keeps that set. `loom reconcile --restored postgres --apply` sets the latch again while
ClickHouse holds a live mirror, the content the latch protects (`reassert_after_restore`).
"""

from __future__ import annotations

import logging
from typing import Any

from server.core import pg
from server.knowledge.store import mirror_latch, mirrors, pg_mirror_latch

log = logging.getLogger("loom.knowledge.latch_boot")


class LatchCopyError(RuntimeError):
    """The boot could not copy the KeeperMap latch; the next boot copies it again."""


async def copy_at_boot(ch: Any) -> bool:
    """Under the Postgres authority, copy the KeeperMap latch unless an earlier boot did;
    whether this boot copied it. A store that refuses fails the boot."""
    if not pg.enabled():
        return False
    try:
        if await pg_mirror_latch.copied():
            return False
        keeper_set = await mirror_latch.keeper_enabled(ch)
        await pg_mirror_latch.copy(keeper_set)
    except Exception as e:
        raise LatchCopyError(
            "the knowledge mirror latch was not copied from Keeper to Postgres "
            f"({type(e).__name__}); a later boot copies it"
        ) from e
    log.info("copied the knowledge mirror latch from Keeper: %s", "set" if keeper_set else "absent")
    return True


async def reassert_after_restore(ch: Any) -> bool:
    """After a Postgres restore, set the latch again while ClickHouse holds a live mirror;
    whether it did. A latch that protected no mirror stays as restored: a process with its
    switch on sets it again at its boot."""
    if not await mirrors.any_live(ch=ch):
        return False
    await pg_mirror_latch.set_latch()
    return True
