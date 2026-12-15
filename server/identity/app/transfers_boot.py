"""The carry of the instance transfers a ClickHouse-only build left in the ledger, run
before a process serves under the Postgres authority.

Under the Postgres authority a transfer is a job (`server/identity/store/pg_transfers.py`)
and nothing writes the ledger `loom.instance_transfers` but this carry; an erasure reads it
only to refuse while it still holds a transfer the erasure drops (`drop_instance_transfers`
in server/erasure/store/steps_ledgers.py). A deployment that kept transfers there (an
upgrade from 1.4, or a move from the ClickHouse authority) has each one carried at boot:
its latest version becomes a job of its id, then its ledger rows are deleted. A page at a
time in id order, under one lock, so processes booting together carry in turn; a job that
exists is kept as it is, so a boot cut off between a page's jobs and its delete inserts
nothing twice. No build that writes the ledger serves beside this one under the Postgres
authority: the first release after 1.4 is a full stop (docs/architecture/rolling-upgrades.md,
"Instance transfers as jobs").
"""

from __future__ import annotations

import logging
from typing import Any

from server.core import pg
from server.core.ch import query_tag
from server.identity.store import instance_transfers as store
from server.identity.store import pg_transfers

log = logging.getLogger("loom.identity.transfers_boot")

_PAGE = 100  # not a setting: a platform admin's transfers are few


async def carry_at_boot(ch: Any) -> int:
    """Under the Postgres authority, carry every transfer left in the ledger into a job;
    how many jobs were inserted."""
    if not pg.enabled():
        return 0
    carried = 0
    with query_tag("boot.transfers_carry"):
        # The boot's own session: the lock waits for another boot's carry however long it
        # takes, and goes with the session.
        async with pg.migration_session() as conn:
            await pg_transfers.lock_carry(conn)
            after = ""
            while rows := await store.page(after, _PAGE, ch=ch):
                carried += await pg_transfers.carry(conn, rows)
                await store.drop_transfers([r["id"] for r in rows], ch=ch)
                after = rows[-1]["id"]
    if carried:
        log.info("carried %d instance transfers from the ledger into jobs", carried)
    return carried
