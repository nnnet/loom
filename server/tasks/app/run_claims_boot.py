"""The first boot under the Postgres authority copies the run-id claims ClickHouse's
KeeperMap `loom.agent_run_claims` holds into `loom.run_claims`, then empties the KeeperMap:
the one-time step `run_claims_copied` (`server/core/mode_steps.py`).

A claim there is held by a begin of the build before, whose run row may not be written
yet; copied, it keeps other users off that id as it did. The step's clear truncates the
KeeperMap before its pass is recorded, so once the step has passed Keeper holds no claim
and no user id, and a Postgres-mode erasure sends Keeper no delete. A KeeperMap that does
not exist (migration 025 records itself applied when Keeper refuses its CREATE) gives an
empty copy, and the clear's `IF EXISTS` sends it nothing.

A claim of a saga the erasure ledger has not completed is left out, and goes with the
clear. So is a claim holding text Postgres cannot store: Postgres mode refuses a begin
that names such an org, namespace, run id, user or session, so the claim guards no begin
that can still write its row.
"""

from __future__ import annotations

import logging
from typing import Any

from server.core import mode_steps, pg
from server.erasure.domain.scopes import Unfinished
from server.tasks.store import pg_run_claims
from server.tasks.store import runs as runs_store

log = logging.getLogger(__name__)

STEP = "run_claims_copied"
# Claims a page reads: only the begins a stop cut off leave one behind.
PAGE = 10_000


def mode_step(ch: Any, unfinished: Unfinished) -> mode_steps.Step:
    """The step's page and clear over the ClickHouse client `ch`."""

    async def page(after: str | None) -> mode_steps.Page:
        if after is None and not await runs_store.keeper_claims_exist(ch):
            return mode_steps.Page(None, None)
        rows = await runs_store.keeper_claims(ch, after or "", PAGE)
        if not rows:
            return mode_steps.Page(None, None)
        kept = _kept(rows, unfinished)

        async def insert(conn: Any) -> int:
            return await pg_run_claims.copy(conn, kept)

        return mode_steps.Page(insert, str(rows[-1]["claim_key"]))

    async def clear() -> None:
        await runs_store.truncate_keeper_claims(ch)

    return mode_steps.Step(page, clear)


def _kept(rows: list[dict[str, Any]], unfinished: Unfinished) -> list[dict[str, Any]]:
    """The claims of `rows` the step copies; those it leaves out are counted in the log."""
    kept: list[dict[str, Any]] = []
    unstorable = erased = 0
    for row in rows:
        identity = [str(row[c]) for c in pg_run_claims.COLUMNS]
        org, namespace, _, user_id, session_id = identity
        if pg.unstorable(identity):
            unstorable += 1
        elif unfinished.covers(org, namespace, user_id, session_id):
            erased += 1
        else:
            kept.append(row)
    if unstorable or erased:
        log.warning(
            "%s: %d claims not copied: %d hold text Postgres cannot store, %d are in the "
            "scope of an erasure not completed",
            STEP,
            unstorable + erased,
            unstorable,
            erased,
        )
    return kept
