"""The one-time step `queue_carried:memory_webhook_outbox` of the first boot under the
Postgres authority (`boot.MODE_STEPS`, `server/core/mode_steps.py`).

Under the Postgres authority a webhook event is a job of kind `webhook`
(`server/memory/store/pg_webhook_jobs.py`). A deployment upgraded from 1.4, or moved from
the ClickHouse authority, holds its events in ClickHouse's loom.memory_webhook_outbox and
their attempts in loom.memory_webhook_attempts. The step copies the events of the last 3
days not delivered a page at a time in the outbox's key order, each at its event id and
time with its counted attempts and last HTTP status (`pg_webhook_jobs.carried_job`): a
delivered event holds nothing a pass sends again. An event 1.4 had POSTed and goes again
keeps its `webhook-id`, so its receiver drops the repeat.

It leaves out an event in the scope of an erasure the ledger has not completed, and one
Postgres cannot store or whose id is not 32 hex digits, which it counts in the log. Its
clear then deletes every row of both ClickHouse tables, those it left out included.
"""

from __future__ import annotations

import logging
from datetime import timedelta
from typing import Any

from server.core import jobs, mode_steps, pg
from server.core.datetimes import naive_utc_now
from server.erasure.domain.scopes import Unfinished
from server.memory.store import pg_webhook_jobs as pg_hooks
from server.memory.store import webhooks as store

log = logging.getLogger("loom.memory.webhook_boot")

# Events read a page: small rows, two ClickHouse reads and one Postgres insert each.
_PAGE = 1000  # not a setting: a one-time copy's page


def _storable(row: dict[str, Any]) -> bool:
    """Whether the job an event becomes keeps it whole: an id its receiver holds, and an
    identity Postgres can store."""
    named = [str(row[c]) for c in ("org", "namespace", "agent", "user_id", "session_id")]
    return pg_hooks.job_id(str(row["event_id"])) is not None and not pg.unstorable(named)


def mode_step(ch: Any, unfinished: Unfinished) -> mode_steps.Step:
    since = naive_utc_now() - timedelta(days=store.KEEP_DAYS)

    async def page(after: Any) -> mode_steps.Page:
        rows = await store.carried_events(ch, after, _PAGE, since=since)
        carried: list[jobs.Carried] = []
        skipped = 0
        for row in rows:
            if unfinished.covers(row["org"], row["namespace"], row["user_id"], row["session_id"]):
                continue
            if not _storable(row):
                skipped += 1
                continue
            copied = pg_hooks.carried_job(row)
            if copied is not None:
                carried.append(copied)
        if skipped:
            log.warning("webhook outbox copy: %d event(s) Postgres cannot store left out", skipped)

        async def insert(conn: Any) -> int:
            return await jobs.copy(conn, carried)

        # A short page is the last: nothing past it is left to read.
        last = store.carried_key(rows[-1]) if len(rows) == _PAGE else None
        return mode_steps.Page(insert, last)

    async def clear() -> None:
        await store.clear_outbox(ch)

    return mode_steps.Step(page, clear)
