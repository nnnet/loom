"""The removal of a reminder task just posted: one whose post was cut, or one an erasure
began beside."""

from __future__ import annotations

from server.core import pg
from server.core.repo_base import _CHClient, _default_client

_ONE_TASK = "WHERE org = {org:String} AND inbox = {inbox:String} AND task_id = {id:UUID}"

# Under the Postgres authority: the task's row, and its events the send pass has not
# sent, each once no send of it can still land (never claimed, parked, or its lease
# ended the insert bound ago), as the namespace erasure deletes them.
_DELETE_PG_TASK = "DELETE FROM loom.tasks WHERE org = $1 AND task_id = $2"
_DELETE_UNSENT = (
    "DELETE FROM loom.task_outbox WHERE org = $1 AND task_id = $2 "
    "AND (lease_until IS NULL OR lease_until = 'infinity' "
    "OR lease_until <= now() - make_interval(secs => $3))"
)
_SENDING = (
    "SELECT extract(epoch FROM max(lease_until) - now()) FROM loom.task_outbox "
    "WHERE org = $1 AND task_id = $2"
)
# Waits for events a send pass holds before the removal fails, as the namespace
# erasure's: a pass that takes them again after each wait is one ClickHouse does not answer.
_OUTBOX_WAITS = 3


async def remove_posted(org: str, inbox: str, task_id: str, *, ch: _CHClient | None = None) -> None:
    """Delete one task's row versions and its events, each inside the (org, inbox) range
    of its table, and wait for every replica: the next pass, or the erasure that began
    meanwhile, then finds neither. Under the Postgres authority the row and its unsent
    events go from Postgres first, and the events in ClickHouse once no send can land."""
    ch = ch or _default_client()
    params = {"org": org, "inbox": inbox, "id": task_id}
    settings = {"lightweight_deletes_sync": 2}
    if pg.enabled():
        await _remove_pg(org, task_id)
    else:
        await ch.execute(f"DELETE FROM loom.tasks {_ONE_TASK}", params=params, settings=settings)
    await ch.execute(f"DELETE FROM loom.task_events {_ONE_TASK}", params=params, settings=settings)


async def _remove_pg(org: str, task_id: str) -> None:
    for waits in range(_OUTBOX_WAITS + 1):
        async with pg.transaction() as conn:
            await pg.bound_lock_waits(conn)
            await conn.execute(_DELETE_PG_TASK, org, task_id)
            await conn.execute(_DELETE_UNSENT, org, task_id, pg.insert_bound_s())
            left_s = await conn.fetchval(_SENDING, org, task_id)
        if left_s is None:
            return
        if waits == _OUTBOX_WAITS:
            break
        # A send of a held event starts by its lease's end and lands within the bound.
        await pg.wait_out([float(left_s)])
    raise RuntimeError("the task event send pass still holds this reminder's events; retry")
