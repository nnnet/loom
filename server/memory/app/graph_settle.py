"""Single-valued relations after a memory row stops holding its facts, or holds them
again.

A newer value of a single-valued relation ends the older one. A delete or a rejection
closes none of its row's facts: the reads stop serving them because no live row holds
them (`store.graph_support`), and the value they ended stays ended though its row is
live. So an insert into `loom.memory` that carries such a row schedules, beside the
response, a settle of the single-valued relations the row links
(`triple_projections.settle_single_valued`): the newest value a live row still holds is
stated again. A 'high' row is settled the same way, whatever wrote it: `memory.set`,
`memory.update`, `memory.bulk_set` and the sensitivity sweep also close the facts no
other live row holds and keep one value current themselves
(`triple_projections.close_dropped_facts`). `observe_insert` is registered on the
ClickHouse client (`server/wiring.py`), so it runs in the process that writes the row
to ClickHouse whichever store is the memory authority, and no retirement path schedules
it itself. A superseded row is not settled here: the follow closes its facts and keeps
one value current.

A write that may leave a row holding its facts again (`hold_again`: a restore, a
rollback page, an accepted proposal, an expiry pass, a write over a row that held none)
settles the same relations with the interval repair first, so a value stated again
while the row held none ends when the row's value starts. It is scheduled once the row
is in ClickHouse, where the settle reads which rows hold a value.

A settle has no record: one lost with its process leaves the relation empty, never
serving the retired value, until the next write that touches the relation.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Iterable, Mapping
from typing import Any

from server.core.error_summary import error_summary
from server.memory.app import after_write
from server.memory.app.graph_holders import holds_graph_facts
from server.memory.app.projection_errors import ProjectionScope

log = logging.getLogger(__name__)

MEMORY_TABLE = "loom.memory"
SETTLE_QUERY_TAG = "graph_settle"
# The retired rows owed a settle, by (org, namespace), and the task settling each
# namespace. Kept per process: a burst of retirements of one namespace is settled
# together, and what a process loses with it is the settle the module accepts losing.
_owed: dict[tuple[str, str], set[str]] = {}
_settling: dict[tuple[str, str], asyncio.Task[Any]] = {}


def observe_insert(table: str, rows: list[dict[str, Any]]) -> None:
    """After a successful insert into `loom.memory`: settle the single-valued relations
    of the rows it retired."""
    if table != MEMORY_TABLE:
        return
    for (org, ns), ids in _by_namespace(r for r in rows if _retired(r)).items():
        _owed.setdefault((org, ns), set()).update(ids)
        if _runs(_settling.get((org, ns))):
            continue  # the settle running takes these with its next read
        task = after_write.schedule(
            _settle_owed(org, ns), name="loom-graph-settle", scope=(org, ns), detached=True
        )
        if task is None:
            _owed.pop((org, ns), None)  # no loop to run it on
        else:
            _settling[(org, ns)] = task


def _runs(task: asyncio.Task[Any] | None) -> bool:
    """Whether `task` will still take what is owed: not done, and on this loop (a task
    cancelled before it started, or left on a closed loop, never will)."""
    try:
        return (
            task is not None and not task.done() and task.get_loop() is asyncio.get_running_loop()
        )
    except RuntimeError:
        return False


def _retired(row: Mapping[str, Any]) -> bool:
    """Deleted, rejected or 'high': a row that holds no graph fact. A delete and a
    rejection closed none of its facts; a write that made it 'high' may have closed
    them itself."""
    return (
        row.get("tombstoned_at") is not None
        or row.get("status") == "rejected"
        or row.get("sensitivity") == "high"
    )


def hold_again(rows: Iterable[Mapping[str, Any]]) -> None:
    """Settle the single-valued relations of the `loom.memory` rows among `rows` that
    hold graph facts, after a write that may have made them holders again. Its caller
    schedules it once the rows are in ClickHouse, where the settle reads their holders:
    under the Postgres authority that is after their publication, or in a request that
    answered at its commit, whose tasks wait for its own publication
    (`pg_publish.own_write_published`). Never raises."""
    try:
        for (org, ns), ids in _by_namespace(r for r in rows if holds_graph_facts(r)).items():
            after_write.schedule(
                _settle(org, ns, sorted(ids), repair=True),
                name="loom-graph-settle-held",
                scope=(org, ns),
            )
    except Exception as e:  # noqa: BLE001 — the row's write stands; the settle is best effort
        log.warning("graph settle not scheduled: %s", error_summary(e))


def _by_namespace(rows: Iterable[Mapping[str, Any]]) -> dict[tuple[str, str], set[str]]:
    ids: dict[tuple[str, str], set[str]] = {}
    for r in rows:
        org, ns = str(r.get("org") or ""), str(r.get("namespace") or "")
        memory_id = str(r.get("memory_id") or "")
        if org and ns and memory_id:
            ids.setdefault((org, ns), set()).add(memory_id)
    return ids


async def _settle_owed(org: str, namespace: str) -> None:
    """Settle the retired rows owed for the namespace until none is left: one settle
    at a time a namespace, each for every row retired since the one before began."""
    from server.core.ch import set_query_tag

    set_query_tag(SETTLE_QUERY_TAG)  # a detached task: its own context
    try:
        while ids := _owed.pop((org, namespace), None):
            await _settle(org, namespace, sorted(ids), repair=False)
    finally:
        _settling.pop((org, namespace), None)


async def _settle(org: str, namespace: str, ids: list[str], *, repair: bool) -> None:
    from server.core.ch import get_client
    from server.memory.app.triple_projections import settle_single_valued

    scope = ProjectionScope(org=org, namespace=namespace, agent="", user_id="")
    try:
        await settle_single_valued(scope, ids, repair=repair, ch=get_client())
    except Exception as e:  # noqa: BLE001 — a projection; the row's write stands
        log.warning("graph settle of %d rows failed: %s", len(ids), error_summary(e))
