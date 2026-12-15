"""Under the Postgres authority, the view that queues every `loom.memory` insert for the
code-link worker, `loom.memory_code_link_queue_mv`, is dropped once the worker's first
pass has run: from then on the worker reads committed revisions by seq, and the view
only costs a part per insert. ClickHouse-only keeps the view, and its queue.

The drop waits for the marker that pass writes, because the first pass finds the writes
the queue's reader had not linked through the queue: a row published between a drop and
that pass would be neither queued nor above a first-pass cursor. The worker's first pass
drops the view right after writing the marker (`server.memory.app.code_link_cursors`).
With boot migrations on, a boot with no migration file pending, and every non-dry
`loom migrate` run, check the view and the marker and drop it again, so a view a
ClickHouse restore brings back, or one the worker failed to drop, goes. The step takes no
lease and keeps no ledger record: two processes that drop the view at once both succeed.
Every drop bounds its wait for the replicas (`wait_s`).
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from server.settings import settings

if TYPE_CHECKING:
    from clickhouse_connect.driver.client import Client

VIEW = "memory_code_link_queue_mv"
# Where the worker's first pass records that it ran, for the boot and migrate step: org '',
# the worker's state namespace (`memory_links.MEMORY_CURSOR_NS`).
STATE_NAMESPACE = "memory_code_links"
MARKER = "revisions"

LISTED_SQL = (
    "SELECT count() AS n FROM system.tables WHERE database = currentDatabase() "
    "AND name = {view:String}"
)
_MARKED_SQL = (
    "SELECT count() AS n FROM loom.code_index_state FINAL WHERE org = '' "
    "AND namespace = {ns:String} AND state_key = {key:String} AND state_value != ''"
)
_DROP_SQL = f"DROP VIEW IF EXISTS loom.{VIEW}"


def due(ch: Client) -> bool:
    """Whether `system.tables` lists the view and the worker's marker is written. The
    marker is read sequentially consistent, so a replica that has not fetched it yet
    does not keep the view past the first pass."""
    listed = ch.query(LISTED_SQL, parameters={"view": VIEW}).result_rows
    if not listed or not listed[0][0]:
        return False
    marked = ch.query(
        _MARKED_SQL,
        parameters={"ns": STATE_NAMESPACE, "key": MARKER},
        settings={"select_sequential_consistency": 1},
    ).result_rows
    return bool(marked and marked[0][0])


def wait_s() -> int:
    """How long a drop waits for the replicas on a Replicated database: the link interval,
    or the link pass's deadline when shorter. A replica that does not answer holds a boot
    that long at most, rather than the server's default of 180 s."""
    interval = settings.memory_code_links_interval_seconds
    return max(1, int(min(interval, settings.memory_code_links_max_pass_seconds)))


def drop(ch: Client) -> bool:
    """Drop the view when it is due, its wait bounded (`drop_within`); whether it did."""
    if not due(ch):
        return False
    drop_within(wait_s())
    return True


def drop_within(seconds: int) -> None:
    """Drop the view on a client of its own: on a Replicated database the drop waits for
    the replicas, here for at most `seconds` (`distributed_ddl_task_timeout`), and the
    client waits a little longer, so the server's own timeout is the one that ends it. The
    worker calls it right after it writes the marker, in a thread."""
    from server.core.schema.migrate import client

    ch = client(receive_timeout_s=seconds + 10, retries=False, session=False)
    try:
        ch.command(_DROP_SQL, settings={"distributed_ddl_task_timeout": seconds})
    finally:
        ch.close()
