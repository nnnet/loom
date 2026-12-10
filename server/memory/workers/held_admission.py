"""Held write admission: commits the writes the Postgres authority held, or records why not.

The steps are `server.memory.app.held_admission`'s; the pass, its time limits and its
outcome are in docs/architecture/storage-authority.md#held-writes.
"""

from __future__ import annotations

from server.core import org_registry
from server.memory.store import pg_held_admission
from server.settings import settings
from server.workers import pass_context
from server.workers.registry import DEADLINE_FLOOR_SECONDS
from server.workers.status import record_pass


async def run_pass() -> dict[str, int]:
    from server.memory.app.held_admission import admit_batch

    with record_pass("held_admission") as rec:
        lease_s = settings.pg_held_admission_lease_seconds
        budget_s = min(lease_s, DEADLINE_FLOOR_SECONDS) / 3
        refused = await org_registry.work_refused()
        if refused is None:  # a shut cell gate takes nothing and reports no backlog
            pass_context.mark_idle()
            rec.outcome = {}
            return {}
        rows = settings.pg_held_admission_batch_rows
        counts = dict(await admit_batch(rows, lease_s, budget_s, refused))
        if not counts:
            pass_context.mark_idle()
        held, oldest, inactive = await pg_held_admission.backlog(refused)
        counts.update(held=held, oldest_held_s=oldest, held_inactive_orgs=inactive)
        rec.outcome = counts
    return counts
