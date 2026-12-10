"""Held write erasure sweep: deletes the held writes an ended erasure covers, and the
held writes' verdicts past their retention.

A held write that an erasure which ended after it was held covers is deleted and its
text recorded in the refusals of each erasure that covers it
(`pg_held_admission.sweep_erased`), with no embedder. A verdict older than
LOOM_PG_HELD_VERDICT_RETENTION_HOURS is deleted, after which `memory.held_status` answers
`found: false`. Each pass reads up to LOOM_PG_DELIVERY_BATCH_ROWS pairs of a held write and
an erasure, past those the last pass read, and removes up to as many verdicts. It runs only
under the Postgres authority.
"""

from __future__ import annotations

from server.settings import settings
from server.workers import pass_context
from server.workers.status import record_pass


async def run_pass() -> dict[str, int]:
    from server.memory.store import pg_held_admission

    with record_pass("held_erasure_sweep") as rec:
        limit = settings.pg_delivery_batch_rows
        erased, cursor = await pg_held_admission.sweep_erased(limit, pass_context.resume_cursor())
        pass_context.set_cursor(cursor)
        counts = {
            "erased": erased,
            "expired_verdicts": await pg_held_admission.sweep_verdicts(
                settings.pg_held_verdict_retention_hours, limit
            ),
        }
        rec.outcome = counts
    return counts
