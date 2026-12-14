"""Postgres delivery worker: publishes the audit outbox, runs the publish loop over the
Postgres heads with a ClickHouse projection (`server.workers.pg_publish_jobs`,
`PUBLISHERS`) until half a delivery lease from the pass's start, and reads the backlogs
for the pipeline gauges. The outbox holds the audit rows an erasure moved there, and those
a claim deferred because the holder it replaced may still insert them. The revisions a
request did not publish are the publication lanes' (`server.memory.app.pg_lanes`); what
has served its time is the retention worker's (`server.memory.workers.pg_retention_sweep`).
Runs only under the Postgres authority.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass

from server.core.error_summary import error_summary
from server.settings import settings
from server.workers import pass_context, pg_publish_jobs
from server.workers.status import record_pass

log = logging.getLogger(__name__)

# The heads whose projection the publish loop fills, in the order each round takes them.
PUBLISHERS: tuple[pg_publish_jobs.Publisher, ...] = ()


@dataclass
class DeliveryResult:
    # Audit rows published from the outbox.
    published_audits: int = 0
    # Publish jobs the publish loop claimed, completed, and released for a retry.
    claimed_jobs: int = 0
    published_jobs: int = 0
    retried_jobs: int = 0


async def run_pass() -> DeliveryResult:
    from server.memory.app.pg_delivery import publish_audit_outbox

    result = DeliveryResult()
    until = pg_publish_jobs.budget_end()
    with record_pass("pg_delivery") as rec:
        await _read_backlog()
        result.published_audits = await publish_audit_outbox(settings.pg_delivery_batch_rows)
        run = await pg_publish_jobs.run(PUBLISHERS, until=until)
        result.claimed_jobs, result.published_jobs = run.claimed, run.completed
        result.retried_jobs = run.retried
        rec.outcome = {
            "published_audits": result.published_audits,
            "claimed_jobs": result.claimed_jobs,
            "published_jobs": result.published_jobs,
            "retried_jobs": result.retried_jobs,
        }
        if not result.published_audits and not result.claimed_jobs:
            pass_context.mark_idle()
        elif result.published_audits or result.published_jobs:
            log.info(
                "pg_delivery: published %d outbox audit rows, %d publish jobs",
                result.published_audits,
                result.published_jobs,
            )
    return result


async def _read_backlog() -> None:
    """The memory and audit outbox backlogs for the pipeline gauges, first in the pass so
    a pass that fails on ClickHouse still takes them."""
    from server.memory.store import pg_memory
    from server.observability import pg_pipeline

    try:
        pg_pipeline.set_backlog("memory", await pg_memory.backlog(settings.pg_backlog_count_cap))
        pg_pipeline.set_backlog(
            "audit_outbox", await pg_memory.outbox_backlog(settings.pg_backlog_count_cap)
        )
    except Exception as e:  # noqa: BLE001 — the pass's publishes must not wait on a gauge
        log.warning("pg_delivery: backlog not read: %s", error_summary(e))
