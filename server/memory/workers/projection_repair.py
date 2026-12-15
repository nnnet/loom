"""Projection repair worker.

Memory writes are intentionally fail-open for secondary projections: source
evidence links, raw chunks, and graph side tables should not make the primary
belief write fail. This worker gives those soft failures a bounded replay path.

Under the Postgres authority each failure is a job (`server/core/jobs.py`): a pass claims
one at a time, the orgs in turn, and retries it at once while the job is held; then it
deletes the jobs no reader needs (`projection_failures.sweep_repairs`).
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from datetime import datetime

from server.core import org_registry, pg
from server.llm import customer
from server.settings import settings
from server.workers.status import record_pass

log = logging.getLogger(__name__)
# Walk past failures that remain active, including held identities.
_after: tuple[datetime, str] | None = None


@dataclass(frozen=True)
class ProjectionRepairConfig:
    # Read when a pass builds its config, not at import.
    max_failures_per_pass: int = field(
        default_factory=lambda: settings.projection_repair_max_failures_per_pass
    )


@dataclass
class ProjectionRepairResult:
    scanned: int = 0
    retried: int = 0
    resolved: int = 0
    unsupported: int = 0
    # Given up on: a failure no retry can do its work for (its reason says why).
    abandoned: int = 0
    failed: list[dict[str, str]] = field(default_factory=list)
    # Under the Postgres authority: jobs deleted, resolved past their retention or
    # withdrawn.
    swept: int = 0


async def run_pass(
    cfg: ProjectionRepairConfig | None = None,
) -> ProjectionRepairResult:
    global _after

    cfg = cfg or ProjectionRepairConfig()
    limit = max(1, int(cfg.max_failures_per_pass))
    result = ProjectionRepairResult()
    with record_pass("projection_repair") as rec:
        from server.memory.app.projection_failures import (
            repair_due,
            retry_failures,
            scan_active_projection_failures,
            sweep_repairs,
        )
        from server.memory.store.conflict_resolver import erasing_orgs

        refused = await org_registry.work_refused()
        failures = []
        retries = []
        if pg.enabled():
            if refused is not None:
                # theirs wait, taking no slot
                waiting = await customer.switched_off_orgs() | set(await erasing_orgs())
                retries = await repair_due(limit, refused=sorted(waiting | set(refused)))
            result.swept = await sweep_repairs()
        else:
            if refused is not None:
                failures = await scan_active_projection_failures(
                    limit=limit,
                    # theirs wait, taking no slot
                    exclude_orgs=await customer.switched_off_orgs() | set(refused),
                    after=_after,
                )
            retries = await retry_failures(
                [f for f in failures if org_registry.takes_work(f.org, refused)]
            )
        result.scanned = len(retries)
        for retry in retries:
            if retry.retried:
                result.retried += 1
            if retry.resolved:
                result.resolved += 1
            if retry.reason == "unsupported_projection":
                result.unsupported += 1
            if retry.abandoned:
                result.abandoned += 1
            if retry.error:
                result.failed.append(
                    {
                        "failure_id": retry.failure_id,
                        "projection": retry.projection,
                        "error": retry.error[:512],
                    }
                )
        rec.outcome = {
            "scanned": result.scanned,
            "retried": result.retried,
            "resolved": result.resolved,
            "unsupported": result.unsupported,
            "abandoned": result.abandoned,
            "failed": len(result.failed),
        }
        if pg.enabled():
            rec.outcome["swept"] = result.swept

    if len(failures) < limit:
        _after = None
    else:
        last = failures[-1]
        assert last.created_at is not None  # The table column is non-nullable.
        _after = (last.created_at, last.failure_id)

    log.info(
        "projection repair pass: scanned=%d retried=%d resolved=%d unsupported=%d"
        " abandoned=%d failed=%d",
        result.scanned,
        result.retried,
        result.resolved,
        result.unsupported,
        result.abandoned,
        len(result.failed),
    )
    return result


__all__ = [
    "ProjectionRepairConfig",
    "ProjectionRepairResult",
    "run_pass",
]
