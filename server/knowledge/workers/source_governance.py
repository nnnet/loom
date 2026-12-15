"""The source governance worker: runs what a released legal hold let go (the release leg,
`server.knowledge.app.hold_release`; docs/architecture/legal-holds.md, "The release leg").

A pass that left work it could do at once (a namespace cut by its record bound, changed
namespaces the pass did not reach) marks itself behind, so the next one runs
`knowledge_source_governance_behind_interval_seconds` later; a pass with nothing left
waits the worker's interval.
"""

from __future__ import annotations

import time

from server.knowledge.app import hold_release
from server.workers import pass_context
from server.workers.status import record_pass, set_worker_identity

WORKER = "knowledge_source_governance"
MAX_PASS_SECONDS = 600.0  # not a setting: within the 900 s cadence
RELEASE_SHARE = hold_release.RELEASE_SHARE


async def run_pass() -> dict[str, int]:
    set_worker_identity(WORKER)
    started = time.monotonic()
    with record_pass(WORKER) as rec:
        leg = await hold_release.run_pass(stop_at=started + MAX_PASS_SECONDS * RELEASE_SHARE)
        rec.outcome = leg.outcome()
    pass_context.public_counts(
        released=leg.released,
        cancelled=leg.cancelled,
        held_unreadable=leg.held_unreadable,
        erasures_finished=leg.erasures_finished,
    )
    if leg.behind:
        # The leg's failures are per namespace and caught: one must not stretch the
        # behind wait to the partial-retry wait.
        pass_context.mark_behind(despite_failures=True)
    elif not leg.any():
        pass_context.mark_idle()
    return leg.counts()
