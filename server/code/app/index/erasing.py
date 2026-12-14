"""A code namespace being erased, on best effort: writers skip it when their work on it
starts, and its purge refuses, retryably, while work begun before the erasure was
recorded may still write it. `verify.residue` finds what this misses."""

from __future__ import annotations

import logging
import time
from collections.abc import Sequence
from datetime import UTC, datetime, timedelta

from server.core import leases
from server.core.errors import OverloadedError

log = logging.getLogger(__name__)
# Their passes hold the entry lock, which names the namespace they are on.
_ENTRY_LOCKED = frozenset({"code_scip_full", "code_scip_delta"})


def _now() -> datetime:
    """The current time (a seam: a test sets the instant a deadline is compared at)."""
    return datetime.now(UTC)


async def being_erased(org: str, namespace: str) -> bool:
    """True too when the ledger cannot be read: no work starts that the purge may miss."""
    try:
        return await _reached(org, namespace)
    except Exception as e:  # noqa: BLE001 — the pass goes on with the other namespaces
        log.warning("%s/%s: erasure ledger not read, skipped: %s", org, namespace, type(e).__name__)
        return True


async def refuse_erased(org: str, namespace: str, what: str) -> None:
    """ErasureRunningError while an unfinished erasure may reach the namespace; the
    ledger read's own error when it cannot be read, so a request answers what failed."""
    from server.core.errors import ErasureRunningError

    if await _reached(org, namespace):
        raise ErasureRunningError(f"{org}/{namespace} is being erased; send {what} after that")


async def _reached(org: str, namespace: str) -> bool:
    from server.erasure.app import ledger_reads
    from server.erasure.domain.scopes import may_cover

    since, margin = int(time.time()), ledger_reads.LEDGER_CLOCK_MARGIN_S
    rows = await ledger_reads.unfinished_reaching(
        org, namespace, "", since, margin, skip_abandoned=True
    )
    return any(may_cover(str(r["scope_type"]), str(r["scope_value"]), namespace) for r in rows)


async def _pass_begun_before(recorded: datetime) -> str:
    """A code worker whose newest pass row finished an interval (none after a failure) before
    the erasure, so its next pass may have begun by then, and whose deadline is not past. An
    enabled one with no finished row (its first pass, while a supervisor reports) counts the
    same way. `recorded` is the second the erasure was recorded in, so a pass due anywhere in
    that second counts as begun before it. A status store that cannot be read refuses,
    retryably, since nothing is then known."""
    from server.workers import registry, status_store

    try:
        all_rows = await status_store.latest_rows(strict=True)
    except Exception as e:
        raise OverloadedError(
            f"worker state unknown ({type(e).__name__}); the code index is purged once it "
            "can be read: the recovery worker retries the erasure, or repeat it",
            retry_after_s=60,
        ) from e
    rows = [r for r in all_rows if r.get("trigger") != "manual"]
    newest = {r["worker"]: r for r in sorted(rows, key=lambda r: r.get("pass_finished") or "")}
    # A code worker that runs nowhere has no pass in flight: the last row it wrote
    # before its switch was turned off only gets older.
    if registry.runs_nowhere_else():
        running = set(registry.enabled_worker_names())
        newest = {name: row for name, row in newest.items() if name in running}
    now, by = _now(), recorded + timedelta(seconds=1)  # recorded before `by`
    for name, row in sorted(newest.items()):
        if not name.startswith("code_") or name in _ENTRY_LOCKED or not row["pass_finished"]:
            continue
        rest = row.get("interval_s") if row.get("status") in ("ok", "idle", "partial") else 0
        began_by = datetime.fromisoformat(row["pass_finished"]) + timedelta(seconds=rest or 0)
        if began_by < by and now < by + timedelta(seconds=row["deadline_s"] or 0):
            return str(name)
    if not rows:  # no supervisor reports here, so no worker can be in its first pass
        return ""
    finished = {n for n, r in newest.items() if r.get("pass_finished")}
    for spec in registry.enabled_workers():
        if spec.name.startswith("code_") and spec.name not in _ENTRY_LOCKED | finished:
            if now < by + timedelta(seconds=spec.deadline_seconds()):
                return spec.name
    return ""


async def _holder(org: str, namespaces: Sequence[str], recorded: datetime) -> str:
    """What may still write an indexed one of `namespaces`, '' when nothing is known to."""
    from server.code.app.index.entry_lock import entry_lease_name
    from server.code.app.ingest import refresh_lease_name
    from server.core.ch import get_client

    rows = await get_client().query_all(
        "SELECT DISTINCT namespace FROM loom.code_index_state "
        "WHERE org = {org:String} AND namespace IN {ns:Array(String)}",
        params={"org": org, "ns": list(namespaces)},
    )
    for ns in sorted(str(r["namespace"]) for r in rows):
        if await leases.has_live_holder(entry_lease_name(org, ns)):
            return f"a compiler-tier pass holds the entry lock of {ns!r}"
        if await leases.has_live_holder(refresh_lease_name(org, ns)):
            return f"a code.refresh pass is indexing {ns!r}"
    if rows and (worker := await _pass_begun_before(recorded)):
        return f"a {worker} pass that began before the erasure may still be writing"
    return ""


async def refuse_while_in_use(org: str, namespaces: Sequence[str], recorded: datetime) -> None:
    """OVERLOADED while work begun before the erasure was `recorded` may still write."""
    if held := await _holder(org, namespaces, recorded):
        raise OverloadedError(
            f"{held}; the code index is purged once that ends: the recovery worker retries "
            "the erasure, or repeat it",
            retry_after_s=60,
        )
