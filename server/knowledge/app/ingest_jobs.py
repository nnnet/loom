"""Where a knowledge ingestion job is kept: loom.knowledge_jobs under the Postgres
authority (`pg_jobs`), loom.knowledge_ingestions otherwise.

Under Postgres every job is Postgres's: its status, its cancel and the worker's queue read
and write there alone, and loom.knowledge_ingestions holds the projection reports and
`knowledge.inspect` read. Only a job Postgres does not hold is read from the projection: one
that ended before the deployment moved from the ClickHouse authority. A job ClickHouse alone
holds open is never offered or run: Postgres holds every job a Postgres-mode build accepted,
so such a row is one an erasure removed from Postgres, which the erasure's ClickHouse step
deletes next.
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any

from server.core import pg
from server.knowledge.store import ingestions, pg_documents, pg_jobs

# The open jobs, and the newest-saved non-pending ones, `unprojected` compares at most,
# each; and the open jobs with a cancel `pending_cancels` reads at most.
UNPROJECTED_PAGE = 1_000  # not a setting: a report's bound, said when reached
# The org whose jobs Postgres's queue last offered this process: the next pass reads the
# first org past it (`pg_jobs.due`), so the orgs take turns.
_last_org = ""


async def get(org: str, namespace: str, ingestion_id: str) -> dict[str, Any] | None:
    """The job as it is now; None when no store holds it. Under Postgres the projection is
    read only for a job Postgres does not hold."""
    if not pg.enabled():
        return await ingestions.get_ingestion(org, namespace, ingestion_id)
    held = await pg_jobs.get(org, namespace, ingestion_id)
    if held is not None:
        return held
    return await ingestions.get_ingestion(org, namespace, ingestion_id)


async def open_for_source(org: str, namespace: str, source_uri: str) -> bool:
    """Whether a job of the source is still to run or running."""
    if pg.enabled():
        return await pg_jobs.open_for_source(org, namespace, source_uri)
    return bool(await ingestions.open_for_source(org, namespace, source_uri, limit=1))


async def unprojected(org: str, namespace: str) -> tuple[int, bool]:
    """Under Postgres, of the namespace's open jobs and most recently saved non-pending
    ones (at most `UNPROJECTED_PAGE` each), how many ClickHouse holds at an older
    version or not at all, and whether the namespace holds more than were compared. A
    version whose projection did not land stays behind until the job's next save; once
    the job ended, until it expires (`pg_jobs.TTL`)."""
    held, more = await pg_jobs.versions(org, namespace, UNPROJECTED_PAGE)
    # Default consistency, as the job sections read: on one replica a lag overcounts only.
    projected = await ingestions.versions(org, namespace, list(held))
    behind = sum(1 for job, version in held.items() if projected.get(job, -1) < version)
    return behind, more


async def pending_cancels(org: str, namespace: str) -> tuple[list[str], bool]:
    """Under Postgres, the ids of the namespace's open jobs with a cancel (at most
    `UNPROJECTED_PAGE`), and whether it holds more: `knowledge.inspect`'s job sections
    bind them where the ClickHouse authority reads loom.knowledge_ingest_cancels, so it
    reads nothing there."""
    if not pg.enabled():
        return [], False
    return await pg_jobs.cancelled_open(org, namespace, UNPROJECTED_PAGE)


async def submit(row: dict[str, Any]) -> None:
    """Queue a new job. Under Postgres a key Postgres cannot store (a NUL character or a
    lone surrogate in its org, namespace, source URI or user id) is refused (422) before
    anything is written."""
    if pg.enabled():
        pg_documents.refuse_unstorable_keys(row)
        await pg_jobs.insert(row)
    else:
        await ingestions.insert_ingestion(row)


async def request_cancel(
    org: str, namespace: str, ingestion_id: str, author: dict[str, str]
) -> None:
    """Record a cancel of the job, apart from its versions: under Postgres the job's
    `cancel_requested_at`, otherwise a loom.knowledge_ingest_cancels row naming who asked."""
    if pg.enabled():
        await pg_jobs.request_cancel(org, namespace, ingestion_id)
    else:
        await ingestions.insert_cancel(org, namespace, ingestion_id, author)


async def cancel_requested(org: str, namespace: str, ingestion_id: str) -> bool:
    if pg.enabled():
        return await pg_jobs.cancel_requested(org, namespace, ingestion_id)
    return await ingestions.cancel_requested(org, namespace, ingestion_id)


async def due(limit: int, *, stale_after_s: float, refused: Sequence[str]) -> list[dict[str, Any]]:
    """The worker's queue (`ingestions.due`); under Postgres, Postgres's queue for the org
    in turn (`pg_jobs.due`). Neither offers a job of the `refused` orgs
    (`org_registry.work_refused`)."""
    global _last_org
    if not pg.enabled():
        return await ingestions.due(limit, stale_after_s=stale_after_s, refused=refused)
    held = await pg_jobs.due(limit, stale_after_s=stale_after_s, refused=refused, after=_last_org)
    if held:
        _last_org = held[0]["org"]
    return held
