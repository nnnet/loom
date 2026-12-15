"""Postgres retention worker for the knowledge plane: deletes erased documents' ids past
LOOM_PG_ERASURE_EVIDENCE_HOURS, settled deliveries past the insert bound, the ingestion
jobs no run has saved for 30 days (`loom.knowledge_jobs`, as loom.knowledge_ingestions'
TTL drops them), and the uploads 7 days past their expiry (`loom.knowledge_uploads`, as
the ClickHouse table's TTL drops them), whether or not the ingest worker runs, in
keyset batches from the cursor its last pass left, until each is caught up or half the
pass deadline has gone (`server.workers.pg_sweep`). Each pass first reads the swept
tables' vacuum statistics for the gauges. Runs only under the Postgres authority,
whatever LOOM_PG_DELIVERY_ENABLED says.
"""

from __future__ import annotations

from server.workers import pg_sweep

WORKER = "knowledge_pg_retention_sweep"
TABLES = ("erased_documents", "knowledge_deliveries", "knowledge_jobs", "knowledge_uploads")


def sweeps() -> list[pg_sweep.Sweep]:
    from server.knowledge.store import pg_documents, pg_jobs, pg_uploads

    return [
        pg_sweep.Sweep(
            "expired_evidence",
            "erased_documents",
            pg_documents.sweep_erasure_evidence,
            pg_documents.erasure_evidence_age,
        ),
        pg_sweep.Sweep(
            "swept_settled",
            "knowledge_deliveries",
            pg_documents.sweep_settled,
            pg_documents.settled_age,
        ),
        pg_sweep.Sweep("expired_jobs", "knowledge_jobs", pg_jobs.expire, pg_jobs.expired_age),
        pg_sweep.Sweep(
            "expired_uploads", "knowledge_uploads", pg_uploads.expire, pg_uploads.expired_age
        ),
    ]


async def run_pass() -> pg_sweep.SweepRun:
    return await pg_sweep.run_worker(WORKER, TABLES, sweeps())
