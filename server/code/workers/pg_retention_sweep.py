"""Postgres retention worker for the code plane: deletes compiler-tier uploads 30 days
after their enqueue, whatever their state.

An upload is a `code_scip` job (`server/code/store/index/pg_scip_jobs.py`): the sweep
deletes it as loom.code_scip_batches' TTL drops a batch, with its part hash rows by the
cascade, in keyset batches bounded by rows from the cursor its last pass left
(`server.workers.pg_sweep`); its outcome counts the jobs' rows with their hash rows.
Uploads are taken while `code_scip_apply` is off, so the sweep does not ride on the
applier. Runs only under the Postgres authority.
"""

from __future__ import annotations

from server.workers import pg_sweep

WORKER = "code_pg_retention_sweep"
TABLES = ("jobs", "job_part_hashes")


def sweeps() -> list[pg_sweep.Sweep]:
    from server.code.store.index import pg_scip_jobs

    return [pg_sweep.Sweep("expired_scip_rows", "jobs", pg_scip_jobs.sweep, pg_scip_jobs.due_age)]


async def run_pass() -> pg_sweep.SweepRun:
    return await pg_sweep.run_worker(WORKER, TABLES, sweeps())
