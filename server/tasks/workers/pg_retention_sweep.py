"""Postgres retention worker for the tasks: deletes the tasks that ended more than
LOOM_RETENTION_ENDED_TASKS_DAYS ago, oldest end first, in keyset batches from the cursor
its last pass left, until it is caught up or half the pass deadline has gone
(`server.workers.pg_sweep`); 0 days keeps every task. Each pass first reads the task
tables' vacuum statistics for the gauges. Runs only under the Postgres authority.
"""

from __future__ import annotations

from functools import partial

from server.settings import settings
from server.workers import pg_sweep

WORKER = "tasks_pg_retention_sweep"
TABLES = ("tasks", "task_outbox", "task_counts")


def sweeps() -> list[pg_sweep.Sweep]:
    from server.tasks.store import pg_tasks

    days = settings.retention_ended_tasks_days
    if days <= 0:
        return []
    return [
        pg_sweep.Sweep(
            "ended_tasks",
            "tasks",
            partial(pg_tasks.delete_ended, days=days),
            partial(pg_tasks.ended_age, days=days),
        )
    ]


async def run_pass() -> pg_sweep.SweepRun:
    return await pg_sweep.run_worker(WORKER, TABLES, sweeps())
