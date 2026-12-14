"""Postgres retention worker for the auth tables: deletes each `loom.auth_attempts` bucket
once it has left the longest window its kind counts over (a day for `attempts.DAY_KINDS`,
an hour for every other kind), as ClickHouse's TTL drops the rows there, in keyset
batches from the cursor its last pass left, until each sweep is caught up or half the pass
deadline has gone (`server.workers.pg_sweep`). Each pass first reads the swept tables'
vacuum statistics for the gauges. Runs only under the Postgres authority.
"""

from __future__ import annotations

import functools

from server.workers import pg_sweep

WORKER = "auth_pg_retention_sweep"
TABLES = ("auth_attempts",)


def sweeps() -> list[pg_sweep.Sweep]:
    from server.auth import pg_attempts
    from server.auth.attempts import DAY_KINDS

    day_kinds = sorted(DAY_KINDS | {f"{k}.ok" for k in DAY_KINDS})
    return [
        pg_sweep.Sweep(
            name,
            "auth_attempts",
            functools.partial(pg_attempts.expire, day=day, day_kinds=day_kinds),
            functools.partial(pg_attempts.expired_age, day=day, day_kinds=day_kinds),
        )
        for name, day in (("expired_attempts", False), ("expired_day_attempts", True))
    ]


async def run_pass() -> pg_sweep.SweepRun:
    return await pg_sweep.run_worker(WORKER, TABLES, sweeps())
