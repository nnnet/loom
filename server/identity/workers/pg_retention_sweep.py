"""Postgres retention worker for the identity plane: deletes each `loom.namespace_invites`
row a week past its expiry, as the ClickHouse table's TTL drops it there, in keyset
batches from the cursor its last pass left, until caught up or half the pass deadline has
gone (`server.workers.pg_sweep`). Each pass first reads the table's vacuum statistics for
the gauges. Runs only under the Postgres authority.
"""

from __future__ import annotations

from server.workers import pg_sweep

WORKER = "identity_pg_retention_sweep"
TABLES = ("namespace_invites",)


def sweeps() -> list[pg_sweep.Sweep]:
    from server.identity.store import pg_invites

    return [
        pg_sweep.Sweep(
            "expired_invites", "namespace_invites", pg_invites.expire, pg_invites.expired_age
        )
    ]


async def run_pass() -> pg_sweep.SweepRun:
    return await pg_sweep.run_worker(WORKER, TABLES, sweeps())
