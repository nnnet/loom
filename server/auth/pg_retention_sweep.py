"""Postgres retention worker for the auth tables: deletes each `loom.auth_attempts` bucket
once it has left the longest window its kind counts over (a day for `attempts.DAY_KINDS`,
an hour for every other kind), as ClickHouse's TTL drops the rows there, and each
`loom.oauth_signin_state` key once past its expiry, as `oauth_signin_state_sweep` drops
the KeeperMap's under ClickHouse-only, each `loom.revoked_tokens` row 10 days past its
expiry and each `loom.oauth_state` row past its expiry (a refresh grant, an owed
revocation, a client no sign-in used) or, for a client a sign-in used, 90 days after its
registration, as ClickHouse's TTLs drop theirs, in keyset batches from the cursor its last
pass left, until each sweep is caught up or half the pass deadline has gone
(`server.workers.pg_sweep`). Each pass first reads the swept tables' vacuum statistics for
the gauges. Every five minutes a pass also reads the agent trusts' totals, which the
process running it exports (`otel_probes.read_agent_trusts`): the trusts live in Postgres
and their agents' namespaces in ClickHouse. Runs only under the Postgres authority.
"""

from __future__ import annotations

import functools
import logging

from server.workers import pg_sweep

log = logging.getLogger(__name__)

WORKER = "auth_pg_retention_sweep"
TABLES = ("auth_attempts", "oauth_signin_state", "revoked_tokens", "oauth_state")


def sweeps() -> list[pg_sweep.Sweep]:
    from server.auth import pg_attempts, pg_claims, pg_oauth_store, pg_revocation
    from server.auth.attempts import DAY_KINDS

    day_kinds = sorted(DAY_KINDS | {f"{k}.ok" for k in DAY_KINDS})
    return [
        *(
            pg_sweep.Sweep(
                name,
                "auth_attempts",
                functools.partial(pg_attempts.expire, day=day, day_kinds=day_kinds),
                functools.partial(pg_attempts.expired_age, day=day, day_kinds=day_kinds),
            )
            for name, day in (("expired_attempts", False), ("expired_day_attempts", True))
        ),
        pg_sweep.Sweep(
            "expired_signin_state", "oauth_signin_state", pg_claims.expire, pg_claims.expired_age
        ),
        pg_sweep.Sweep(
            "expired_revocations",
            "revoked_tokens",
            pg_revocation.expire,
            pg_revocation.expired_age,
        ),
        pg_sweep.Sweep(
            "expired_oauth_state", "oauth_state", pg_oauth_store.expire, pg_oauth_store.expired_age
        ),
        pg_sweep.Sweep(
            "used_clients",
            "oauth_state",
            pg_oauth_store.expire_used_clients,
            pg_oauth_store.used_clients_age,
        ),
    ]


async def run_pass() -> pg_sweep.SweepRun:
    result = await pg_sweep.run_worker(WORKER, TABLES, sweeps())
    await _read_agent_trusts()
    return result


async def _read_agent_trusts() -> None:
    from server.core.ch import get_client
    from server.observability import otel_probes

    try:
        await otel_probes.read_agent_trusts(get_client())
    except Exception as e:  # noqa: BLE001 — a gauge reading must not fail the sweeps
        log.warning("agent trust totals unread: %s", e)
