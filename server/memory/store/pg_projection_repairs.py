"""Projection failures under the Postgres authority: jobs of kind `projection_repair` in
`loom.jobs` (`server/core/jobs.py`), one a failure, its id the failure id. The recorded
payload is the job payload's `users[writer]`, the writer being the user it names, beside
the failure's `memory_keys`, `source_resource_id` and `error_message`; the summary holds
the projection, the error's kind and the source operation. A failure is active while its
job is ready or running, resolved once done and abandoned once failed, the reason it was
given up on its `last_error`.

The kind's own statements are here: the list and an operator's resolve and retry. The
claims and a run's writes are the jobs core's."""

from __future__ import annotations

from collections.abc import Callable, Sequence
from typing import Any, Protocol
from uuid import UUID

from server.core import pg

KIND = "projection_repair"

# A failure's status as the states of its job.
STATES: dict[str, tuple[str, ...]] = {
    "active": ("ready", "running"),
    "resolved": ("done",),
    "abandoned": ("failed",),
    "": ("ready", "running", "done", "failed"),
}

# An operator's resolve: the active jobs among the ids done, each token raised so a run
# under way writes nothing more; a running one keeps its lease, as a cancel does.
# Unaliased, as the scope's terms name `namespace`.
_RESOLVE = """
UPDATE loom.jobs SET state = 'done', token = token + 1, finished_at = clock_timestamp(),
    updated_at = clock_timestamp(),
    lease_until = CASE WHEN state = 'running' THEN lease_until ELSE clock_timestamp() END
WHERE org = $1 AND kind = 'projection_repair' AND id = ANY($2::uuid[])
  AND state IN ('ready', 'running'){scope}
"""

# An operator's retry: the ready jobs among the ids due now, so one waiting out a backoff or
# its writer's flush is retried at once, as the ClickHouse row is; a running one is left to
# its run.
_DUE_NOW = (
    "UPDATE loom.jobs SET lease_until = now(), updated_at = clock_timestamp() "
    "WHERE org = $1 AND kind = 'projection_repair' AND id = ANY($2::uuid[]) "
    "AND state = 'ready' AND lease_until > now()"
)


class Scope(Protocol):
    """A caller's org scope (`server.auth.context.OrgScopeFilter`) as Postgres terms."""

    def pg_terms(self, bind: Callable[[Any], str]) -> list[str]: ...


def _scope_terms(scope: Scope | None, args: list[Any]) -> list[str]:
    def bind(value: Any) -> str:
        args.append(value)
        return f"${len(args)}"

    return [] if scope is None else scope.pg_terms(bind)


async def page(
    org: str,
    *,
    namespace: str | None,
    projection: str,
    status: str,
    limit: int,
    scope: Scope | None,
) -> list[Any]:
    """The failures of the org (or the namespace) newest first, with their payloads: the
    page is chosen on `jobs_repair_by_org` (or `jobs_by_namespace_kind`) first, so only its
    own payloads are read."""
    args: list[Any] = [org, list(STATES[status])]
    where = ["org = $1", "kind = 'projection_repair'", "state = ANY($2::text[])"]
    if namespace:
        args.append(namespace)
        where.append(f"namespace = ${len(args)}")
    if projection:
        args.append(projection)
        where.append(f"summary->>'projection' = ${len(args)}")
    where += _scope_terms(scope, args)
    args.append(int(limit))
    return await pg.fetch(
        "SELECT j.id, j.org, j.namespace, j.agent, j.state, j.last_error, j.summary, "
        "j.payload, j.created_at, j.finished_at FROM loom.jobs j JOIN ("
        f"SELECT org, id FROM loom.jobs WHERE {' AND '.join(where)} "
        f"ORDER BY created_at DESC, id DESC LIMIT ${len(args)}) p "
        "ON j.org = p.org AND j.id = p.id ORDER BY j.created_at DESC, j.id DESC",
        *args,
    )


async def resolve(org: str, ids: Sequence[UUID], *, scope: Scope | None) -> None:
    """The active failures among `ids` resolved, within the caller's scope."""
    args: list[Any] = [org, list(ids)]
    scoped = "".join(f" AND {term}" for term in _scope_terms(scope, args))
    await pg.execute(_RESOLVE.format(scope=scoped), *args)


async def due_now(org: str, ids: Sequence[UUID]) -> None:
    """The ready failures among `ids` due now, for an operator's retry to claim."""
    await pg.execute(_DUE_NOW, org, list(ids))
