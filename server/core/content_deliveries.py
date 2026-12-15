"""loom.content_deliveries — the ClickHouse sends of memory content that no memory delivery
publishes (evidence, chunks, user corrections), under the Postgres authority, while they
may still land.

A send commits one row per (org, namespace) of its rows before its checked transaction
(`open`, one autocommitted statement), and that transaction, which holds the refusal
locks and checks the refusals and the open erasures, runs the insert under the row's
lease and deletes the row as its last statement (`close`). A send refused before it sent
anything deletes its row at once (`discard`); one whose insert may still be running
leaves it until its lease and the insert bound have passed, and the retention sweep then
deletes it (`sweep_expired`). Every statement names its rows by the primary key or a
prefix of it, and the sweep walks `content_deliveries_expiry`.

An erasure reads the rows of its scope after its ledger row committed (`in_scope`) and
waits until each is gone or past its lease and the insert bound (`wait_gone`): a row it
does not see was deleted once nothing its send started could still land, or committed
after the read, so its checked transaction meets the open ledger row and sends nothing.
The decision purge reads and waits the same way after its Postgres deletes.
"""

from __future__ import annotations

import asyncio
import logging
import time
import uuid
from collections.abc import AsyncIterator, Iterable, Sequence
from contextlib import asynccontextmanager
from datetime import datetime
from typing import Any, NamedTuple

from server.core import pg, pg_lease, rmt_carry
from server.core.error_summary import error_summary
from server.core.errors import BackendUnavailableError
from server.core.shielded import finish_cleanup

log = logging.getLogger(__name__)

# not a setting: how often a wait reads the rows it waits for
POLL_S = 0.2

_OPEN = (
    "INSERT INTO loom.content_deliveries (org, namespace, token, lease_until) "
    "SELECT o, n, $3::uuid, now() + make_interval(secs => $4::float8) "
    "FROM unnest($1::text[], $2::text[]) AS t(o, n)"
)
_DELETE = (
    "DELETE FROM loom.content_deliveries WHERE (org, namespace, token) IN "
    "(SELECT o, n, $3::uuid FROM unnest($1::text[], $2::text[]) AS t(o, n))"
)
# The rows whose send may still land: within their lease and the insert bound ($2).
_IN_SCOPE = (
    "SELECT namespace, token, extract(epoch FROM lease_until - now())::float8 AS left_s "
    "FROM loom.content_deliveries WHERE org = $1 {namespaces}"
    "AND lease_until > now() - make_interval(secs => $2::float8)"
)
_STILL_THERE = (
    "SELECT namespace, token FROM loom.content_deliveries WHERE (org, namespace, token) IN "
    "(SELECT $1::text, n, t FROM unnest($2::text[], $3::uuid[]) AS r(n, t))"
)
# Past the insert bound ($1) after its lease, from the sweep's cursor ($2).
_EXPIRED = (
    "lease_until < now() - make_interval(secs => $1::float8) "
    "AND lease_until >= coalesce($2::timestamptz, '-infinity')"
)


class InFlight(NamedTuple):
    """A row an erasure or the purge read: its send may land until `lands_by`
    (monotonic), its lease and the insert bound."""

    namespace: str
    token: uuid.UUID
    lands_by: float


def _columns(pairs: Sequence[tuple[str, str]]) -> tuple[list[str], list[str]]:
    return [o for o, _ in pairs], [n for _, n in pairs]


async def open(pairs: Sequence[tuple[str, str]], token: uuid.UUID, lease_s: float) -> None:
    """One row per (org, namespace) pair, leased for `lease_s` on the Postgres clock: one
    autocommitted statement, refused past the request's write deadline as an insert is."""
    await pg.execute(_OPEN, *_columns(pairs), token, float(lease_s))


async def close(conn: Any, pairs: Sequence[tuple[str, str]], token: uuid.UUID) -> None:
    """Delete the send's rows on its checked transaction's connection, each by its key."""
    await conn.execute(_DELETE, *_columns(pairs), token)


async def discard(pairs: Sequence[tuple[str, str]], token: uuid.UUID) -> None:
    """Delete the rows of a send that has nothing left to land, one autocommitted
    statement. A failure is logged, and the sweep deletes the rows past their bound."""
    try:
        await pg.execute(_DELETE, *_columns(pairs), token)
    except Exception as e:  # noqa: BLE001 — the send's own error is the answer
        log.warning(
            "content_deliveries: a discard failed, the sweep removes it: %s", error_summary(e)
        )


class Send:
    """The mark of a content send's block, as `lease_writes.fenced_many` yields one: the
    last value it was called with says whether a statement the block sent may still be
    running. `send(True)` past the lease's deadline raises and records nothing, so no
    statement that sends starts after it."""

    def __init__(self, pairs: Sequence[tuple[str, str]], token: uuid.UUID, deadline: float) -> None:
        self.pairs, self.token, self.deadline = pairs, token, deadline
        self.sending = False

    def __call__(self, sending: bool) -> None:
        if sending and time.monotonic() >= self.deadline:
            raise BackendUnavailableError(
                "the content send's checks outlasted its lease; nothing was sent",
                operation="content_send",
            )
        self.sending = sending

    async def close(self, conn: Any) -> None:
        await close(conn, self.pairs, self.token)


@asynccontextmanager
async def sending(pairs: Iterable[tuple[str, str]], lease_s: float) -> AsyncIterator[Send]:
    """A content send's rows, open while its block runs under their lease. The block calls
    `Send.close` in its checked transaction once its send answered. An error with the last
    mark False discards the rows: nothing was sent, or everything sent has answered. An
    error with it True (an insert that may still be running) leaves them to the sweep.
    Each discard runs to its end through a cancellation (`shielded.finish_cleanup`)."""
    keys = sorted(set(pairs))
    token = uuid.uuid4()
    started = time.monotonic()
    try:
        await open(keys, token, lease_s)
    except BaseException:
        # The answer may be lost after the row committed.
        await finish_cleanup(discard(keys, token), name="content_deliveries.discard")
        raise
    send = Send(keys, token, pg_lease.lease_deadline(lease_s, started))
    try:
        with rmt_carry.under_lease(send.deadline):
            yield send
    except BaseException:
        if not send.sending:
            await finish_cleanup(discard(keys, token), name="content_deliveries.discard")
        raise


async def in_scope(org: str, namespaces: Sequence[str] | None, conn: Any = None) -> list[InFlight]:
    """The rows of these namespaces, or with None of every namespace of the org, whose
    send may still land: on `conn` when given, else on a pooled connection."""
    bound = pg.insert_bound_s()
    args: list[Any] = [org, bound]
    where = ""
    if namespaces is not None:
        where = "AND namespace = ANY($3::text[]) "
        args.append(list(namespaces))
    sql = _IN_SCOPE.format(namespaces=where)
    rows = await (conn.fetch(sql, *args) if conn is not None else pg.fetch(sql, *args))
    now = time.monotonic()
    return [InFlight(r["namespace"], r["token"], now + float(r["left_s"]) + bound) for r in rows]


async def wait_gone(
    org: str, seen: Sequence[InFlight], *, until: float | None = None
) -> list[InFlight]:
    """Wait until none of `seen` is left whose send may still land, or until `until`
    (monotonic), reading them every `POLL_S`; returns those left."""
    left = list(seen)
    while True:
        now = time.monotonic()
        left = [r for r in left if r.lands_by > now]
        if left:
            there = await pg.fetch(
                _STILL_THERE, org, [r.namespace for r in left], [r.token for r in left]
            )
            found = {(r["namespace"], r["token"]) for r in there}
            left = [r for r in left if (r.namespace, r.token) in found]
        if not left:
            return []
        now = time.monotonic()
        stop = max(r.lands_by for r in left)
        if until is not None:
            stop = min(stop, until)
        if now >= stop:
            return [r for r in left if r.lands_by > now]
        await asyncio.sleep(min(POLL_S, stop - now))


async def sweep_expired(limit: int, after: datetime | None = None) -> tuple[int, datetime | None]:
    """Delete up to `limit` rows past their lease and the insert bound, oldest lease first
    from `after` (the retention worker's cursor). Returns how many, and the latest lease
    deleted."""
    row = await pg.fetchrow(
        "WITH gone AS (DELETE FROM loom.content_deliveries WHERE ctid IN ("
        f"  SELECT ctid FROM loom.content_deliveries WHERE {_EXPIRED} "
        "  ORDER BY lease_until LIMIT $3 FOR UPDATE SKIP LOCKED) RETURNING lease_until) "
        "SELECT count(*), max(lease_until) FROM gone",
        pg.insert_bound_s(),
        after,
        limit,
    )
    return int(row[0]), row[1]


async def expired_age(after: datetime | None = None) -> float:
    """Seconds since the first row `sweep_expired` would delete from `after` became
    deletable; 0 for none."""
    age = await pg.fetchval(
        "SELECT extract(epoch FROM now() - lease_until - make_interval(secs => $1::float8)) "
        f"FROM loom.content_deliveries WHERE {_EXPIRED} ORDER BY lease_until LIMIT 1",
        pg.insert_bound_s(),
        after,
    )
    return float(age or 0)
