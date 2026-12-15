"""Deployment-wide leases: one holder of a name at a time, across every Loom process.

The module's calls address the store `_store` picks for the mode. In Postgres mode (`_Rows`)
every lease it takes is a `RowLease`, a row of `loom.leases` with a fencing token, judged on
the Postgres clock, and a name Postgres cannot store is refused before any statement; only
`keeper_holding` (the storage authority's first-boot record) addresses a KeeperMap key
there. ClickHouse-only (`_Keys`) holds the keys below.

A lease is one key of the KeeperMap table `loom._migration_lock` under
`keeper_map_strict_mode = 1`: of two INSERTs of a key one lands, and an UPDATE
checks the znode version, so of two takers of an expired key one wins. A contender
reads the key first and inserts only when there is none (`expect_free`: inserts
first, for a name almost never held). Loom requires a Keeper
(`server.core.schema.migrate_lease.KeeperRequired`): ClickHouse offers no atomic
arbitration without one.

Expiry is judged on the ClickHouse server's clock. A holder renews every sixth of
the TTL (a twelfth after a failed renewal), gives each attempt at most a twelfth of
the TTL, and counts the lease lost half the TTL after the last renewal it saw land,
before another process can take it over. A key has no fencing token: a statement
already sent still lands.

`cluster_lease` holds a name for a block and cancels the block once the lease is
lost, `cluster_leases` several names; `take` returns a `Lease` to release yourself.
`holding` is a claim: a check-then-insert (a sign-up's "is the name free", an OAuth
code's "not consumed yet") runs under it, so two replicas inside ClickHouse's
visibility lag cannot both pass the check. The boot migrator blocks, and uses
`server.core.schema.migrate_lease`, which runs the same statements on a synchronous client
and keeps its KeeperMap key in both modes; so does the workers supervisor's lease thread
under ClickHouse-only, while under Postgres it steps a `RowLease` of its own
(`server.workers.leader.RowElection`).
"""

from __future__ import annotations

import asyncio
import logging
import math
import os
import random
import socket
import time
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator, Sequence
from contextlib import AsyncExitStack, asynccontextmanager, contextmanager
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from server.core import election_fence, pg
from server.core.background import TaskSet
from server.core.ch_params import chunks
from server.core.datetimes import as_aware_utc
from server.core.errors import BackendUnavailableError, ValidationError
from server.core.logging_config import log_value
from server.core.shielded import finish_cleanup

log = logging.getLogger("loom.leases")

LOCK_TABLE = "loom._migration_lock"

ENGINE_SQL = (
    "SELECT engine FROM system.tables WHERE database = currentDatabase() AND name = {table:String}"
)

_STRICT = "SETTINGS keeper_map_strict_mode = 1"
_STALE = "(renewed_at + toIntervalSecond(ttl_s)) < now64(3)"
LOCK_HOLDER = (
    f"SELECT holder, acquired_at, ttl_s, {_STALE} AS stale "
    f"FROM {LOCK_TABLE} WHERE name = {{name:String}}"
)
LOCK_INSERT = (
    f"INSERT INTO {LOCK_TABLE} (name, holder, acquired_at, renewed_at, ttl_s, build_commit) "
    f"{_STRICT}, async_insert = 0 "
    "VALUES ({name:String}, {me:String}, now64(3), now64(3), {ttl:UInt32}, {commit:String})"
)
# The staleness test sits in the WHERE, so it is evaluated on the znode version
# the CAS checks: a holder that renewed a moment ago is not taken over.
LOCK_TAKEOVER = (
    f"ALTER TABLE {LOCK_TABLE} UPDATE holder = {{me:String}}, acquired_at = now64(3), "
    "renewed_at = now64(3), ttl_s = {ttl:UInt32}, build_commit = {commit:String} "
    "WHERE name = {name:String} AND holder = {old:String} "
    f"AND {_STALE} {_STRICT}"
)
LOCK_RENEW = (
    f"ALTER TABLE {LOCK_TABLE} UPDATE renewed_at = now64(3) "
    f"WHERE name = {{name:String}} AND holder = {{me:String}} {_STRICT}"
)
LOCK_RELEASE = (
    f"ALTER TABLE {LOCK_TABLE} DELETE "
    f"WHERE name = {{name:String}} AND holder = {{me:String}} {_STRICT}"
)
# A wave of names one holder takes together: a strict multi-row insert lands every key
# or none, so the wave is taken only when no key is held.
# A live holder of any of the names sorts first: one is enough to refuse the wave.
LOCK_ANY_HELD = (
    f"SELECT name, {_STALE} AS stale FROM {LOCK_TABLE} "
    "WHERE name IN {names:Array(String)} ORDER BY stale LIMIT 1"
)
LOCK_INSERT_WAVE = (
    f"INSERT INTO {LOCK_TABLE} (name, holder, acquired_at, renewed_at, ttl_s, build_commit) "
    f"{_STRICT}, async_insert = 0 "
    "SELECT arrayJoin({names:Array(String)}), {me:String}, now64(3), now64(3), "
    "{ttl:UInt32}, {commit:String}"
)
LOCK_RELEASE_WAVE = (
    f"ALTER TABLE {LOCK_TABLE} DELETE "
    f"WHERE name IN {{names:Array(String)}} AND holder = {{me:String}} {_STRICT}"
)
# Every held name among `names` with what a verdict on it needs, as durations on the
# store's clock, so no client or replica clock enters the verdict. `stale` is the test
# LOCK_TAKEOVER makes. `idle_ms` counts from renewed_at, never from acquired_at:
# LOCK_INSERT evaluates its two now64(3) apart, so the two can differ by milliseconds.
LOCK_HELD = (
    f"SELECT name, {_STALE} AS stale, "
    "dateDiff('millisecond', renewed_at, now64(3)) AS idle_ms, "
    "dateDiff('millisecond', now64(3), renewed_at + toIntervalSecond(ttl_s)) AS left_ms, "
    f"ttl_s FROM {LOCK_TABLE} WHERE name IN {{names:Array(String)}}"
)

# A name not renewed for its block deadline (`_WORK_SHARE` of its TTL) plus this margin
# was left to expire, or its holder died: it frees only at its TTL.
_EXPIRING_MARGIN_S = 5.0  # not a setting: covers a release statement's latency
# A take's first pause between attempts, and the most a pause grows to (`take`).
_POLL_S = 0.1  # not a setting: the default of an argument each caller may pass
_POLL_MAX_S = 2.0  # not a setting: the default of an argument each caller may pass
# A deletion that waits out a name left to expire wakes up to this much later, so
# deletions that waited for one expiry do not all take it again at once.
_EXPIRY_RETRY_S = 1.0  # not a setting: spreads the takes after one expiry


class LeaseBusy(Exception):
    """Another holder keeps the lease. `holder`: who held it when the last attempt read
    the key (`take(raise_busy=True)`), None when it read none or the raiser does not say."""

    def __init__(self, name: str, holder: str | None = None) -> None:
        super().__init__(name)
        self.name = name
        self.holder = holder


class LeaseLost(Exception):
    """The lease was lost while its block ran: another process may hold it now."""


class LeaseUnavailable(BackendUnavailableError):
    """The lease store did not answer: a lease nobody could confirm is not held."""


class PostgresLeaseUnavailable(LeaseUnavailable):
    """Postgres did not answer for a lease row: answered as Postgres's outage is."""

    code = pg.PostgresUnavailableError.code


@contextmanager
def _store_call(operation: str) -> Iterator[None]:
    """Raise a store failure in the block as LeaseUnavailable, Postgres's outage as
    PostgresLeaseUnavailable. A call refused for its arguments goes up as it is: a retry
    fails alike, so it is no outage."""
    try:
        yield
    except (ValidationError, pg.PostgresRefusedError):
        raise
    except pg.PostgresUnavailableError as e:
        raise PostgresLeaseUnavailable("the lease store did not answer", operation=operation) from e
    except Exception as e:
        raise LeaseUnavailable("the lease store did not answer", operation=operation) from e


def _storable(names: Sequence[str]) -> None:
    """Refuse, before any statement, a name Postgres cannot store as a row's key."""
    if pg.unstorable(list(names)):
        raise ValidationError(
            "a lease name holds a NUL character or a lone surrogate, which Postgres cannot store"
        )


class Gated(LeaseBusy):
    """A deletion holds the gate of a scope the take needs."""


class LeaseLeftToExpire(LeaseBusy):
    """A name the take must wait for was left to expire: not renewed past its holder's
    block deadline, so an uncertain send or a dead holder left it. It frees only at its
    TTL, `until_s` seconds from now on the store's clock."""

    def __init__(self, name: str, until_s: float) -> None:
        super().__init__(name)
        self.until_s = until_s


class _Capped(LeaseBusy):
    """The cap ended a pass of an ordered take while its wait still had time."""


@dataclass(frozen=True)
class SlotGroup:
    """One scope's stripes: a publisher takes any one free stripe while `gate` is not
    held live; a deletion takes `gate` and every stripe, or one free stripe of a scope it
    does not cover whole."""

    gate: str
    slots: tuple[str, ...]


@dataclass(frozen=True)
class Held:
    """A held name as `LOCK_HELD` reads it, in exactly one of three states that follow
    each other: live, then `expiring` (left to expire: not renewed for its block deadline
    plus `_EXPIRING_MARGIN_S`, so its holder left it to expire or died; it frees only at
    its TTL), then `stale` (past its TTL: a take may take it over). Never expiring and
    stale at once. `left_s`: seconds until it is stale, on the store's clock (0 once
    stale)."""

    stale: bool
    expiring: bool
    left_s: float

    @property
    def live(self) -> bool:
        return not self.stale and not self.expiring


def default_holder() -> str:
    return f"{socket.gethostname()[:64]}:{os.getpid()}:{uuid.uuid4().hex[:8]}"


def key_exists(e: BaseException) -> bool:
    return "Node exists" in str(e)


def lost_race(e: BaseException) -> bool:
    return "Bad version" in str(e) or "KEEPER_EXCEPTION" in str(e)


def _pause(seconds: float, jitter: bool) -> float:
    """`seconds`, or with `jitter` a uniform draw from its upper half: contenders that
    started together stop polling in step."""
    return seconds * random.uniform(0.5, 1.0) if jitter else seconds


def _client(ch: Any) -> Any:
    if ch is not None:
        return ch
    from server.core.ch import get_client

    return get_client()


class Lease:
    """One holder's lease on `name`, a KeeperMap key: the take, renewal and release timing
    here is shared with `RowLease`, which overrides the store calls (`_try_take`,
    `_try_renew`, `_delete`, `_delete_wave`). `may_take_over(holder)` is asked before an
    expired key is taken from `holder`."""

    def __init__(
        self,
        name: str,
        *,
        ttl_s: float,
        ch: Any = None,
        holder: str | None = None,
        may_take_over: Callable[[str], Awaitable[bool]] | None = None,
        expect_free: bool = False,
    ) -> None:
        self.name = name
        self.ttl_s = ttl_s
        self._ch = ch
        self.holder = holder or default_holder()
        self.may_take_over = may_take_over
        self.expect_free = expect_free
        self.lost = False
        # A row lease's fencing token (`RowLease`); a KeeperMap key has none.
        self.token: int | None = None
        # Who held the key when the last attempt that failed read it.
        self.blocker: str | None = None
        # When the last attempt or renewal that landed was sent (monotonic).
        self._renewed = 0.0
        # Whether a statement that may have written my key was sent.
        self._sent = False
        self._renewer: asyncio.Task[None] | None = None
        # The leases taken with this one in one insert (`take_free`): releasing any of
        # them releases them all, in one statement.
        self.wave: list[Lease] | None = None

    @property
    def ch(self) -> Any:
        """The ClickHouse client of the key, the process's by default; a row lease never
        asks for one."""
        return _client(self._ch)

    @property
    def held(self) -> bool:
        """Still ours: not lost, and renewed within half the TTL. No ClickHouse call."""
        return not self.lost and time.monotonic() - self._renewed < self.ttl_s / 2

    @property
    def renewed_at(self) -> float:
        """When the attempt or renewal that last landed was sent (monotonic): the
        key's TTL runs from no earlier than this."""
        return self._renewed

    async def attempt(self) -> bool:
        """One try at taking the lease."""
        sent = time.monotonic()
        won = await self._try_take()
        if won:
            self._renewed = sent
        return won

    async def renew(self) -> bool:
        """Re-stamp the lease; False once another holder has it or it expired."""
        sent = time.monotonic()
        ours = await self._try_renew()
        if ours:
            self._renewed = sent
        return ours

    async def release(self) -> None:
        """Give the lease up; never raises (an unreleased lease expires by its TTL)."""
        if self._renewer is not None:
            self._renewer.cancel()
        if self.wave is not None:
            await release_wave(self.wave)  # the first of the wave releases it all
            return
        if not self._sent:
            return
        try:
            await self._delete()
            self._sent = False
        except Exception as e:  # noqa: BLE001 — the lease expires by its TTL
            log.warning(
                "lease %s: release failed (%s); it expires by its TTL",
                log_value(self.name),
                log_value(e),
            )

    def let_expire(self) -> None:
        """Stop renewing and leave the key to expire by its TTL, judged on the
        server's clock: `release` then deletes nothing. For a holder that cannot
        tell whether its last write will still land, so no other process may
        start on what the lease guards until that write has landed or stopped."""
        if self._renewer is not None:
            self._renewer.cancel()
        self._sent = False

    def keep_renewed(self, on_lost: Callable[[], Any] | None = None) -> None:
        """Renew from a task until `release`; call `on_lost` once the lease is lost."""
        self._renewer = asyncio.create_task(self._renew_loop(on_lost), name=f"lease {self.name}")

    @asynccontextmanager
    async def renewed(self) -> AsyncIterator[Lease]:
        """Run the block with the lease renewed, and release it after, to the end even
        when the block's task is cancelled meanwhile. Once the lease is lost the block
        is cancelled and LeaseLost raised."""
        body = asyncio.current_task()
        self.keep_renewed(on_lost=body.cancel if body is not None else None)
        try:
            yield self
        except asyncio.CancelledError:
            if self.lost and body is not None and body.uncancel() == 0:
                raise LeaseLost(self.name) from None
            raise
        finally:
            # stopped here, not in the release's task: no loss cancels a block that ended
            if self._renewer is not None:
                self._renewer.cancel()
            # a deadline that lands on the release would hold the name until its TTL
            await release_shielded(self)

    async def _renew_loop(self, on_lost: Callable[[], Any] | None) -> None:
        pause = self.ttl_s / 6
        while True:
            deadline = self._renewed + self.ttl_s / 2
            await asyncio.sleep(max(0.0, min(pause, deadline - time.monotonic())))
            left = deadline - time.monotonic()
            if left <= 0:
                break
            try:
                # one attempt gets a twelfth of the TTL, so a call that hangs leaves room
                # for retries before half the TTL has passed
                if not await asyncio.wait_for(self.renew(), min(left, self.ttl_s / 12)):
                    break
                pause = self.ttl_s / 6
            except Exception as e:  # noqa: BLE001 — retried until half the TTL has passed
                log.warning(
                    "lease %s: renewal failed: %s: %s",
                    log_value(self.name),
                    type(e).__name__,
                    log_value(e),
                )
                pause = self.ttl_s / 12
        self.lost = True
        log.error("lease %s lost: another process may hold it now", log_value(self.name))
        if on_lost is not None:
            on_lost()

    # -- Keeper key --------------------------------------------------------------

    def _params(self, **extra: Any) -> dict[str, Any]:
        return {
            "name": self.name,
            "me": self.holder,
            "ttl": math.ceil(self.ttl_s),
            "commit": "",
            **extra,
        }

    async def _holder_row(self) -> tuple[str, bool] | None:
        row = await self.ch.query_one(LOCK_HOLDER, {"name": self.name})
        return None if row is None else (str(row["holder"]), bool(row["stale"]))

    async def _try_take(self) -> bool:
        row = None if self.expect_free else await self._holder_row()
        if row is None:
            self._sent = True
            try:
                await self.ch.execute(LOCK_INSERT, params=self._params())
                return True
            except Exception as e:
                if not key_exists(e):
                    raise
                self._sent = False
            row = await self._holder_row()
            if row is None:  # released between the insert and the read
                self.blocker = None
                return False
        holder, stale = row
        if holder == self.holder:  # an insert that landed, or renewals that lapsed
            return await self._try_renew()
        self.blocker = holder
        if not stale or (self.may_take_over is not None and not await self.may_take_over(holder)):
            return False
        self._sent = True
        try:
            await self.ch.execute(LOCK_TAKEOVER, params=self._params(old=holder))
        except Exception as e:
            if not lost_race(e):
                raise
        after = await self._holder_row()
        won = after == (self.holder, False)
        if not won:  # another take won the race
            self.blocker = None if after is None else after[0]
        self._sent = won
        if won:
            log.info(
                "lease %s: took over from %s (stopped renewing)",
                log_value(self.name),
                log_value(holder),
            )
        return won

    async def _try_renew(self) -> bool:
        await self.ch.execute(LOCK_RENEW, params=self._params())
        return await self._holder_row() == (self.holder, False)

    async def _delete(self) -> None:
        await self.ch.execute(LOCK_RELEASE, params=self._params())

    async def _delete_wave(self, names: list[str]) -> None:
        """Delete `names`, which this lease's holder took with it in one insert."""
        await self.ch.execute(LOCK_RELEASE_WAVE, params={"names": names, "me": self.holder})


# -- Lease rows (Postgres mode) --------------------------------------------------------

# A take whose snapshot holds a live row writes nothing: it draws no token and locks no
# row. Otherwise ON CONFLICT decides a race with another take. `holder` is the snapshot's:
# who keeps a live row, the previous holder of a row taken over, or None.
#
# Setting `name`, a key column, to its own value makes the takeover lock the row FOR UPDATE
# rather than FOR NO KEY UPDATE, so it waits for the key-share lock of every fenced write of
# the term it replaces (`server.core.election_fence`); a renewal sets no key column and
# waits for none.
ROW_TAKE = """
WITH taken AS (
    INSERT INTO loom.leases AS l (name, holder, nonce, token, acquired_at, renewed_at, ttl_s)
    SELECT $1, $2, $3, nextval('loom.lease_tokens'), now(), now(), $4
    WHERE NOT EXISTS (
        SELECT FROM loom.leases
        WHERE name = $1 AND renewed_at + make_interval(secs => ttl_s) >= now()
    )
    ON CONFLICT (name) DO UPDATE
    SET name = excluded.name, holder = excluded.holder, nonce = excluded.nonce,
        token = excluded.token,
        acquired_at = excluded.acquired_at, renewed_at = excluded.renewed_at,
        ttl_s = excluded.ttl_s
    WHERE l.renewed_at + make_interval(secs => l.ttl_s) < now()
    RETURNING token
)
SELECT (SELECT token FROM taken) AS token,
       (SELECT holder FROM loom.leases WHERE name = $1) AS holder
"""
ROW_RENEW = "UPDATE loom.leases SET renewed_at = now() WHERE name = $1 AND nonce = $2 RETURNING 1"
ROW_RELEASE = "DELETE FROM loom.leases WHERE name = $1 AND nonce = $2"
ROW_HOLDER = (
    "SELECT holder FROM loom.leases "
    "WHERE name = $1 AND renewed_at + make_interval(secs => ttl_s) >= now()"
)
# The row of a name, live or stale: for a take that asks `may_take_over` and for
# `holder_row`.
ROW_STATE = (
    "SELECT holder, nonce, acquired_at, "
    "renewed_at + make_interval(secs => ttl_s) < now() AS stale "
    "FROM loom.leases WHERE name = $1"
)
# A take that asked `may_take_over`: the insert of a name it read free, or the takeover
# of the expired row it read (by that row's nonce).
ROW_INSERT = """
INSERT INTO loom.leases (name, holder, nonce, token, acquired_at, renewed_at, ttl_s)
VALUES ($1, $2, $3, nextval('loom.lease_tokens'), now(), now(), $4)
ON CONFLICT (name) DO NOTHING
RETURNING token
"""
ROW_TAKEOVER = """
UPDATE loom.leases
SET holder = $2, nonce = $3, token = nextval('loom.lease_tokens'), acquired_at = now(),
    renewed_at = now(), ttl_s = $4
WHERE name = $1 AND nonce = $5 AND renewed_at + make_interval(secs => ttl_s) < now()
RETURNING token
"""
ROW_RELEASE_AS = "DELETE FROM loom.leases WHERE name = $1 AND holder = $2"
# A wave: every name or none, in one transaction (`_row_wave_tokens`), all with one nonce.
ROW_TAKE_WAVE = """
INSERT INTO loom.leases (name, holder, nonce, token, acquired_at, renewed_at, ttl_s)
SELECT name, $2, $3, nextval('loom.lease_tokens'), now(), now(), $4
FROM unnest($1::text[]) AS names(name)
ON CONFLICT (name) DO NOTHING
RETURNING name, token
"""
ROW_RELEASE_WAVE = "DELETE FROM loom.leases WHERE name = ANY($1::text[]) AND nonce = $2"
# LOCK_ANY_HELD and LOCK_HELD on rows: the same columns, on the Postgres clock.
ROW_ANY_HELD = (
    "SELECT name, renewed_at + make_interval(secs => ttl_s) < now() AS stale "
    "FROM loom.leases WHERE name = ANY($1::text[]) ORDER BY stale LIMIT 1"
)
ROW_HELD = """
SELECT name, renewed_at + make_interval(secs => ttl_s) < now() AS stale,
       extract(epoch FROM now() - renewed_at) * 1000 AS idle_ms,
       extract(epoch FROM renewed_at + make_interval(secs => ttl_s) - now()) * 1000 AS left_ms,
       ttl_s
FROM loom.leases WHERE name = ANY($1::text[])
"""
ROW_LIVE_COUNT = (
    "SELECT count(*) FROM loom.leases "
    "WHERE starts_with(name, $1) AND renewed_at + make_interval(secs => ttl_s) >= now()"
)
# Leader-only (`LEADER_WRITES`): fenced by the workers election's term.
ROW_SWEEP = (
    "DELETE FROM loom.leases "
    "WHERE renewed_at + make_interval(secs => ttl_s) < now() - interval '1 hour' "
    f"AND {election_fence.fence(1, 2)}"
)
ROW_TOKENS_PAST_RESTORE = (
    "SELECT setval('loom.lease_tokens', GREATEST(last_value, "
    "(extract(epoch FROM clock_timestamp()) * 1000000)::bigint)) FROM loom.lease_tokens"
)


class RowLease(Lease):
    """A lease as a row of `loom.leases`, in Postgres mode, judged on the Postgres clock.

    A take inserts the row, or replaces one past its expiry, in one statement that draws
    `token` from the `loom.lease_tokens` sequence: tokens grow in the order takes land, so a
    later holder of a name has a larger one. A take that asks `may_take_over` reads the row
    first and replaces only the expired row it read. The take also writes this lease's
    random `nonce` (one for every lease of a wave), and a renewal and a release find the
    row by it. A renewal keeps the token and finds nothing once another take replaced the
    row: the lease is lost. A release reaches the row even when the take's answer was lost,
    and never a later take's, the same holder's included. The keeper sweep deletes rows an
    hour past their expiry. After a Postgres restore, `forget_rows_after_restore` empties
    the table and moves the sequence up to the microseconds since the epoch: above every
    token drawn before the restore, since takes draw fewer than one a microsecond. A name
    Postgres cannot store is refused (ValidationError) before any statement. `conn`, when
    set, is a session of the holder's own that renewals and the release use instead of the
    pool (the workers election's)."""

    def __init__(
        self,
        name: str,
        *,
        ttl_s: float,
        holder: str | None = None,
        may_take_over: Callable[[str], Awaitable[bool]] | None = None,
        nonce: uuid.UUID | None = None,
    ) -> None:
        _storable([name])
        super().__init__(name, ttl_s=ttl_s, holder=holder, may_take_over=may_take_over)
        self.nonce = nonce or uuid.uuid4()
        self.conn: Any = None

    async def _try_take(self) -> bool:
        if self.may_take_over is not None:
            return await self._take_asking(self.may_take_over)
        self._sent = True  # it may land even when its answer is lost
        row = await pg.fetchrow(ROW_TAKE, self.name, self.holder, self.nonce, self.ttl_s)
        if row["token"] is None:
            self._sent = False
            self.blocker = row["holder"]
            return False
        if row["holder"] is not None:
            log.info(
                "lease %s: took over from %s (stopped renewing)",
                log_value(self.name),
                log_value(row["holder"]),
            )
        self.token = int(row["token"])
        return True

    async def _take_asking(self, may_take_over: Callable[[str], Awaitable[bool]]) -> bool:
        """A take that asks `may_take_over` before it replaces an expired row: it reads the
        row, then inserts a name it read free or takes over the row it read."""
        row = await pg.fetchrow(ROW_STATE, self.name)
        self.blocker = None if row is None else str(row["holder"])
        if row is not None and not (row["stale"] and await may_take_over(row["holder"])):
            return False
        self._sent = True
        if row is None:
            token = await pg.fetchval(ROW_INSERT, self.name, self.holder, self.nonce, self.ttl_s)
        else:
            token = await pg.fetchval(
                ROW_TAKEOVER, self.name, self.holder, self.nonce, self.ttl_s, row["nonce"]
            )
        if token is None:  # another take came first
            self._sent = False
            return False
        if row is not None:
            log.info(
                "lease %s: took over from %s (stopped renewing)",
                log_value(self.name),
                log_value(row["holder"]),
            )
        self.token = int(token)
        return True

    async def _try_renew(self) -> bool:
        on = self.conn if self.conn is not None else pg
        return await on.fetchrow(ROW_RENEW, self.name, self.nonce) is not None

    async def _delete(self) -> None:
        on = self.conn if self.conn is not None else pg
        await on.execute(ROW_RELEASE, self.name, self.nonce)

    async def _delete_wave(self, names: list[str]) -> None:
        await pg.execute(ROW_RELEASE_WAVE, names, self.nonce)


async def live_rows(prefix: str) -> int:
    """How many lease rows whose name starts with `prefix` are live (Postgres mode)."""
    return int(await pg.fetchval(ROW_LIVE_COUNT, prefix))


async def forget_rows_after_restore() -> None:
    """Empty `loom.leases` and move its token sequence past the restore (`RowLease`)."""
    async with pg.transaction() as conn:
        await conn.execute("DELETE FROM loom.leases")
        await conn.execute(ROW_TOKENS_PAST_RESTORE)


async def take(
    name: str,
    *,
    ttl_s: float,
    wait_s: float = 0.0,
    poll_s: float = _POLL_S,
    poll_max_s: float = _POLL_MAX_S,
    renew: bool = False,
    ch: Any = None,
    holder: str | None = None,
    may_take_over: Callable[[str], Awaitable[bool]] | None = None,
    expect_free: bool = False,
    raise_busy: bool = False,
    on_wait: Callable[[str], None] | None = None,
    jitter: bool = False,
) -> Lease | None:
    """The lease on `name`, or None while another holder keeps it past `wait_s`
    (`raise_busy`: LeaseBusy naming the holder the last attempt read). `renew` keeps it
    renewed until `release`. `on_wait` hears each new holder an attempt finds, once;
    it must not raise. Each pause between attempts grows from `poll_s` by half up to
    `poll_max_s`; `jitter` draws it from its upper half. In Postgres mode a `RowLease`.
    Raises LeaseUnavailable when the store cannot answer."""
    lease = _store(ch).lease(
        name, ttl_s=ttl_s, holder=holder, may_take_over=may_take_over, expect_free=expect_free
    )
    return await _attempts(
        lease,
        wait_s=wait_s,
        poll_s=poll_s,
        poll_max_s=poll_max_s,
        renew=renew,
        raise_busy=raise_busy,
        on_wait=on_wait,
        jitter=jitter,
    )


async def _attempts(
    lease: Lease,
    *,
    wait_s: float,
    poll_s: float,
    poll_max_s: float,
    renew: bool,
    raise_busy: bool,
    on_wait: Callable[[str], None] | None,
    jitter: bool,
) -> Lease | None:
    """`lease` taken by attempts until `wait_s`, as `take` describes."""
    until = time.monotonic() + wait_s
    announced: str | None = None
    with _store_call(lease.name):
        try:
            # No attempt starts after the wait, however late we woke; 0 is one attempt.
            won = await lease.attempt() if wait_s <= 0 or time.monotonic() < until else False
            while not won:
                if on_wait is not None and lease.blocker not in (None, announced):
                    announced = lease.blocker
                    on_wait(announced)
                if (left := until - time.monotonic()) <= 0:
                    break
                await asyncio.sleep(_pause(min(poll_s, left), jitter))
                if time.monotonic() >= until:
                    break
                poll_s = min(poll_s * 1.5, poll_max_s)
                won = await lease.attempt()
        except BaseException:
            # A failed statement may have landed; caller cancellation must wait
            # for this release even when the backend failed before the caller.
            await finish_cleanup(lease.release(), name="lease.take.release")
            raise
    if not won:
        await lease.release()  # a key my attempt may have written
        if raise_busy:
            raise LeaseBusy(lease.name, lease.blocker)
        return None
    if renew:
        lease.keep_renewed()
    return lease


async def take_free(names: list[str], *, ttl_s: float, ch: Any = None) -> list[Lease] | None:
    """The leases on `names`, taken together by one holder in one insert. LeaseBusy,
    naming the key, when another holder keeps one live: the wave cannot be taken whole,
    and key by key it would take the free keys only to release them. None when a held
    key is stale or the insert found one taken since the read: the caller takes those
    one by one, which takes a stale key over. Never renewed, as a claim; the first
    `release` of one releases them all. Raises LeaseUnavailable when the store cannot
    answer."""
    store = _store(ch)
    with _store_call(names[0]):
        row = await store.any_held(names)
    if row is not None:
        if not row["stale"]:
            raise LeaseBusy(str(row["name"]))
        return None
    return await store.insert_wave(names, ttl_s, default_holder())


async def any_live(names: list[str], *, ch: Any = None) -> str | None:
    """A name of `names` some holder keeps live, on the store's clock; None when none is.
    The driver's error goes to the caller."""
    row = await _store(ch).any_held(names)
    return None if row is None or row["stale"] else str(row["name"])


# -- The store the module's calls address ----------------------------------------------


class _Keys:
    """The module's calls on KeeperMap keys: ClickHouse-only, and in both modes the key
    `keeper_holding` addresses."""

    def __init__(self, ch: Any) -> None:
        self.ch = _client(ch)

    def lease(
        self,
        name: str,
        *,
        ttl_s: float,
        holder: str | None = None,
        may_take_over: Callable[[str], Awaitable[bool]] | None = None,
        expect_free: bool = False,
    ) -> Lease:
        return Lease(
            name,
            ttl_s=ttl_s,
            ch=self.ch,
            holder=holder,
            may_take_over=may_take_over,
            expect_free=expect_free,
        )

    async def any_held(self, names: list[str]) -> Any:
        """A held name of `names` with its `stale`, a live one first; None when none is."""
        return await self.ch.query_one(LOCK_ANY_HELD, {"names": names})

    async def held(self, names: Sequence[str]) -> list[Any]:
        """`LOCK_HELD`'s rows for `names`, read in parameters of at most 64 KiB."""
        return [
            row
            for part in chunks(names)
            for row in await self.ch.query_all(LOCK_HELD, {"names": part})
        ]

    async def live_holder(self, name: str) -> str | None:
        found = await self.ch.query_one(LOCK_HOLDER, {"name": name})
        return None if found is None or found["stale"] else str(found["holder"])

    async def holder_row(self, name: str) -> Any:
        return await self.ch.query_one(LOCK_HOLDER, {"name": name})

    async def release_as(self, name: str, holder: str) -> None:
        await self.ch.execute(LOCK_RELEASE, params={"name": name, "me": holder})

    async def insert_wave(
        self, names: Sequence[str], ttl_s: float, holder: str
    ) -> list[Lease] | None:
        """`names` taken by `holder` in one strict insert, which lands every key or none.
        None when a key was taken since the caller read it free (the insert found it,
        "Node exists"). LeaseUnavailable when the store cannot answer; what the insert
        may have landed is released first."""
        wave = [self.lease(n, ttl_s=ttl_s, holder=holder) for n in names]
        with _store_call(names[0]):
            try:
                sent = time.monotonic()
                for lease in wave:
                    lease._sent = True
                try:
                    params = {
                        "names": list(names),
                        "me": holder,
                        "ttl": math.ceil(ttl_s),
                        "commit": "",
                    }
                    await self.ch.execute(LOCK_INSERT_WAVE, params=params)
                except Exception as e:
                    if not key_exists(e):
                        raise
                    # A retry of an insert that landed reads as taken too: delete what is ours
                    await finish_cleanup(release_wave(wave), name="leases.insert_wave.release")
                    return None
            except BaseException:
                # A failed insert may have landed; caller cancellation waits for this release.
                await finish_cleanup(release_wave(wave), name="leases.insert_wave.release")
                raise
        for lease in wave:
            lease._renewed = sent
            lease.wave = wave
        return wave

    async def sweep(self) -> int:
        """Nothing beyond `DEAD_KEYS`; the tables swept."""
        return 0


class _Rows:
    """The same calls on rows of `loom.leases` (Postgres mode): each refuses a name
    Postgres cannot store before its statement (`_storable`)."""

    def lease(
        self,
        name: str,
        *,
        ttl_s: float,
        holder: str | None = None,
        may_take_over: Callable[[str], Awaitable[bool]] | None = None,
        expect_free: bool = False,  # a row take reads nothing first
    ) -> Lease:
        return RowLease(name, ttl_s=ttl_s, holder=holder, may_take_over=may_take_over)

    async def any_held(self, names: list[str]) -> Any:
        _storable(names)
        return await pg.fetchrow(ROW_ANY_HELD, names)

    async def held(self, names: Sequence[str]) -> list[Any]:
        _storable(names)
        return list(await pg.fetch(ROW_HELD, list(names)))

    async def live_holder(self, name: str) -> str | None:
        _storable([name])
        holder = await pg.fetchval(ROW_HOLDER, name)
        return None if holder is None else str(holder)

    async def holder_row(self, name: str) -> Any:
        _storable([name])
        return await pg.fetchrow(ROW_STATE, name)

    async def release_as(self, name: str, holder: str) -> None:
        _storable([name])
        await pg.execute(ROW_RELEASE_AS, name, holder)

    async def insert_wave(
        self, names: Sequence[str], ttl_s: float, holder: str
    ) -> list[Lease] | None:
        """`_Keys.insert_wave` on rows: one transaction inserts every name or none, each
        row with a token of its own and the wave's one nonce."""
        nonce = uuid.uuid4()
        wave: list[Lease] = [RowLease(n, ttl_s=ttl_s, holder=holder, nonce=nonce) for n in names]
        with _store_call(names[0]):
            try:
                sent = time.monotonic()
                for lease in wave:
                    lease._sent = True
                try:
                    tokens = await _row_wave_tokens(names, holder, nonce, ttl_s)
                except _WaveHeld:  # rolled back: nothing of the wave landed
                    for lease in wave:
                        lease._sent = False
                    return None
            except BaseException:
                # A commit whose answer was lost may have landed; caller cancellation waits too.
                await finish_cleanup(release_wave(wave), name="leases.insert_wave.release")
                raise
        for lease in wave:
            lease.token = tokens[lease.name]
            lease._renewed = sent
            lease.wave = wave
        return wave

    async def sweep(self) -> int:
        """Delete the dead rows (`ROW_SWEEP`) in the current election term; the tables
        swept."""
        await pg.execute(ROW_SWEEP, *election_fence.fence_args())
        return 1


def _store(ch: Any) -> _Keys | _Rows:
    """Where this mode keeps leases: rows of `loom.leases` under Postgres, KeeperMap keys
    otherwise."""
    return _Rows() if pg.enabled() else _Keys(ch)


class _WaveHeld(Exception):
    """A name of a row wave was held: its transaction rolls back."""


async def _row_wave_tokens(
    names: Sequence[str], holder: str, nonce: uuid.UUID, ttl_s: float
) -> dict[str, int]:
    """Each name's token, or _WaveHeld when one was held. Sorted, two waves that share
    names insert them in one order, so neither waits on the other in a cycle."""
    async with pg.transaction() as conn:
        rows = await conn.fetch(ROW_TAKE_WAVE, sorted(names), holder, nonce, ttl_s)
        if len(rows) < len(names):
            raise _WaveHeld
    return {str(row["name"]): int(row["token"]) for row in rows}


async def release_wave(wave: list[Lease]) -> None:
    """Release the leases one holder took together, in one statement; never raises (an
    unreleased lease expires by its TTL). A lease left to expire is not deleted."""
    sent = [lease for lease in wave if lease._sent]
    if not sent:
        return
    for lease in sent:  # the wave's other releases, running beside this one, send nothing
        lease._sent = False
    try:
        await sent[0]._delete_wave([lease.name for lease in sent])
    except Exception as e:  # noqa: BLE001 — the leases expire by their TTL
        log.warning(
            "leases %s and %d more: release failed (%s); they expire by their TTL",
            log_value(sent[0].name),
            len(sent) - 1,
            log_value(e),
        )


@asynccontextmanager
async def cluster_lease(name: str, *, ttl_s: float, **options: Any) -> AsyncIterator[Lease]:
    """Hold `name` for the block, renewed (`options` as for `take`). LeaseBusy, naming
    the holder the last attempt read, when another holder keeps it past `wait_s`,
    LeaseUnavailable when the store cannot answer; once the lease is lost the block is
    cancelled and LeaseLost raised."""
    lease = await take(name, ttl_s=ttl_s, raise_busy=True, **options)
    # Never taken: with raise_busy, take raises LeaseBusy instead of answering None. The
    # check narrows the type; an overload pair on `take` would repeat its eleven keyword
    # parameters twice to save these two lines.
    if lease is None:
        raise LeaseBusy(name)
    async with lease.renewed():
        yield lease


@asynccontextmanager
async def cluster_leases(
    names: list[str], *, ttl_s: float, **options: Any
) -> AsyncIterator[list[Lease]]:
    """Hold every name of `names` for the block, as `cluster_lease` holds one. They are
    taken in sorted order, so of two holders that share names neither holds one the
    other waits for while it waits for one the other holds. When the block raises, each
    lease is left to expire (`Lease.let_expire`): a statement the block sent may still
    land, and no other holder may start before it has landed or stopped."""
    async with AsyncExitStack() as stack:
        held = [
            await stack.enter_async_context(cluster_lease(name, ttl_s=ttl_s, **options))
            for name in sorted(names)
        ]
        try:
            yield held
        except BaseException:
            for lease in held:
                lease.let_expire()
            raise


async def held_by(name: str, holder: str, *, ch: Any = None) -> bool:
    """Whether `holder` holds `name` now, on the store's clock: a third party's
    fence for work a holder hands off. LeaseUnavailable when the store cannot answer."""
    try:
        with _store_call(name):
            live = await _store(ch).live_holder(name)
    except LeaseUnavailable as e:
        # The driver's text can carry a statement or the server's address: logged only.
        cause = e.__cause__
        log.warning("lease %s: the holder read failed: %s: %s", name, type(cause).__name__, cause)
        raise
    return live == holder


async def has_live_holder(name: str, *, ch: Any = None) -> bool:
    """Whether some holder keeps `name` with a renewal that has not lapsed, on
    the store's clock. The driver's error goes to the caller, which logs it."""
    return await _store(ch).live_holder(name) is not None


@dataclass(frozen=True)
class HolderRow:
    """Who holds a name, as the store reads it: `stale` once it is past its TTL."""

    holder: str
    acquired_at: datetime
    stale: bool


async def holder_row(name: str, *, ch: Any = None) -> HolderRow | None:
    """The holder of `name`, live or stale, for a caller that holds no `Lease` of it;
    None when nobody holds it. The driver's error goes to the caller."""
    row = await _store(ch).holder_row(name)
    if row is None:
        return None
    return HolderRow(str(row["holder"]), as_aware_utc(row["acquired_at"]), bool(row["stale"]))


async def release_as(name: str, holder: str, *, ch: Any = None) -> None:
    """Delete `name` while `holder` holds it, for a caller that holds no `Lease` of it,
    so it matches by holder: its takes name a holder no other take uses. The driver's
    error goes to the caller."""
    await _store(ch).release_as(name, holder)


# Releases run under a shield, kept referenced until they finish.
_releases = TaskSet()


async def release_shielded(lease: Lease) -> None:
    """Release `lease` to its end even when the caller is cancelled, again and again
    (anyio repeats a cancellation): a release cut off would hold the name until its TTL."""
    await asyncio.shield(_releases.spawn(lease.release(), name=f"lease {lease.name} release"))


# The block a claim covers ends within this share of its TTL, each statement within
# `_STATEMENT_SHARE`: a claim is never renewed, so its work must end before another
# process may take it over.
_WORK_SHARE = 0.4
_STATEMENT_SHARE = 0.15


def work_left(lease: Lease, ttl_s: float) -> float:
    """Seconds left for the work under `lease` (`_WORK_SHARE` of its TTL), counted
    from when its winning attempt was sent."""
    return lease.renewed_at + ttl_s * _WORK_SHARE - time.monotonic()


def claim_ttl_s(work_s: float) -> float:
    """The TTL of a claim whose block needs `work_s` seconds (`_WORK_SHARE`)."""
    return work_s / _WORK_SHARE


def statement_bound(ttl_s: float) -> float:
    """Each statement's bound under a claim of `ttl_s` (`_STATEMENT_SHARE`)."""
    return max(1.0, ttl_s * _STATEMENT_SHARE)


class ClaimExpired(LeaseUnavailable):
    """The work under a claim did not finish well inside its TTL: it was cut off."""


@asynccontextmanager
async def holding(
    name: str,
    *,
    ttl_s: float,
    wait_s: float = 0.0,
    ch: Any = None,
    settle_writes: bool = False,
) -> AsyncIterator[bool]:
    """Claim `name` for the block, waiting up to `wait_s`: yields True when this
    caller has it, False when another holder keeps it. LeaseUnavailable when the
    store cannot answer, ClaimExpired when a held block runs past `_WORK_SHARE` of
    the TTL.

    With `settle_writes`, every INSERT must end before the claim's server-side TTL, and
    an unanswered fenced write keeps the key until safe expiry: a client cancellation or
    lost reply cannot release it early, so the next holder cannot scrub raw history
    before an older send has ended.
    """
    lease = await take(name, ttl_s=ttl_s, wait_s=wait_s, ch=ch)
    async with _claimed(lease, name, ttl_s=ttl_s, settle_writes=settle_writes) as mine:
        yield mine


@asynccontextmanager
async def keeper_holding(
    name: str, *, ttl_s: float, wait_s: float = 0.0, ch: Any = None
) -> AsyncIterator[bool]:
    """`holding` on the KeeperMap key in both modes, for the claim on the storage
    authority's first-boot record (`server.core.pg_profile.require_authority`), which a
    ClickHouse-only replica and a Postgres one contend for alike."""
    lease = await _attempts(
        _Keys(ch).lease(name, ttl_s=ttl_s),
        wait_s=wait_s,
        poll_s=_POLL_S,
        poll_max_s=_POLL_MAX_S,
        renew=False,
        raise_busy=False,
        on_wait=None,
        jitter=False,
    )
    async with _claimed(lease, name, ttl_s=ttl_s, settle_writes=False) as mine:
        yield mine


@asynccontextmanager
async def _claimed(
    lease: Lease | None, name: str, *, ttl_s: float, settle_writes: bool
) -> AsyncIterator[bool]:
    """The block of a claim on `name`: False when the take found it held (`lease` is
    None), else True for the block `_claim_block` bounds."""
    if lease is None:
        yield False
        return
    async with _claim_block([lease], name, ttl_s=ttl_s, settle_writes=settle_writes):
        yield True


@asynccontextmanager
async def holding_all(
    names: Sequence[str],
    *,
    ttl_s: float,
    wait_s: float = 0.0,
    ch: Any = None,
    settle_writes: bool = False,
    poll_s: float = 0.1,
    poll_max_s: float = 2.0,
    jitter: bool = False,
    wave_max: int = 100,
) -> AsyncIterator[bool]:
    """`holding` for several names: every name (sorted, each once) is held for the
    block, or none is and the block sees False. The names are taken in sorted order in
    waves of `wave_max`, each wave in one strict insert (`take_free`); a wave another
    holder keeps is tried again with growing, optionally jittered pauses until
    `wait_s`, and a wave with a stale key (or whose insert raced) is taken key by key in
    order, which takes a stale key over. Waves already held stay held while a later one
    waits: every taker goes in the same order, so no two wait on each other.
    LeaseUnavailable when the store cannot answer; the block is bounded as `holding`'s."""
    ordered = sorted(set(names))
    if not ordered:
        yield True
        return
    waiting = _Waiting(time.monotonic() + wait_s, poll_s, poll_max_s, jitter)
    held: list[Lease] = []
    try:
        for start in range(0, len(ordered), wave_max):
            got = await _take_wave(ordered[start : start + wave_max], ttl_s, ch, waiting)
            if got is None:  # busy past the wait
                break
            held += got
    except BaseException:
        await finish_cleanup(_release_held(held), name="leases.holding_all.release")
        raise
    if len(held) < len(ordered):
        await _release_held(held)
        yield False
        return
    async with _claim_block(held, ordered[0], ttl_s=ttl_s, settle_writes=settle_writes):
        yield True


@dataclass(frozen=True)
class _Waiting:
    """How long the takes of one claim of several names wait, and their pauses."""

    until: float
    poll_s: float
    poll_max_s: float
    jitter: bool

    def left(self) -> float:
        return max(0.0, self.until - time.monotonic())

    async def take(self, name: str, ttl_s: float, ch: Any) -> Lease | None:
        return await take(
            name,
            ttl_s=ttl_s,
            wait_s=self.left(),
            ch=ch,
            poll_s=self.poll_s,
            poll_max_s=self.poll_max_s,
            jitter=self.jitter,
        )


async def _take_wave(
    wave: list[str], ttl_s: float, ch: Any, waiting: _Waiting
) -> list[Lease] | None:
    """The leases on `wave`, or None when another holder keeps one past the wait."""
    if len(wave) == 1:
        lease = await waiting.take(wave[0], ttl_s, ch)
        return None if lease is None else [lease]
    pause = waiting.poll_s
    while True:
        try:
            together = await take_free(wave, ttl_s=ttl_s, ch=ch)
        except LeaseBusy:
            pass
        else:
            if together is not None:
                return together
            return await _take_one_by_one(wave, ttl_s, ch, waiting)
        if waiting.left() <= 0:
            return None
        await asyncio.sleep(_pause(min(pause, waiting.left()), waiting.jitter))
        pause = min(pause * 1.5, waiting.poll_max_s)


async def _take_one_by_one(
    wave: list[str], ttl_s: float, ch: Any, waiting: _Waiting
) -> list[Lease] | None:
    """The leases on `wave` taken in order, for a wave with a stale key (taken over) or
    whose insert raced; None, with the taken ones released, when one stays busy."""
    taken: list[Lease] = []
    try:
        for name in wave:
            lease = await waiting.take(name, ttl_s, ch)
            if lease is None:
                await _release_held(taken)
                return None
            taken.append(lease)
    except BaseException:
        await finish_cleanup(_release_held(taken), name="leases.take_one_by_one.release")
        raise
    return taken


async def _release_held(held: list[Lease]) -> None:
    """Release every lease of `held`: a wave's first release sends the delete for all of
    it (`Lease.release`), and the others find nothing sent."""
    await asyncio.gather(*(release_shielded(lease) for lease in held))


@asynccontextmanager
async def _claim_block(
    held: list[Lease], name: str, *, ttl_s: float, settle_writes: bool
) -> AsyncIterator[None]:
    """The block one claim covers, for one lease or several taken for it: it ends
    `_WORK_SHARE` of the TTL after the earliest winning attempt was sent (with
    `settle_writes`, early enough that every insert ends before the TTL), each statement
    within `_STATEMENT_SHARE`; ClaimExpired past that, LeaseUnavailable when a send is
    unanswered at the end, whose keys are then left to expire. Releases every lease, to
    its end even when cancelled."""
    from server.core import rmt_carry
    from server.core.ch import statement_timeout

    # From when the earliest winning attempt was sent, not when its reply came: a reply
    # held up past the TTL must not open the block beside the claim's next holder.
    end = time.monotonic() + min(work_left(lease, ttl_s) for lease in held)
    if settle_writes:
        renewed = min(lease.renewed_at for lease in held)
        with statement_timeout(statement_bound(ttl_s)):
            end = min(end, renewed + ttl_s - rmt_carry.send_bound_s())
    pending: set[str] = set()
    try:
        left = end - time.monotonic()
        if left <= 0:
            raise TimeoutError
        async with asyncio.timeout(left):
            with statement_timeout(statement_bound(ttl_s)):
                if settle_writes:
                    with rmt_carry.claim_writes(end) as pending:
                        yield
                    if pending:
                        raise LeaseUnavailable("claim has unanswered writes", operation=name)
                else:
                    yield
    except TimeoutError as e:
        raise ClaimExpired(
            f"the work under claim {name} did not finish in time", operation=name
        ) from e
    finally:
        if pending:
            for lease in held:
                lease.let_expire()
        await _release_held(held)


# -- Refusal fences: a gate and stripes per scope ------------------------------------
#
# A scope's refusal fence is a gate and a set of stripes (`SlotGroup`). A deletion holds
# the gate and every stripe of each scope it covers (`take_ordered`); a write holds one
# stripe of each scope it is in. So a deletion and a write of one scope always share a
# key, and a strict insert lets only one of them hold it.


async def _held(store: _Keys | _Rows, names: Sequence[str]) -> dict[str, Held]:
    """The held names among `names`, each in its state, read with `LOCK_HELD` or
    `ROW_HELD`. LeaseUnavailable when the store cannot answer."""
    held: dict[str, Held] = {}
    with _store_call(names[0]):
        rows = await store.held(names)
    for row in rows:
        stale = bool(row["stale"])
        # Idle past its holder's block deadline (its own TTL's) and the margin: no live
        # holder works under it any more. A stale name never reads so.
        block_s = float(row["ttl_s"]) * _WORK_SHARE + _EXPIRING_MARGIN_S
        expiring = not stale and float(row["idle_ms"]) / 1000 > block_s
        left_s = max(0.0, float(row["left_ms"]) / 1000)
        held[str(row["name"])] = Held(stale=stale, expiring=expiring, left_s=left_s)
    return held


async def take_one_of_each(
    groups: Sequence[SlotGroup],
    *,
    ttl_s: float,
    fixed: Sequence[str] = (),
    ch: Any = None,
    defer_to_gates: bool = True,
) -> list[Lease] | None:
    """Every name of `fixed` and one stripe of each group, taken by one holder: the free
    ones (a random free stripe of each group) in one strict insert, then each stale one
    (a stale fixed name, or a stale stripe of a group with none free) taken over key by
    key. Gated when `defer_to_gates` and a group's gate is held live; LeaseBusy when a
    fixed name is held and not stale, or every stripe of a group is; None only when the
    insert or a takeover raced another holder (the caller takes again after a pause).
    Never waits and never renews; releasing one lease of the insert releases them all.
    LeaseUnavailable when the store cannot answer."""
    store = _store(ch)
    gates = [group.gate for group in groups] if defer_to_gates else []
    stripes = [stripe for group in groups for stripe in group.slots]
    held = await _held(store, [*fixed, *gates, *stripes])
    for name in fixed:
        if name in held and not held[name].stale:
            raise LeaseBusy(name)
    for gate in gates:
        if gate in held and held[gate].live:
            raise Gated(gate)
    free = [name for name in fixed if name not in held]
    stale = [name for name in fixed if name in held]  # held and stale, by the loop above
    for group in groups:
        if unheld := [stripe for stripe in group.slots if stripe not in held]:
            free.append(random.choice(unheld))  # at random, so takers rarely pick alike
        elif old := [stripe for stripe in group.slots if held[stripe].stale]:
            stale.append(random.choice(old))
        else:
            raise LeaseBusy(group.slots[0])
    wave = await store.insert_wave(free, ttl_s, default_holder()) if free else []
    if wave is None:
        return None
    # A copy: the insert's leases share `wave` as the names their one release deletes, and
    # a key taken over below has a holder of its own and is released alone.
    taken = list(wave)
    try:
        for name in stale:  # rare: a key a dead or uncertain holder left past its TTL
            lease = await take(name, ttl_s=ttl_s, ch=ch)  # no wait: one attempt
            if lease is None:  # another holder took it over first
                await _release_held(taken)
                return None
            taken.append(lease)
    except BaseException:
        await finish_cleanup(_release_held(taken), name="leases.take_one_of_each.release")
        raise
    return taken


async def take_ordered(
    steps: Sequence[str | SlotGroup],
    *,
    ttl_s: float,
    wait_s: float,
    ch: Any = None,
    wave_max: int = 16,
    poll_s: float = 0.05,
    poll_max_s: float = 1.0,
    restarts: list[tuple[str, str, float]] | None = None,
    waited_for: list[str] | None = None,
) -> list[Lease]:
    """Every name of `steps`, and one free stripe of each SlotGroup step, taken in the
    order given and held while a later one is waited for: takers that list shared names
    in one global order never wait on each other in a cycle.

    Consecutive names are read `wave_max` at a time and the free run before the first
    held one is inserted at once; a held name is waited for alone, with growing,
    jittered pauses (from `poll_s` up to `poll_max_s`), and a stale one is taken over at
    once. A SlotGroup step takes any free stripe of its group without deferring to its
    gate, and waits while all are held.

    A pass ends once the earliest held lease has used half its work time
    (`_WORK_SHARE`), so the caller's block keeps the other half: the take releases
    everything and, while `wait_s` has time left, starts again. A held name left to
    expire (idle past its block deadline, not yet stale) makes the take release
    everything; when it expires within the wait, the take sleeps until then and starts
    again, otherwise it raises LeaseLeftToExpire. LeaseBusy when `wait_s` ends;
    ValueError when `wait_s <= 0` (a take that may not wait cannot take a name it meets
    held, and no deletion runs without a wait); LeaseUnavailable when the store cannot
    answer. Before any raise, every lease taken is released. Each restart is appended to
    `restarts` when given, as (cause, name, seconds slept before the next pass): cause
    "left_to_expire" or "cap", the name that caused it. Each pause for a held name (a
    group's first stripe while every stripe is held), and each sleep until a name left to
    expire expires, appends that name to `waited_for` when given."""
    if wait_s <= 0:
        raise ValueError("an ordered take needs a positive wait_s")
    until = time.monotonic() + wait_s
    while True:
        one_pass = _OrderedPass(ttl_s, until, ch, poll_s, poll_max_s, waited_for)
        try:
            return await one_pass.run(steps, wave_max)
        except LeaseLeftToExpire as e:  # the pass released everything it held
            if time.monotonic() + e.until_s + _EXPIRY_RETRY_S >= until:
                raise
            nap = e.until_s + random.uniform(0.1, _EXPIRY_RETRY_S)
            if restarts is not None:
                restarts.append(("left_to_expire", e.name, nap))
            if waited_for is not None:
                waited_for.append(e.name)
            await asyncio.sleep(nap)
        except _Capped as e:  # released everything, and the wait has time left
            if restarts is not None:
                restarts.append(("cap", e.name, 0.0))


class _OrderedPass:
    """One pass of `take_ordered`: the leases it holds, taken by one holder."""

    def __init__(
        self,
        ttl_s: float,
        until: float,
        ch: Any,
        poll_s: float,
        poll_max_s: float,
        waited_for: list[str] | None,
    ) -> None:
        self.ttl_s = ttl_s
        self.until = until  # when the whole take's wait ends (monotonic)
        self.ch = ch
        self.store = _store(ch)
        self.poll_s = poll_s
        self.poll_max_s = poll_max_s
        self.waited_for = waited_for  # the take's caller's list: each name paused for
        self.holder = default_holder()
        self.held: list[Lease] = []

    async def run(self, steps: Sequence[str | SlotGroup], wave_max: int) -> list[Lease]:
        try:
            i = 0
            while i < len(steps):
                step = steps[i]
                if time.monotonic() >= self.end():
                    raise self.stop(step.slots[0] if isinstance(step, SlotGroup) else step)
                if isinstance(step, SlotGroup):
                    self.held += await self._one_stripe(step)
                    i += 1
                    continue
                wave: list[str] = []
                for later in steps[i : i + wave_max]:
                    if not isinstance(later, str):
                        break
                    wave.append(later)
                held = await _held(self.store, wave)
                free_run = next((k for k, name in enumerate(wave) if name in held), len(wave))
                if free_run:  # the free run before the first held name, in one insert
                    got = await self.store.insert_wave(wave[:free_run], self.ttl_s, self.holder)
                    if got is None:
                        # Raced: a name was taken since the read. Waiting for the first
                        # one alone either takes it or pauses, so the pass cannot spin.
                        free_run = 0
                    else:
                        self.held += got
                        i += free_run
                if free_run < len(wave):  # the first held name, waited for alone
                    self.held.append(await self._wait_for(wave[free_run]))
                    i += 1
            return self.held
        except BaseException:
            await finish_cleanup(_release_held(self.held), name="leases.take_ordered.release")
            raise

    def end(self) -> float:
        """When the pass stops waiting (monotonic): when the take's wait ends, and no
        later than when the earliest lease it holds, the first it took, has used half its
        work time (`work_left`), so the caller's block keeps the other half."""
        if not self.held:
            return self.until
        return min(self.until, self.held[0].renewed_at + self.ttl_s * _WORK_SHARE / 2)

    def stop(self, name: str) -> LeaseBusy:
        """What ends a pass at its end: LeaseBusy once the take's wait ran out, `_Capped`
        when only the cap ended it."""
        return LeaseBusy(name) if time.monotonic() >= self.until else _Capped(name)

    async def _pause(self, seconds: float, name: str) -> None:
        """A jittered pause of up to `seconds`, cut at the pass's end, where the next
        pause stops the pass."""
        now, end = time.monotonic(), self.end()
        if now >= end:
            raise self.stop(name)
        if self.waited_for is not None:
            self.waited_for.append(name)
        await asyncio.sleep(min(_pause(seconds, jitter=True), end - now))

    async def _wait_for(self, name: str) -> Lease:
        """`name` alone: taken when it reads free, taken over when stale, and polled with
        growing pauses while another holder keeps it live. LeaseLeftToExpire when it
        reads left to expire."""
        pause = self.poll_s
        while True:
            state = (await _held(self.store, [name])).get(name)
            if state is not None and state.expiring:
                raise LeaseLeftToExpire(name, until_s=state.left_s)
            if state is None or state.stale:
                # One attempt: an insert of a free name, or a takeover of a stale one.
                # None when another holder won.
                lease = await take(
                    name,
                    ttl_s=self.ttl_s,
                    ch=self.ch,
                    holder=self.holder,
                    expect_free=state is None,
                )
                if lease is not None:
                    return lease
            await self._pause(pause, name)
            pause = min(pause * 1.5, self.poll_max_s)

    async def _one_stripe(self, group: SlotGroup) -> list[Lease]:
        """Any free stripe of `group`, not deferring to its gate: a deletion holding its
        own gates would otherwise wait on another deletion's in a cycle. Polled with
        growing pauses while every stripe is held."""
        pause = self.poll_s
        while True:
            try:
                got = await take_one_of_each(
                    [group], ttl_s=self.ttl_s, ch=self.ch, defer_to_gates=False
                )
            except LeaseBusy:  # every stripe held, none stale
                got = None
            if got is not None:
                return got
            await self._pause(pause, group.slots[0])
            pause = min(pause * 1.5, self.poll_max_s)


# KeeperMap keys their writer deletes, unless it died first: per table, the delete of
# the dead ones.
DEAD_KEYS = {
    "_migration_lock": (
        f"ALTER TABLE {LOCK_TABLE} DELETE "
        f"WHERE (renewed_at + toIntervalSecond(ttl_s)) < now64(3) - toIntervalHour(1) {_STRICT}"
    ),
    # Slot keys of projections that died; a namespace's write key stays (it is raised
    # by UPDATE alone once a process has seen it).
    "graph_projections": (
        "ALTER TABLE loom.graph_projections DELETE "
        f"WHERE finished = 0 AND started_at < now64(3) - toIntervalDay(1) {_STRICT}"
    ),
}


async def sweep_dead_keys(ch: Any = None) -> int:
    """Delete the dead keys of every KeeperMap table in `DEAD_KEYS`, and in Postgres mode
    the dead lease rows (`ROW_SWEEP`); the number of tables swept. A key written meanwhile
    fails the delete ("Bad version"): the next sweep retries."""
    client = _client(ch)
    for sql in DEAD_KEYS.values():
        await client.execute(sql)
    return len(DEAD_KEYS) + await _store(client).sweep()


__all__ = [
    "LOCK_TABLE",
    "Gated",
    "Held",
    "HolderRow",
    "Lease",
    "LeaseBusy",
    "LeaseLeftToExpire",
    "LeaseLost",
    "LeaseUnavailable",
    "PostgresLeaseUnavailable",
    "RowLease",
    "SlotGroup",
    "any_live",
    "cluster_lease",
    "default_holder",
    "forget_rows_after_restore",
    "has_live_holder",
    "held_by",
    "holder_row",
    "holding",
    "holding_all",
    "keeper_holding",
    "key_exists",
    "lost_race",
    "release_as",
    "sweep_dead_keys",
    "take",
    "take_one_of_each",
    "take_ordered",
]
