"""The one Postgres client, for the Postgres storage profile.

`LOOM_STORAGE_AUTHORITY=postgres` makes Postgres the authority for live memory:
every statement goes through this module's pool, opened at boot (`open_pool`),
or on first use in a process that has no boot (a CLI command), and closed at
shutdown. Each connection pins `synchronous_commit = on` and a statement timeout, so no
request holds a connection past its budget. A commit is acknowledged only as durably as
the server's standby configuration allows (`server.core.pg_profile` checks that at
boot): the statement timeout does not cover its standby wait, which ends at the
standbys' flush or at the client's command timeout, a cancel that leaves the commit on
the primary alone and raises. `transaction` reports it `outcome_unknown`; a single
statement outside one reports it as not committed, so it writes only what a failover
may lose: a lease, a claim, a counter.

A failure to reach Postgres answers 503 POSTGRES_UNAVAILABLE: with the authority
down, writes and authoritative reads fail closed, never fall back to ClickHouse.
"""

from __future__ import annotations

import asyncio
import contextvars
import functools
import json
import logging
import os
import re
import time
import weakref
from asyncio import sleep
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator, Mapping, Sequence
from contextlib import AbstractAsyncContextManager, asynccontextmanager, contextmanager, suppress
from typing import Any, Literal
from uuid import UUID

from server.core import (
    provider_process,
    request_work,
    retirement,
    tenant_pool,
    write_deadline,
    write_stamps,
)
from server.core.error_summary import error_summary
from server.core.errors import LoomServerError, OverloadedError
from server.core.tenant_pool import TenantPool, no_reserve
from server.settings import settings

log = logging.getLogger(__name__)

_pools: weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, Any] = weakref.WeakKeyDictionary()
_opening: weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, asyncio.Lock] = (
    weakref.WeakKeyDictionary()
)
_closing: weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, asyncio.Task[Any]] = (
    weakref.WeakKeyDictionary()
)
_state_pid = os.getpid()


def _check_process() -> None:
    global _state_pid
    if _state_pid != os.getpid():
        if (
            _pools
            or any(lock.locked() for lock in _opening.values())
            or _closing
            or any(_idle_locks_by_loop.values())
        ):
            raise retirement.ProcessStopping("Inherited Postgres ownership cannot be reused")
        _state_pid = os.getpid()


def _check_unsealed(gate: retirement.RetirementGate) -> None:
    if gate.pg_sealed:
        raise retirement.ProcessStopping("Postgres application opening is permanently closed")


@contextmanager
def _opening_scope() -> Iterator[retirement.RetirementGate]:
    _check_process()
    gate = retirement.get_gate()
    _check_unsealed(gate)
    gate.active += 1
    try:
        yield gate
    finally:
        gate.active -= 1


def authority_state_present() -> bool:
    """Cached or unfinished authority ownership, never evidence of remote absence: an idle
    lock session (`lock_session`) counts too."""
    _check_process()
    return bool(
        _pools
        or any(lock.locked() for lock in _opening.values())
        or _closing
        or any(_idle_locks_by_loop.values())
    )


class PostgresUnavailableError(LoomServerError):
    """503 — Postgres, the memory authority, could not answer. Retry after
    `retry_after_s`. `outcome_unknown`: a commit was sent and its answer was
    lost, so the write may have landed; retry with the same idempotency key."""

    code = "POSTGRES_UNAVAILABLE"
    status_code = 503

    def __init__(self, message: str = "", *, outcome_unknown: bool = False) -> None:
        super().__init__(message, outcome_unknown=outcome_unknown, retry_after_s=1)


class PostgresRefusedError(LoomServerError):
    """500 — Postgres refused a statement with a data or constraint error. It names the
    SQLSTATE and the constraint, table or column, never the row or argument the driver's
    text quotes ("Failing row contains ..."), and fails the same way on a retry."""

    code = "POSTGRES_REFUSED"
    status_code = 500

    def __init__(self, e: BaseException) -> None:
        self.sqlstate: str | None = getattr(e, "sqlstate", None) or None
        # For a caller that answers a broken unique key by which key it is.
        self.constraint: str = getattr(e, "constraint_name", None) or ""
        named = [
            f"{part} {value}"
            for part in ("constraint", "table", "column")
            if (value := getattr(e, f"{part}_name", None))
        ]
        super().__init__(
            f"Postgres refused the statement: {type(e).__name__} {self.sqlstate or ''}".rstrip()
            + "".join(f", {n}" for n in named)
        )


class PgPoolBusyError(OverloadedError):
    """503 OVERLOADED: every pooled Postgres connection of this process stayed in use for
    as long as the task may wait (`acquire_wait_s`)."""


class PgSessionBusyError(OverloadedError):
    """503 OVERLOADED: every dedicated Postgres session of its class in this process
    stayed open for as long as the task may wait (`acquire_wait_s`)."""


# not a setting: the connections a web process opens beside pg_pool_max_size for the pool's
# tenant reserve (`server.core.tenant_pool`), two since one request holds two at once
RESERVED_CONNECTIONS = 2
# not a setting: the pooled connection a server process opens beside pg_pool_max_size for
# its mirror latch proofs (`latch_proof_place`), which take it in turn: a pool full of
# requests never refuses the proof that admits them
LATCH_PROOF_CONNECTIONS = 1


def _reserved_now() -> int:
    """The pool's reserved connections in force: none while LOOM_TENANT_POOL_RESERVE is 0,
    and none in the workers child or a command, where no request runs."""
    return RESERVED_CONNECTIONS if tenant_pool.reserve_fraction() > 0 else 0


def _pool_size() -> int:
    """The pool's places: pg_pool_max_size, and the reserved ones beside it."""
    return settings.pg_pool_max_size + _reserved_now()


# Per event loop, as the pools are: the pool's places, one per connection it may open, and
# each session class's. The pool's are keyed by the request's org and keep the reserved
# connections for light orgs (a floor of two); the session classes keep no reserve, so
# theirs count no key.
_pool_places_by_loop: weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, TenantPool] = (
    weakref.WeakKeyDictionary()
)
_class_places_by_loop: weakref.WeakKeyDictionary[
    asyncio.AbstractEventLoop, dict[str, TenantPool]
] = weakref.WeakKeyDictionary()
# Per event loop, the lock sessions kept idle for the next source write (`lock_session`),
# oldest first; each keeps the short place it opened on.
_idle_locks_by_loop: weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, list[_IdleLock]] = (
    weakref.WeakKeyDictionary()
)
# Per event loop, the places of the mirror latch proofs (`latch_proof_place`), and whether
# the running task holds one: its pooled connection then takes no request place.
_latch_proof_places_by_loop: weakref.WeakKeyDictionary[
    asyncio.AbstractEventLoop, asyncio.Semaphore
] = weakref.WeakKeyDictionary()
_on_latch_proof_place: contextvars.ContextVar[bool] = contextvars.ContextVar(
    "loom_pg_latch_proof_place", default=False
)
# The latch proofs holding their place now, over every loop (`pool_reading`).
_latch_proofs_in_use = 0
# Refusals by kind (pool, short, long, proof) since the process started.
_overloaded: dict[str, int] = {"pool": 0, "short": 0, "long": 0, "proof": 0}

# True in the task that answers a request (`answer_request`): its waits for a pooled
# connection or a dedicated session end at `pg_acquire_wait_ms`. Work that outlives the
# response runs in a context `leave_request` cleared.
_answering: contextvars.ContextVar[bool] = contextvars.ContextVar(
    "loom_pg_answering", default=False
)


class _Reservation:
    """A saga's long session place (`reserve_long`), which its steps open in turn. The
    place is given back once the saga lets go of it and no step's session is open."""

    def __init__(self, places: TenantPool) -> None:
        self.places = places
        self.held = True
        self.open = False

    def let_go(self) -> None:
        self.held = False
        if not self.open:
            self.places.give()

    def session_closed(self) -> None:
        self.open = False
        if not self.held:
            self.places.give()


_reserved: contextvars.ContextVar[_Reservation | None] = contextvars.ContextVar(
    "loom_pg_reserved", default=None
)


def answer_request() -> None:
    """Mark the current context as the one answering a request."""
    _answering.set(True)


def leave_request(ctx: contextvars.Context) -> contextvars.Context:
    """`ctx` for a task that outlives its request: background waits, no reservation."""
    ctx.run(_answering.set, False)
    ctx.run(_reserved.set, None)
    return ctx


@contextmanager
def background_waits() -> Iterator[None]:
    """The block waits as background work does, inside a request too: for writes a
    caller has already committed to (a repository's removal registers its erasure last)."""
    token = _answering.set(False)
    try:
        yield
    finally:
        _answering.reset(token)


def _holding_reservation() -> bool:
    reservation = _reserved.get()
    return reservation is not None and reservation.held


def acquire_wait_s() -> float:
    """How long the current task waits for a connection: `pg_acquire_wait_ms` in a
    request, the statement timeout in background work or a saga holding its session."""
    if _answering.get() and not _holding_reservation():
        return settings.pg_acquire_wait_ms / 1000
    return settings.pg_statement_timeout_ms / 1000


def _pool_places() -> TenantPool:
    loop = asyncio.get_running_loop()
    places = _pool_places_by_loop.get(loop)
    if places is None:
        places = _pool_places_by_loop[loop] = TenantPool(
            _pool_size, reserve=lambda _size: _reserved_now(), floor=2
        )
    return places


@asynccontextmanager
async def latch_proof_place() -> AsyncIterator[None]:
    """One of the `LATCH_PROOF_CONNECTIONS` places for a mirror latch proof
    (`server.knowledge.store.pg_mirror_latch`), held for the block and waited for as long
    as it takes: the caller bounds the wait. The block's one pooled connection counts
    against this place instead of a request place, so the pool always has it."""
    global _latch_proofs_in_use
    loop = asyncio.get_running_loop()
    places = _latch_proof_places_by_loop.get(loop)
    if places is None:
        places = _latch_proof_places_by_loop[loop] = asyncio.Semaphore(LATCH_PROOF_CONNECTIONS)
    async with places:
        _latch_proofs_in_use += 1
        token = _on_latch_proof_place.set(True)
        try:
            yield
        finally:
            _on_latch_proof_place.reset(token)
            _latch_proofs_in_use -= 1


def _class_caps() -> dict[str, int]:
    """The places of each class of dedicated sessions in a process."""
    return {
        "short": settings.pg_dedicated_max_sessions,
        "long": settings.pg_dedicated_long_max_sessions,
        "proof": 1,
    }


def _class_cap(session_class: str) -> int:
    return _class_caps()[session_class]


def _class_places(session_class: str) -> TenantPool:
    loop = asyncio.get_running_loop()
    classes = _class_places_by_loop.get(loop)
    if classes is None:
        classes = _class_places_by_loop[loop] = {
            name: TenantPool(functools.partial(_class_cap, name), reserve=no_reserve)
            for name in _class_caps()
        }
    return classes[session_class]


def pool_reading() -> dict[str, Any]:
    """This process's pooled connections (`in_use`, `idle`, `size`, `max`, `waiters`), its
    dedicated sessions by class (`dedicated`: each class's `in_use`, `max` and `idle_locks`,
    the idle lock sessions inside `in_use`, short only) and its refusals by kind
    (`overloaded_total`): a snapshot, no store touched. `latch_proof_in_use` and
    `latch_proof_max` report the latch proof connection on its own: `size` counts it,
    `in_use` and `max` do not."""
    pools = list(_pools.values())
    pooled = list(_pool_places_by_loop.values())
    classes = list(_class_places_by_loop.values())
    caps = _class_caps()
    idle_locks = sum(len(stack) for stack in _idle_locks_by_loop.values())
    return {
        "in_use": sum(p.in_use for p in pooled),
        "waiters": sum(p.waiters for p in pooled),
        "idle": sum(p.get_idle_size() for p in pools),
        "size": sum(p.get_size() for p in pools),
        "max": _pool_size(),
        "latch_proof_in_use": _latch_proofs_in_use,
        "latch_proof_max": LATCH_PROOF_CONNECTIONS if tenant_pool.serving() else 0,
        "dedicated": {
            name: {
                "in_use": sum(c[name].in_use for c in classes),
                "max": cap,
                "idle_locks": idle_locks if name == "short" else 0,
            }
            for name, cap in caps.items()
        },
        "overloaded_total": dict(_overloaded),
    }


def enabled() -> bool:
    """Whether Postgres holds live memory: every mode decision reads this, so a test
    that patches it reaches them all (tests/unit/test_mode_reads.py)."""
    return settings.storage_authority == "postgres"


def authority() -> Literal["clickhouse", "postgres"]:
    """The mode's name, for code that shows or compares it; decided by `enabled()`."""
    return "postgres" if enabled() else "clickhouse"


def unstorable(val: Any) -> bool:
    """Whether `val` holds text Postgres cannot store: a NUL character, or a lone
    surrogate (UTF-8 has no encoding for it)."""
    if isinstance(val, str):
        if "\x00" in val:
            return True
        try:
            val.encode("utf-8")
        except UnicodeEncodeError:
            return True
        return False
    if isinstance(val, (list, tuple)):
        return any(unstorable(v) for v in val)
    if isinstance(val, dict):
        return any(unstorable(k) or unstorable(v) for k, v in val.items())
    return False


async def init_connection(conn: Any) -> None:
    for typ in ("json", "jsonb"):
        await conn.set_type_codec(typ, encoder=json.dumps, decoder=json.loads, schema="pg_catalog")


async def open_pool() -> None:
    """Open this event loop's pool against LOOM_PG_DSN, and one connection of it. Raises
    when Postgres does not answer: a process configured for the Postgres authority does
    not serve without it."""
    pool = await _pool_for_loop()
    async with _acquire(pool):
        pass


class AuthorityMismatch(RuntimeError):
    """This replica's configuration contradicts the deployment's recorded authority."""


# (deployment id, epoch) from ClickHouse's record: a CLI process's first connection,
# pooled or dedicated, checks that loom.authority holds the same
# (`pg_profile.check_configured`).
_expected: tuple[str, int] | None = None


def expect_deployment(deployment: tuple[str, int] | None) -> None:
    """(deployment id, epoch) the next connection opened must find in `loom.authority`."""
    global _expected
    _expected = deployment


def same_deployment(held: Mapping[str, Any], recorded: Mapping[str, Any]) -> None:
    """Refuse when Postgres's record (`held`) and ClickHouse's name other deployments."""
    if (str(held["deployment_id"]), int(held["epoch"])) != (
        str(recorded["deployment_id"]),
        int(recorded["epoch"]),
    ):
        raise AuthorityMismatch(
            f"Postgres records deployment {held['deployment_id']} epoch {held['epoch']}, "
            f"ClickHouse deployment {recorded['deployment_id']} epoch {recorded['epoch']}: "
            "LOOM_PG_DSN and the ClickHouse settings name different deployments"
        )


async def verify_deployment() -> None:
    """Run the deployment check now when one is armed: for a command that writes to
    ClickHouse before its first Postgres statement."""
    if _expected is not None:
        try:
            pool = await _pool_for_loop()
            # Opening a pool runs the check and disarms it; one already open is checked here.
            if _expected is not None:
                async with _acquire(pool) as conn:
                    await _check_deployment(conn)
        except Exception as e:
            _raise_if_unavailable(e)
            raise


NO_DSN = "LOOM_STORAGE_AUTHORITY=postgres needs LOOM_PG_DSN"


def _require_dsn() -> None:
    if not settings.pg_dsn:
        raise RuntimeError(NO_DSN)


async def _check_deployment(conn: Any) -> None:
    global _expected
    if _expected is None:
        return
    import asyncpg

    try:
        held = await conn.fetchrow("SELECT epoch, deployment_id FROM loom.authority")
    except asyncpg.exceptions.UndefinedTableError:
        held = None  # not migrated: it records no authority
    if held is None:
        raise AuthorityMismatch("LOOM_PG_DSN names a database that records no authority")
    deployment_id, epoch = _expected
    same_deployment(held, {"deployment_id": deployment_id, "epoch": epoch})
    _expected = None  # one DSN per process: checked once


async def _pool_connect(*args: Any, **kwargs: Any) -> Any:
    """Pool maintenance owns opening and codecs until the connection is usable."""
    import asyncpg

    with _opening_scope() as gate:
        conn = await asyncpg.connect(*args, **kwargs)
        try:
            await init_connection(conn)
            conn.add_query_logger(_note_statement)
            _check_unsealed(gate)
            return conn
        except BaseException:
            with suppress(BaseException):
                _terminate(conn)
            raise


def _note_statement(record: Any) -> None:
    """Count a pooled statement in the bag of the request that ran it. asyncpg calls this
    soon after the statement, in a copy of the caller's context; the release that follows
    yields to the loop first, so the count is complete once the connection is back."""
    request_work.note_pg_statement(record.elapsed * 1000)


async def _pool_for_loop() -> Any:
    """Construct and publish a pool only while this process can open application work."""
    import asyncpg

    with _opening_scope() as gate:
        loop = asyncio.get_running_loop()
        pool = _pools.get(loop)
        if pool is not None:
            return pool
        _require_dsn()
        lock = _opening.setdefault(loop, asyncio.Lock())
        async with lock:
            _check_unsealed(gate)
            if loop not in _pools:
                pool = await asyncpg.create_pool(
                    settings.pg_dsn,
                    min_size=settings.pg_pool_min_size,
                    # A server process can open the 2 reserved connections, which its
                    # places use only while LOOM_TENANT_POOL_RESERVE is above 0, and one
                    # for its latch proofs (`latch_proof_place`), which only a server
                    # process runs.
                    max_size=settings.pg_pool_max_size
                    + (
                        RESERVED_CONNECTIONS + LATCH_PROOF_CONNECTIONS
                        if tenant_pool.serving()
                        else 0
                    ),
                    connect=_pool_connect,
                    server_settings={
                        **_session_settings(settings.pg_statement_timeout_ms),
                        **marker_settings(),
                    },
                    command_timeout=settings.pg_statement_timeout_ms / 1000 + 1,
                    reset=_keep_session,
                )
                try:
                    _check_unsealed(gate)
                    if _expected is not None:
                        async with _acquire(pool) as conn:
                            await _check_deployment(conn)
                    _check_unsealed(gate)
                except BaseException:
                    with suppress(BaseException):
                        pool.terminate()
                    raise
                _pools[loop] = pool
            return _pools[loop]


async def _keep_session(conn: Any) -> None:
    """Release resets nothing beyond the driver's rollback of an open transaction: Loom's
    statements leave no pooled session state past it
    (tests/unit/test_pg_pooled_session_state.py)."""


@asynccontextmanager
async def _acquire(pool: Any) -> AsyncIterator[Any]:
    """A pooled connection. The wait for a free one is bounded by `acquire_wait_s` and
    answers PgPoolBusyError; opening one (connect, codecs) by the statement timeout, and
    its failure is an outage. A task that holds a `latch_proof_place` takes no request
    place."""
    _check_process()
    on_latch_proof = _on_latch_proof_place.get()
    places = _pool_places()
    key = tenant_pool.current_key()
    started = time.monotonic()
    if not on_latch_proof and not await places.enter(acquire_wait_s(), key):
        # A wait that got no connection counts too: it is what an exhausted pool costs.
        request_work.note_pg_wait((time.monotonic() - started) * 1000)
        _overloaded["pool"] += 1
        raise PgPoolBusyError("every pooled Postgres connection of this process is in use")
    # The proof's place is its holder's to give back.
    give: Callable[[], None] = (
        (lambda: None) if on_latch_proof else functools.partial(places.give, key)
    )
    conn = None
    try:
        with _opening_scope() as gate:
            try:
                conn = await pool.acquire(timeout=settings.pg_statement_timeout_ms / 1000)
            except Exception as error:
                _raise_if_unavailable(error)
                raise
            finally:
                request_work.note_pg_wait((time.monotonic() - started) * 1000)
            try:
                _check_unsealed(gate)
            except BaseException:
                with suppress(BaseException):
                    _terminate(conn)
                with suppress(BaseException):
                    await _release(pool, conn, give)  # gives the place back
                raise
    except BaseException:
        if conn is None:
            give()
        raise
    try:
        yield conn
    finally:
        await _release(pool, conn, give)


# Postgres ends a session whose client vanished within about a minute, idle or
# mid-statement, so a dead process's sessions free their connections and locks.
DEAD_CLIENT_CHECKS = {
    "tcp_keepalives_idle": "30",
    "tcp_keepalives_interval": "10",
    "tcp_keepalives_count": "3",
    "client_connection_check_interval": "10s",
}


def _session_settings(statement_timeout_ms: int) -> dict[str, str]:
    """The startup parameters of every Loom session, pooled or not."""
    return {
        "application_name": provider_process.participant_tag(provider_process.process_identity()),
        "synchronous_commit": "on",
        "default_transaction_isolation": "read committed",
        "statement_timeout": str(statement_timeout_ms),
        "idle_in_transaction_session_timeout": idle_timeout_ms(),
        # Loom's statements are index lookups that run in milliseconds. One that binds a
        # few hundred tuples is estimated past `jit_above_cost`, and compiling it would
        # take longer than running it, on every execution.
        "jit": "off",
        **DEAD_CLIENT_CHECKS,
    }


def idle_timeout_ms() -> str:
    """How long the server keeps a transaction a client left idle (a cancelled request, a
    stalled process) before it ends it and releases its locks."""
    return str(settings.pg_statement_timeout_ms * 2)


def idle_across_ch_read_ms() -> int:
    """`idle_across_ch_ms` for one ClickHouse read."""
    return idle_across_ch_ms(reads=1)


def idle_across_ch_ms(*, reads: int = 0, writes: int = 0) -> int:
    """How long a transaction may sit idle while `reads` ClickHouse reads and `writes`
    inserts run one after another: every attempt the client makes of each
    (`ch_replica_bound_retries` more after the first, each up to its class's timeout) and
    10 s for its reconnects, never below the pool's own limit; 0 (none) when a class they
    use is unbounded. A process that stops mid-transaction then releases its locks within
    that time."""
    from server.core.ch import class_timeout_s

    attempts = 1 + settings.ch_replica_bound_retries
    total_s = 0.0
    for cls, calls in (("read", reads), ("write", writes)):
        if not calls:
            continue
        timeout_s = class_timeout_s(cls)
        if timeout_s <= 0:
            return 0
        total_s += calls * (timeout_s * attempts + 10)
    return max(int(idle_timeout_ms()), int(total_s * 1000))


def _pool_close_task() -> tuple[Any, asyncio.Task[Any]] | None:
    _check_process()
    loop = asyncio.get_running_loop()
    if (
        any(owner is not loop for owner in (*_pools, *_closing))
        or any(owner is not loop and lock.locked() for owner, lock in _opening.items())
        or any(owner is not loop and stack for owner, stack in _idle_locks_by_loop.items())
    ):
        raise retirement.ProcessStopping("Another event loop still owns Postgres state")
    pool = _pools.get(loop)
    if pool is None:
        return None
    task = _closing.get(loop)
    if task is None:
        gate = retirement.get_gate()
        gate.active += 1

        def ended() -> None:
            gate.active -= 1

        task = _closing[loop] = _guarded(pool.close(), ended)
    return pool, task


def _forget_pool() -> None:
    _drop_idle_locks()
    loop = asyncio.get_running_loop()
    _pools.pop(loop, None)
    _pool_places_by_loop.pop(loop, None)
    _closing.pop(loop, None)
    _opening.pop(loop, None)


async def close_pool() -> None:
    """Reversible close; retain an unfinished or failed close for its next owner. This
    loop's idle lock sessions end first, on a loop with no pool too."""
    _check_process()
    _drop_idle_locks()
    owned = _pool_close_task()
    if owned is not None:
        pool, task = owned
        try:
            result = await asyncio.shield(task)
            if isinstance(result, (SystemExit, KeyboardInterrupt)):
                raise result
        except BaseException:
            if task.done() and not retirement.get_gate().pg_sealed:
                with suppress(BaseException):
                    pool.terminate()
                _forget_pool()
            raise
        else:
            if not retirement.get_gate().pg_sealed:
                _forget_pool()


async def close_pool_until(*, end: float) -> bool:
    """The terminal owner keeps one close child through its actual completion. This loop's
    idle lock sessions end first, on a loop with no pool too."""
    _check_process()
    _drop_idle_locks()
    owned = _pool_close_task()
    if owned is None:
        return True
    pool, task = owned
    if task.done() and task.cancelled():
        return True
    try:
        await _wait_owned(task, end=end, abort=pool.terminate)
    except (SystemExit, KeyboardInterrupt, asyncio.CancelledError):
        raise
    except Exception:  # noqa: BLE001 — only a fresh remote census can resolve a failed close.
        return task.done()
    return True


def finish_retirement() -> None:
    """Positive remote absence resolved the retained, completed local pool owner."""
    _forget_pool()


# Errors a retry may clear, by SQLSTATE: a cancelled statement (its timeout, a lock it
# waited for too long), a deadlock, a serialization failure, a lock not available, a
# read-only node (a connection left on a demoted primary).
_RETRYABLE_SQLSTATES = frozenset({"57014", "40P01", "40001", "55P03", "25006"})
# The server short of a resource, which a retry may find again: disk full, out of memory,
# too many connections, a system error, an I/O error. Not a configuration limit or a
# missing file, which fail the same way every time.
_RESOURCE_SQLSTATES = frozenset({"53100", "53200", "53300", "58000", "58030"})
_TRANSIENT_SQLSTATES = _RETRYABLE_SQLSTATES | _RESOURCE_SQLSTATES


def is_outage(e: BaseException) -> bool:
    """A lost or refused connection, a retryable SQLSTATE, or a server in recovery (a
    demoted primary, `_in_recovery`). Not an InterfaceError: a bad argument or a misuse of
    the connection fails the same way on a retry."""
    import asyncpg

    sqlstate = getattr(e, "sqlstate", None)
    if sqlstate in _TRANSIENT_SQLSTATES or _in_recovery(e):
        return True
    if isinstance(e, asyncpg.exceptions.ProtocolViolationError):
        return False  # 08P01: a retry repeats a protocol violation
    return isinstance(
        e,
        (
            OSError,  # TimeoutError and the connection errors included
            asyncpg.exceptions.PostgresConnectionError,  # SQLSTATE class 08
            asyncpg.exceptions.CannotConnectNowError,
            asyncpg.exceptions.AdminShutdownError,
            asyncpg.exceptions.CrashShutdownError,
            # An unexpected driver state (a protocol caught mid-switch by a connection the
            # server ended, a stale schema cache): never a caller's misuse, which is an
            # InterfaceError.
            asyncpg.exceptions.InternalClientError,
            # A result type a later migration changed under a prepared statement: the
            # retry prepares it again.
            asyncpg.exceptions.InvalidCachedStatementError,
        ),
    )


def _raise_if_unavailable(
    e: Exception, *, outcome_unknown: bool = False, lost: bool = False
) -> None:
    """503 TENANCY_REFUSED for a refusal by a cell's org triggers or its `loom.tenancy`
    guard (SQLSTATE LT001); 503 POSTGRES_UNAVAILABLE for an error a retry may clear, or any
    error once the connection was `lost` (the driver's error then depends on when it
    noticed); a data or constraint error, whose text quotes the row or the argument, as
    PostgresRefusedError; otherwise the caller re-raises `e` as it is."""
    # The driver's own argument error lives in its private module: the public
    # `asyncpg.exceptions.DataError` is the server's SQLSTATE 22000.
    from asyncpg.exceptions._base import DataError as ClientDataError

    if isinstance(e, LoomServerError):
        return  # already the answer, a refusal raised in the block included
    _raise_if_tenancy_refused(e)
    if lost or is_outage(e):
        raise PostgresUnavailableError(
            "the commit's answer was lost" if outcome_unknown else "Postgres did not answer",
            outcome_unknown=outcome_unknown,
        ) from e
    if isinstance(e, ClientDataError) or (getattr(e, "sqlstate", None) or "").startswith(
        ("22", "23")
    ):
        raise PostgresRefusedError(e) from None


# The SQLSTATE of the org triggers and the `loom.tenancy` guard (migrations
# schemas/pg_migrations/011_tenancy_triggers.sql and 012_tenancy_guard.sql).
TENANCY_REFUSED_SQLSTATE = "LT001"


def _raise_if_tenancy_refused(e: BaseException) -> None:
    if getattr(e, "sqlstate", None) == TENANCY_REFUSED_SQLSTATE:
        from server.core.errors import TenancyRefusedError

        # The function's text names the refused row's org (for the `loom.tenancy` guard, the
        # org the call acts in) and nothing else a row carries: logged with its table, never
        # answered.
        log.warning(
            "Postgres refused a row of loom.%s from an unmarked session: %s",
            getattr(e, "table_name", None) or "?",
            getattr(e, "message", None) or type(e).__name__,
        )
        raise TenancyRefusedError(
            "this cell's Postgres refused a write from a session without the tenancy "
            "marker; see loom doctor, or run with LOOM_CELL set"
        ) from None


# The setting that marks a session as one that ran the tenancy check: the WHEN of the org
# triggers and the `loom.tenancy` guard skips such a session (`server.core.cell_triggers`;
# its name never changes, rolling-upgrades rule 47).
TENANCY_MARKER = "loom.tenancy_checked"


def marker_settings() -> dict[str, str]:
    """The startup parameter that marks a session of a process with LOOM_CELL set as one
    that ran the tenancy check: it survives the cell refresh's RESET ALL. A process with
    LOOM_CELL unset sends none."""
    return {TENANCY_MARKER: "on"} if settings.cell else {}


# not a setting: a bound on returning a connection to the pool, not on a request
_RELEASE_TIMEOUT_S = 1.0


@asynccontextmanager
async def connection() -> AsyncIterator[Any]:
    """One pooled connection for the block; an unreachable server is 503."""
    try:
        pool = await _pool_for_loop()
    except Exception as e:
        _raise_if_unavailable(e)
        raise
    async with _acquire(pool) as conn:
        try:
            yield conn
        except BaseException as e:
            # A failover: no idle lock session from before it is reused either.
            if _read_only(e):
                _terminate(conn)
                _drop_idle_locks()
                await pool.expire_connections()
            elif _connection_lost(e):
                _terminate(conn)
                _drop_idle_locks()
            raise


def _lost(conn: Any) -> bool:
    """Whether the server or the network ended `conn`: closed, or detached from the
    pool by the driver, which makes any call on it raise an InterfaceError."""
    import asyncpg

    try:
        return bool(conn.is_closed())
    except asyncpg.InterfaceError:
        return True


def raise_if_unavailable_on(conn: Any, e: Exception, *, committing: bool = False) -> None:
    """`transaction`'s answer for `e`, raised in a transaction the caller runs itself on
    `conn` (a dedicated session's): 503 POSTGRES_UNAVAILABLE for an error a retry may
    clear or a lost connection, `outcome_unknown` when `committing`; otherwise the
    caller re-raises `e`."""
    _raise_if_unavailable(e, lost=_lost(conn), outcome_unknown=committing)


def _terminate(conn: Any) -> None:
    """Close a pooled connection now. One whose connection was lost is already detached
    from the pool, and a call on it would replace the block's error."""
    import asyncpg

    with suppress(asyncpg.InterfaceError):
        conn.terminate()


def retrieve_task(task: asyncio.Task[Any]) -> None:
    if not task.cancelled():
        task.exception()


def _guarded(
    work: Awaitable[Any], ended: Callable[[], None] | None = None
) -> asyncio.Task[SystemExit | KeyboardInterrupt | None]:
    """`work`, a close or a release, in a task of its own that returns SystemExit or
    KeyboardInterrupt instead of raising it out of the event loop; `ended` runs once the
    task is done, however it ended."""

    async def run() -> SystemExit | KeyboardInterrupt | None:
        try:
            await work
        except (SystemExit, KeyboardInterrupt) as error:
            return error
        return None

    def done(task: asyncio.Task[Any]) -> None:
        if ended is not None:
            ended()
        retrieve_task(task)

    task = asyncio.create_task(run())
    task.add_done_callback(done)
    return task


async def _finish(work: Awaitable[Any], ended: Callable[[], None]) -> None:
    """Run `work` to its end even when the caller is cancelled, then `ended`; raise its
    SystemExit or KeyboardInterrupt here."""
    failure = await asyncio.shield(_guarded(work, ended))
    if failure is not None:
        raise failure


async def _wait_owned(task: asyncio.Task[Any], *, end: float, abort: Callable[[], None]) -> Any:
    interrupted: asyncio.CancelledError | None = None
    try:
        while not task.done():
            remaining = end - time.monotonic()
            if remaining <= 0:
                raise TimeoutError("Postgres owned cleanup deadline expired")
            try:
                await asyncio.wait({task}, timeout=remaining)
            except asyncio.CancelledError as error:
                interrupted = interrupted or error
        result = task.result()
        if isinstance(result, (SystemExit, KeyboardInterrupt)):
            raise result
    except BaseException:
        try:
            abort()
        except BaseException:  # noqa: BLE001 — abort preserves the first cleanup failure.
            pass
        if not task.done():
            task.cancel()
        task.add_done_callback(retrieve_task)
        if interrupted is not None:
            raise interrupted from None
        raise
    if interrupted is not None:
        raise interrupted
    return result


async def close_owned(conn: Any, *, end: float) -> None:
    """Bound public close; local abort is not proof the backend released its locks."""
    if end <= time.monotonic():
        with suppress(BaseException):
            _terminate(conn)
        raise TimeoutError("Postgres owned-session cleanup deadline expired")
    closing = _guarded(conn.close(timeout=max(0, end - time.monotonic())))
    await _wait_owned(closing, end=end, abort=lambda: _terminate(conn))


async def _release(pool: Any, conn: Any, give: Callable[[], None]) -> None:
    """Back to the pool within a bound (a statement in flight is cancelled and an open
    transaction rolled back, or asyncpg closes the connection), never changing the block's
    outcome; the place is given back (`give`) once the release ends, after a cancel too."""
    await _finish(_return(pool, conn), give)


async def _return(pool: Any, conn: Any) -> None:
    import asyncpg

    # InternalClientError: the pool starts its holder's release a loop turn after it checked
    # that the connection is still checked out, and a session the server ended in between
    # is already back with the pool, which refuses the second release.
    try:
        await pool.release(conn, timeout=_RELEASE_TIMEOUT_S)
    except (
        OSError,
        asyncpg.PostgresError,
        asyncpg.InterfaceError,
        asyncpg.exceptions.InternalClientError,
    ) as e:
        log.warning("Postgres connection not released cleanly (%s); closed", error_summary(e))


def _read_only(e: BaseException) -> bool:
    """A statement refused by a server in recovery (a demoted primary): a write's 25006,
    or a durable read's logical message, which cannot take an xid there (XX000)."""
    return any(_in_recovery(x) for x in (e, e.__cause__) if x is not None)


def _in_recovery(e: BaseException) -> bool:
    sqlstate = getattr(e, "sqlstate", None)
    return sqlstate == "25006" or (
        sqlstate == "XX000" and "cannot assign TransactionIds during recovery" in str(e)
    )


def _connection_lost(e: BaseException) -> bool:
    """The connection itself is gone (not a timeout: a timed-out statement's cancel is
    still to be sent on it)."""
    import asyncpg

    for err in (e, e.__cause__):
        if isinstance(err, asyncpg.exceptions.ConnectionDoesNotExistError):
            return True
        if isinstance(err, OSError) and not isinstance(err, TimeoutError):
            return True
    return False


def may_have_committed(e: BaseException) -> bool:
    """Whether a write that ended in `e` may have committed: its commit's answer was lost,
    or the task was cancelled from its COMMIT on, before the caller heard the commit's
    answer (`mark_commit_in_flight`). A task cancelled inside a `transaction` block was
    rolled back."""
    if isinstance(e, asyncio.CancelledError):
        return bool(getattr(e, "commit_in_flight", False))
    return isinstance(e, PostgresUnavailableError) and bool(e.extra.get("outcome_unknown"))


async def connect_dedicated(
    *,
    statement_timeout_ms: int = 0,
    marked: bool = True,
    bind: Callable[[Any], bool] | None = None,
) -> Any:
    """Initialize a session; an explicit owner binds before initialization can wait.

    A successful synchronous bind transfers cleanup, including when it returns False
    to refuse initialization. A bind that raises leaves cleanup with this connector.
    Opening it, the deployment check and its codecs are bounded by the statement
    timeout together; past it the session is an outage.
    """
    import asyncpg

    with _opening_scope() as gate:
        _require_dsn()
        conn = None
        owned = False
        try:
            async with asyncio.timeout(settings.pg_statement_timeout_ms / 1000):
                conn = await asyncpg.connect(
                    settings.pg_dsn,
                    command_timeout=None,
                    server_settings={
                        **_session_settings(statement_timeout_ms),
                        **(marker_settings() if marked else {}),
                    },
                )
                if bind is not None:
                    usable = bind(conn)
                    owned = True
                    if not usable:
                        raise retirement.ProcessStopping("Postgres connection owner is closed")
                _check_unsealed(gate)
                await _check_deployment(conn)
                await init_connection(conn)
                _check_unsealed(gate)
                return conn
        except BaseException as error:
            if conn is not None and not owned:
                with suppress(BaseException):
                    _terminate(conn)
            if isinstance(error, Exception):
                _raise_if_unavailable(error)
            raise


async def retirement_settled(
    participant: UUID, recorded: Mapping[str, Any], *, legacy: bool, end: float
) -> bool:
    """Only fixed metadata may connect beyond the terminal application seal. The proof
    takes this process's one proof place first, so its callers run one after another; a
    wait past `end` proves nothing."""
    import asyncpg

    _check_process()
    _require_dsn()
    conn = None
    proof = _class_places("proof")
    if not await proof.enter(max(0.0, end - time.monotonic())):
        _overloaded["proof"] += 1
        return False

    def remaining() -> float:
        value = end - time.monotonic()
        if value <= 0:
            raise TimeoutError("Postgres retirement proof deadline expired")
        return value

    async def verify() -> bool | SystemExit | KeyboardInterrupt:
        nonlocal conn
        try:
            budget = remaining()
            conn = await asyncpg.connect(
                settings.pg_dsn,
                timeout=budget,
                command_timeout=budget,
                server_settings=_session_settings(
                    min(settings.pg_statement_timeout_ms, max(1, int(budget * 1000)))
                ),
            )
            try:
                held = await conn.fetchrow(
                    "SELECT authority, deployment_id, epoch, pg_is_in_recovery() AS in_recovery "
                    "FROM loom.authority",
                    timeout=remaining(),
                )
                if (
                    held is None
                    or held.get("authority") != "postgres"
                    or str(held.get("deployment_id")) != str(recorded["deployment_id"])
                    or type(held.get("epoch")) is not int
                    or held["epoch"] != recorded["epoch"]
                    or type(held.get("in_recovery")) is not bool
                    or held["in_recovery"]
                ):
                    return False
                count = await conn.fetchval(
                    "SELECT count(*) FROM pg_stat_activity WHERE pid <> pg_backend_pid() "
                    "AND (application_name = $1 OR ($2::boolean AND application_name = 'loom'))",
                    provider_process.participant_tag(participant),
                    legacy,
                    timeout=remaining(),
                )
                return type(count) is int and count == 0
            finally:
                await close_owned(conn, end=end)
        except (SystemExit, KeyboardInterrupt) as error:
            return error

    task = asyncio.create_task(verify())
    task.add_done_callback(lambda _: proof.give())
    try:
        return (
            await _wait_owned(
                task, end=end, abort=lambda: _terminate(conn) if conn is not None else None
            )
            is True
        )
    except (SystemExit, KeyboardInterrupt, asyncio.CancelledError):
        raise
    except Exception:  # noqa: BLE001 — inaccessible or unclosed evidence cannot certify absence.
        return False


def dedicated(
    *,
    statement_timeout_ms: int = 0,
    marked: bool = True,
    session_class: Literal["short", "long"] = "short",
) -> AbstractAsyncContextManager[Any]:
    """A connection of its own, outside the pool, with no client timeout and no server
    statement timeout unless `statement_timeout_ms` asks for one: for work that runs as
    long as it takes (migrations, an erasure's deletes), and for a session the pool must
    not hold (a recount's advisory lock; a source write's is on `lock_session`).
    A CLI process's first one checks the deployment (`expect_deployment`).
    `statement_timeout_ms` bounds its statements as a startup value (a RESET ALL keeps
    it); `marked` False leaves the tenancy marker out (`loom doctor` reads a session
    without it). It opens on a place of `session_class`, or on the saga's `reserve_long`
    place (PgSessionBusyError past `acquire_wait_s`)."""
    return _session(
        statement_timeout_ms=statement_timeout_ms,
        marked=marked,
        session_class=session_class,
        timeout_s=acquire_wait_s(),
    )


def migration_session() -> AbstractAsyncContextManager[Any]:
    """A booting process's session for its migrations, its copy of the regression suites
    (`server/knowledge/app/suites_boot.py`) and its carry of the instance transfers
    (`server/identity/app/transfers_boot.py`): a `long` place it waits for however long
    it takes, since a booting process serves nothing yet and holds no other long place."""
    return _session(statement_timeout_ms=0, marked=True, session_class="long", timeout_s=None)


@asynccontextmanager
async def _session(
    *,
    statement_timeout_ms: int,
    marked: bool,
    session_class: Literal["short", "long"],
    timeout_s: float | None,
) -> AsyncIterator[Any]:
    """A dedicated session on a place of `session_class`, waited for `timeout_s` seconds
    at most (None: however long it takes), or on the task's reservation."""
    reservation = _reserved.get() if session_class == "long" else None
    if reservation is not None and reservation.held:
        if reservation.open:
            raise RuntimeError("a saga's steps open one Postgres session at a time")
        reservation.open = True
        give_back: Callable[[], None] = reservation.session_closed
    else:
        places = _class_places(session_class)
        if session_class == "short":
            _make_room(places)
        if not await places.enter(timeout_s):
            _overloaded[session_class] += 1
            raise PgSessionBusyError(
                f"every {session_class} Postgres session of this process is open"
            )
        give_back = places.give
    try:
        conn = await connect_dedicated(statement_timeout_ms=statement_timeout_ms, marked=marked)
    except BaseException:
        give_back()
        raise
    try:
        try:
            yield conn
        except Exception as e:
            # The block's errors pass through as they are, but for the org triggers'
            # refusal, which every caller sees as the same 503 TENANCY_REFUSED.
            _raise_if_tenancy_refused(e)
            raise
    finally:
        # The place is given back once the session is gone, after a cancel too.
        await _finish(_close(conn), give_back)


async def _close(conn: Any) -> None:
    """Bounded as `_return` is; a close that fails never replaces the block's outcome."""
    import asyncpg

    try:
        await conn.close(timeout=_RELEASE_TIMEOUT_S)
    except (OSError, asyncpg.PostgresError, asyncpg.InterfaceError) as e:
        log.warning("Postgres connection not closed cleanly (%s); aborted", error_summary(e))


# not a setting: an idle lock session lives as long as an idle pooled connection does
_LOCK_IDLE_LIFETIME_S = 300.0
# not a setting: one round trip on a live backend, so it trips only on a dead reused session
_LOCK_FIRST_STATEMENT_TIMEOUT_S = 1.0


class LockSession:
    """A session for a source write's advisory lock (`lock_session`). `first_timeout_s`
    bounds its first statement. The caller sets `dirty` while its own lock statements run: a
    session cut off in them may hold a lock, so its release terminates it."""

    def __init__(self, conn: Any, *, reused: bool) -> None:
        self.conn = conn
        self.reused = reused
        self.first_timeout_s = (
            _LOCK_FIRST_STATEMENT_TIMEOUT_S if reused else settings.pg_statement_timeout_ms / 1000
        )
        self.dirty = False
        self.stacked = False

    def stale(self, e: BaseException) -> bool:
        """Whether `e`, raised by a reused session's first statement, says the session is
        gone. A timeout counts: a failover can leave an idle socket with no reset."""
        return self.reused and (isinstance(e, TimeoutError) or _connection_lost(e))


class _IdleLock:
    """A lock session kept idle on its short place, until a take, its lifetime, the server
    ending it, a task that needs its place or a failover signal (`_drop_idle`)."""

    def __init__(self, conn: Any, places: TenantPool, stack: list[_IdleLock]) -> None:
        self.conn, self.places, self.stack = conn, places, stack
        self.timer: asyncio.TimerHandle | None = None

    def ended(self, _conn: Any) -> None:
        _drop_idle(self, end=True)


def _drop_idle(entry: _IdleLock, *, end: bool) -> None:
    """Take `entry` off its idle stack if it is still there; with `end`, terminate its
    session and give its place back. An idle session holds no lock (its release unlocked it
    first), so it needs no graceful close and no wait."""
    if entry not in entry.stack:
        return
    entry.stack.remove(entry)
    if entry.timer is not None:
        entry.timer.cancel()
    entry.conn.remove_termination_listener(entry.ended)
    if end:
        _terminate(entry.conn)
        entry.places.give()


def _drop_idle_locks() -> None:
    """End every idle lock session of this loop: on a failover signal, and when the loop's
    Postgres state is closed or forgotten."""
    for entry in list(_idle_locks_by_loop.get(asyncio.get_running_loop(), ())):
        _drop_idle(entry, end=True)


def _make_room(places: TenantPool) -> None:
    """End the oldest idle lock session when every short place is taken, so a task that
    needs one never waits behind a session doing nothing."""
    stack = _idle_locks_by_loop.get(asyncio.get_running_loop())
    if stack and places.full():
        _drop_idle(stack[0], end=True)


def _take_idle() -> _IdleLock | None:
    """The idle lock session this loop used last, off the stack; one the server ended is
    dropped on the way, since its termination listener runs only on a later loop turn."""
    stack = _idle_locks_by_loop.get(asyncio.get_running_loop(), [])
    while stack:
        entry = stack[-1]
        lost = _lost(entry.conn)
        _drop_idle(entry, end=lost)
        if not lost:
            return entry
    return None


def _keep_idle(conn: Any, places: TenantPool) -> None:
    loop = asyncio.get_running_loop()
    stack = _idle_locks_by_loop.setdefault(loop, [])
    entry = _IdleLock(conn, places, stack)
    entry.timer = loop.call_later(
        _LOCK_IDLE_LIFETIME_S, functools.partial(_drop_idle, entry, end=True)
    )
    conn.add_termination_listener(entry.ended)
    stack.append(entry)


@asynccontextmanager
async def lock_session(*, fresh: bool = False) -> AsyncIterator[LockSession]:
    """A session outside the pool for a source write's advisory lock: the idle one this loop
    used last, or a new one on a short place, opened and refused as `dedicated` opens one.
    Its release, after a cancel too, ends every advisory lock on it with
    pg_advisory_unlock_all and keeps it idle on its place for the next write, for
    `_LOCK_IDLE_LIFETIME_S` at most. It closes the session instead when a task waits for a
    short place, and terminates it when it is `dirty` or the unlock fails. `fresh`, after a
    reused session went stale, ends every idle session too, as one from before the same
    failover, and opens a new one."""
    _check_process()
    _check_unsealed(retirement.get_gate())
    if fresh:
        _drop_idle_locks()
    entry = None if fresh else _take_idle()
    if entry is not None:
        session, places = LockSession(entry.conn, reused=True), entry.places
    else:
        places = _class_places("short")
        if not await places.enter(acquire_wait_s()):
            _overloaded["short"] += 1
            raise PgSessionBusyError("every short Postgres session of this process is open")
        try:
            conn = await connect_dedicated()
        except BaseException as e:
            places.give()
            if isinstance(e, Exception):
                _drop_idle_locks()  # a failed connect is a failover signal too
            raise
        session = LockSession(conn, reused=False)

    def ended() -> None:
        if not session.stacked:
            places.give()

    try:
        yield session
    finally:
        await _finish(_release_lock(session, places), ended)


async def _release_lock(session: LockSession, places: TenantPool) -> None:
    """Unlock, then keep the session idle, or close it when a task waits for its place. The
    unlock and the close are steps of one task, so a close never runs under the unlock; a
    session that may still hold a lock is terminated."""
    import asyncpg

    conn = session.conn
    if session.dirty or retirement.get_gate().pg_sealed:
        _terminate(conn)
        return
    try:
        await conn.execute("SELECT pg_advisory_unlock_all()", timeout=_RELEASE_TIMEOUT_S)
    except (
        OSError,
        asyncpg.PostgresError,
        asyncpg.InterfaceError,
        asyncpg.exceptions.InternalClientError,
    ) as e:
        log.warning("Postgres lock session not unlocked (%s); terminated", error_summary(e))
        _terminate(conn)
        return
    except BaseException:
        _terminate(conn)
        raise
    # Read again: retirement may have sealed the gate and dropped the stack under the unlock.
    if _lost(conn) or retirement.get_gate().pg_sealed or places.waiters:
        await _close(conn)
        return
    _keep_idle(conn, places)
    session.stacked = True


@asynccontextmanager
async def reserve_long() -> AsyncIterator[None]:
    """Hold one `long` place for the block, the one every long `dedicated` session of
    this task opens on (PgSessionBusyError past `acquire_wait_s`)."""
    places = _class_places("long")
    if not await places.enter(acquire_wait_s()):
        _overloaded["long"] += 1
        raise PgSessionBusyError("every long Postgres session of this process is open")
    reservation = _Reservation(places)
    token = _reserved.set(reservation)
    try:
        yield
    finally:
        _reserved.reset(token)
        reservation.let_go()


@asynccontextmanager
async def transaction() -> AsyncIterator[Any]:
    """A read-committed transaction on one connection. An error a retry may clear is
    503 POSTGRES_UNAVAILABLE: raised in the block, nothing was committed; raised by
    the commit (`outcome_unknown`), the commit may have landed. A cancel from the
    COMMIT on, the connection's release included, is marked `commit_in_flight`: the
    caller has not heard the commit's answer. Past the request's write deadline the
    block is rolled back instead of committed (`write_deadline`): its statements are not
    read, so a block that only deletes is refused too."""
    committing = False
    try:
        async with connection() as conn:
            tx = conn.transaction()
            try:
                await tx.start()
            except Exception as e:
                # Not rolled back here: the release rolls back a BEGIN whose answer was lost.
                _raise_if_unavailable(e)
                raise
            with write_stamps.collecting() as noted:
                try:
                    yield conn
                    # The last statement before the commit (`server.core.write_stamps`).
                    await write_stamps.raise_noted(conn, noted)
                    write_deadline.check("a Postgres commit")
                except BaseException as e:
                    lost = _lost(conn)
                    await _rollback(conn, tx)
                    if isinstance(e, Exception):
                        _raise_if_unavailable(e, lost=lost)
                    raise
            # The standby wait is outside the statement timeout (the module docstring).
            committing = True
            try:
                await tx.commit()
            except Exception as e:
                _raise_if_unavailable(e, outcome_unknown=True, lost=_lost(conn))
                raise
    except asyncio.CancelledError as e:
        if committing:
            mark_commit_in_flight(e)
        raise


# A transactional logical message: the commit that carries it writes WAL, so it waits
# for the synchronous standbys even when the transaction wrote nothing else.
DURABLE_MESSAGE = "SELECT pg_logical_emit_message(true, 'loom.durable', '')"


@asynccontextmanager
async def durable_transaction() -> AsyncIterator[Any]:
    """`transaction`, for a read of other sessions' commits whose rows go to ClickHouse:
    once it returns, every row the block read is on the synchronous standbys. A row is
    visible only after its own commit's standby wait ended (a cancelled wait leaves it on
    the primary alone), so it was committed before this transaction's commit, which
    writes a logical message and waits for the standbys. The read and the commit share
    one connection: a failover in between fails the commit, never another primary's. A
    cancelled wait raises (`outcome_unknown`): nothing read may be sent. A claim needs no
    message: an UPDATE that claimed rows wrote WAL, and one that claimed none has nothing
    to send."""
    async with transaction() as conn:
        yield conn
        await conn.execute(DURABLE_MESSAGE)


async def check_durable_message() -> None:
    """Write the logical message `durable_transaction` commits, in a transaction rolled
    back so nothing waits for a standby: raises for a role that may not."""
    async with rolled_back() as conn:
        await conn.execute(DURABLE_MESSAGE)


@asynccontextmanager
async def rolled_back() -> AsyncIterator[Any]:
    """A transaction always rolled back, for a read that wants only its locks' waits: a
    COMMIT of row locks would wait on the synchronous standby as a write's does."""
    async with connection() as conn:
        tx = conn.transaction()
        try:
            await tx.start()
        except Exception as e:
            # Not rolled back here: the release rolls back a BEGIN whose answer was lost.
            _raise_if_unavailable(e)
            raise
        try:
            yield conn
        except Exception as e:
            _raise_if_unavailable(e, lost=_lost(conn))
            raise
        finally:
            await _rollback(conn, tx)


def mark_commit_in_flight(e: asyncio.CancelledError) -> None:
    """Mark a cancel from a COMMIT on, before the caller heard its answer (in
    `transaction`, or while a writer read a lost commit back), for `may_have_committed`."""
    e.commit_in_flight = True  # type: ignore[attr-defined]


async def _rollback(conn: Any, tx: Any) -> None:
    """Roll back within `_RELEASE_TIMEOUT_S`, never hiding the error that ended the
    block: a statement still in flight is cancelled first, and one that does not finish
    in time leaves the connection to `_release`, which has a bound of its own."""
    if _lost(conn):
        return  # nothing to roll back; a detached one fails any call (`_terminate`)
    try:
        await asyncio.wait_for(tx.rollback(), _RELEASE_TIMEOUT_S)
    except Exception as e:  # noqa: BLE001 — the error that ended the block is raised
        log.warning("Postgres rollback failed (%s); the release rolls it back", error_summary(e))


# A statement that adds rows (an upsert included), which starts only before the request's
# write deadline (`write_deadline`), as a ClickHouse insert does. A delete or an update adds
# no row an erasure would miss, so it runs. Loom's SQL keywords are capitals.
_ADDS_ROWS = re.compile(r"\b(?:INSERT|MERGE)\b")


def _check_write(sql: str) -> None:
    # The clock first: the text is searched only once the deadline has passed.
    if write_deadline.passed() and _ADDS_ROWS.search(sql):
        raise write_deadline.refusal("a Postgres insert")


async def fetch(sql: str, *args: Any) -> list[Any]:
    _check_write(sql)
    async with connection() as conn:
        try:
            return list(await conn.fetch(sql, *args))
        except Exception as e:
            _raise_if_unavailable(e)
            raise


async def fetchrow(sql: str, *args: Any) -> Any:
    rows = await fetch(sql, *args)
    return rows[0] if rows else None


async def fetchval(sql: str, *args: Any) -> Any:
    row = await fetchrow(sql, *args)
    return row[0] if row else None


async def table_stats(tables: Sequence[str]) -> list[Any]:
    """Vacuum statistics of these `loom` tables: dead rows counted since the statistics
    last started, the row estimate vacuum and analyse leave (-1 before either ran), the
    seconds since the last vacuum (None with none on record) and the age of the table's
    oldest unfrozen transaction id."""
    return await fetch(
        "SELECT c.relname AS table, coalesce(s.n_dead_tup, 0) AS dead_tuples, c.reltuples, "
        "extract(epoch FROM now() - greatest(s.last_autovacuum, s.last_vacuum)) AS vacuum_age, "
        "age(c.relfrozenxid) AS xid_age "
        "FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
        "LEFT JOIN pg_stat_user_tables s ON s.relid = c.oid "
        "WHERE n.nspname = 'loom' AND c.relname = ANY($1::text[])",
        list(tables),
    )


# What holds back the data horizon vacuum of the current database's tables reads, in
# transaction ids, 0 for a kind that holds none: a session's snapshot or transaction
# (this database's, or a physical walsender's, which carries a standby's feedback), a
# replication slot's xmin, a prepared transaction. A lazy VACUUM (in
# pg_stat_progress_vacuum) and a logical walsender (in pg_stat_replication, with a
# database) show a backend_xmin that holds nothing back, so they are left out; the
# pids of both views are shown to every role, as backend_xmin is. A slot's
# catalog_xmin holds back the system catalogs only, so it is read on its own.
#
# In seconds, by the same holders: a session's open transaction from its `xact_start`, which
# reads NULL for another role's session unless this role has `pg_read_all_stats`; a prepared
# one from its prepare; and the oldest xmin a slot or a physical walsender holds behind this
# read's own snapshot, named with its holder for the reader to time.
_DATABASE_STATS = """
SELECT age(d.datfrozenxid) AS xid_age, mxid_age(d.datminmxid) AS mxid_age,
  coalesce((SELECT max(greatest(age(a.backend_xmin), age(a.backend_xid)))
    FROM pg_stat_activity a
    WHERE (a.datid = d.oid OR a.datid IS NULL) AND a.pid <> pg_backend_pid()
      AND a.pid NOT IN (SELECT v.pid FROM pg_stat_progress_vacuum v)
      AND NOT (a.datid IS NOT NULL AND a.pid IN (SELECT r.pid FROM pg_stat_replication r))
  ), 0) AS backend,
  coalesce((SELECT max(age(xmin)) FROM pg_replication_slots), 0) AS replication_slot,
  coalesce((SELECT max(age(transaction)) FROM pg_prepared_xacts
    WHERE database = current_database()), 0) AS prepared_xact,
  coalesce((SELECT max(age(catalog_xmin)) FROM pg_replication_slots), 0) AS catalog_xmin_age,
  coalesce((SELECT max(extract(epoch FROM now() - a.xact_start)) FROM pg_stat_activity a
    WHERE a.datid = d.oid AND a.pid <> pg_backend_pid()
      AND (a.backend_xmin IS NOT NULL OR a.backend_xid IS NOT NULL)
      AND a.pid NOT IN (SELECT v.pid FROM pg_stat_progress_vacuum v)
      AND a.pid NOT IN (SELECT r.pid FROM pg_stat_replication r)
  ), 0) AS backend_s,
  coalesce((SELECT max(extract(epoch FROM now() - prepared)) FROM pg_prepared_xacts
    WHERE database = current_database()), 0) AS prepared_xact_s,
  (SELECT ARRAY[h.x::text, h.holder] FROM (
      SELECT xmin AS x, 'replication_slot' AS holder FROM pg_replication_slots
      UNION ALL SELECT a.backend_xmin, 'backend' FROM pg_stat_activity a
        WHERE a.datid IS NULL AND a.pid IN (SELECT r.pid FROM pg_stat_replication r)) h
    WHERE age(h.x) > (SELECT age(backend_xmin) FROM pg_stat_activity
      WHERE pid = pg_backend_pid())
    ORDER BY age(h.x) DESC LIMIT 1) AS replication_xmin
FROM pg_database d WHERE d.datname = current_database()
"""


async def database_stats() -> Any:
    """The current database's transaction id and multixact ages (its oldest table sets
    both; Postgres stops taking writes near 2^31), and its xmin horizon by holder, in
    transaction ids and in seconds (`pg_sweep.read_stats` times a slot's or a standby's
    xmin)."""
    return await fetchrow(_DATABASE_STATS)


@asynccontextmanager
async def reset_transaction() -> AsyncIterator[Any]:
    """A `transaction` that starts with RESET ALL, so its reads see the session's settings
    as its startup values leave them: a SET is gone, and a pooler (which a cell must not
    have) cannot swap the server connection between the reset and the reads."""
    async with transaction() as conn:
        await conn.execute("RESET ALL")
        yield conn


async def fetchrow_reset(sql: str) -> Any:
    """`fetchrow` in a `reset_transaction`: three round trips more than `fetchrow`."""
    async with reset_transaction() as conn:
        return await conn.fetchrow(sql)


async def execute(sql: str, *args: Any) -> str:
    _check_write(sql)
    async with connection() as conn:
        try:
            return str(await conn.execute(sql, *args))
        except Exception as e:
            _raise_if_unavailable(e)
            raise


# Seconds a holder of a delivery `d` may still send: its lease, or the last moment one
# that no longer holds it may (`fenced_until`); negative once both have passed. A parked
# delivery has no lease of its own, and always a `fenced_until`.
LEASE_LEFT_S = (
    "extract(epoch FROM GREATEST(NULLIF(d.lease_until, 'infinity'), d.fenced_until) - now())"
)


def insert_bound_s() -> float:
    """How long after a lease's end an insert sent under it can still land, which an
    erasure or a redaction waits out (`rmt_carry.send_bound_s`)."""
    from server.core import rmt_carry

    return rmt_carry.send_bound_s()


async def wait_out(leases_left_s: list[float]) -> None:
    """Return once no holder of these delivery leases (seconds left on each) can still
    land an insert in ClickHouse: what an erasure or a redaction waits for before it
    cleans ClickHouse's copies."""
    if not leases_left_s:
        return
    wait = max(leases_left_s) + insert_bound_s()
    if wait > 0:
        log.info("waiting %.0f s for the publishers of removed deliveries to stop", wait)
        await asyncio.sleep(wait)


async def retry_lock_waits[T](what: str, attempt: Callable[[], Awaitable[T]]) -> T:
    """Await `attempt`, trying again after a lock wait past `lock_timeout`, five tries in
    all; the last one's error is raised."""
    import asyncpg

    attempts = 5
    for n in range(1, attempts):
        try:
            return await attempt()
        except asyncpg.exceptions.LockNotAvailableError:
            log.warning("%s waited too long for a lock; retrying", what)
            await sleep(n)
    return await attempt()


async def bound_lock_waits(conn: Any) -> None:
    """A lock this transaction waits for past `pg_commit_lock_timeout_ms` answers a
    retryable 503, so a long erasure, a forget or a slow commit does not hold every
    pooled connection it blocks."""
    await conn.execute(f"SET LOCAL lock_timeout = {int(settings.pg_commit_lock_timeout_ms)}")


# The advisory lock of an org's idempotency keys (`$1`, the org): a request claiming a key
# tries it shared, and an erasure's idempotency step fences the org's claims under it alone.
_IDEMPOTENCY_LOCK_KEY = "hashtextextended('loom.idempotency/' || $1::text, 0)"


async def try_claim_lock(conn: Any, org: str) -> bool:
    """The org's idempotency lock, shared, to the end of the transaction; False while an
    erasure's step holds or waits for it."""
    sql = f"SELECT pg_try_advisory_xact_lock_shared({_IDEMPOTENCY_LOCK_KEY})"
    return bool(await conn.fetchval(sql, org))


async def fence_lock(conn: Any, org: str) -> None:
    """The org's idempotency lock alone, to the end of the transaction: no claim is made
    while the step holding it fences the org's claims."""
    await conn.execute(f"SELECT pg_advisory_xact_lock({_IDEMPOTENCY_LOCK_KEY})", org)


# The advisory lock of a namespace's knowledge documents (`$1` the org, `$2` the
# namespace): a document commit holds it shared, and an erasure of the namespace's
# documents alone, so no commit lands between the erasure's read and its delete.
KNOWLEDGE_LOCK_KEY = "hashtextextended('loom.knowledge/' || $1::text || '/' || $2::text, 0)"

# The advisory lock of a namespace's source registry (`$1` the org, `$2` the namespace):
# a source write holds it for the length of `sources_lease`, and a live source frame
# holds it shared, so no source change commits while a frame is handed off.
SOURCES_LOCK_KEY = "hashtextextended('loom.sources/' || $1::text || '/' || $2::text, 0)"


async def lock_suites(
    conn: Any,
    org: str,
    namespaces: list[str],
    *,
    exclusive: bool,
    client_s: float | None = None,
) -> None:
    """The advisory lock of each of `namespaces`' regression suites, to the end of the
    transaction. A result or draft write and a page of the boot's copy hold it shared, so
    they do not wait for each other; a publish and an erasure hold it exclusive, so no
    write of the namespace commits beside them. One per distinct key, in ascending key
    order, so two holders of several never wait in a cycle."""
    fn = "pg_advisory_xact_lock" if exclusive else "pg_advisory_xact_lock_shared"
    keys = await conn.fetch(
        "SELECT DISTINCT hashtextextended('loom.suites/' || $1::text || '/' || n, 0) AS k "
        "FROM unnest($2::text[]) AS n ORDER BY k",
        org,
        namespaces,
        timeout=client_s,
    )
    for row in keys:
        await conn.execute(f"SELECT {fn}($1::bigint)", row["k"], timeout=client_s)


# The advisory lock of a policy scope (`k.org`, `k.scope`), one key per scope.
POLICY_LOCK_KEY = "hashtextextended('loom.policy/' || k.org || '/' || k.scope, 0)"


async def bump_policy(org: str, scope: str = "*") -> None:
    """Advance a policy generation (org '' for the deployment's): an admission that
    reached its verdict under the old policy starts over (`pg_memory.commit_versions`).
    Fails closed: the change answers 503 until the generation moves, and its retry
    moves it."""
    if not enabled():
        return
    async with transaction() as conn:
        # After every commit that holds the policy shared (`pg_memory.commit_versions`).
        await conn.execute(
            f"SELECT pg_advisory_xact_lock({POLICY_LOCK_KEY}) "
            "FROM (SELECT $1::text AS org, $2::text AS scope) AS k",
            org,
            scope,
        )
        await conn.execute(
            "INSERT INTO loom.scope_generations (org, scope, generation) VALUES ($1, $2, 1) "
            "ON CONFLICT (org, scope) "
            "DO UPDATE SET generation = loom.scope_generations.generation + 1",
            org,
            scope,
        )
