"""Async ClickHouse client wrapper.

One global async client per process, created at startup and reused.
Parameterized queries only. Every query is wrapped in a one-shot
reconnect-retry so a server-side idle-connection close (CH Cloud trims
idle connections) doesn't surface as a hard failure.
"""

from __future__ import annotations

import asyncio
import base64
import functools
import logging
import math
import re
import sys
import time
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator, Set
from contextlib import asynccontextmanager, contextmanager
from contextvars import Context, ContextVar, copy_context
from dataclasses import dataclass
from datetime import UTC, datetime
from types import FrameType
from typing import Any, cast

import clickhouse_connect
from clickhouse_connect.driver.asyncclient import AsyncClient
from clickhouse_connect.driver.binding import quote_identifier
from clickhouse_connect.driver.external import ExternalData

from server.core import diagnostics, request_work, scan_slots, write_deadline
from server.core.ch_class_settings import is_read_statement, traffic_class_settings
from server.core.ch_errors import (
    MEMORY_LIMIT_EXCEEDED_CODE,
    QUANTIZED_SETTING,
    TIMEOUT_EXCEEDED_CODE,
    TOO_MANY_BYTES_CODE,
    TOO_MANY_ROWS_CODE,
    UNKNOWN_DATABASE_CODE,
    UNKNOWN_TABLE_CODE,
    WIDTH_MISMATCH_CODE,
    error_code,
    error_line,
    is_replica_bound_error,
    is_shared_memory_limit,
    is_throw_if_refusal,
    is_transient_network_error,
    is_unknown_quantized_setting,
    strip_quantized_setting,
)
from server.core.ch_names import NamedClient, qualify, split_table
from server.core.ch_params import encodes
from server.core.ch_request_cost import note_result_summary, request_query_id
from server.core.ch_schema_guard import guard_pending_schema
from server.core.ch_statement_text import capture_statement, statement_digest, statement_shape
from server.core.ch_target import connection_kwargs
from server.core.ch_writes import dedup_settings, insert_dedup_token
from server.core.errors import BackendUnavailableError, OverloadedError, ValidationError
from server.core.sql_comments import LEADING_COMMENTS
from server.core.sql_literal import sql_string
from server.core.tenant_pool import TenantPool, current_key, share_reserve
from server.core.traffic_context import traffic_class_var
from server.settings import settings

log = logging.getLogger(__name__)

# Every ClickHouse query names the operation that issued it.
# The transports set this to "<op> <request_id>" per request and the worker
# supervisor to "worker.<name>" per pass; the client passes it as the
# `log_comment` setting on every query/command/insert, so system.query_log
# joins loom's own telemetry by operation and by request. A setting, never
# query text: plans and the normalised query hash are unaffected.
query_tag_var: ContextVar[str] = ContextVar("ch_query_tag", default="")

# Called with (table, rows) after every successful `CHClient.insert`, once the namespace
# write marks are recorded: the domains' recent-write registries. Registered by
# server/wiring.py; an observer that raises never fails the write.
_INSERT_OBSERVERS: list[Callable[[str, list[dict[str, Any]]], None]] = []


def add_insert_observer(fn: Callable[[str, list[dict[str, Any]]], None]) -> None:
    """Register `fn` once; a second registration of the same function is a no-op."""
    if fn not in _INSERT_OBSERVERS:
        _INSERT_OBSERVERS.append(fn)


_QUERY_TAG_MAX = 120


def set_query_tag(tag: str) -> None:
    """Attribute this task's ClickHouse queries to `tag` (empty clears)."""
    query_tag_var.set(str(tag or "")[:_QUERY_TAG_MAX])


def current_query_tag() -> str:
    return query_tag_var.get()


@contextmanager
def query_tag(tag: str) -> Iterator[None]:
    """`set_query_tag(tag)` for the block only: for a step run in a context
    whose later queries are not its own (the lifespan, a lease loop)."""
    token = query_tag_var.set(str(tag or "")[:_QUERY_TAG_MAX])
    try:
        yield
    finally:
        query_tag_var.reset(token)


# The ClickHouse `quota_key` of the current read: `<org>:<subject>` for a verified
# caller (`server.auth.context.quota_key_for`, '' with auth off), `<org>:` for a read
# the org's callers share (`org_quota_key`). Never taken from a request body; the
# ledger work the MCP transport detaches (`mcp_runs`) keeps its request's key.
quota_key_var: ContextVar[str] = ContextVar("ch_quota_key", default="")


def set_quota_key(key: str) -> None:
    quota_key_var.set(str(key or ""))


# Reads a caller shapes (its regex, globs or aggregate over a namespace) run
# under fixed ceilings on time, memory and rows read. A ceiling only ever
# lowers the statement's own value, so neither a request nor a per-call setting
# widens it, and a row cap fails the read rather than truncating it.
caller_shaped_var: ContextVar[bool] = ContextVar("ch_caller_shaped", default=False)
# How a caller narrows the request when a caller-shaped read hits a cap.
_NARROW = "a path prefix or globs, a more selective pattern, a filter"
_narrow_var: ContextVar[str] = ContextVar("ch_caller_shaped_narrow", default=_NARROW)


@contextmanager
def caller_shaped(narrow: str = _NARROW) -> Iterator[None]:
    """Every read statement in this block runs under the caller-shaped ceilings;
    `narrow` says, in the error a cap raises, how to ask for less."""
    token = caller_shaped_var.set(True)
    hint = _narrow_var.set(narrow)
    try:
        yield
    finally:
        _narrow_var.reset(hint)
        caller_shaped_var.reset(token)


def caller_shaped_ceilings() -> dict[str, float]:
    """The ceilings a caller-shaped read runs under (0 = none); `loom ch-setup`
    pins the same ones in the reader's settings profile."""
    return {
        "max_execution_time": float(settings.ch_caller_shaped_max_execution_s),
        "max_memory_usage": float(settings.ch_caller_shaped_max_memory_bytes),
        "max_rows_to_read": float(settings.ch_caller_shaped_max_rows_to_read),
    }


def _lower(out: dict[str, Any], ceilings: dict[str, float] | dict[str, int]) -> None:
    """Lower each setting in `out` to its ceiling; 0 or unset means unlimited."""
    for name, ceiling in ceilings.items():
        if ceiling <= 0:
            continue
        asked = float(out.get(name) or 0)
        if asked <= 0 or asked > ceiling:
            out[name] = int(ceiling) if float(ceiling).is_integer() else ceiling


def _apply_caller_ceilings(out: dict[str, Any], cls: str) -> None:
    """Lower each limit to its ceiling for a read-class statement inside a
    `caller_shaped()` block (0 in ClickHouse means unlimited, so an unset or 0
    value takes the ceiling). Every query-path statement is read-class, the
    same statements `_reader_auth` sends as the reader user."""
    if not caller_shaped_var.get() or cls != "read":
        return
    _lower(out, caller_shaped_ceilings())
    out["read_overflow_mode"] = "throw"


# A block that must finish within a fixed envelope (a cell administration action)
# runs every read statement under these ceilings, whatever code issues it. As with
# the caller-shaped ceilings, each only lowers the statement's own value, and a cap
# fails the read rather than truncating it.
_ceilings_var: ContextVar[dict[str, int] | None] = ContextVar("ch_statement_ceilings", default=None)


@contextmanager
def statement_ceilings(**ceilings: int) -> Iterator[None]:
    """Every read statement in this block runs at or under `ceilings`, ClickHouse
    settings such as `max_memory_usage` or `max_result_bytes`."""
    token = _ceilings_var.set({**(_ceilings_var.get() or {}), **ceilings})
    try:
        yield
    finally:
        _ceilings_var.reset(token)


def _apply_statement_ceilings(out: dict[str, Any], cls: str) -> None:
    ceilings = _ceilings_var.get()
    if not ceilings or cls != "read":
        return
    _lower(out, ceilings)
    out.update(
        read_overflow_mode="throw", result_overflow_mode="throw", timeout_overflow_mode="throw"
    )


# An `insights.query` statement runs as the analyst user with the request's
# signed scope as custom settings (`server.insights.domain.analysis`). Set
# only by `as_analyst`; None everywhere else.
_analyst_var: ContextVar[tuple[str, str, dict[str, Any]] | None] = ContextVar(
    "ch_analyst", default=None
)


class CoordinationSessionLost(RuntimeError):
    def __init__(self) -> None:
        super().__init__("ClickHouse coordination session was not preserved")


@dataclass
class _CoordinationSession:
    owner: CHClient
    driver: AsyncClient
    generation: int
    identifier: str
    channel: AsyncClient | None = None
    checked: bool = False
    closed: bool = False
    inflight: int = 0

    def check(self, client: CHClient | None = None) -> None:
        if (
            self.closed
            or self.owner._disconnecting
            or (client is not None and client is not self.owner)
            or self.owner.generation != self.generation
            or self.owner.client is not self.driver
            or _analyst_var.get() is not None
        ):
            self.closed = True
            raise CoordinationSessionLost()


@dataclass
class _CoordinationTransport:
    owner_driver: AsyncClient
    generation: int
    configuration: dict[str, Any]
    channel: AsyncClient

    def current(self, client: CHClient) -> bool:
        return (
            not client._disconnecting
            and client._client is self.owner_driver
            and client.generation == self.generation
            and client.__dict__.get("_connection_config") == self.configuration
        )


_coordination_session: ContextVar[_CoordinationSession | None] = ContextVar(
    "ch_coordination_session", default=None
)


def _unreported(_stage: str) -> None:
    """A coordination session whose caller times nothing."""


@contextmanager
def as_analyst(user: str, password: str, extra: dict[str, Any]) -> Iterator[None]:
    """Every statement in this block logs in as `user` and carries `extra`
    (the signed scope and the caps), which win over every other setting."""
    token = _analyst_var.set((user, password, dict(extra)))
    try:
        yield
    finally:
        _analyst_var.reset(token)


# Set only by `uncaptured`: statements that carry a secret stay out of
# LOOM_CH_CAPTURE_STATEMENTS and log only their shape in log_comment.
_uncaptured_var: ContextVar[bool] = ContextVar("ch_uncaptured", default=False)


@contextmanager
def uncaptured() -> Iterator[None]:
    """Statements in this block carry a password or a key in their text: they
    are never written to the capture file, and `log_comment` gets only their
    shape."""
    token = _uncaptured_var.set(True)
    try:
        yield
    finally:
        _uncaptured_var.reset(token)


def _reader_auth() -> dict[str, Any]:
    """Inside a `caller_shaped()` block with LOOM_CH_READER_USER set, the HTTP
    auth header that sends the read as that read-only user instead of `ch_user`.
    Only the query path sends it, where every statement is read-class and so
    carries the caller-shaped ceilings too. Inside `as_analyst` it sends the
    analyst user instead, always."""
    if session := _coordination_session.get():
        session.check()
        return {}
    analyst = _analyst_var.get()
    if analyst is not None:
        user, password = analyst[0], analyst[1]
    else:
        user, password = settings.ch_reader_user, settings.ch_password
        if not caller_shaped_var.get() or not user:
            return {}
    token = base64.b64encode(f"{user}:{password}".encode()).decode()
    return {"transport_settings": {"Authorization": f"Basic {token}"}}


# Whether the boot probe could run a read as LOOM_CH_READER_USER: None = not
# probed (or no reader user set). False means every caller-shaped read fails,
# and `_reader_user_error` holds ClickHouse's answer.
_reader_user_ok: bool | None = None
_reader_user_error = ""

# How ClickHouse answers a read of loom.memory before migrations created it.
BEFORE_MIGRATIONS_CODES = frozenset({UNKNOWN_TABLE_CODE, UNKNOWN_DATABASE_CODE})

# Reads a loom table under the caller-shaped caps, so a missing grant or a cap
# above the reader profile's fails the probe as it would fail the reads.
READER_PROBE_SQL = (
    "SELECT currentUser() AS u, count() AS n FROM (SELECT 1 FROM loom.memory LIMIT 0)"
)


async def probe_reader_user(client: Any) -> None:
    """At boot, run one read as the reader user, so a ClickHouse whose users.d
    lacks it shows up in the problem list instead of as failing reads later."""
    global _reader_user_ok, _reader_user_error
    if not settings.ch_reader_user:
        return
    tag = query_tag_var.set("ch.reader_probe")
    try:
        with caller_shaped():
            row = await client.query_one(READER_PROBE_SQL)
        _reader_user_ok = bool(row) and row["u"] == settings.ch_reader_user
        _reader_user_error = ""
    except Exception as e:  # noqa: BLE001 — a failed probe is reported, never fatal to boot
        if error_code(e) in BEFORE_MIGRATIONS_CODES:
            return  # no loom.memory yet: migrations have not run, nothing to probe
        log.warning("LOOM_CH_READER_USER=%s cannot read: %s", settings.ch_reader_user, e)
        _reader_user_ok = False
        _reader_user_error = str(e)
    finally:
        query_tag_var.reset(tag)


def reader_user_state() -> bool | None:
    return _reader_user_ok


def reader_user_error() -> str:
    return _reader_user_error


# Caps a caller-shaped read hit.
_CALLER_CAP_CODES = (TOO_MANY_ROWS_CODE, TOO_MANY_BYTES_CODE, TIMEOUT_EXCEEDED_CODE)


def _is_caller_cap(e: BaseException) -> bool:
    code = error_code(e)
    if code == MEMORY_LIMIT_EXCEEDED_CODE:
        # Only the per-query limit is this request's breadth; the server total
        # or the user's limit is the server or the shared user running short.
        text = str(e)
        return "Query memory limit exceeded" in text or "(for query)" in text
    return code in _CALLER_CAP_CODES


def _raise_if_caller_cap(e: BaseException) -> None:
    """A caller-shaped read that hit its row, time or memory cap is the request's
    breadth, not a server fault: a 422 that says how to narrow it."""
    if caller_shaped_var.get() and _is_caller_cap(e):
        from server.core.errors import ValidationError

        raise ValidationError(
            "the query needs more rows, time or memory than this deployment allows one "
            f"request; narrow it ({_narrow_var.get()})"
        ) from None


# Read-your-writes for whole read paths. The point lookups append `SETTINGS
# select_sequential_consistency = 1` to one statement; a search runs a dozen statements
# across legs and namespaces, so the retry is expressed as a scope instead: every query
# issued while the scope is active carries the setting. Tasks spawned inside the scope
# inherit it (contextvars copy on task creation); nothing leaks out.
sequential_reads_var: ContextVar[bool] = ContextVar("ch_sequential_reads", default=False)
# With LOOM_CH_LOG_COMMENT_SEQ_SITE, the function that entered the active scope.
_sequential_site_var: ContextVar[str] = ContextVar("ch_sequential_site", default="")


def _scope_site() -> str:
    """`<module>.<function>` of the code that entered a sequential scope: the first frame
    outside this module and `contextlib`."""
    frame = sys._getframe(1)
    while frame.f_back is not None and (
        frame.f_globals.get("__name__") == __name__
        or str(frame.f_globals.get("__name__", "")).startswith("contextlib")
    ):
        frame = frame.f_back
    module = str(frame.f_globals.get("__name__", "?")).removeprefix("server.")
    return f"{module}.{frame.f_code.co_name}"


@contextmanager
def sequential_reads() -> Iterator[None]:
    """Every CH query in this block reads with sequential consistency. With
    LOOM_CH_LOG_COMMENT_SEQ_SITE the code that entered the innermost scope names the
    block's reads, so a helper's own scope names the helper."""
    site = _sequential_site_var.set(_scope_site()) if settings.ch_log_comment_seq_site else None
    token = sequential_reads_var.set(True)
    try:
        yield
    finally:
        sequential_reads_var.reset(token)
        if site is not None:
            _sequential_site_var.reset(site)


@contextmanager
def plain_reads() -> Iterator[None]:
    """The CH queries in this block read without sequential consistency, inside a
    caller's `sequential_reads()` too: for a read another store answers freshness for."""
    token = sequential_reads_var.set(False)
    try:
        yield
    finally:
        sequential_reads_var.reset(token)


def sequential_reads_active() -> bool:
    return bool(sequential_reads_var.get())


@contextmanager
def own_write_reads() -> Iterator[None]:
    """A point read a caller makes right after its own write
    — working memory, a knowledge document, a memory by key, a profile
    section — reads with sequential consistency. The server runs several web
    workers over a pool spread across Cloud replicas, so the next call of a
    session rarely lands where its write did (most get-after-set calls served
    the old value without it). On these small point reads the Keeper round-trip costs
    ~10 ms, so the scope is unconditional rather than a per-process window
    that a request on another worker would never see."""
    with sequential_reads():
        yield


# Every statement belongs to a class with its own deadline.
# `read` is a SELECT-shaped statement (30 s), `write` an INSERT or a
# lightweight UPDATE (60 s), `ddl` a mutation, table DDL, OPTIMIZE or SYSTEM
# statement (300 s). The bound is applied twice per call: as
# `max_execution_time`, so the server stops the work, and as a client-side
# `asyncio.timeout` on the same number, so the pool slot is released even
# when the server never answers. The driver's own read timeout stays at the
# largest class as the outer backstop.
_DDL_LEADS = (
    "ALTER",
    "CREATE",
    "DROP",
    "TRUNCATE",
    "OPTIMIZE",
    "SYSTEM",
    "KILL",
    "RENAME",
    "ATTACH",
    "DETACH",
    "EXCHANGE",
    "DELETE",  # DELETE FROM is a lightweight mutation
)
_WRITE_LEADS = ("INSERT", "UPDATE")
_LEAD_RE = re.compile(LEADING_COMMENTS + r"([A-Za-z]+)")

# A block sets the bound for every statement it issues, lower or higher than the
# class default: a CLI mutation that waits on `mutations_sync = 2` raises it, a
# cell administration action lowers it. A statement that sets its own
# `max_execution_time` keeps it (`_apply_class_timeout`). Tasks spawned inside
# inherit the scope.
statement_timeout_var: ContextVar[float] = ContextVar("ch_statement_timeout", default=0.0)


@contextmanager
def statement_timeout(seconds: float) -> Iterator[None]:
    """Every CH statement in this block gets `seconds` as its deadline."""
    token = statement_timeout_var.set(float(seconds))
    try:
        yield
    finally:
        statement_timeout_var.reset(token)


# The check each attempt of an insert or statement in a `checked_attempts` block runs
# before it is sent: the client retries inside one call, so a check made before the call
# does not cover a retry sent later.
_attempt_check: ContextVar[Callable[[], None] | None] = ContextVar("ch_attempt_check", default=None)


@contextmanager
def checked_attempts(check: Callable[[], None]) -> Iterator[None]:
    """Run `check` before every attempt of each insert and statement the block sends; what
    it raises ends the call without sending that attempt."""
    token = _attempt_check.set(check)
    try:
        yield
    finally:
        _attempt_check.reset(token)


def _check_attempt() -> None:
    if (check := _attempt_check.get()) is not None:
        check()


def _leading_keyword(sql: str) -> str:
    m = _LEAD_RE.match(sql or "")
    return (m.group(1) if m else "").upper()


def statement_class(sql: str) -> str:
    """`read`, `write` or `ddl` from the statement's leading keyword."""
    lead = _leading_keyword(sql)
    if lead in _WRITE_LEADS:
        return "write"
    if lead in _DDL_LEADS:
        return "ddl"
    return "read"


def class_timeout_s(cls: str) -> float:
    """The deadline for `cls` in seconds; 0 means unbounded. A
    `statement_timeout()` scope wins over the class default, and what is left of a
    `best_effort()` block's deadline or of a counted statement's scan slot hold
    (`scan_slots.running`) caps either (an unbounded one included)."""
    scoped = statement_timeout_var.get()
    if scoped > 0:
        bound = scoped
    elif cls == "write":
        bound = float(settings.ch_timeout_write_s)
    elif cls == "ddl":
        bound = float(settings.ch_timeout_ddl_s)
    else:
        bound = float(settings.ch_timeout_read_s)
    claim = _best_effort_var.get()
    if claim is not None and claim.deadline > 0:
        left = max(claim.deadline - time.monotonic(), _PAST_DEADLINE_S)
        bound = min(bound, left) if bound > 0 else left
    # A statement under a scan slot ends inside the slot's hold.
    counted = scan_slots.running()
    if counted is not None:
        left = max(counted.deadline - time.monotonic(), _PAST_DEADLINE_S)
        bound = min(bound, left) if bound > 0 else left
    return bound


_DRIVER_DEFAULT_READ_TIMEOUT_S = 300  # not a setting: clickhouse-connect's own default


def _driver_read_timeout_s() -> int:
    """The driver-level read timeout: the largest class bound, a bound that
    is off (0) counting as the driver's own default (0 must never mean 1 s).
    The client is shared, so a `statement_timeout()` scope it is rebuilt
    inside may raise this bound but never lower it."""
    bounds = (settings.ch_timeout_read_s, settings.ch_timeout_write_s, settings.ch_timeout_ddl_s)
    t = max(float(b) or _DRIVER_DEFAULT_READ_TIMEOUT_S for b in bounds)
    return math.ceil(max(t, statement_timeout_var.get()))


def _setting_seconds(t: float) -> float:
    """Seconds as a ClickHouse setting: whole ones as an int."""
    return int(t) if t.is_integer() else t


def _apply_class_timeout(out: dict[str, Any], cls: str) -> dict[str, Any]:
    t = class_timeout_s(cls)
    if t > 0 and "max_execution_time" not in out:
        out["max_execution_time"] = _setting_seconds(t)
    return out


# The slot gate. One pool the size of the connection pool per process, keeping the tenant
# reserve (`server.core.tenant_pool`) for the org of the request that sends a statement; a
# statement that cannot get a slot inside `ch_pool_wait_ms` (twice, 1 s apart, in a
# `bulk_share()` block) is refused with 503 OVERLOADED instead of queueing in the HTTP
# connector for the length of a read timeout. The counts below, and the share's
# (`bulk_share()`), feed the `loom.ch.pool.*` gauges.
_POOL_IN_USE = 0
_SHARE_IN_USE = 0
_POOL_TIMEOUTS_TOTAL = 0
_OVERLOADED_LOG_EVERY_S = 5.0
# not a setting: the Retry-After the 503 promises; the share's retry waits the same pause
_POOL_RETRY_AFTER_S = 1


class _Refusals:
    """A count of one kind of 503 this process answered, and whether a log line for it
    is due: at most one per `_OVERLOADED_LOG_EVERY_S`, naming the refusals since the last."""

    def __init__(self) -> None:
        self.total = 0
        self.since_log = 0
        self.last_log = 0.0

    def count(self) -> int | None:
        """Count one; the refusals since the last line when a line is due, else None."""
        self.total += 1
        self.since_log += 1
        now = time.monotonic()
        if now - self.last_log < _OVERLOADED_LOG_EVERY_S:
            return None
        since, self.since_log, self.last_log = self.since_log, 0, now
        return since


class _Waiting:
    """The statements waiting for one gate's slots, for its gauge."""

    def __init__(self) -> None:
        self.count = 0

    async def acquire(self, pool: TenantPool, key: str, timeout_s: float) -> bool:
        """One of `pool`'s slots for `key` within `timeout_s` (0: no ceiling); False when
        none came."""
        if pool.take(key):
            return True
        self.count += 1
        try:
            return await pool.enter(timeout_s if timeout_s > 0 else None, key)
        finally:
            self.count -= 1


# No pool slot within ch_pool_wait_ms, or no share slot within the class deadline;
# ClickHouse short of the server's or the user's memory.
_POOL_REFUSALS = _Refusals()
_SHORT_OF_MEMORY = _Refusals()
# Statements waiting for a pool slot, and for a share slot.
_POOL_WAITING = _Waiting()
_SHARE_WAITING = _Waiting()
# Reads whose body the client pulls at its own pace (`raw_stream`) wait on this
# gate instead, so slow downloads cannot take the pool's slots. The connector
# has room for them beside the pool.
STREAM_SLOTS = 4
# Heartbeat statements (`server/core/instances.py`) wait on this gate instead of
# the request pool, so a busy request pool cannot starve liveness writes and reads.
# The connector has room for it beside the pool and `STREAM_SLOTS`.
HEARTBEAT_SLOTS = 1
# Coordination sessions (`CHClient.coordination_session`) wait on this gate, so a
# streamed read its client pulls slowly cannot hold a proof back. Each session owns a
# transport of its own, outside the connector: its statements take no pool slot. A
# constant, as the two above: nothing in a deployment's shape sets another value.
# Requests share a proof (`server.knowledge.store.mirror_latch`), so the depth bounds a
# request's wait and not the proofs a second: a request waits for a slot and then for
# its proof, inside five seconds. More slots shorten the wait for one when proofs are
# slow: two serve a proof of up to two seconds, and a slower one needs four.
PROOF_SLOTS = 4

_heartbeat_slot_var: ContextVar[bool] = ContextVar("ch_heartbeat_slot", default=False)


@contextmanager
def heartbeat_slot() -> Iterator[None]:
    """Statements in this block take one of `HEARTBEAT_SLOTS` instead of a request
    pool slot, so a full request pool cannot refuse a heartbeat and `loom.ch.pool.*`
    gauges keep counting request statements alone."""
    token = _heartbeat_slot_var.set(True)
    try:
        yield
    finally:
        _heartbeat_slot_var.reset(token)


class BusyError(OverloadedError):
    """A best-effort statement was refused before it was sent (`best_effort()`): its kind
    already held all of its slots, or the pool had no slot free at once."""


# The bound of a best-effort statement sent once its block's deadline has passed.
# not a setting: the least bound ClickHouse keeps, since 0 means no limit
_PAST_DEADLINE_S = 0.001


@dataclass
class BestEffortSlots:
    """The pool slots one kind of best-effort work holds at once, process-wide."""

    limit: int
    in_use: int = 0


@dataclass
class BestEffortClaim:
    """One best-effort task's claim on its kind's slots.

    - `deadline` (a `time.monotonic()` instant, 0 = none): each statement is bounded on
      the server and in the client by what is left of it, so work cut at its caller's wall
      stops on ClickHouse too.
    - `width`: shared by the claims of one caller, the slots they hold at once; a
      statement past it waits for one of them, never for the pool's.
    - `refused` is set once one of its statements found no slot, so a caller whose op
      swallowed the BusyError still knows the answer is short.
    - `held` is set once one of its statements took a slot: the work spent time in the
      lane."""

    slots: BestEffortSlots
    width: asyncio.Semaphore
    deadline: float = 0.0
    refused: bool = False
    held: bool = False


_best_effort_var: ContextVar[BestEffortClaim | None] = ContextVar("ch_best_effort", default=None)


@contextmanager
def best_effort(claim: BestEffortClaim) -> Iterator[None]:
    """Every statement in this block is best effort: work a request adds beside its own
    reads, such as the code ops' lead block. Once one of its caller's slots is free
    (`claim.width`), it takes a pool slot only when one is free at once and its kind holds
    fewer than `claim.slots.limit`; otherwise it raises BusyError before it is sent, so it
    never waits for a slot a request's own read could take."""
    token = _best_effort_var.set(claim)
    try:
        yield
    finally:
        _best_effort_var.reset(token)


# not a setting: the `readonly` level at which a statement may still carry its own settings
_READ_ONLY_WITH_SETTINGS = 2

_stops_when_cut_var: ContextVar[bool] = ContextVar("ch_stops_when_cut", default=False)


@contextmanager
def stops_when_cut() -> Iterator[None]:
    """Every read statement in this block is sent with `readonly = 2`, so ClickHouse stops
    it when its task is cancelled. A cancelled task closes the statement's connection, and
    ClickHouse stops a statement whose client is gone only when the statement is read-only
    (`cancel_http_readonly_queries_on_client_close`, which the driver sets); any other
    statement runs on to its class deadline after its slot was released. For a read a
    caller cuts at a deadline of its own. A statement of a coordination session or of the
    analyst carries no such setting, and neither does shared work started in the block
    (`shared_work()`, `shared_context()`): its answer is every request's."""
    token = _stops_when_cut_var.set(True)
    try:
        yield
    finally:
        _stops_when_cut_var.reset(token)


_bulk_share_var: ContextVar[bool] = ContextVar("ch_bulk_share", default=False)


@contextmanager
def bulk_share() -> Iterator[None]:
    """Every statement in this block that takes a pool slot first takes one of the process's
    share slots (half the pool, at least one), waiting for one up to its class deadline
    (`class_timeout_s`; 0 is no ceiling) instead of the pool's `ch_pool_wait_ms`, then its
    pool slot as any statement. A pool wait that runs out is tried once more after
    `_POOL_RETRY_AFTER_S`. For work that starts more statements at once than the pool holds
    and needs every answer: the review brief's stored sections. A statement of a
    `best_effort()` block, a coordination session or a heartbeat takes no share slot, and
    the share is off when the pool gate is."""
    token = _bulk_share_var.set(True)
    try:
        yield
    finally:
        _bulk_share_var.reset(token)


def shared_context() -> Context:
    """A copy of the current context without its `best_effort()`, `bulk_share()` or
    `stops_when_cut()` block or its search's scan slot account (`scan_slots.counting`),
    for a task whose work outlives the block or is shared beyond it: a load other requests
    join, a deferred write. Its statements hold none of a best-effort claim's slots, are
    never refused for them and keep no deadline of the claim's, take no slot of the pool's
    share or of the org's scan slots and are sent as any read; a `statement_timeout()`
    around the block (a claim's bound) still applies."""
    ctx = copy_context()
    ctx.run(_best_effort_var.set, None)
    ctx.run(_bulk_share_var.set, False)
    ctx.run(_stops_when_cut_var.set, False)
    ctx.run(scan_slots.ACCOUNT.set, None)
    return ctx


@contextmanager
def shared_work() -> Iterator[None]:
    """`shared_context()` for work awaited inline: a fill of a process-wide cache or
    snapshot, whose answer every request reads. Its statements run outside the
    `best_effort()`, `bulk_share()` and `stops_when_cut()` blocks and the search's scan slot
    account, so a refusal is never kept as everyone's answer and the fill never queues behind
    one request's share or slot."""
    token = _best_effort_var.set(None)
    share_token = _bulk_share_var.set(False)
    cut_token = _stops_when_cut_var.set(False)
    account_token = scan_slots.ACCOUNT.set(None)
    try:
        yield
    finally:
        scan_slots.ACCOUNT.reset(account_token)
        _stops_when_cut_var.reset(cut_token)
        _bulk_share_var.reset(share_token)
        _best_effort_var.reset(token)


@contextmanager
def _service_identity() -> Iterator[None]:
    """Neither the coordination session nor the analyst's login, for a statement the
    client sends for the service itself: the analyst's grants cover its own tables and
    caps, never `loom._migrations`, so the schema guard's ledger read would be refused
    there and the guard would fail open for the rest of its TTL."""
    session = _coordination_session.set(None)
    analyst = _analyst_var.set(None)
    try:
        yield
    finally:
        _analyst_var.reset(analyst)
        _coordination_session.reset(session)


def _short_of_memory(op_name: str, e: BaseException) -> OverloadedError:
    """The 503 for a statement ClickHouse ran short of shared memory for, counted, with
    ClickHouse's line logged when one is due: the answer carries none of it."""
    since = _SHORT_OF_MEMORY.count()
    request_work.note_ch_refused()
    if since is not None:
        log.warning(
            "ch %s: ClickHouse is short of memory (%d statements since last line, %d in "
            "all): %s — 503 OVERLOADED",
            op_name,
            since,
            _SHORT_OF_MEMORY.total,
            error_line(e),
        )
    return OverloadedError("ClickHouse is short of memory; retry shortly", retry_after_s=5)


def pool_has_room(slots: int) -> bool:
    """Whether `slots` more statements would each take a pool slot at once: that many are
    free and no statement waits for one, or the gate is off. For optional work beside a
    request's own reads, which starts only then: a statement that waits for a slot stands
    in the queue ahead of the reads sent after it. The tenant reserve is not counted as
    free: optional work leaves it to the orgs it is kept for."""
    limit = int(settings.ch_pool_maxsize)
    if limit <= 0 or int(settings.ch_pool_wait_ms) <= 0:
        return True
    unreserved = limit - share_reserve(limit)
    return _POOL_WAITING.count == 0 and unreserved - _POOL_IN_USE >= slots


def pool_reading() -> dict[str, int]:
    """This process's `limit`, `in_use`, `waiters`, `share_in_use`, `share_waiters`,
    `overloaded_total` and `timeouts_total`, a snapshot with no store touched. Share waiters
    (`bulk_share()`) are not pool waiters."""
    return {
        "limit": int(settings.ch_pool_maxsize),
        "in_use": _POOL_IN_USE,
        "waiters": _POOL_WAITING.count,
        "share_in_use": _SHARE_IN_USE,
        "share_waiters": _SHARE_WAITING.count,
        "overloaded_total": _POOL_REFUSALS.total,
        "timeouts_total": _POOL_TIMEOUTS_TOTAL,
    }


def _with_request_query_id(out: dict[str, Any]) -> dict[str, Any]:
    if "query_id" not in out:
        qid = request_query_id(query_tag_var.get())
        if qid:
            out["query_id"] = qid
    return out


def statement_settings(
    sql: str, extra: dict[str, Any] | None = None, cls: str | None = None
) -> dict[str, Any]:
    """`query_settings()` for one statement plus the class deadline as
    `max_execution_time` (the caller's own value wins); with
    LOOM_CH_LOG_COMMENT_STATEMENT_DIGEST the digest follows the tag in
    `log_comment` (or stands alone when no tag is set), so system.query_log
    can be grouped per statement shape without reading the `query` text; a
    statement under `uncaptured()` or `as_analyst` gets the shape alone.

    A read statement (SELECT / WITH) issued under a traffic
    class also carries that class's settings from
    LOOM_CH_SETTINGS_BY_TRAFFIC_CLASS (`priority`, `max_threads`, …) — the
    caller's own `extra` wins on a name it already sets, and neither setting
    changes which rows the statement returns. A statement of a coordination
    session carries none of them: a proof is never queued behind the reads of
    a class above its caller's. A read counted under an org's scan slot
    (`server.core.scan_slots`) runs at most on the slot's `max_threads`, ends
    inside the slot's hold, is sent read-only, as in `stops_when_cut()`, and
    ends its `log_comment` with `scan_slots.MARK`, the whole comment under
    private work."""
    session = _coordination_session.get()
    if session is not None:
        session.check()
    out = query_settings(extra)
    cls = cls or statement_class(sql)
    _apply_class_timeout(out, cls)
    if (
        settings.ch_capture_statements
        and not _uncaptured_var.get()
        and not diagnostics.codes_only()
    ):
        capture_statement(sql, settings.ch_capture_statements)
    analyst = _analyst_var.get()
    if settings.ch_log_comment_statement_digest and not diagnostics.codes_only():
        tag = str(out.get("log_comment") or "")
        # The head would quote a secret, or a caller's SQL run as the analyst.
        shape_only = _uncaptured_var.get() or analyst is not None
        digest = statement_shape(sql) if shape_only else statement_digest(sql)
        out["log_comment"] = f"{tag} {digest}".strip()
    if settings.ch_log_comment_seq_site and not diagnostics.codes_only():
        _note_sequential_site(out, sql)
    if analyst is not None:
        # The analyst's profile pins its own caps, its time cap included: a
        # class deadline, a traffic class's or the caller's settings could only
        # collide with them.
        out.pop("max_execution_time", None)
        out.update(analyst[2])
        return _with_request_query_id(out)
    tclass = traffic_class_var.get()[0]
    if tclass and session is None and is_read_statement(sql):
        for name, value in traffic_class_settings(tclass).items():
            out.setdefault(name, value)
    _apply_caller_ceilings(out, cls)
    _apply_statement_ceilings(out, cls)
    counted = scan_slots.running()
    if counted is not None:
        # The slot's pin and its hold bound every statement it counts, whatever the
        # statement or its traffic class asked for. Read-only, so ClickHouse stops a
        # statement its search cut rather than run it on past the permit it gave back.
        _lower(out, {"max_threads": counted.threads, "max_execution_time": class_timeout_s(cls)})
        out.setdefault("readonly", _READ_ONLY_WITH_SETTINGS)
        # A constant word, so private work's empty comment carries it too.
        out["log_comment"] = f"{out.get('log_comment') or ''} {scan_slots.MARK}".strip()
    if cls == "read" and session is None and _stops_when_cut_var.get():
        out.setdefault("readonly", _READ_ONLY_WITH_SETTINGS)
    if session is not None:
        # The first statement of a session creates it and every later one requires it:
        # the flag turns here, as the statement is handed to the driver, so exactly one
        # statement of a session is sent unchecked, whatever is sent at once.
        checked, session.checked = session.checked, True
        out.update(
            session_id=session.identifier,
            session_check=int(checked),
            session_timeout=30,
            use_query_cache=0,
            use_query_condition_cache=0,
        )
    return _with_request_query_id(out)


def _note_sequential_site(out: dict[str, Any], sql: str) -> None:
    """Append `seq@<site>` to a sequentially consistent statement's `log_comment`: the
    code that entered its scope, or, for a statement that asks for the setting itself,
    the nearest caller outside the ClickHouse plumbing."""
    if not out.get("select_sequential_consistency") and "select_sequential_consistency" not in sql:
        return
    site = _sequential_site_var.get() or _untagged_caller().removeprefix("untagged:")
    out["log_comment"] = f"{out.get('log_comment') or ''} seq@{site or '?'}".strip()


def _untagged_caller() -> str:
    """`untagged:<module>.<function>` for the nearest server frame above the
    ClickHouse plumbing, or '' when the call comes from outside `server`.

    A query issued outside a request or a worker pass (a boot loop, a gauge
    collector, work handed to a thread) has no tag, and such queries can be a
    large share of read bytes. Naming the caller keeps the query-tag join to
    `system.query_log` working for them. Runs only for
    untagged queries: a frame walk is microseconds against a network trip."""
    frame: FrameType | None = sys._getframe(1)
    while frame is not None:
        module = frame.f_globals.get("__name__", "")
        if module.startswith("server.") and not _is_plumbing(module):
            where = f"{module.removeprefix('server.')}.{frame.f_code.co_name}"
            return f"untagged:{where}"[:_QUERY_TAG_MAX]
        frame = frame.f_back
    return ""


# Frames that only carry a query to ClickHouse; the caller worth naming is above them:
# the client, the storage adapters, and every domain package's store layer.
_PLUMBING_MODULES = ("server.core.ch", "server.storage.")


def _is_plumbing(module: str) -> bool:
    return module.startswith(_PLUMBING_MODULES) or ".store." in module


def query_settings(extra: dict[str, Any] | None = None) -> dict[str, Any]:
    """Per-query settings: the caller's `extra` plus `log_comment` — the tag,
    or the calling function when no tag is set — and
    `select_sequential_consistency` inside a `sequential_reads()` scope."""
    out: dict[str, Any] = dict(extra or {})
    if "log_comment" not in out:
        tag = query_tag_var.get() or _untagged_caller()
        if tag:
            out["log_comment"] = tag
    if sequential_reads_var.get() and "select_sequential_consistency" not in out:
        out["select_sequential_consistency"] = 1
    # the verified caller's key always wins over anything a call passed
    key = quota_key_var.get()
    if key:
        out["quota_key"] = key
    if diagnostics.codes_only():
        out["log_comment"] = ""
    return out


async def _probe_vector_state(client: CHClient) -> None:
    """The vector read state (does every replica know the codes setting, which
    columns are coded, which tables carry patch parts) is probed by whichever
    process connects first, not only by the server's lifespan, so CLIs and
    benches build the same reads as the server. Once per process; a reconnect
    skips it. Unit tests (fake clients) replace this function."""
    from server.core.vectors.codes_state import ensure_probed

    await ensure_probed(client)


def condition_cache_unsafe(oldest_version: str) -> bool:
    """Before 26.8 (ClickHouse #112086) a vector-search read with a WHERE clause
    could record granules as non-matching, and a later SELECT with the same
    condition silently returned fewer rows. True when the oldest replica is
    older than that, so Loom's sessions turn the cache off whatever any
    profile says."""
    from server.core.schema.preflight import version_key

    return version_key(oldest_version)[:2] < (26, 8)


async def _turn_off_unsafe_condition_cache(client: AsyncClient) -> None:
    """Run every Loom session with the query condition cache off when any
    replica predates its vector-read fix (`condition_cache_unsafe`), or when the
    replicas cannot be asked. Each new connection asks, so a reconnect keeps
    the setting."""
    from server.core.schema.preflight import CLUSTER_DOESNT_EXIST, replica_versions_sql, version_key

    async def versions(sql: str) -> list[str]:
        # The raw client, before CHClient tags its queries: name this one here.
        rows = await client.query(sql, settings={"log_comment": "ch.condition_cache_probe"})
        return [str(row[0]) for row in rows.result_rows]

    try:
        try:
            replicas = await versions(replica_versions_sql())
        except Exception as e:
            if error_code(e) != CLUSTER_DOESNT_EXIST:
                raise
            replicas = await versions("SELECT version()")  # one server, no cluster
        oldest = min(replicas, key=version_key)
    except Exception as e:  # noqa: BLE001 — unknown replicas: assume an old one is among them
        log.info("replica versions unknown (%s): use_query_condition_cache = 0", error_line(e, 120))
        client.set_client_setting("use_query_condition_cache", 0)
        return
    if condition_cache_unsafe(oldest):
        client.set_client_setting("use_query_condition_cache", 0)
        log.info("ClickHouse %s: sessions run with use_query_condition_cache = 0", oldest)


_STORED_KINDS = "('MATERIALIZED', 'ALIAS', 'EPHEMERAL')"  # as rmt_carry reads the lists


def _stray_columns_sql(table: str, stored: frozenset[str]) -> str:
    """How many stored columns `table` has outside `stored`: 0 while the lists a
    carried write took still describe it."""
    db, name = split_table(table)
    known = ", ".join(sql_string(c) for c in sorted(stored))
    return (
        f"SELECT count() AS n FROM system.columns WHERE database = {sql_string(db)} "
        f"AND table = {sql_string(name)} AND default_kind NOT IN {_STORED_KINDS} "
        f"AND name NOT IN [{known}]"
    )


FENCE_MESSAGE = "rmt carry fence"
# Server errors that do not prove a carried send's query ended: the same id still
# running (216, a driver re-send after a reset) and the connection's own failures
# (209 SOCKET_TIMEOUT, 210 NETWORK_ERROR).
_NOT_ENDED_CODES = frozenset({209, 210, 216})
DEADLINE_MESSAGE = "rmt carry deadline"
# A carried send's server-side limit when the write class sets none: a write the
# client gave up on must not run on past the barrier.
_FENCE_MAX_S = 60


def write_limit_s() -> float:
    """The longest a leased write runs on the server, and a carried one sent with no
    longer limit of its own: the configured write timeout, or `_FENCE_MAX_S` when it sets
    none. A positive scoped statement bound can only shorten this receiver limit."""
    limit = float(settings.ch_timeout_write_s)
    bound = _setting_seconds(limit) if limit > 0 else _FENCE_MAX_S
    scoped = statement_timeout_var.get()
    return min(bound, _setting_seconds(scoped)) if scoped > 0 else bound


def start_guard(deadline_ms_sql: str) -> str:
    """A condition refusing a statement that starts after `deadline_ms_sql` (server
    clock, epoch milliseconds: a literal or a query parameter) with `DEADLINE_MESSAGE`."""
    return (
        f"throwIf(toUnixTimestamp64Milli(now64(3)) > {deadline_ms_sql}, "
        f"{sql_string(DEADLINE_MESSAGE)}) = 0"
    )


class LateSendError(BackendUnavailableError):
    """A send the start guard refused for starting after its deadline (`late_send`)."""


def late_send(e: BaseException, what: str) -> LateSendError | None:
    """The answer to `what` refused for starting after its deadline (`start_guard`), or
    None for any other error."""
    if not is_throw_if_refusal(e, DEADLINE_MESSAGE):
        return None
    return LateSendError(f"{what} reached the server too late; retry")


def _fenced_condition(table: str, stored: frozenset[str] | None, deadline: float) -> str:
    """The guard a carried batch, or one sent under a lease, is inserted under.
    ClickHouse judges it when the query starts, against the receiving server's
    metadata: a carried one that starts after an ALTER added a column the rows lack
    (held by a proxy, a retry) is refused (`FENCE_MESSAGE`) instead of resetting it,
    and any that starts after `deadline` (server clock, epoch seconds:
    `DEADLINE_MESSAGE`). One that started in time is bounded by its
    `max_execution_time` (`write_limit_s`)."""
    fence = (
        ""
        if stored is None
        else f"throwIf(({_stray_columns_sql(table, stored)}) != 0, "
        f"{sql_string(FENCE_MESSAGE)}) = 0 AND "
    )
    return f"{fence}{start_guard(str(round(deadline * 1000)))}"


def _fenced_statement(table: str, columns: list[str], type_names: list[str], condition: str) -> str:
    """The INSERT a guarded batch is sent as: the rows in the request body, read
    through `input()`, land only while `condition` (`_fenced_condition`) holds."""
    cols = ", ".join(quote_identifier(c) for c in columns)
    structure = ", ".join(
        f"{quote_identifier(c)} {t}" for c, t in zip(columns, type_names, strict=True)
    )
    return (
        f"INSERT INTO {qualify(table)} ({cols}) SELECT {cols} FROM input({sql_string(structure)}) "
        f"WHERE {condition} FORMAT Native\n"
    )


def _insert_data(
    rows: list[dict[str, Any]], columns: list[str], type_names: list[str] | None
) -> list[list[Any]]:
    """The rows as value lists, with naive datetimes (UTC by Loom's convention)
    marked UTC: the driver inserts a naive one as the host's local time. Only
    columns whose type names a DateTime (also inside an Array, Tuple or Map) are
    walked, or every cell when the types are unknown."""
    data = [[r[c] for c in columns] for r in rows]
    if type_names is None:
        timed = list(range(len(columns)))
    else:
        timed = [i for i, t in enumerate(type_names) if "DateTime" in t]
    for i in timed:
        for values in data:
            values[i] = _as_utc_instant(values[i])
    return data


# What a list or tuple must hold before it is rebuilt: a datetime, or a container
# that may hold one. A vector (a long list of floats) is passed through as it is.
_NESTED = (datetime, list, tuple, dict)


def _as_utc_instant(value: Any) -> Any:
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=UTC)
    if isinstance(value, list | tuple) and any(isinstance(v, _NESTED) for v in value):
        marked = [_as_utc_instant(v) for v in value]
        return marked if isinstance(value, list) else tuple(marked)
    if isinstance(value, dict):
        return {_as_utc_instant(k): _as_utc_instant(v) for k, v in value.items()}
    return value


class QueryVector(list[float]):
    """A query embedding whose parameter text the client builds once, on its first bind.
    Never mutate one: the statements after that bind would send the old text."""

    @functools.cached_property
    def param_text(self) -> str:
        return "[" + ", ".join(map(str, self)) + "]"


class _ParamText:
    """A parameter's finished text. The driver sends `str()` of a type it does not know; a
    `str` it would escape character by character."""

    __slots__ = ("text",)

    def __init__(self, text: str) -> None:
        self.text = text

    def __str__(self) -> str:
        return self.text


def driver_params(params: dict[str, Any] | None) -> dict[str, Any]:
    """`params` as the driver gets them: each QueryVector as its text, every other value
    as the same object. Raises ValidationError (422) for a value holding a string UTF-8
    cannot encode (`ch_params.encodes`), so no statement is sent with one."""
    if not params:
        return {}
    sent: dict[str, Any] = {}
    for name, value in params.items():
        if isinstance(value, QueryVector):
            sent[name] = _ParamText(value.param_text)
        elif encodes(value):
            sent[name] = value
        else:
            raise ValidationError(
                "A name, key or filter of this call holds a lone surrogate (half of a "
                "UTF-16 pair), which UTF-8 cannot encode and no stored row holds"
            )
    return sent


def _refusal(op_name: str, why: str, message: str) -> OverloadedError:
    """The 503 for a statement refused before it was sent, counted in `overloaded_total` and
    on the request, with a log line when one is due."""
    since = _POOL_REFUSALS.count()
    request_work.note_ch_refused()
    if since is not None:
        log.warning(
            "ch %s: %s; %d refused by the pool or its share since the last line — 503 OVERLOADED",
            op_name,
            why,
            since,
        )
    return OverloadedError(message, retry_after_s=_POOL_RETRY_AFTER_S)


async def acquire_slot(slots: asyncio.Semaphore, what: str, **extra: Any) -> None:
    """One of `slots`, or 503 OVERLOADED after `ch_pool_wait_ms`. Each caller
    (ClickHouse streams, the document bucket's streams and transfers, knowledge.grep)
    passes slots of its own and names them in `what` for the error, which carries
    `extra` (a `reason`)."""
    wait_ms = int(settings.ch_pool_wait_ms)
    if wait_ms <= 0:
        await slots.acquire()
        return
    try:
        await asyncio.wait_for(slots.acquire(), timeout=wait_ms / 1000.0)
    except TimeoutError:
        from server.core.errors import OverloadedError

        raise OverloadedError(
            f"every {what} of this process is busy; retry shortly",
            retry_after_s=_POOL_RETRY_AFTER_S,
            **extra,
        ) from None


# A JSON string stays a string. With these on (ClickHouse's default) text parsed into the
# JSON type, by an insert into a JSON column or by a cast, keeps a string that reads as a
# date or a time as Date or DateTime64, and renders it in another spelling.
JSON_STRINGS_AS_WRITTEN = {
    "input_format_try_infer_dates": 0,
    "input_format_try_infer_datetimes": 0,
}


async def _make_driver(
    configuration: dict[str, Any], *, connector_limit: int, coordination: bool = False
) -> AsyncClient:
    configuration = dict(configuration)
    if coordination:
        configuration["query_retries"] = 0
    client_settings = {
        "async_insert": 0,
        "wait_for_async_insert": 1,
        "insert_deduplicate": 0,
        # Vector scans can otherwise bypass the filesystem cache in Cloud.
        "enable_filesystem_cache": 1,
        "session_timezone": "UTC",
        **JSON_STRINGS_AS_WRITTEN,
        **({"use_query_cache": 0, "use_query_condition_cache": 0} if coordination else {}),
    }
    if settings.storage == "chdb":
        from server.core.chdb import AsyncChdbClient

        return cast(
            AsyncClient,
            NamedClient(
                AsyncChdbClient(
                    size=connector_limit,
                    database=configuration["database"],
                    client_settings=client_settings,
                )
            ),
        )
    driver = await clickhouse_connect.get_async_client(
        **configuration,
        compress=True,
        # Each statement retains its class deadline; this is the driver backstop.
        send_receive_timeout=_driver_read_timeout_s(),
        tz_source="server",
        connector_limit=connector_limit,
        connector_limit_per_host=connector_limit,
        # Retire idle sockets before the load balancer closes them.
        keepalive_timeout=float(settings.ch_keepalive_timeout),
        settings=client_settings,
    )
    try:
        client = cast(AsyncClient, NamedClient(driver))
        # The configured database aliases and bare DateTimes retain their normal meaning.
        client.server_tz = UTC
        return client
    except BaseException:
        driver._force_close()
        raise


class CHClient:
    """Singleton-ish wrapper. Use `get_client()` to fetch."""

    # Reconnect and slot-gate state; created lazily in `_ensure_state` (see there for
    # why), declared here so the type checker knows the shape.
    _generation: int
    _inflight: dict[int, int]
    _retired: dict[int, AsyncClient]
    _slots: TenantPool | None
    _share_slots: TenantPool | None
    _stream_slots: asyncio.Semaphore
    _heartbeat_slots: asyncio.Semaphore
    _proof_slots: asyncio.Semaphore
    # What `server.knowledge.store.mirror_latch` shares between requests: for each kind of
    # proof the group whose proof has not taken a slot yet, and every proof task alive.
    proof_waiting: dict[str, Any]
    proof_tasks: set[asyncio.Task[None]]
    # For each kind of proof, the decided answer kept for later requests
    # (`mirror_latch.KeptAnswer`).
    kept_answers: dict[str, Any]
    _reconnect_lock: asyncio.Lock
    _coordination_idle: list[_CoordinationTransport]
    _disconnecting: bool

    def __init__(self) -> None:
        self._client: AsyncClient | None = None
        self._reconnect_lock = asyncio.Lock()
        self._ensure_state()

    def _ensure_state(self) -> None:
        """Reconnect and slot-gate state, created on first use so a client built with
        `__new__` (the unit-test idiom) has it too: the generation counter
        that makes a reconnect a no-op for a task whose failure another task
        already fixed, the in-flight count per generation that lets a
        replaced client close only once its last statement has finished, and
        the slot gate the size of the pool."""
        d = self.__dict__
        d.setdefault("_generation", 0)
        d.setdefault("_inflight", {})
        d.setdefault("_retired", {})
        if "_slots" not in d:
            limit = int(settings.ch_pool_maxsize)
            share = max(1, limit // 2)
            d["_slots"] = TenantPool(lambda: limit) if limit > 0 else None
            d["_share_slots"] = TenantPool(lambda: share) if limit > 0 else None
        d.setdefault("_stream_slots", asyncio.Semaphore(STREAM_SLOTS))
        d.setdefault("_heartbeat_slots", asyncio.Semaphore(HEARTBEAT_SLOTS))
        d.setdefault("_proof_slots", asyncio.Semaphore(PROOF_SLOTS))
        d.setdefault("proof_waiting", {})
        d.setdefault("proof_tasks", set())
        d.setdefault("kept_answers", {})
        # Transports the last proofs returned, at most `PROOF_SLOTS`: a full gate of
        # proofs builds no driver.
        d.setdefault("_coordination_idle", [])
        d.setdefault("_disconnecting", False)
        if "_reconnect_lock" not in d:
            d["_reconnect_lock"] = asyncio.Lock()

    @asynccontextmanager
    async def coordination_session(
        self, *, stage: Callable[[str], None] | None = None
    ) -> AsyncIterator[None]:
        """Own one transport while keeping the checked session and original client pin.

        The session sends no statement of its own. The caller's first statement creates
        the ClickHouse session (`session_check=0`) and every later one requires it
        (`session_check=1`): a session is never recreated, and one that sends no
        statement creates none. Every step still attests the backend.
        It holds one of the `PROOF_SLOTS` until the block exits, and its statements take
        no pool slot and no traffic-class settings.
        `stage` is told `gate` and `channel` as the wait for a slot and the channel open
        each begin: a session refused while it is entered never reaches its caller, so
        the caller times the entry by these names. `channel` stays ahead of the session's
        first statement: a shared proof closes its group and starts its deadline there.
        """
        report = stage or _unreported
        if self.coordination_refused():
            raise CoordinationSessionLost()
        session = _CoordinationSession(self, self.client, self.generation, uuid.uuid4().hex)
        configuration = dict(self._connection_config)
        report("gate")
        # No statement's wait bounds this one. A proof's first session waits for as long
        # as a request waits for the proof, each inside its own deadline; a later
        # session of the same proof waits inside the proof's deadline.
        await self._proof_slots.acquire()
        token = _coordination_session.set(session)
        failed = True
        try:

            async def open_channel() -> None:
                # Own it before the guarded call's final generation/identity check.
                while self._coordination_idle:
                    idle = self._coordination_idle.pop()
                    if idle.current(self):
                        session.channel = idle.channel
                        return
                    idle.channel._force_close()
                session.channel = await _make_driver(
                    configuration, connector_limit=1, coordination=True
                )

            report("channel")
            await self._with_retry("coordination_session", open_channel, cls="read")
            yield
            failed = False
        finally:
            reusable = not failed and not session.closed and session.inflight == 0
            session.closed = True
            _coordination_session.reset(token)
            try:
                await self._return_coordination_transport(session, configuration, reusable)
            finally:
                self._proof_slots.release()

    def coordination_refused(self) -> bool:
        """Whether `coordination_session` refuses the caller where it stands: inside a
        session, under an analyst identity, or on a client that is disconnecting. A
        caller whose session is entered by another task asks this itself, since that
        task carries none of its context."""
        self._ensure_state()
        return (
            _coordination_session.get() is not None
            or _analyst_var.get() is not None
            or self._disconnecting
        )

    async def _return_coordination_transport(
        self, session: _CoordinationSession, configuration: dict[str, Any], reusable: bool
    ) -> None:
        if session.channel is None:
            return
        transport = _CoordinationTransport(
            session.driver, session.generation, configuration, session.channel
        )
        if not reusable or not transport.current(self):
            # A failed or still-running proof must never lend its channel to another owner.
            session.channel._force_close()
        else:
            # Returned while the session still holds its slot, and a driver is built only
            # when none is idle: the gate keeps this list at `PROOF_SLOTS`.
            self._coordination_idle.append(transport)

    @property
    def connected(self) -> bool:
        return self._client is not None

    async def connect(self) -> None:
        limit = int(settings.ch_pool_maxsize)
        # Streaming reads and heartbeats have slots beside the pool; 0 is unbounded.
        # A coordination session opens a transport of its own and needs no room here.
        connector_limit = limit + STREAM_SLOTS + HEARTBEAT_SLOTS if limit > 0 else 0
        configuration = connection_kwargs()
        client = await _make_driver(configuration, connector_limit=connector_limit)
        # Settled before any task can use it: a reconnect publishes it only now.
        await _turn_off_unsafe_condition_cache(client)
        self._client = client
        self._connection_config = configuration
        self._disconnecting = False
        # Shared work: it fills process-wide state, and a reconnect may run inside a
        # statement that holds a share slot or a best-effort claim's width slot, which the
        # probe must not wait on.
        with shared_work():
            await _probe_vector_state(self)

    async def disconnect(self) -> None:
        self._ensure_state()
        self._disconnecting = True
        idle, self._coordination_idle = self._coordination_idle, []
        # Tests and the CLI may connect again to another server or database, so the kept
        # answers go. _reconnect keeps them: a serving process's settings do not change.
        self.kept_answers.clear()
        proofs = list(self.proof_tasks)
        for proof in proofs:
            proof.cancel()
        try:
            # A cancelled proof refuses its requests and returns its slot and its channel
            # before the drivers close.
            await asyncio.gather(*proofs, return_exceptions=True)
            retired = list(self._retired.values())
            self._retired.clear()
            for old in retired:
                try:
                    await old.close()
                except Exception:  # noqa: BLE001 — closing is best effort
                    pass
            if self._client is not None:
                await self._client.close()
                self._client = None
        finally:
            for kept, transport in enumerate(idle):
                try:
                    await transport.channel.close()
                except BaseException:
                    # A close that was cut short leaves no kept transport open.
                    for unclosed in idle[kept:]:
                        unclosed.channel._force_close()
                    raise

    @property
    def client(self) -> AsyncClient:
        if self._client is None:
            raise RuntimeError("ClickHouse client not connected; call connect() first")
        return self._client

    def _statement_client(self) -> AsyncClient:
        if session := _coordination_session.get():
            session.check(self)
            if session.channel is None:
                session.closed = True
                raise CoordinationSessionLost()
            return session.channel
        return self.client

    @property
    def generation(self) -> int:
        self._ensure_state()
        return int(self._generation)

    async def _reconnect(self, seen: int | None = None) -> None:
        """Replace the shared client with a fresh one.

        `seen` is the generation the caller's failed statement ran on. Under
        the lock, a caller whose generation is already behind returns at
        once and retries on the client another task built — N tasks that
        fail together cost one reconnect, not N. The new client is built
        BEFORE the old one is retired, so no task ever observes "not
        connected"; the old client closes when its last in-flight statement
        finishes (or now, when none is), never under a task still using it.
        A failed connect leaves the old client in place and raises."""
        self._ensure_state()
        async with self._reconnect_lock:
            if seen is not None and self._generation != seen:
                return
            old = self._client
            old_gen = self._generation
            await self.connect()  # assigns self._client on success only
            self._generation = old_gen + 1
            if old is not None:
                if self._inflight.get(old_gen, 0) > 0:
                    self._retired[old_gen] = old
                else:
                    try:
                        await old.close()
                    except Exception:  # noqa: BLE001 — closing is best effort
                        pass
            log.info("ch: reconnected after transient failure (generation %d)", self._generation)

    async def _retire_if_done(self, gen: int) -> None:
        if self._inflight.get(gen, 0) > 0:
            return
        self._inflight.pop(gen, None)
        old = self._retired.pop(gen, None)
        if old is not None:
            try:
                await old.close()
            except Exception:  # noqa: BLE001 — closing is best effort
                pass

    async def _bounded(self, op_name: str, cls: str, fn: Callable[[], Awaitable[Any]]) -> Any:
        """Run `fn` once under the class deadline, counted against the
        generation it started on."""
        global _POOL_TIMEOUTS_TOTAL
        gen = int(self._generation)
        self._inflight[gen] = self._inflight.get(gen, 0) + 1
        limit = class_timeout_s(cls)
        try:
            if limit <= 0:
                return await fn()
            try:
                async with asyncio.timeout(limit) as cm:
                    return await fn()
            except TimeoutError:
                if not cm.expired():
                    raise
                _POOL_TIMEOUTS_TOTAL += 1
                from server.core.errors import BackendTimeoutError

                log.warning(
                    "ch %s: %s statement ran past its %.0f s deadline; slot released, not retried",
                    op_name,
                    cls,
                    limit,
                )
                raise BackendTimeoutError(
                    f"ClickHouse {cls} statement exceeded {limit:g} s",
                    statement_class=cls,
                    timeout_s=limit,
                ) from None
        finally:
            self._inflight[gen] = self._inflight.get(gen, 1) - 1
            await self._retire_if_done(gen)

    async def _acquire_slot(self, op_name: str, key: str, *, retry: bool = False) -> bool:
        """Take one pool slot for `key` or raise 503 OVERLOADED after `ch_pool_wait_ms`; with
        `retry` (a share holder), a second wait after `_POOL_RETRY_AFTER_S` before refusing.
        Returns whether a slot was taken (False when the gate is off)."""
        global _POOL_IN_USE
        pool = self._slots
        wait_ms = int(settings.ch_pool_wait_ms)
        if pool is None or wait_ms <= 0:
            return False
        took = await _POOL_WAITING.acquire(pool, key, wait_ms / 1000.0)
        if not took and retry:
            # Back off as a client does after a 503, out of the queue, so the requests
            # waiting behind it go first.
            await asyncio.sleep(_POOL_RETRY_AFTER_S)
            took = await _POOL_WAITING.acquire(pool, key, wait_ms / 1000.0)
        if not took:
            raise _refusal(
                op_name,
                f"no pool slot within {wait_ms} ms (limit {int(settings.ch_pool_maxsize)}, "
                f"in use {_POOL_IN_USE}, waiting {_POOL_WAITING.count})",
                "every ClickHouse connection of this process is busy; retry shortly",
            )
        _POOL_IN_USE += 1
        return True

    async def _acquire_share(self, op_name: str, cls: str, key: str) -> TenantPool | None:
        """Take one share slot for `key` for a statement of a `bulk_share()` block, waiting
        up to `class_timeout_s(cls)` (0: no ceiling), or raise 503 OVERLOADED. Returns the
        share the slot was taken from, or None outside a block or when the share or the
        pool gate is off."""
        global _SHARE_IN_USE
        share = self._share_slots
        if share is None or not _bulk_share_var.get() or int(settings.ch_pool_wait_ms) <= 0:
            return None
        limit = class_timeout_s(cls)
        started = time.monotonic()
        took = await _SHARE_WAITING.acquire(share, key, limit)
        request_work.note_share_wait((time.monotonic() - started) * 1000.0)
        if not took:
            raise _refusal(
                op_name,
                f"no share slot within {limit:g} s (share in use {_SHARE_IN_USE}, "
                f"waiting {_SHARE_WAITING.count})",
                "the share of this process's ClickHouse connections that wide fan-outs may "
                "hold stayed busy past the statement's deadline; retry shortly",
            )
        _SHARE_IN_USE += 1
        request_work.note_share_held(1)
        return share

    def _release_share(self, share: TenantPool, key: str) -> None:
        global _SHARE_IN_USE
        _SHARE_IN_USE -= 1
        request_work.note_share_held(-1)
        share.give(key)

    def _release_slot(self, key: str) -> None:
        global _POOL_IN_USE
        _POOL_IN_USE -= 1
        if self._slots is not None:
            self._slots.give(key)

    async def _guard_schema(
        self, op_name: str, sql: str, cls: str, *, insert_table: str | None = None
    ) -> None:
        # The pending set's ledger refresh is the process's: outside a best-effort block,
        # whose refusal would leave the guard idle for every request until its next refresh.
        session = _coordination_session.get()
        if session is None:
            with shared_work(), _service_identity():
                await guard_pending_schema(op_name, sql, cls, insert_table=insert_table)
            return
        try:
            session.check(self)
            # The advisory ledger refresh uses the global client, outside the proof and
            # outside the analyst's login.
            with shared_work(), _service_identity():
                await guard_pending_schema(op_name, sql, cls, insert_table=insert_table)
            session.check(self)
        except BaseException:
            session.closed = True
            raise

    async def _with_retry(  # type: ignore[no-untyped-def]
        self,
        op_name: str,
        fn,
        *,
        cls: str = "read",
    ):
        """Run `fn` under the slot gate and the class deadline, with the
        retry ladder: a transient network failure is retried exactly once on
        a fresh connection (every INSERT carries a deduplication token, so a
        retried batch lands once); a replica-bound server error gets up to two
        more connections; a class deadline and every other error raise at once."""
        self._ensure_state()
        key = current_key()
        claim = await self._hold_best_effort(op_name, key)
        session = _coordination_session.get()
        took = False
        share: TenantPool | None = None
        took_heartbeat = False
        counted: scan_slots.Statement | None = None
        if session is not None:
            session.inflight += 1
        try:
            if session is not None:
                session.check(self)
            if _heartbeat_slot_var.get():
                await acquire_slot(self._heartbeat_slots, "heartbeat connection")
                took_heartbeat = True
            elif session is None:
                # A coordination session holds one of `PROOF_SLOTS` and sends on its own
                # transport: its statements wait for no pool slot. A best-effort statement
                # never waits, so it takes no share slot and no scan slot.
                if claim is None:
                    if cls == "read":
                        counted = await scan_slots.start()
                    share = await self._acquire_share(op_name, cls, key)
                took = await self._acquire_slot(op_name, key, retry=share is not None)
            if session is not None:
                session.check(self)
                result = await self._bounded(op_name, cls, fn)
                session.check(self)
                return result
            return await self._retry_ladder(op_name, fn, cls=cls)
        except BaseException:
            if session is not None:
                session.closed = True
            raise
        finally:
            if session is not None:
                session.inflight -= 1
            if took_heartbeat:
                self._heartbeat_slots.release()
            if took:
                self._release_slot(key)
            if share is not None:
                self._release_share(share, key)
            if counted is not None:
                counted.end()
            if claim is not None:
                claim.slots.in_use -= 1
                claim.width.release()

    async def _hold_best_effort(self, op_name: str, key: str) -> BestEffortClaim | None:
        """Count a statement of a `best_effort()` block against its kind's slots, once one
        of its caller's (`width`) is free, or raise BusyError, before it is sent, when its
        kind's are held or the pool has no slot free for `key` at once. None outside such a
        block."""
        claim = _best_effort_var.get()
        if claim is None:
            return None
        await claim.width.acquire()
        pool = self._slots
        if claim.slots.in_use >= claim.slots.limit or (pool is not None and pool.full(key)):
            claim.width.release()
            claim.refused = True
            request_work.note_ch_refused()
            raise BusyError(f"no ClickHouse slot free for best-effort work ({op_name})")
        claim.slots.in_use += 1
        claim.held = True
        return claim

    async def _retry_ladder(self, op_name: str, fn, *, cls: str):  # type: ignore[no-untyped-def]
        """`_attempts`, with a 241 against the server's or the user's memory (shared by
        every query) answered as a retryable 503, whichever attempt met it. A statement's
        own cap is the caller's (`_raise_if_caller_cap`)."""
        try:
            return await self._attempts(op_name, fn, cls=cls)
        except Exception as e:
            if is_shared_memory_limit(e):
                raise _short_of_memory(op_name, e) from e
            raise

    async def _attempts(self, op_name: str, fn, *, cls: str):  # type: ignore[no-untyped-def]
        seen = int(self._generation)
        try:
            return await self._bounded(op_name, cls, fn)
        except Exception as e:
            if is_transient_network_error(e):
                log.warning(
                    "ch %s: transient %s, reconnecting and retrying",
                    op_name,
                    type(e).__name__,
                )
                try:
                    await self._reconnect(seen)
                    return await self._bounded(op_name, cls, fn)
                except Exception as retry_error:
                    if not is_transient_network_error(retry_error):
                        raise
                    raise BackendUnavailableError(
                        "ClickHouse is unavailable; check /v1/health and the server logs, "
                        "then restart it with `loom up`.",
                        operation=op_name,
                    ) from retry_error
            _raise_if_caller_cap(e)
            if not is_replica_bound_error(e):
                raise
            last: BaseException = e
            for attempt in range(1, settings.ch_replica_bound_retries + 1):
                log.warning(
                    "ch %s: replica-bound server error (%s), retry %d/%d on a new connection",
                    op_name,
                    str(last)[:80],
                    attempt,
                    settings.ch_replica_bound_retries,
                )
                await self._reconnect(int(self._generation))
                try:
                    return await self._bounded(op_name, cls, fn)
                except Exception as e2:
                    if not is_replica_bound_error(e2):
                        raise
                    last = e2
            raise last from None

    async def query_one(
        self,
        sql: str,
        params: dict[str, Any] | None = None,
    ) -> dict[str, Any] | None:
        """Execute a SELECT and return the first row as a dict, or None if no rows."""

        result = await self._query_fail_open("query_one", sql, params)
        rows = result.result_rows
        if not rows:
            return None
        return dict(zip(result.column_names, rows[0], strict=False))

    async def _query_fail_open(
        self,
        op_name: str,
        sql: str,
        params: dict[str, Any] | None,
        settings: dict[str, Any] | None = None,
        external_data: ExternalData | None = None,
    ) -> Any:
        """Run a SELECT with the standard retry; if the server rejects the
        quantized-codes setting (a replica that does not know it), turn the
        setting off for this process and run the query once
        more without the fragment. The codec path is a speed-up; a read that
        fails for want of it is the wrong trade."""
        bound = driver_params(params)  # refused before the schema guard and the pool slot
        # Passed only with tables, so every other read, chDB's included, is sent as before.
        payload: dict[str, Any] = (
            {"external_data": external_data} if external_data is not None else {}
        )

        async def _q(text: str) -> Any:
            res = await self._statement_client().query(
                text,
                parameters=bound,
                settings=statement_settings(text, settings, cls="read"),
                **payload,
                **_reader_auth(),
            )
            note_result_summary(res)
            return res

        await self._guard_schema(op_name, sql, "read")
        try:
            return await self._with_retry(op_name, lambda: _q(sql), cls="read")
        except Exception as e:
            if not is_unknown_quantized_setting(e):
                raise
            stripped = strip_quantized_setting(sql)
            from server.core.vectors import quantized_setting

            if quantized_setting.quantized_codes_supported():
                log.warning(
                    "ch %s: a replica rejected %s (%s); turning the setting off for "
                    "this process and retrying without it",
                    op_name,
                    QUANTIZED_SETTING,
                    str(e)[:80],
                )
                quantized_setting.set_quantized_codes_supported(False)
            if stripped == sql:
                raise
            return await self._with_retry(op_name, lambda: _q(stripped), cls="read")

    async def query_all(
        self,
        sql: str,
        params: dict[str, Any] | None = None,
        *,
        settings: dict[str, Any] | None = None,
        external_data: ExternalData | None = None,
    ) -> list[dict[str, Any]]:
        """A SELECT's rows as dicts. `external_data` sends tables in the request's body,
        which ClickHouse does not log, unlike a parameter, which it writes into the
        statement's text in `system.query_log`."""
        result = await self._query_fail_open("query_all", sql, params, settings, external_data)
        return [dict(zip(result.column_names, row, strict=False)) for row in result.result_rows]

    async def query_columns(
        self, sql: str, params: dict[str, Any] | None = None
    ) -> tuple[list[str], list[str], list[tuple[Any, ...]]]:
        """A SELECT's column names, column type names and rows, for a statement
        whose columns the caller does not know (two columns may share a name)."""
        result = await self._query_fail_open("query_columns", sql, params)
        types = [t.name for t in result.column_types]
        return list(result.column_names), types, [tuple(r) for r in result.result_rows]

    async def raw_bytes(
        self,
        sql: str,
        params: dict[str, Any] | None = None,
        *,
        settings: dict[str, Any] | None = None,
    ) -> bytes:
        """A statement's whole output as bytes: a SELECT's (`FORMAT RawBLOB` for one String
        value), or a `SYSTEM … ON CLUSTER` statement's status rows; read under one pool slot
        like any query. `settings` are this statement's own ClickHouse settings."""
        bound = driver_params(params)  # refused before the schema guard and the pool slot

        async def _q() -> bytes:
            return await self._statement_client().raw_query(
                sql,
                parameters=bound,
                settings=statement_settings(sql, settings, cls="read"),
                **_reader_auth(),
            )

        await self._guard_schema("raw_bytes", sql, "read")
        return bytes(await self._with_retry("raw_bytes", _q, cls="read"))

    @asynccontextmanager
    async def raw_stream(
        self,
        sql: str,
        params: dict[str, Any] | None = None,
        *,
        settings: dict[str, Any] | None = None,
    ) -> AsyncIterator[AsyncIterator[bytes]]:
        """A SELECT's output as raw byte chunks (`FORMAT RawBLOB` for one String value), for
        a body too large to buffer. Opening is retried like any read; the stream holds one
        of the `STREAM_SLOTS` until the block exits, not a pool slot, since the client sets
        how long that takes. `settings` are this statement's own ClickHouse settings."""

        if session := _coordination_session.get():
            session.closed = True
            raise CoordinationSessionLost()
        bound = driver_params(params)  # refused before the schema guard and the stream slot
        held: list[int] = []  # the generation whose client opened the stream

        async def _open() -> Any:
            # The client and generation this attempt runs on, taken together; the
            # response belongs to that client, which a reconnect may retire.
            gen, client = int(self._generation), self.client
            stream = await client.raw_stream(
                sql,
                parameters=bound,
                settings=statement_settings(sql, settings, cls="read"),
                **_reader_auth(),
            )
            # Held before `_bounded` drops its count, so the client is never
            # closed between opening and the stream's end.
            self._inflight[gen] = self._inflight.get(gen, 0) + 1
            held.append(gen)
            return stream

        self._ensure_state()
        await self._guard_schema("raw_stream", sql, "read")
        await acquire_slot(self._stream_slots, "streaming read")
        try:
            stream = await self._retry_ladder("raw_stream", _open, cls="read")
            async with stream:
                yield stream
        finally:
            for gen in held:
                self._inflight[gen] = self._inflight.get(gen, 1) - 1
                await self._retire_if_done(gen)
            self._stream_slots.release()

    async def execute(
        self,
        sql: str,
        params: dict[str, Any] | None = None,
        *,
        settings: dict[str, Any] | None = None,
        external_data: ExternalData | None = None,
    ) -> None:
        """Execute a non-returning statement (INSERT, ALTER, DDL). The class
        deadline follows the leading keyword. A raw INSERT
        gets a deduplication token from its text and parameters, so the
        driver's retry after a peer close cannot land it twice. `settings` are
        this statement's own ClickHouse settings. Large typed batches can use
        `external_data` instead of oversized HTTP parameter fields. Each attempt of an
        INSERT starts only before the request's write deadline (`write_deadline`), and
        each attempt of any statement only once the block's check passes
        (`checked_attempts`)."""
        bound = driver_params(params)  # refused before the schema guard and the pool slot
        cls = statement_class(sql)
        inserts = _leading_keyword(sql) == "INSERT"
        extra: dict[str, Any] | None = dict(settings) if settings else None
        if inserts:
            # Refused before the schema guard and the pool slot; each attempt checks again.
            write_deadline.check("a ClickHouse insert")
            token = insert_dedup_token(
                "sql", [sql], [{sql: sorted((params or {}).items())}], uuid.uuid4().hex
            )
            extra = dedup_settings(token, extra)

        async def _q() -> None:
            _check_attempt()
            if inserts:
                write_deadline.check("a ClickHouse insert")
            payload: dict[str, Any] = (
                {"external_data": external_data} if external_data is not None else {}
            )
            res = await self._statement_client().command(
                sql,
                parameters=bound,
                settings=statement_settings(sql, extra, cls=cls),
                **payload,
            )
            note_result_summary(res)

        await self._guard_schema("execute", sql, cls)
        await self._with_retry("execute", _q, cls=cls)

    async def insert(
        self,
        table: str,
        rows: list[dict[str, Any]],
        settings: dict[str, Any] | None = None,
        *,
        required_columns: Set[str] = frozenset(),
    ) -> None:
        """Batch insert via the native typed insert path. `settings` forwards
        CH query settings. An `insert_deduplication_token` in `settings`
        replaces the per-batch token.

        For the ledger tables in `PROJECTED_TABLES`, columns the live table
        does not have are dropped from the statement — one WARNING per
        (table, column) per process — instead of failing the batch. A process
        running code newer than the service's schema (an isolated server, or
        the deployment between an image build and its boot migration) then
        loses a column's values, not its rows.

        `required_columns` must occur in every row and every INSERT attempt;
        they are never projected away when cached or live schema is behind. Each attempt
        starts only before the request's write deadline (`write_deadline`) and once the
        block's check passes (`checked_attempts`)."""
        if not rows:
            return
        # Refused before the reads and the bookkeeping it makes for the rows; each attempt
        # checks again.
        write_deadline.check("a ClickHouse insert")
        required = frozenset(required_columns)
        _validate_required_insert_columns(table, rows, required)
        # Before the DESCRIBE — that read is the first statement
        # to raise code 60 against a table the service does not have yet.
        if session := _coordination_session.get():
            session.closed = True
            raise CoordinationSessionLost()
        await self._guard_schema("insert", "", "write", insert_table=table)
        from server.core import retention_stamps, rmt_carry

        # Every row of a table under namespace retention leaves with its target's stamps.
        send_by = await retention_stamps.stamp_rows(self, table, rows)
        token = retention_stamps.send_by(send_by)
        try:
            if not rmt_carry.carries(table):
                await self._insert_batch(table, rows, settings, required)
            else:
                async with rmt_carry.writing():
                    # A version row keeps the columns a newer build's migration added.
                    for batch in await rmt_carry.carry_unknown_columns(self, table, rows):
                        await self._insert_batch(table, batch, settings, required)
        finally:
            retention_stamps.reset_send_by(token)
        # Once per call, after the last batch; a stamp that fails fails the write.
        from server.core import write_stamps

        await write_stamps.stamp_direct(table, rows)

    async def _insert_batch(
        self,
        table: str,
        rows: list[dict[str, Any]],
        settings: dict[str, Any] | None,
        required_columns: frozenset[str] = frozenset(),
    ) -> None:
        # A coded vector column needs every row at full length.
        from server.core.vectors import codes_state, placeholders

        await codes_state.refuse_other_widths(table, rows)  # skips the empty vectors
        padded = placeholders.pad_rows(table, rows)
        try:
            await self._insert_rows(table, rows, settings, required_columns)
            return
        except Exception as e:
            if error_code(e) != WIDTH_MISMATCH_CODE:
                raise
            refused = e
        # A table rebuilt at another width since the last reading: refuse a
        # vector the caller wrote, else size the placeholders again (one retry).
        refused_at = time.monotonic()
        sized = {c: len(rows[i][c]) for i, c in padded}
        placeholders.unpad(rows, padded)
        await codes_state.refuse_on_fresh_widths(table, rows, since=refused_at)
        placeholders.pad_rows(table, rows)
        # Compare with the lengths the refused attempt sent, not the reading
        # before it: a background probe may have published the new width mid-insert.
        if all(codes_state.stored_width(table, c) == n for c, n in sized.items()):
            raise refused  # the fresh reading does not explain it
        await self._insert_rows(table, rows, settings, required_columns)

    async def _fenced_insert(
        self,
        table: str,
        data: list[list[Any]],
        columns: list[str],
        type_names: list[str] | None,
        stored: frozenset[str] | None,
        settings: dict[str, Any],
        deadline: float,
    ) -> Any:
        """A carried or leased batch, sent as `_fenced_statement` in place of the
        driver's plain INSERT (the first block carries the statement). chDB has no
        request body for `input()` to read, so on Lite the chDB client stages the rows
        and selects them under the same guard (`AsyncChdbClient.fenced_insert`)."""
        ctx = await self.client.create_insert_context(
            table, columns, column_type_names=type_names, settings=settings
        )
        types = [t.name for t in ctx.column_types]
        condition = _fenced_condition(table, stored, deadline)
        # Only the chDB client has `fenced_insert`.
        chdb_fenced_insert = getattr(self.client, "fenced_insert", None)
        if chdb_fenced_insert is not None:
            return await chdb_fenced_insert(
                qualify(table),
                data,
                column_names=list(ctx.column_names),
                column_type_names=types,
                condition=condition,
                settings=settings,
            )
        statement = _fenced_statement(table, list(ctx.column_names), types, condition).encode()
        blocks = ctx.next_block

        def fenced() -> Any:
            for block in blocks():
                yield block._replace(prefix=statement) if block.prefix else block

        ctx.next_block = fenced  # type: ignore[method-assign]
        ctx.data = data
        return await self.client.data_insert(ctx)

    async def _insert_rows(
        self,
        table: str,
        rows: list[dict[str, Any]],
        settings: dict[str, Any] | None,
        required_columns: frozenset[str] = frozenset(),
    ) -> None:
        _validate_required_insert_columns(table, rows, required_columns)
        columns = list(rows[0].keys())
        project_onto_table = table in PROJECTED_TABLES
        if project_onto_table:
            columns = await self._project_columns(table, columns, required_columns)
        # Rows must agree on their key set: the column list comes from row 0,
        # so a row missing a key would raise a bare KeyError deep in the
        # driver (and a row with an extra key would silently drop it). Name
        # the offending row and columns instead.
        want = set(rows[0].keys())
        for i, r in enumerate(rows):
            have = set(r.keys())
            if have != want:
                missing = sorted(want - have)
                extra = sorted(have - want)
                raise ValueError(
                    f"insert {table}: row {i} keys differ from row 0 — "
                    f"missing {missing}, extra {extra}"
                )
        # The driver asks the server for the column types of
        # every insert it is not told them for — one `DESCRIBE TABLE` round
        # trip per insert (thousands an hour for the ledgers, each a pooled
        # connection held for a trip that returns nothing new). The
        # types are read once per table per process and handed to the driver;
        # a schema that has changed under the cache fails the insert once,
        # the entry is dropped, and the insert runs again with the driver
        # reading the column types itself.
        type_names = await self._column_type_names(table, columns)
        data = _insert_data(rows, columns, type_names)

        # One token per batch, drawn once here, so every
        # attempt below — loom's retry, the re-describe retries and the
        # driver's own retry after a peer close — names the same batch
        # and ClickHouse keeps one copy. A caller's token names the row's
        # identity instead, so two writers of one row land it once.
        token = (settings or {}).get("insert_deduplication_token") or insert_dedup_token(
            table, list(rows[0].keys()), rows, uuid.uuid4().hex
        )
        from server.core import rmt_carry

        send_clock = None
        if rmt_carry.sent_under_lease() and not rmt_carry.carries(table):
            # An external record can have a different server clock from the
            # deployment. Measure its receiver before the send holds a slot.
            send_clock = await rmt_carry.measure_send_clock(self)

        async def _q() -> None:
            from server.core import retention_stamps

            # Every attempt, a retry's included: a plain insert has no start fence.
            _check_attempt()
            write_deadline.check("a ClickHouse insert")
            # No attempt starts with stamps older than a writer may keep them.
            retention_stamps.refuse_late_send(table)
            # A carried batch is guarded by the lists it was built against: one
            # that arrives after an ALTER added a column it lacks lands nothing.
            stored = rmt_carry.fence_columns(table) if rmt_carry.carries(table) else None
            # One sent under a lease starts by the lease's end and runs no longer than an
            # erasure waits for it (`pg.insert_bound_s`), carried or not.
            leased = rmt_carry.sent_under_lease()
            guarded = stored is not None or leased
            # A guarded batch is one synchronous statement whatever mode its caller
            # asked for, and the token's switch follows the mode the batch is sent in.
            mode = {**(settings or {}), "async_insert": 0} if guarded else settings
            attempt = query_settings(dedup_settings(token, mode))
            if not guarded:
                res = await self.client.insert(
                    table,
                    data,
                    column_names=columns,
                    column_type_names=type_names,
                    settings=_with_request_query_id(_apply_class_timeout(attempt, "write")),
                )
            else:
                fenced = _apply_class_timeout(attempt, "write")
                if leased or "max_execution_time" not in fenced:
                    fenced["max_execution_time"] = write_limit_s()
                fenced = _with_request_query_id(fenced)
                # A known id per send, naming this process: a cut-off write is held
                # until the server says this query ended (`rmt_carry.writing`), and a
                # boot waits for one a killed process left running (`await_acks`).
                fenced["query_id"] = rmt_carry.carry_query_id(
                    str(fenced.get("query_id") or uuid.uuid4().hex)
                )
                deadline = (
                    rmt_carry.clock_send_deadline(send_clock)
                    if send_clock is not None
                    else rmt_carry.send_deadline()
                )
                rmt_carry.note_send(
                    str(fenced["query_id"]), deadline, float(fenced["max_execution_time"])
                )
                try:
                    res = await self._fenced_insert(
                        table, data, columns, type_names, stored, fenced, deadline
                    )
                    rmt_carry.note_ended(str(fenced["query_id"]))
                except Exception as e:
                    if error_code(e) not in (None, *_NOT_ENDED_CODES):
                        # The server's own error for this query: it is over.
                        rmt_carry.note_ended(str(fenced["query_id"]))

                    late = late_send(e, f"rmt carry: a write to {table}")
                    if late is not None:
                        raise late from None  # a fresh send gets a new deadline
                    if not is_throw_if_refusal(e, FENCE_MESSAGE):
                        raise
                    rmt_carry.invalidate(table)

                    # The table gained a column these rows lack: retry with fresh lists.
                    raise BackendUnavailableError(
                        f"rmt carry: {table} changed under this write; retry"
                    ) from None
            note_result_summary(res)

        async def _run() -> None:
            await self._with_retry("insert", _q, cls="write")

        try:
            await _run()
        except Exception as e:
            from server.core.errors import LoomServerError

            # The re-describe ladder below re-runs the INSERT; never for a
            # refused slot, a cut deadline or an attempt check that refuses.
            if isinstance(e, LoomServerError) or error_code(e) == WIDTH_MISMATCH_CODE:
                raise
            _check_attempt()
            _validate_required_insert_columns(table, rows, required_columns)
            had_cache = type_names is not None or table in _COLUMN_TYPES
            _COLUMN_TYPES.pop(table, None)
            reprojected = columns
            if project_onto_table:
                # The cached column set may be stale (a migration ran, or the
                # first describe failed): re-describe, re-project, and retry
                # once with what the table has NOW.
                reprojected = await self._project_columns(
                    table, list(rows[0].keys()), required_columns
                )
            if reprojected != columns:
                columns = reprojected
                type_names = await self._column_type_names(table, columns)
                data = _insert_data(rows, columns, type_names)
            elif not had_cache:
                raise
            else:
                type_names = None
            await _run()
        # The write marks of the plane tables are kept in-process and
        # flushed every few seconds; then the domains' observers.
        try:
            from server.core import namespace_write_marks as _marks

            _marks.observe_insert(table, rows)
        except Exception:  # noqa: BLE001 — bookkeeping never fails a write
            pass
        for observe in _INSERT_OBSERVERS:
            try:
                observe(table, rows)
            except Exception:
                log.debug("ch insert observer %r failed", observe, exc_info=True)

    async def _live_column_types(self, table: str) -> dict[str, str] | None:
        """`{column: type}` of `table` from the per-process cache, filled by
        one `DESCRIBE TABLE`. None when the describe fails."""
        types = _COLUMN_TYPES.get(table)
        if types is not None:
            return types
        try:
            sql = f"DESCRIBE TABLE {table}"

            async def _d() -> Any:
                res = await self.client.query(sql, settings=statement_settings(sql, cls="read"))
                note_result_summary(res)
                return res

            res = await self._with_retry("describe", _d, cls="read")
            names = list(res.column_names)
            i_name, i_type = names.index("name"), names.index("type")
            types = {str(r[i_name]): str(r[i_type]) for r in res.result_rows}
        except Exception as e:  # noqa: BLE001 — the cache is an optimisation
            log.debug("ch insert: describe %s failed, driver will (%s)", table, e)
            return None
        _COLUMN_TYPES[table] = types
        return types

    async def _column_type_names(self, table: str, columns: list[str]) -> list[str] | None:
        """Column type names for `columns` of `table`, from a per-process
        cache filled by one `DESCRIBE TABLE`. None (driver asks the server
        itself) when the describe fails or a column is unknown to it."""
        types = await self._live_column_types(table)
        if types is None:
            return None
        try:
            return [types[c] for c in columns]
        except KeyError:
            return None

    async def _project_columns(
        self, table: str, columns: list[str], required_columns: frozenset[str] = frozenset()
    ) -> list[str]:
        """Keep required columns and optional columns present on the live table. One
        WARNING per (table, column) per process — the same column is missing
        on every flush until the migration runs. Unchanged when the describe
        fails: the driver then reports the real error."""
        types = await self._live_column_types(table)
        if types is None:
            return columns
        kept = [c for c in columns if c in types or c in required_columns]
        for c in columns:
            if c in types or c in required_columns or (table, c) in _PROJECTION_WARNED:
                continue
            _PROJECTION_WARNED.add((table, c))
            log.warning(
                "ch insert: %s has no column %r on this service (schema behind this "
                "build?) — dropping it from every %s insert until the migration runs",
                table,
                c,
                table,
            )
        return kept


def _validate_required_insert_columns(
    table: str, rows: list[dict[str, Any]], required_columns: frozenset[str]
) -> None:
    if not required_columns:
        return
    for index, row in enumerate(rows):
        missing = required_columns - row.keys()
        if missing:
            raise ValueError(
                f"insert {table}: row {index} lacks required columns {sorted(missing)}"
            )


# Per-process column types by table, for inserts. Bounded by
# the number of tables loom writes; dropped per table on an insert failure.
_COLUMN_TYPES: dict[str, dict[str, str]] = {}

# Ledger tables whose inserts are projected onto the live column set: rows
# here are telemetry a request or a pass has already finished — losing a new
# column's value is a gap, losing the row is a hole in the cost and audit series.
# loom.llm_response_cache joins them: a cache row a service behind the schema
# cannot store whole is still a row worth storing.
PROJECTED_TABLES: frozenset[str] = frozenset(
    {
        "loom.agent_events",
        "loom.audit_log",
        "loom.events",
        "loom.llm_response_cache",
        # the credit's `consumer` column; a
        # build ahead of the service's schema keeps writing the credit.
        "loom.memory_usage_events",
        # the receipt's `consumer` column; a build ahead of the service's schema
        # keeps the receipt, which then reads as naming no consumer.
        "loom.read_receipts",
    }
)
# (table, column) pairs already warned about — one line per process.
_PROJECTION_WARNED: set[tuple[str, str]] = set()


class ExternalCHClient(CHClient):
    """The statement wrapper for an operator's separately owned record database."""

    def __init__(
        self,
        *,
        host: str,
        port: int,
        secure: bool,
        database: str,
        username: str,
        password: str,
        address: str = "",
    ) -> None:
        super().__init__()
        self._connection: dict[str, Any] = dict(
            host=address or host,
            server_host_name=host if address else None,
            port=port,
            secure=secure,
            database=database,
            username=username,
            password=password,
        )
        self._slots = TenantPool(lambda: 2)
        # no brief reads a record database: its two slots take no share
        self._share_slots = None

    async def connect(self) -> None:
        # A record database has no Loom schema or vector-capability probes.
        client = await clickhouse_connect.get_async_client(
            **self._connection,
            compress=True,
            tz_source="server",
            send_receive_timeout=_driver_read_timeout_s(),
            connector_limit=2,
            connector_limit_per_host=2,
            settings={"session_timezone": "UTC", "async_insert": 0, "wait_for_async_insert": 1},
        )
        client.server_tz = UTC
        self._client = client


def describe_cache_clear() -> None:
    """Forget every cached column type. A test hook: nothing in the server
    calls it, so a column added under a running process reaches that table's
    projected inserts only after a restart or a failed insert drops the
    entry."""
    _COLUMN_TYPES.clear()
    _PROJECTION_WARNED.clear()


_ch = CHClient()


def get_client() -> CHClient:
    return _ch
