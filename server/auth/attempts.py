"""Attempt limits for the auth routes that run before a token exists to
rate-limit by (sign-up, sign-in, OIDC sign-in starts and workload-token
exchanges), and for the emails `grants.invite` and `namespace.join` send, whose
limits more sign-ups must not multiply.

The attempts are rows of `loom.auth_attempts`, so every Loom process of the
deployment counts the same ones. A key is stored as an HMAC keyed by the root
secret, never as the email or address it is: a plain hash of an IPv4 address
is reversed by hashing all of them.

What a refused attempt costs is bounded per process: a key this process saw
over its limit is refused without a query for `_KNOWN_OVER_S`, and at most
`auth_attempts_concurrency` checks run at once (`slot`), so a burst waits,
then is refused (429; 503 for an exchange), instead of taking the ClickHouse
pool every route shares.

Under the Postgres authority the attempts are counts of `loom.auth_attempts` in
Postgres, on its clock (`server.auth.pg_attempts`), copied from ClickHouse at the
upgrade's boot. A key that holds no row in its window there is admitted only from
a block of new-key admissions its process took for the kind (`admit_new`), so
the rows the keys nobody has seen write are bounded per window, while a key that
already holds a row is never refused by that bound. A key holds a row only while its
last attempt is in the window, so a spent bound refuses a person who has not tried
within it too (docs/architecture/security.md).
"""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import ipaddress
import math
import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from server.auth import pg_attempts
from server.core import pg, pg_copy
from server.core.ch import sequential_reads
from server.core.ch_writes import async_insert_settings
from server.core.repo_base import _default_client
from server.core.ttl_cache import TtlCache

TABLE = "loom.auth_attempts"
# Seconds a key seen over its limit is refused here without a query.
_KNOWN_OVER_S = 10.0
# Seconds a check waits for a free slot before it is refused.
_SLOT_WAIT_S = 1.0
# The kinds that count over a day (a row's kind less a `.ok` suffix); every other kind
# counts over at most an hour (`tests/unit/test_attempt_windows.py`). The upgrade's copy
# and the Postgres sweeps keep each row that long.
DAY_KINDS = frozenset({"invite.mail.address", "signup.org.identity", "signup.org.domain"})
# The kinds whose rows are kept a day: DAY_KINDS and their releases.
DAY_KINDS_KEPT = sorted(DAY_KINDS | {f"{k}.ok" for k in DAY_KINDS})
# How long a refused take of new-key admissions stays a health problem.
_FULL_FOR_S = 900.0  # not a setting: a health hint, as long as the sign-in state's


class Busy(Exception):
    """Every auth-check slot of this process stayed taken for `_SLOT_WAIT_S`."""


@dataclass(frozen=True)
class Attempts:
    """At most `limit` attempts of `kind` per key within `window_s` seconds."""

    kind: str
    limit: int
    window_s: int

    async def allow(self, key: str) -> bool:
        """Admit an attempt that counts whatever its outcome (a sign-up). An
        admitted one is recorded before its recount, so concurrent attempts
        each count the others that landed first and at most `limit` are
        admitted. A caller refused at the first count is not recorded, so one
        that keeps retrying is let in again as its attempts age out; one
        refused at the recount (it raced others past the first count) stays
        recorded. A process too busy to check refuses."""
        try:
            async with slot():
                return await _admit([(self, key)], released=False) is not None
        except Busy:
            return False

    async def blocked(self, key: str) -> bool:
        """Whether `key` is at its limit, recording nothing: for a limit that
        counts failures only (a wrong device code, a refused callback), checked
        before the attempt and `record`ed after one that failed; or to check a
        limit `allow` counts before another limit spends its room. A process too
        busy to check refuses."""
        known = (self.kind, _digest(key))
        if _known_over.get(known, 0.0) > _clock():
            return True
        try:
            async with slot():
                tallies = await _tallies([(self, key)], released=False)
        except Busy:
            return True
        n = tallies.get(known, 0)
        if n >= self.limit:
            _remember_over(known)
        # Under Postgres a key with no row is refused while its kind's new keys are.
        return n >= self.limit or (pg.enabled() and n == 0 and _new_keys_refused(self))

    async def record(self, key: str) -> None:
        """Count one failed attempt of `key`. Under Postgres a key that holds no row
        spends a new-key admission first, and with none left nothing is written."""
        if not pg.enabled():
            await _insert([(self.kind, key)], _at())
            return
        digest = _digest(key)
        if await pg_attempts.record_held(self.kind, digest, self.window_s):
            return
        if await admit_new(self.kind, self.window_s, _new_keys_limit()):
            await pg_attempts.insert([(self.kind, digest)])


@dataclass(frozen=True)
class Admission:
    """An admitted attempt: its gates and the time its rows carry, which its
    release repeats so the two leave the window together."""

    gates: list[tuple[Attempts, str]]
    at: datetime


async def allow_all(gates: list[tuple[Attempts, str]]) -> bool:
    """`Attempts.allow` under every (limit, key) at once, all of one window: the attempt is
    recorded under each gate or, refused at the first count, under none."""
    try:
        async with slot():
            return await _admit(gates, released=False) is not None
    except Busy:
        return False


async def admit(gates: list[tuple[Attempts, str]]) -> Admission | None:
    """Record one attempt that counts as a failure until `release`d (a
    sign-in) under every (limit, key) and say whether it may go on. As in
    `Attempts.allow`, the recount after the record bounds a concurrent
    burst. One refused at the recount is released under every gate, so a
    burst that raced past the first count does not lock a key longer, nor
    spend another gate's room. Run it in a `slot`."""
    return await _admit(gates, released=True)


async def release(admission: Admission) -> None:
    """An admitted attempt that succeeded, or never reached its check."""
    kinds_keys = [(f"{g.kind}.ok", key) for g, key in admission.gates]
    if pg.enabled():
        # Its key holds the admission's row: no new-key admission.
        await pg_attempts.insert([(k, _digest(key)) for k, key in kinds_keys], admission.at)
        return
    await _insert(kinds_keys, admission.at)


@asynccontextmanager
async def slot() -> AsyncIterator[None]:
    """One of this process's `auth_attempts_concurrency` auth checks; raises
    Busy when none frees within `_SLOT_WAIT_S`."""
    sem = _semaphore()
    try:
        await asyncio.wait_for(sem.acquire(), _SLOT_WAIT_S)
    except TimeoutError as e:
        raise Busy from e
    try:
        yield
    finally:
        sem.release()


_sem: tuple[Any, asyncio.Semaphore] | None = None
# (kind, key digest) → clock time until which it is known over its limit. The clock is
# wall time (`_clock`), so the cache keeps no expiry of its own.
_known_over: TtlCache[tuple[str, str], float] = TtlCache(
    math.inf, name="auth.attempts_over", maxsize=10_000, fresh_s=_KNOWN_OVER_S
)


def _semaphore() -> asyncio.Semaphore:
    """The slots of the running event loop (a test runs several loops)."""
    from server.settings import settings

    global _sem
    loop = asyncio.get_running_loop()
    if _sem is None or _sem[0] is not loop:
        _sem = (loop, asyncio.Semaphore(settings.auth_attempts_concurrency))
    return _sem[1]


def _clock() -> float:
    return time.time()


def _at() -> datetime:
    """Now on the ClickHouse server's clock, as the keyring last measured it."""
    from server.auth import keyring

    return keyring.server_now()


async def _admit(gates: list[tuple[Attempts, str]], *, released: bool) -> Admission | None:
    """`released`: the gates count failures (attempts less their releases)."""
    now = _clock()
    if any(_known_over.get((g.kind, _digest(key)), 0.0) > now for g, key in gates):
        return None
    tallies = await _tallies(gates, released=released)
    if _over(gates, _net(gates, tallies, released=released), with_this_one=False):
        return None
    if pg.enabled():
        for g, key in gates:
            new = tallies.get((g.kind, _digest(key)), 0) == 0
            if new and not await admit_new(g.kind, g.window_s, _new_keys_limit()):
                return None
        at = await pg_attempts.insert([(g.kind, _digest(key)) for g, key in gates])
        admission = Admission(gates, at)
    else:
        admission = Admission(gates, _at())
        await _insert([(g.kind, key) for g, key in gates], admission.at)
    if not _over(gates, await _counts(gates, released=released), with_this_one=True):
        return admission
    if released:
        await release(admission)
    return None


def _over(gates: list[tuple[Attempts, str]], counts: list[int], *, with_this_one: bool) -> bool:
    """Whether any gate's count leaves no room for this attempt, and remember
    each such key for `_KNOWN_OVER_S`."""
    over = False
    for n, (g, key) in zip(counts, gates, strict=True):
        if n > g.limit or (n == g.limit and not with_this_one):
            _remember_over((g.kind, _digest(key)))
            over = True
    return over


def _remember_over(key: tuple[str, str]) -> None:
    _known_over.put(key, _clock() + _KNOWN_OVER_S)


async def _counts(gates: list[tuple[Attempts, str]], *, released: bool) -> list[int]:
    """Each gate's attempts in its window, less its `.ok` releases when
    `released`."""
    return _net(gates, await _tallies(gates, released=released), released=released)


def _net(
    gates: list[tuple[Attempts, str]], n: dict[tuple[str, str], int], *, released: bool
) -> list[int]:
    if not released:
        return [n.get((g.kind, _digest(key)), 0) for g, key in gates]
    return [
        max(0, n.get((g.kind, _digest(key)), 0) - n.get((f"{g.kind}.ok", _digest(key)), 0))
        for g, key in gates
    ]


async def _tallies(
    gates: list[tuple[Attempts, str]], *, released: bool
) -> dict[tuple[str, str], int]:
    """The attempts in the gates' window of each (kind, key digest), the `.ok` releases'
    kinds too when `released`."""
    windows = {g.window_s for g, _ in gates}
    if len(windows) != 1:
        raise ValueError("limits counted together share one window")
    kinds = [(g.kind, f"{g.kind}.ok") if released else (g.kind,) for g, _ in gates]
    pairs = [(k, _digest(key)) for ks, (_, key) in zip(kinds, gates, strict=True) for k in ks]
    if pg.enabled():
        return await pg_attempts.counts(pairs, windows.pop())
    # Sequential: on another replica a plain read may miss an acknowledged attempt.
    with sequential_reads():
        rows = await _default_client().query_all(
            f"SELECT kind, key_sha256, count() AS n FROM {TABLE} "
            "WHERE (kind, key_sha256) IN {pairs:Array(Tuple(String, String))} "
            "AND at > now64(3) - toIntervalSecond({window:UInt32}) "
            "GROUP BY kind, key_sha256",
            params={"pairs": pairs, "window": windows.pop()},
        )
    # key_sha256 is a FixedString: the driver hands it back as bytes.
    return {(str(r["kind"]), _text(r["key_sha256"])): int(r["n"]) for r in rows}


async def _insert(kinds_keys: list[tuple[str, str]], at: datetime) -> None:
    await _default_client().insert(
        TABLE,
        [{"kind": kind, "key_sha256": _digest(key), "at": at} for kind, key in kinds_keys],
        # Answered once written: the recount sees the row, and a burst shares parts.
        settings=async_insert_settings(),
    )


# -- new keys under Postgres ---------------------------------------------------------------


@dataclass
class _Block:
    """A kind's new-key admissions this process holds, and its use of them."""

    left: int = 0
    # The monotonic time the slot they were taken in ends.
    ends: float = 0.0
    # Admissions used in that slot, and in the slot before it, which sizes the next take.
    used: int = 0
    used_before: int = 0
    slot_s: float = 0.0
    # The last take of that slot was refused.
    refused: bool = False
    # The kind's take in flight, resolved with its error or None: the calls that find the
    # block empty meanwhile wait for it, then spend what it gave or raise its error.
    taking: asyncio.Future[BaseException | None] | None = None


_blocks: dict[str, _Block] = {}
# Kind -> the monotonic time its last take was refused, for `/v1/health`.
_refused_at: dict[str, float] = {}


def _new_keys_limit() -> int:
    from server.settings import settings

    return int(settings.auth_attempts_new_keys_per_window)


def _block(kind: str, window_s: int) -> _Block:
    """The kind's block, moved on to the current slot."""
    b = _blocks.setdefault(kind, _Block())
    now = time.monotonic()
    if now >= b.ends:
        # A slot ended: what is left of its block stays counted in Postgres.
        b.used_before = b.used if now < b.ends + b.slot_s else 0
        b.used, b.left, b.refused = 0, 0, False
        b.ends, b.slot_s = math.inf, window_s / 15
    return b


def _new_keys_refused(gate: Attempts) -> bool:
    """Whether this process's last take for the gate's kind was refused in the current
    slot: a key with no row is then refused before it costs anything."""
    return _block(gate.kind, gate.window_s).refused


async def admit_new(kind: str, window_s: int, limit: int) -> bool:
    """Spend one of the new-key admissions this process holds for `kind`, taking a block
    first when it holds none: at most `limit` over the kind's last 16 slots, a slot being
    a fifteenth of `window_s`, whatever the number of processes. A block is a quarter of
    what the process used in its previous slot, at least 1 and at most 64 or a 256th of
    the limit, and a process takes one at a time per kind, so a block unused when its slot
    ends (it stays counted) refuses at most that much early, never late. A refused take
    is not retried before the slot ends, and the calls that wait on a take that fails
    fail with it rather than take again."""
    while True:
        b = _block(kind, window_s)
        if b.left:
            b.left -= 1
            b.used += 1
            return True
        if b.refused:
            return False
        if b.taking is None:
            await _take(kind, b, window_s, limit)
            continue
        error = await asyncio.shield(b.taking)
        if error is not None:
            raise error


async def _take(kind: str, b: _Block, window_s: int, limit: int) -> None:
    """Fill the kind's empty block from Postgres, or mark it refused; `b.taking` tells the
    calls that wait on it how the take ended."""
    taking = b.taking = asyncio.get_running_loop().create_future()
    error: BaseException | None = None
    try:
        want = max(1, min(b.used_before // 4, 64, limit // 256))
        granted, left_s = await pg_attempts.take(kind, want, limit, window_s / 15)
        b.ends = time.monotonic() + left_s
        if granted:
            b.left += granted
        else:
            b.refused = True
            _refused_at[kind] = time.monotonic()
    except Exception as e:
        error = e
        raise
    finally:
        # A cancelled take resolves with None: the block is still empty, and a waiter takes.
        b.taking = None
        taking.set_result(error)


def full_kinds() -> list[str]:
    """The kinds whose new keys this process was refused in the last `_FULL_FOR_S`."""
    now = time.monotonic()
    return sorted(k for k, at in _refused_at.items() if now - at < _FULL_FOR_S)


# -- the copy at the upgrade's boot (`server.core.pg_copy`) --------------------------------


async def _copy_page(ch: Any, after: list[Any] | None, limit: int) -> list[dict[str, Any]]:
    """The next `limit` buckets of the attempts each kind still counts (an hour, a day
    for DAY_KINDS), after the key `after`, in key order. The cursor is spelled out per
    column, as ClickHouse prunes granules by the primary key for that form and not for a
    tuple comparison, and the aggregation runs in key order, so a page reads about its
    own rows, not every row after the cursor."""
    kind, key, bucket = after or ("", "", 0)
    with sequential_reads():
        rows = await ch.query_all(
            "SELECT kind, key_sha256, "
            f"toUnixTimestamp(toStartOfInterval(at, toIntervalSecond({pg_attempts.BUCKET_S}))) "
            f"AS b, count() AS n FROM {TABLE} "
            "WHERE (at > now64(3) - toIntervalSecond({hour:UInt32}) "
            "OR (kind IN {day:Array(String)} "
            "AND at > now64(3) - toIntervalSecond({whole_day:UInt32}))) "
            "AND (kind > {kind:String} OR (kind = {kind:String} AND key_sha256 >= {key:String})) "
            "GROUP BY kind, key_sha256, b "
            "HAVING (kind, key_sha256, b) > ({kind:String}, {key:String}, {after:UInt32}) "
            "ORDER BY kind, key_sha256, b LIMIT {limit:UInt32} "
            "SETTINGS optimize_aggregation_in_order = 1",
            params={
                "hour": pg_attempts.HOUR_S,
                "whole_day": pg_attempts.DAY_S,
                "day": DAY_KINDS_KEPT,
                "kind": kind,
                "key": key,
                "after": int(bucket),
                "limit": limit,
            },
        )
    return [
        {
            "kind": str(r["kind"]),
            "key_sha256": _text(r["key_sha256"]),
            "bucket": datetime.fromtimestamp(int(r["b"]), UTC),
            "n": int(r["n"]),
        }
        for r in rows
    ]


COPY = pg_copy.Copy(
    name="auth_attempts",
    source="auth_attempts",
    page=_copy_page,
    insert=pg_attempts.copy_rows,
    key=lambda r: [r["kind"], r["key_sha256"], int(r["bucket"].timestamp())],
)


def _text(v: Any) -> str:
    return v.decode() if isinstance(v, bytes) else str(v)


def _digest(key: str) -> str:
    from server.settings import settings

    secret = hashlib.sha256(b"loom.auth_attempts:" + str(settings.jwt_secret).encode()).digest()
    return hmac.new(secret, key.encode(), hashlib.sha256).hexdigest()


def client_address(request: Any) -> str:
    """The address an attempt limit counts: the connection's peer. uvicorn has
    already replaced it with the X-Forwarded-For client when the peer is one
    of LOOM_TRUSTED_PROXIES, so a header from any other peer changes nothing."""
    return request.client.host if request.client else "?"


def address_key(address: str) -> str:
    """Who a per-address limit counts: the address, or its /64 for IPv6, where
    one host holds a whole /64 to spread requests over."""
    try:
        ip = ipaddress.ip_address(address)
    except ValueError:
        return address
    if ip.version == 6 and ip.ipv4_mapped:  # an IPv4 client of a dual-stack socket
        return str(ip.ipv4_mapped)
    if ip.version == 6:
        return str(ipaddress.ip_network(f"{ip}/64", strict=False))
    return address
