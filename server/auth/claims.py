"""Sign-in state that changes once, kept in ClickHouse Keeper, or in Postgres under the
Postgres authority.

Whatever a sign-in spends or moves lives here, one key each, in
loom.oauth_signin_state (KeeperMap, schemas/migrations/040_oauth_signin_state.sql):
a code, a device grant, a single-use mark per identity provider callback the
provider vouched for, an MCP approval awaiting its click, each session's key
(its current refresh token, or that the session ended), and a single-use mark
per identity provider token an ended session revoked (`idp_revoked:<id>`).
Every change is a compare-and-set (`swap`, or `advance` for one never taken
back): a strict-mode KeeperMap write that Keeper applies only while the key
still holds the value the request read. Of two requests spending one
credential exactly one wins, however slow either is and whichever ClickHouse
replica serves it; nothing here depends on time.

Callers make every value unique (a nonce in it), so reading our value back
proves our write landed. Each key carries the expiry of what it holds and is
swept once it passes, 500 keys to a strict delete, so a key changed meanwhile
delays only its own batch; the table's key limit is a backstop against a flood
of unauthenticated sign-in starts, and /v1/health says when it is reached.

Under the Postgres authority each key is a row of the Postgres table of that name
(`server.auth.pg_claims`, schemas/pg_migrations/051_oauth_signin_state.sql), copied from
the KeeperMap at the upgrade's boot. A change is one statement that answers whether it
landed (an insert that does nothing on a key that is there, an update conditioned on the
value read), so no read-back is needed; the auth retention worker sweeps expired keys.
The one write nobody has authenticated, a device sign-in start, is bounded there by a
count of starts (`DEVICE_STARTS`), not by a key limit.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import secrets
import time
from collections.abc import AsyncGenerator, Awaitable, Callable, Sequence
from dataclasses import asdict, dataclass
from typing import Any

from server.auth import attempts, pg_claims
from server.core import pg, pg_copy, shielded
from server.core.ch_errors import error_code, error_line, is_connection_failure, is_passing_state
from server.core.ch_stream import stream_rows
from server.core.errors import BackendTimeoutError
from server.workers import pass_context

log = logging.getLogger(__name__)

_FULL_FOR_S = 900  # how long hitting the key limit stays a health problem
UNDO_S = 5  # an undo Keeper does not finish by then is left to the key's expiry
# A write the server gives up on rather than lands late, after a request that
# timed out has put its credential back or another has called it abandoned.
_BOUNDED = "max_execution_time = 5"
_KEYS_PER_STATEMENT = 500  # not a setting: bounds one statement's parameters and one Keeper multi
_KEYS_PER_ROUND = 100_000  # not a setting: bounds the keys one round holds in the worker's memory
# Each read lists the whole table in Keeper; a re-sent read counts.
_READS_PER_PASS = 5  # not a setting: bounds the full lists of the table one pass sends Keeper
_RETRY_WAIT_S = 1.0  # not a setting: the pass's stop bounds the retries, not the wait
# The clock the sweep's stop reads and its wait between retries (seams for the tests).
_clock = time.monotonic
_sleep = asyncio.sleep

# When an insert last found the table at its key limit (monotonic seconds).
_full_at: float | None = None
# Under Postgres, the kind of `attempts.admit_new` that bounds device sign-in starts.
DEVICE_STARTS = "device.start.all"
# Under Postgres, whether this process has found the upgrade's copy of the KeeperMap done: a
# server boots only once it is, and a command run before then refuses.
_copied = False


class Busy(Exception):
    """Keeper cannot answer: the request should retry."""


class Changed(Busy):
    """Someone else changed the key since this request read it."""


def nonce() -> str:
    return secrets.token_hex(8)


def key_exists(e: BaseException) -> bool:
    """Keeper's strict-mode answer to an insert of a key that is there."""
    return "Node exists" in str(e)


def full() -> bool:
    """Whether a sign-in found the table at its key limit lately; under Postgres, whether
    this process was refused a device start's admission lately."""
    if pg.enabled():
        return DEVICE_STARTS in attempts.full_kinds()
    return _full_at is not None and time.monotonic() - _full_at < _FULL_FOR_S


def _lost_race(e: BaseException) -> bool:
    """Keeper's answer to a strict-mode write on a key someone else changed."""
    return key_exists(e) or "Bad version" in str(e) or "No node" in str(e)


async def _postgres[T](what: str, statement: Callable[..., Awaitable[T]], *args: Any) -> T:
    """A statement of `pg_claims`, once the copy is known done. Postgres failing is Busy,
    as Keeper failing is: the request retries."""
    global _copied
    try:
        if not _copied:
            await pg_copy.require_copied(COPY_NAME)
            _copied = True
        return await statement(*args)
    except pg_copy.CopyPending:
        raise
    except Exception as e:  # Postgres unreadable: the request retries
        raise Busy(what) from e


async def get(ch: Any, key: str) -> str | None:
    if pg.enabled():
        return await _postgres(key, pg_claims.get, key)
    try:
        row = await ch.query_one(
            "SELECT value FROM loom.oauth_signin_state WHERE claim_key = {k:String}",
            params={"k": key},
        )
    except Exception as e:  # Keeper unreadable: the request retries
        raise Busy(key) from e
    return str(row["value"]) if row else None


async def get_many(ch: Any, keys: list[str]) -> dict[str, str]:
    """`get` for many keys, 500 to a read (KeeperMap serves an IN list as point gets)."""
    found: dict[str, str] = {}
    for i in range(0, len(keys), _KEYS_PER_STATEMENT):
        batch = keys[i : i + _KEYS_PER_STATEMENT]
        if pg.enabled():
            found |= await _postgres(f"{len(batch)} keys", pg_claims.get_many, batch)
            continue
        try:
            rows = await ch.query_all(
                "SELECT claim_key, value FROM loom.oauth_signin_state "
                "WHERE claim_key IN {keys:Array(String)}",
                params={"keys": batch},
            )
        except Exception as e:  # Keeper unreadable: the caller handles Busy
            raise Busy(f"{len(batch)} keys") from e
        found |= {str(r["claim_key"]): str(r["value"]) for r in rows}
    return found


async def swap(ch: Any, key: str, old: str | None, new: str, expires_at: int) -> str | None:
    """Set `key` to `new`, kept until `expires_at` (epoch seconds), if it
    holds `old` (None: if it is absent). Returns what it holds afterwards:
    `new` if this call's write landed."""
    # A cancelled request does not stop ClickHouse running the write, so the
    # write and its read-back finish as one, and only then is a cancelled
    # write undone: an undo run first would find nothing and miss it.
    write = asyncio.ensure_future(_swap(ch, key, old, new, expires_at))
    try:
        return await asyncio.shield(write)
    except Busy:
        # The write may have landed before Keeper failed: undo it, so the
        # request told to retry finds the key as it read it.
        with contextlib.suppress(Busy, TimeoutError):
            await _undo(ch, key, old, new, expires_at)
        raise
    except asyncio.CancelledError:
        # Held to its end, before whoever cancelled puts the credential back.
        await shielded.shielded(
            _undo_once_settled(write, ch, key, old, new, expires_at), name="undo"
        )
        raise


async def advance(ch: Any, key: str, old: str | None, new: str, expires_at: int) -> str | None:
    """`swap` for a change that is never taken back (ending a session): the
    write runs to its end even when the request is cancelled, and a write that
    landed is kept when Keeper fails after it. Another request that read the
    new value then never acts on a state that is put back. Raises Busy where
    swap does."""
    return await shielded.shielded(_swap(ch, key, old, new, expires_at), name="advance")


async def _undo_once_settled(
    write: asyncio.Future[str | None], ch: Any, key: str, old: str | None, new: str, expires_at: int
) -> None:
    """Wait for the write, then undo it if it landed: both within UNDO_S."""
    try:
        async with asyncio.timeout(UNDO_S):
            try:
                landed = (await write) == new
            except Busy:
                landed = True  # unknown: the undo changes the key only if it holds `new`
            if landed:
                await _revert(ch, key, old, new, expires_at)
    except (Busy, TimeoutError) as e:  # left as it is; a spend then waits out its abandonment
        log.warning("oauth claims: could not undo a cancelled change of %s: %s", key, e)


async def _undo(ch: Any, key: str, old: str | None, new: str, expires_at: int) -> None:
    async with asyncio.timeout(UNDO_S):
        await _revert(ch, key, old, new, expires_at)


async def _revert(ch: Any, key: str, old: str | None, new: str, expires_at: int) -> None:
    """Put `key` back to `old` if it holds `new` (unique: a nonce in it)."""
    if old is None:
        await _drop(ch, key, new)
    else:
        await _swap(ch, key, new, old, expires_at)


async def live_under(prefix: str, after: str, limit: int) -> list[Any]:
    """Under Postgres, up to `limit` unexpired keys that start with `prefix`, past the key
    `after`, in key order (`pg_claims.live_under`)."""
    return await _postgres(prefix, pg_claims.live_under, prefix, after, limit)


async def _swap(ch: Any, key: str, old: str | None, new: str, expires_at: int) -> str | None:
    if pg.enabled():
        return await _pg_swap(key, old, new, expires_at)
    params = {"k": key, "v": new, "old": old or "", "e": expires_at}
    for attempt in range(3):
        try:
            if old is None:
                await ch.execute(
                    "INSERT INTO loom.oauth_signin_state (claim_key, value, expires_at) "
                    f"SETTINGS keeper_map_strict_mode = 1, {_BOUNDED} "
                    "VALUES ({k:String}, {v:String}, {e:UInt32})",
                    params=params,
                )
            else:
                await ch.execute(
                    "ALTER TABLE loom.oauth_signin_state UPDATE value = {v:String}, "
                    "expires_at = {e:UInt32} "
                    "WHERE claim_key = {k:String} AND value = {old:String} "
                    f"SETTINGS keeper_map_strict_mode = 1, {_BOUNDED}",
                    params=params,
                )
        except Exception as e:  # a lost race is an answer; Keeper failing is a retry
            if not _lost_race(e):
                _note_full(e)
                log.warning("oauth claims: Keeper refused %s: %s", key, e)
                raise Busy(key) from e
        now = await get(ch, key)
        if now != old:  # ours, or the value another request wrote first
            return now
        # Still `old`: the write has not run, or this read came from a Keeper
        # replica a moment behind it.
        await asyncio.sleep(0.05 * (attempt + 1))
    raise Busy(key)


async def _pg_swap(key: str, old: str | None, new: str, expires_at: int) -> str | None:
    """`_swap` in Postgres: the write answers whether it landed, and when it did not, a
    read gives what the key holds. A read that finds `old` again saw the key put back
    since (an undo), so the write is sent again."""
    for _ in range(3):
        if old is None:
            landed = await _postgres(key, pg_claims.create, key, new, expires_at)
        else:
            landed = await _postgres(key, pg_claims.replace, key, old, new, expires_at)
        if landed:
            return new
        now = await _postgres(key, pg_claims.get, key)
        if now != old:  # the value another request wrote first, or the key gone
            return now
    raise Busy(key)


def _note_full(e: BaseException) -> None:
    global _full_at
    if "LIMIT_EXCEEDED" in str(e):
        _full_at = time.monotonic()


async def _drop(ch: Any, key: str, value: str) -> None:
    if pg.enabled():
        await _postgres(key, pg_claims.drop, key, value)
        return
    try:
        await ch.execute(
            "ALTER TABLE loom.oauth_signin_state DELETE WHERE claim_key = {k:String} "
            "AND value = {v:String} "
            f"SETTINGS keeper_map_strict_mode = 1, {_BOUNDED}",
            params={"k": key, "v": value},
        )
    except Exception as e:  # someone else changed it since: theirs stands
        if not _lost_race(e):
            raise Busy(key) from e


@dataclass
class Swept:
    """One sweep pass's counts, as the worker's status row shows them."""

    expired_seen: int = 0  # keys the reads returned; a voided batch's keys again if re-read
    batches_deleted: int = 0  # batches that landed
    batches_voided: int = 0  # batches a key changed under: left for a later round or pass
    reads: int = 0  # reads sent, a re-sent one included
    stopped_short: int = 0  # 1 when the pass may have left expired keys


async def sweep() -> None:
    """The worker's pass: drop keys whose credential has expired, within half the pass's
    deadline, so a pass that runs long ends with what it deleted."""
    from server.core.ch import get_client
    from server.workers.registry import pass_deadline_seconds
    from server.workers.status import record_pass

    stop_at = _clock() + pass_deadline_seconds("oauth_signin_state_sweep") / 2
    with record_pass("oauth_signin_state_sweep") as rec:
        done = await sweep_keys(get_client(), stop_at=stop_at)
        rec.outcome = asdict(done)
        pass_context.public_counts(**rec.outcome)
    if done.stopped_short or done.batches_voided:
        counts = " ".join(f"{k}={v}" for k, v in rec.outcome.items())
        log.info("oauth claims: sweep pass %s", counts)


async def sweep_keys(ch: Any, *, stop_at: float) -> Swept:
    """Delete expired keys in rounds of up to `_KEYS_PER_ROUND`, `_KEYS_PER_STATEMENT` to a
    strict statement, until a round comes back short or has no batch that landed, the
    pass has sent `_READS_PER_PASS` reads, or `stop_at` (monotonic) passes. A transient
    failure with no time or reads left to send it again ends a pass that deleted keys."""
    from server.core.ch import statement_timeout
    from server.settings import settings

    done = Swept()
    while done.reads < _READS_PER_PASS and _going(stop_at):
        done.reads += 1
        # The ddl class's deadline that a single ALTER of the whole table had, not the
        # read class's: a table of live keys is read whole before LIMIT fills.
        left = stop_at - _clock()
        bound = min(left, settings.ch_timeout_ddl_s) if settings.ch_timeout_ddl_s > 0 else left
        try:
            with statement_timeout(bound):
                rows = await ch.query_all(
                    "SELECT claim_key FROM loom.oauth_signin_state "
                    "WHERE expires_at < toUInt32(now()) LIMIT {n:UInt32}",
                    {"n": _KEYS_PER_ROUND},
                )
        except Exception as e:  # a read that clears by itself is sent again, within the budget
            if _clock() >= stop_at and (isinstance(e, BackendTimeoutError) or error_code(e) == 159):
                done.stopped_short = 1  # its deadline was the stop
                return done
            if done.reads < _READS_PER_PASS and _may_retry(e, stop_at):
                await _wait()
                continue
            if _ends_short(done, e):
                return done
            raise
        keys = [str(r["claim_key"]) for r in rows]
        done.expired_seen += len(keys)
        deleted, voided = done.batches_deleted, done.batches_voided
        for i in range(0, len(keys), _KEYS_PER_STATEMENT):
            if not _going(stop_at):
                done.stopped_short = 1
                return done
            try:
                landed = await _delete_expired(ch, keys[i : i + _KEYS_PER_STATEMENT], stop_at)
            except Exception as e:  # re-raised unless it ends the pass short
                if _ends_short(done, e):
                    return done
                raise
            if landed:
                done.batches_deleted += 1
            else:
                done.batches_voided += 1
        if len(keys) < _KEYS_PER_ROUND or done.batches_deleted == deleted:
            # Short only if this round left keys: an earlier round's voided keys were
            # read again here.
            done.stopped_short = int(done.batches_voided > voided)
            return done
    done.stopped_short = 1  # the stop, or the read budget with the last round full
    return done


async def _delete_expired(ch: Any, keys: list[str], stop_at: float) -> bool:
    """Delete those of `keys` still expired; False when one changed under the statement
    (a lost race), which then deletes none of them."""
    while True:
        try:
            # Strict, and the expiry checked again: a key renewed since the read stays.
            await ch.execute(
                "ALTER TABLE loom.oauth_signin_state DELETE "
                "WHERE claim_key IN {keys:Array(String)} AND expires_at < toUInt32(now()) "
                "SETTINGS keeper_map_strict_mode = 1",
                {"keys": keys},
            )
            return True
        # A lost race also arrives as a Keeper error: checked first.
        except Exception as e:
            if _lost_race(e):
                return False
            if not _may_retry(e, stop_at):
                raise
        await _wait()


def _going(stop_at: float) -> bool:
    """Whether the sweep may send its next statement: raises `PassStopped` once the
    supervisor stopped the pass or this process's lease went stale."""
    pass_context.check_stop()
    return _clock() < stop_at


def _transient(e: BaseException) -> bool:
    """A failure that clears by itself: Keeper lost or expired, no answer, too many queries."""
    return is_connection_failure(e) or is_passing_state(e)


def _may_retry(e: BaseException, stop_at: float) -> bool:
    """A transient failure with time for a wait before the stop."""
    return _transient(e) and _clock() + _RETRY_WAIT_S < stop_at


def _ends_short(done: Swept, e: BaseException) -> bool:
    """Called once a failure can no longer be sent again: ends the pass short, with the
    failure logged, when the failure is transient and an earlier batch of the pass landed.
    What landed stands, and the next pass reads what is left."""
    if not (done.batches_deleted and _transient(e)):
        return False
    done.stopped_short = 1
    # The pass is recorded as a success, so this line is where an outage shows.
    log.warning("oauth claims: sweep pass ended short on %s", error_line(e))
    return True


async def _wait() -> None:
    pass_context.check_stop()
    await _sleep(_RETRY_WAIT_S)


# -- the copy at the upgrade's boot (`server.core.pg_copy`) --------------------------------

COPY_NAME = "oauth_signin_state"


async def _keeper_keys(ch: Any) -> AsyncGenerator[dict[str, Any], None]:
    """Every key of the KeeperMap, read by one streamed statement: each read lists the
    whole table in Keeper, so it is not read a page at a time."""
    async for r in stream_rows(
        ch, "SELECT claim_key, value, expires_at FROM loom.oauth_signin_state", {}
    ):
        yield {"claim_key": r["claim_key"], "value": r["value"], "expires_at": r["expires_at"]}


async def _forget(ch: Any, rows: Sequence[dict[str, Any]]) -> None:
    """Drop a page of keys from the KeeperMap once Postgres holds them, expired or not, 500
    to a strict delete, so a resumed copy reads only keys not yet moved and none stays in
    Keeper, where no sweep runs under Postgres."""
    keys = [r["claim_key"] for r in rows]
    for i in range(0, len(keys), _KEYS_PER_STATEMENT):
        for attempt in range(3):
            try:
                await ch.execute(
                    "ALTER TABLE loom.oauth_signin_state DELETE "
                    "WHERE claim_key IN {keys:Array(String)} SETTINGS keeper_map_strict_mode = 1",
                    {"keys": keys[i : i + _KEYS_PER_STATEMENT]},
                )
                break
            except Exception as e:  # another booting process dropped one of them first
                if attempt == 2 or not _lost_race(e):
                    raise


async def _forget_left(ch: Any) -> None:
    """Once the walk has read every key: drop what the KeeperMap still holds, the keys of a
    page a stopped boot copied and did not get to drop."""
    while True:
        rows = await ch.query_all(
            "SELECT claim_key FROM loom.oauth_signin_state LIMIT {n:UInt32}",
            {"n": _KEYS_PER_ROUND},
        )
        await _forget(ch, rows)
        if len(rows) < _KEYS_PER_ROUND:
            return


COPY = pg_copy.Copy(
    name=COPY_NAME,
    source="oauth_signin_state",
    page=None,
    stream=_keeper_keys,
    insert=pg_claims.copy_rows,
    key=lambda r: r["claim_key"],
    after_page=_forget,
    after_copy=_forget_left,
)
