"""Deployment privacy state; an absent row needs an ordered Keeper proof, kept 5 seconds.

Requests that wait at the same time share one proof. A request joins the group whose
proof has not started, and a proof starts when it takes one of the client's proof slots:
every statement of a proof is sent after each request that joined its group arrived.

For each kind of proof, `enabled` or `ensure`, a decided answer is kept for
`KEPT_SECONDS` from the arrival of the latest request its proof was started for (`_keep`
says which answer stays). A refusal is never kept (docs/architecture/document-sources.md,
The session rule).

A proof that reads the latch absent sends five statements in one coordination session:
the head (both engines, the Keeper client and the latch; it creates the session and names
the backend), the barrier write of the proof's own key, the ordered read (the latch and
that key), the release of the key, and the tail (the key is gone, on the Keeper client the
head read). A latch the head reads as set answers with that one statement. `ensure` sends
a head, the latch write on the request pool and a head in a second session.

Under the Postgres authority a proof sends no ClickHouse statement: the latch is the
Postgres row `pg_mirror_latch` reads and sets, on the process's one proof connection, whose
wait is the proof's gate as a slot is for a ClickHouse proof. The boot copies the KeeperMap
latch into it once (`server/knowledge/app/latch_boot.py`, through `keeper_enabled`).
Everything else here, the groups, the kept answers and the deadlines, is the same in both
modes.
"""

from __future__ import annotations

import asyncio
import contextlib
import contextvars
import logging
import uuid
from collections.abc import Callable
from functools import partial
from time import monotonic
from typing import Any, Literal, NamedTuple

from server.core import pg
from server.core.ch import CHClient, CoordinationSessionLost, get_client, query_tag
from server.core.ch_errors import error_code, is_shared_memory_limit, is_too_many_queries
from server.core.ch_names import database, qualify
from server.core.errors import OverloadedError
from server.core.leases import LOCK_INSERT, LOCK_RELEASE, key_exists
from server.core.logging_config import request_id_var
from server.knowledge.store import pg_mirror_latch

log = logging.getLogger(__name__)

Answer = Literal["absent", "set"]

# What a proof reads, each an aggregate with no GROUP BY: one row whatever it finds. A
# read statement joins the ones whose order within it cannot matter, as derived tables.
# None is a scalar subquery, whose result ClickHouse may reuse. A KeeperMap read keeps
# its key in its own WHERE, so it is a get by key and never a listing.
_ENGINES = (
    "(SELECT groupArray((name, engine_full)) AS engines FROM system.tables "
    "WHERE database = {database:String} "
    "AND name IN ('knowledge_mirror_latch', '_migration_lock')) AS e"
)
_KEEPER = (
    "(SELECT groupArray((client_id, is_expired, isNotNull(index))) AS clients "
    "FROM system.zookeeper_connection WHERE name = 'default') AS k"
)
_LATCH = "(SELECT count() AS enabled FROM loom.knowledge_mirror_latch WHERE id = 0) AS l"
_NONCE = (
    "(SELECT groupArray((holder, renewed_at + toIntervalSecond(ttl_s) > now64(3), "
    "build_commit)) AS holders FROM loom._migration_lock WHERE name = {name:String}) AS n"
)
_SERVER = "SELECT toString(serverUUID()) AS server_id, "
# The session's first statement: it creates the session and names the proof's backend.
_HEAD = (
    f"{_SERVER}engines, clients, enabled FROM {_ENGINES} CROSS JOIN {_KEEPER} CROSS JOIN {_LATCH}"
)
_BARRIER = LOCK_INSERT.replace("{commit:String}", "toString(serverUUID())")
# After the barrier. The Keeper client is not read here: it must be read after this
# latch read, and one statement gives no order.
_ORDERED = f"{_SERVER}enabled, holders FROM {_LATCH} CROSS JOIN {_NONCE}"
# After the release: the proof's own key is gone, on the Keeper client the head read.
_TAIL = f"{_SERVER}holders, clients FROM {_NONCE} CROSS JOIN {_KEEPER}"
_SET = (
    "INSERT INTO loom.knowledge_mirror_latch (id, set_at) "
    "SETTINGS keeper_map_strict_mode = 1, async_insert = 0 "
    "SELECT throwIf(toString(serverUUID()) != {backend:String}, "
    "'Session protection writer changed'), now64(3)"
)


# The window (module docstring): how late a process that read the latch absent may see
# it set by another process.
KEPT_SECONDS = 5.0  # not a setting: it bounds a privacy window, not a load knob

_PROOF_SECONDS_BOUNDS = (0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.0, 3.0, 4.0, 5.0)
_PROOF_MEMBERS_BOUNDS = (0, 1, 2, 5, 10, 25, 50, 100, 250, 500, 1000)


class KeptAnswer(NamedTuple):
    """A decided answer and the arrival its window counts from."""

    arrival: float
    answer: Answer


class LatchUnavailable(RuntimeError):
    def __init__(self) -> None:
        super().__init__("Session protection state could not be confirmed")


class LatchUnreadable(LatchUnavailable):
    """The proof ran past its deadline, or the store was too busy to run one of its
    statements (no pool slot; ClickHouse short of shared memory or at its limit of
    queries). It ended without a decision, and a later proof may reach one."""


def _refusal(error: Exception) -> LatchUnavailable:
    # Out of time, or with a statement the store was too busy to run, the proof says
    # nothing about the latch. Too busy is the client's `OverloadedError` (no pool slot)
    # or ClickHouse's own answer: short of shared memory, or at its limit of queries. The
    # client maps only the first of those to `OverloadedError`, and not inside a
    # coordination session, so both are also read from the driver's error: a busy store
    # gets the same answer in or out of a session.
    if (
        isinstance(error, TimeoutError | OverloadedError)
        or is_shared_memory_limit(error)
        or is_too_many_queries(error)
    ):
        return LatchUnreadable()
    # Every other failure refuses as a set latch does. A query's own memory limit is that
    # statement's refusal. Keeper lost, a read-only table and an insert of unknown status
    # concern the latch's own store and may need an operator. A connection failure or a
    # lost coordination session leaves unknown what the store answered.
    return LatchUnavailable()


def _pg_refusal(error: Exception) -> LatchUnavailable:
    # Out of time, or Postgres could not answer (a lost or refused connection, a retryable
    # SQLSTATE, a server in recovery, a cancelled or failed standby wait): a later proof
    # may decide. A missing table, a statement Postgres refused or a row of the wrong
    # shape refuses as a set latch does. It never falls back to the KeeperMap latch.
    if isinstance(error, TimeoutError | pg.PostgresUnavailableError) or pg.is_outage(error):
        return LatchUnreadable()
    return LatchUnavailable()


def _outcome(refusal: LatchUnavailable) -> str:
    return "unreadable" if isinstance(refusal, LatchUnreadable) else "unavailable"


class _ProofProgress:
    def __init__(self, stage: str) -> None:
        self.stage = stage
        self.started: float | None = None
        self.changed: float | None = None
        self.completed: dict[str, int] = {}
        # Seconds per histogram stage. A proof begins by waiting for its session's slot.
        self.seconds: dict[str, float] = {}
        self.timed = "gate_wait"
        self.split: float | None = None
        self.enter(stage, self.timed)

    def enter(self, stage: str, timed: str = "statements") -> None:
        """What follows is `stage` in a refusal's log line and `timed` in the histogram;
        entering the stage it is in changes only what the time counts as."""
        try:
            now = monotonic()
            if self.started is None or self.split is None:
                self.started = self.changed = now
            else:
                spent = self.seconds.get(self.timed, 0.0) + max(0.0, now - self.split)
                self.seconds[self.timed] = spent
                if stage != self.stage:
                    self.completed[self.stage] = max(0, round((now - self.started) * 1000))
                    self.changed = now
            self.split = now
        except Exception:  # noqa: BLE001 — timing must not change the privacy decision
            pass
        self.stage, self.timed = stage, timed

    def session(self, prefix: str = "") -> Callable[[str], None]:
        """The report a coordination session or a Postgres proof makes as each part
        begins: a session's parts of its entry, a Postgres proof's wait, connection and
        statements. With a `prefix` each part is a stage of its own; without one the
        stage keeps its name."""

        def entering(part: str) -> None:
            # A Postgres proof also reports the statements it sends.
            timed = {"gate": "gate_wait", "channel": "channel_open"}.get(part, "statements")
            self.enter(prefix + part if prefix else self.stage, timed)

        return entering


_PROOF_SECONDS: Any = None
_PROOF_MEMBERS: Any = None
_PROOF_KEPT: Any = None
_RECORD_FAILED = False


def _record_failed(error: Exception) -> None:
    """Warns once per process that a session-protection metric was not recorded."""
    global _RECORD_FAILED
    if not _RECORD_FAILED:
        _RECORD_FAILED = True
        with contextlib.suppress(Exception):
            log.warning(
                "Session protection proof metrics were not recorded: %s", type(error).__name__
            )


def _meter() -> Any:
    """The `loom.knowledge` meter, imported on first use."""
    from opentelemetry import metrics

    return metrics.get_meter("loom.knowledge")


def _count_kept(proof: str, outcome: str) -> None:
    """One `loom.knowledge.session_proof.kept` count for a request that took the kept
    answer, by that answer. Never raises."""
    global _PROOF_KEPT
    try:
        if _PROOF_KEPT is None:
            _PROOF_KEPT = _meter().create_counter(
                name="loom.knowledge.session_proof.kept",
                description="Requests that took the kept session-protection answer, by "
                "outcome (absent|set) and proof (enabled|ensure)",
                unit="{request}",
            )
        _PROOF_KEPT.add(1, attributes={"outcome": outcome, "proof": proof})
    except Exception as error:  # noqa: BLE001 — a metric must not change an admission
        _record_failed(error)


def _record(proof: str, outcome: str, progress: _ProofProgress, members: int) -> None:
    """One `loom.knowledge.session_proof.duration` observation for each stage the proof
    reached and one `loom.knowledge.session_proof.members` observation, made after its
    decision and outside its deadline. Never raises."""
    global _PROOF_SECONDS, _PROOF_MEMBERS
    try:
        progress.enter(progress.stage, progress.timed)
        if _PROOF_MEMBERS is None:
            _PROOF_MEMBERS = _meter().create_histogram(
                name="loom.knowledge.session_proof.members",
                description="Requests one session-protection proof was started for that "
                "still waited when it decided, by outcome "
                "(absent|set|unreadable|unavailable) and proof (enabled|ensure)",
                unit="{request}",
                # The default boundaries start at 0 and 5: a proof for one request and a
                # proof for four would share a bucket. A bound is inclusive, so 0 has
                # one of its own: a proof that answered nobody is not counted with a
                # proof that answered one request.
                explicit_bucket_boundaries_advisory=_PROOF_MEMBERS_BOUNDS,
            )
        if _PROOF_SECONDS is None:
            _PROOF_SECONDS = _meter().create_histogram(
                name="loom.knowledge.session_proof.duration",
                description="Time one session-protection proof spent in each stage "
                "(gate_wait|channel_open|statements), by outcome "
                "(absent|set|unreadable|unavailable) and proof (enabled|ensure)",
                unit="s",
                # The default boundaries are sized for milliseconds: every proof inside
                # its 5-second deadline would fall into the first bucket.
                explicit_bucket_boundaries_advisory=_PROOF_SECONDS_BOUNDS,
            )
        for stage, seconds in progress.seconds.items():
            _PROOF_SECONDS.record(
                seconds, attributes={"stage": stage, "outcome": outcome, "proof": proof}
            )
        _PROOF_MEMBERS.record(members, attributes={"outcome": outcome, "proof": proof})
    except Exception as error:  # noqa: BLE001 — a metric must not change an admission
        _record_failed(error)


def _log_unavailable(
    progress: _ProofProgress, error: Exception, deadline: asyncio.Timeout | None
) -> None:
    # Exception bodies can contain session content or credentials.
    try:
        now = monotonic()
        elapsed = (
            max(0, round((now - progress.started) * 1000)) if progress.started is not None else 0
        )
        current = (
            max(0, round((now - progress.changed) * 1000)) if progress.changed is not None else 0
        )
        log.warning(
            "Session protection proof refused: request_id=%s stage=%s exception=%s code=%s "
            "elapsed_ms=%s stage_elapsed_ms=%s expired=%s completed_ms=%s",
            request_id_var.get() or "unavailable",
            progress.stage,
            type(error).__name__,
            error_code(error),
            elapsed,
            current,
            deadline is not None and deadline.expired(),
            dict(progress.completed),
        )
    except Exception:  # noqa: BLE001 — logging must not replace the privacy refusal
        pass


async def _one(
    ch: CHClient,
    sql: str,
    params: dict[str, Any] | None = None,
    *,
    backend: uuid.UUID | None = None,
) -> tuple[uuid.UUID, dict[str, Any]]:
    row = await ch.query_one(sql, params)
    if row is None:
        raise LatchUnavailable()
    actual = uuid.UUID(str(row["server_id"]))
    if not actual.int or (backend is not None and actual != backend):
        raise LatchUnavailable()
    return actual, row


async def _head(ch: CHClient) -> tuple[uuid.UUID, dict[str, Any]]:
    """A session's first statement: the backend it names and its row, once both tables
    have the engines the proof relies on."""
    backend, row = await _one(ch, _HEAD, {"database": database()})
    expected = {
        "knowledge_mirror_latch": qualify(
            "KeeperMap('/loom/knowledge_mirror_latch') PRIMARY KEY id"
        ),
        "_migration_lock": qualify("KeeperMap('/loom/migration_lock') PRIMARY KEY name"),
    }
    if len(row["engines"]) != 2 or dict(row["engines"]) != expected:
        raise LatchUnavailable()
    return backend, row


def _latched(row: dict[str, Any]) -> bool:
    if type(row["enabled"]) is not int or row["enabled"] not in (0, 1):
        raise LatchUnavailable()
    return bool(row["enabled"])


def _keeper(row: dict[str, Any]) -> int:
    """The id of the one live, connected Keeper client a row read."""
    if len(row["clients"]) != 1:
        raise LatchUnavailable()
    client_id, expired, connected = row["clients"][0]
    if type(client_id) is not int or not client_id or expired != 0 or connected != 1:
        raise LatchUnavailable()
    return client_id


class _Group:
    """The requests one proof was started for, kept in the client's `proof_waiting` until
    that proof takes a slot. `answer` is the proof's outcome as the histograms name it, or
    `lost` for a proof task that ended without one. `last_arrival` is the monotonic
    arrival of the latest request that joined, which `_keep` counts a window from."""

    def __init__(self) -> None:
        self.answer: asyncio.Future[str] = asyncio.get_running_loop().create_future()
        self.members = 0
        self.last_arrival = float("-inf")
        self.task: asyncio.Task[None] | None = None


async def enabled(*, ch: CHClient | None = None) -> bool:
    """Whether the latch is set, from the kept answer inside its window or from a proof
    that starts after this call (module docstring)."""
    return await _member(ch or get_client(), "enabled", reuse_kept=True) == "set"


async def ensure(*, ch: CHClient | None = None, reuse_kept: bool = False) -> None:
    """Set the real positive state; a racing identical insert is confirmed afresh. With
    `reuse_kept`, a kept `set` inside its window answers instead of a write."""
    await _member(ch or get_client(), "ensure", reuse_kept=reuse_kept)


async def keeper_enabled(ch: CHClient) -> bool:
    """Whether the KeeperMap latch is set, by one ordered proof with no group and no kept
    answer, under the same 5-second deadline: the boot copy's read under the Postgres
    authority (`server/knowledge/app/latch_boot.py`). A refused proof raises
    `LatchUnavailable`."""
    return await _enabled(ch, _ProofProgress("enabled.gate"), lambda: None)


async def _member(ch: CHClient, proof: str, *, reuse_kept: bool) -> str:
    """One request's answer, `absent` or `set`: with `reuse_kept`, the kept answer while the
    request is inside its window, otherwise a proof that started after the request
    arrived. A proof that reached no decision, or distrusted what it read, is followed by
    one more for a request with time left; a set latch is final."""
    if ch.coordination_refused():
        # The proof's task carries none of this caller's context, so the caller answers
        # for it: an analyst identity or an open coordination session runs no proof.
        _log_unavailable(_ProofProgress(proof + ".join"), CoordinationSessionLost(), None)
        raise LatchUnavailable()
    arrived = monotonic()
    kept: KeptAnswer | None = ch.kept_answers.get(proof)
    if reuse_kept and kept is not None and arrived - kept.arrival < KEPT_SECONDS:
        _count_kept(proof, kept.answer)
        return kept.answer
    # A proof logs its own refusal without a request id, and none when its task is lost:
    # a request refused while it waited logs once, in its own context.
    waited = _ProofProgress(proof + ".wait")
    deadline: asyncio.Timeout | None = None
    try:
        # not a setting: a request's wait and its proof share the fixed security deadline.
        async with asyncio.timeout(5) as deadline:
            outcome = await _answer(ch, proof, arrived)
            if outcome in ("unreadable", "unavailable"):
                outcome = await _answer(ch, proof, arrived)
    except TimeoutError as error:
        _log_unavailable(waited, error, deadline)
        raise LatchUnreadable() from None
    if outcome == "lost":
        waited.enter(proof + ".lost")
        _log_unavailable(waited, LatchUnreadable(), deadline)
    if outcome in ("unreadable", "lost"):
        raise LatchUnreadable()
    if outcome == "unavailable":
        raise LatchUnavailable()
    return outcome


async def _answer(ch: CHClient, proof: str, arrived: float) -> str:
    """Join the group whose proof has not started, starting one where none waits, and
    wait for its outcome. A request that stops waiting leaves the proof to the others."""
    group = _waiting(ch, proof)
    group.members += 1
    group.last_arrival = max(group.last_arrival, arrived)
    try:
        # Shielded: a request that is cancelled must not cancel the answer of the others.
        return await asyncio.shield(group.answer)
    finally:
        group.members -= 1
        if not group.members and ch.proof_waiting.get(proof) is group and group.task:
            # Nobody waits for a proof that has not started: it never runs.
            del ch.proof_waiting[proof]
            group.task.cancel()


def _waiting(ch: CHClient, proof: str) -> _Group:
    """The group whose proof has not started; where none waits, a new one with its task."""
    waiting = ch.proof_waiting.get(proof)
    if isinstance(waiting, _Group):
        return waiting
    group = _Group()
    ch.proof_waiting[proof] = group
    # An empty context: no request's traffic class, quota key, best-effort claim, query
    # tag or cancellation reaches the proof.
    task = asyncio.create_task(_prove(ch, proof, group), context=contextvars.Context())
    group.task = task
    ch.proof_tasks.add(task)
    task.add_done_callback(partial(_ended, ch, proof, group))
    return group


def _ended(ch: CHClient, proof: str, group: _Group, task: asyncio.Task[None]) -> None:
    """A proof task that ended without an outcome, cancelled or failed, refuses every
    request that waited for it."""
    ch.proof_tasks.discard(task)
    if ch.proof_waiting.get(proof) is group:
        del ch.proof_waiting[proof]
    if not group.answer.done():
        group.answer.set_result("lost")
    if not task.cancelled() and (error := task.exception()) is not None:
        with contextlib.suppress(Exception):
            log.warning("Session protection proof was lost: %s", type(error).__name__)


async def _prove(ch: CHClient, proof: str, group: _Group) -> None:
    """One proof for every request in `group`, in a task of its own."""

    def begun() -> None:
        # From here the proof's statements are sent: a request that arrives now takes a
        # kept answer or waits for the next proof.
        if ch.proof_waiting.get(proof) is group:
            del ch.proof_waiting[proof]

    postgres = pg.enabled()
    first = "ensure.coordination_before" if proof == "ensure" and not postgres else proof + ".gate"
    progress = _ProofProgress(first)
    try:
        if postgres:
            decided: Answer = "set" if await _pg_proof(proof, progress, begun) else "absent"
        elif proof == "enabled":
            decided = "set" if await _enabled(ch, progress, begun) else "absent"
        else:
            await _ensure(ch, progress, begun)
            decided = "set"
    except LatchUnavailable as refusal:
        outcome = _outcome(refusal)
    else:
        outcome = decided
        _keep(ch, proof, group.last_arrival, decided)
    # Closed before it answers: a group that holds an answer is never joined.
    begun()
    members = group.members
    group.answer.set_result(outcome)
    _record(proof, outcome, progress, members)


def _keep(ch: CHClient, proof: str, arrival: float, answer: Answer) -> None:
    """Keeps a decided answer for the window from `arrival`, that of the latest request
    its proof was started for. A proof that began earlier can decide later, so:

    - a set always replaces an absence, kept from the set's own arrival;
    - an absence replaces a set only once the set's window has closed at the absence's
      arrival;
    - otherwise the later arrival wins.

    A set inside its window wins in either order, so the process fails closed."""
    kept: KeptAnswer | None = ch.kept_answers.get(proof)
    if kept is None:
        replace = True
    elif answer != kept.answer:
        replace = answer == "set" or arrival - kept.arrival >= KEPT_SECONDS
    else:
        replace = kept.arrival < arrival
    if replace:
        ch.kept_answers[proof] = KeptAnswer(arrival, answer)


def _starting(
    entering: Callable[[str], None], deadline: asyncio.Timeout, begun: Callable[[], None]
) -> Callable[[str], None]:
    """A session's stage report that starts the proof as its first session leaves the
    gate with a slot: no request joins it from there (`begun`), and its deadline runs.
    The wait for a slot is bounded by each waiting request's own deadline."""

    def report(part: str) -> None:
        if part != "gate" and deadline.when() is None:
            begun()
            # not a setting: the privacy proof must end within its fixed security deadline.
            deadline.reschedule(asyncio.get_running_loop().time() + 5)
        entering(part)

    return report


async def _pg_proof(proof: str, progress: _ProofProgress, begun: Callable[[], None]) -> bool:
    """A proof under the Postgres authority: `enabled` reads the row and answers what it
    holds, `ensure` sets it and answers True once the standbys hold it. Its wait for the
    proof connection is outside its deadline and inside each waiting request's, as a
    ClickHouse proof's wait for a slot is."""
    deadline: asyncio.Timeout | None = None
    try:
        async with asyncio.timeout(None) as deadline:
            stage = _starting(progress.session(proof + "."), deadline, begun)
            if proof == "enabled":
                return await pg_mirror_latch.read(stage=stage)
            await pg_mirror_latch.ensure(stage=stage)
            return True
    except Exception as error:  # noqa: BLE001 — uncertain privacy state refuses without public backend diagnostics
        _log_unavailable(progress, error, deadline)
        raise _pg_refusal(error) from None


def _started(deadline: asyncio.Timeout) -> None:
    """Refuses a proof whose session was entered without reporting that it took a slot:
    it has no deadline, and a request may have joined it after its first statement."""
    if deadline.when() is None:
        raise LatchUnavailable()


async def _enabled(ch: CHClient, progress: _ProofProgress, begun: Callable[[], None]) -> bool:
    params = {
        "name": "knowledge_mirror_admission:" + uuid.uuid4().hex,
        "me": uuid.uuid4().hex,
        "ttl": 30,
    }
    sent = False
    entering = progress.session("enabled.")
    deadline: asyncio.Timeout | None = None
    with query_tag("knowledge.mirror.latch"):
        try:
            async with (
                asyncio.timeout(None) as deadline,
                ch.coordination_session(stage=_starting(entering, deadline, begun)),
            ):
                _started(deadline)
                progress.enter("enabled.head")
                backend, head = await _head(ch)
                # A latch read as set needs no order: it answers before the Keeper check.
                if _latched(head):
                    progress.enter("enabled.close")
                    return True
                before = _keeper(head)
                # The writer attests itself; a replayed bootstrap may exist on two backends.
                sent = True
                progress.enter("enabled.barrier")
                await ch.execute(_BARRIER, params)
                progress.enter("enabled.ordered")
                _, ordered = await _one(ch, _ORDERED, params, backend=backend)
                latched = _latched(ordered)
                # The barrier is this proof's own: held by it, live, written by this backend.
                if ordered["holders"] != [(params["me"], 1, str(backend))]:
                    raise LatchUnavailable()
                progress.enter("enabled.nonce_release")
                await ch.execute(LOCK_RELEASE, params)
                progress.enter("enabled.tail")
                _, tail = await _one(ch, _TAIL, params, backend=backend)
                # Read after the ordered latch read: the Keeper client the head read wrote
                # the barrier and read the latch.
                if tail["holders"] or _keeper(tail) != before:
                    raise LatchUnavailable()
                sent = False
                progress.enter("enabled.close")
                return latched
        except Exception as error:  # noqa: BLE001 — uncertain privacy state refuses without public backend diagnostics
            _log_unavailable(progress, error, deadline)
            raise _refusal(error) from None
        finally:
            if sent:
                try:
                    # A failed proof never admits; only its own expiring nonce is disposable.
                    # not a setting: refused requests spend at most one second on own-key cleanup.
                    async with asyncio.timeout(1):
                        await ch.execute(LOCK_RELEASE, params)
                except Exception:  # noqa: BLE001 — the refused attempt leaves only its expiring own key
                    pass


async def _ensure(ch: CHClient, progress: _ProofProgress, begun: Callable[[], None]) -> None:
    deadline: asyncio.Timeout | None = None
    with query_tag("knowledge.mirror.latch_set"):
        try:
            async with asyncio.timeout(None) as deadline:
                starting = _starting(progress.session(), deadline, begun)
                async with ch.coordination_session(stage=starting):
                    _started(deadline)
                    # Only the engines decide here: the write is sent whatever this
                    # backend reads of the latch.
                    progress.enter("ensure.head_before")
                    backend, _ = await _head(ch)
                    progress.enter("ensure.close_before")
                progress.enter("ensure.set")
                try:
                    await ch.execute(_SET, {"backend": str(backend)})
                except Exception as error:
                    if not key_exists(error):
                        raise
                progress.enter("ensure.coordination_after")
                async with ch.coordination_session(stage=starting):
                    progress.enter("ensure.head_after")
                    _, head = await _head(ch)
                    if not _latched(head):
                        raise LatchUnavailable()
                    progress.enter("ensure.close_after")
        except Exception as error:  # noqa: BLE001 — uncertain privacy state refuses without public backend diagnostics
            _log_unavailable(progress, error, deadline)
            raise _refusal(error) from None
