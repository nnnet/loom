"""Requests that wait together share a session-protection proof, on a real ClickHouse
with Keeper.

The load cases call the server under test over HTTP and read its proofs from
`system.query_log`. The latch and fault cases run in a child with a control-plane
database of its own, as `test_mirror_session_latch_native.py` does: setting the latch on
the server under test would refuse every later test's undeclared call. The child's client
reaches ClickHouse through a local relay that can drop every byte (a black-holed
connection) or hold back the statements that touch a KeeperMap table (a slow Keeper).
"""

from __future__ import annotations

import asyncio
import json
import os
import subprocess
import sys
import time
import uuid
from dataclasses import dataclass
from typing import Any

import httpx
import pytest

from server.core.ch import PROOF_SLOTS, CHClient
from server.core.ch_names import database
from server.core.ch_target import ch_secure
from server.core.paths import MIGRATIONS_DIR
from server.core.schema.migrate_lease import LOCK_DDL
from server.knowledge.store import mirror_latch
from server.settings import settings
from tests.integration._eventually import eventually
from tests.integration._redact import redact
from tests.integration._resources import ch_target, unique_org

# Every case reaches ClickHouse itself, by the driver, by a child or over HTTP: none runs
# without a named store.
pytestmark = [
    pytest.mark.usefixtures("ch_target_required"),
    pytest.mark.lite_zero_server_uuid,
]

# The proof's deadline and a request's: both are fixed at five seconds.
DEADLINE = 5.0
SECONDS = 30
NAMESPACES = 400


@dataclass
class _Answer:
    sent: float
    status: int
    code: str
    operation: str
    retry_after: str | None

    @property
    def refused_by_the_gate(self) -> bool:
        return self.code == "SESSION_PROTECTION_REQUIRED" or self.operation == "session_protection"


async def _searches(
    base: str,
    token: str,
    org: str,
    rate: float,
    seconds: float,
    *,
    first: int = 0,
) -> list[_Answer]:
    """Undeclared `knowledge.search` calls at `rate` a second on empty namespaces, spread
    so no namespace's rate bucket refuses one."""
    answers: list[_Answer] = []
    limits = httpx.Limits(max_connections=1000, max_keepalive_connections=200)
    async with httpx.AsyncClient(base_url=base, timeout=180, limits=limits) as client:

        async def one(number: int) -> None:
            sent = time.monotonic()
            response = await client.post(
                "/v1/knowledge.search",
                headers={"Authorization": f"Bearer {token}"},
                json={
                    "org": org,
                    "namespace": f"empty-{number % NAMESPACES}",
                    "query": "nothing is stored here",
                },
            )
            detail = {}
            if response.status_code != 200:
                body = response.json().get("detail")
                detail = body if isinstance(body, dict) else {}
            answers.append(
                _Answer(
                    sent,
                    response.status_code,
                    str(detail.get("code", "")),
                    str(detail.get("operation", "")),
                    response.headers.get("retry-after"),
                )
            )

        start = time.monotonic()
        calls = []
        for number in range(int(rate * seconds)):
            await asyncio.sleep(max(0.0, start + number / rate - time.monotonic()))
            calls.append(asyncio.create_task(one(first + number)))
        await asyncio.gather(*calls)
    return answers


def _proofs(ch_client: Any, since_us: int) -> tuple[int, float]:
    """Count barrier writes and sum statement time since sampling began."""
    ch_client.command("SYSTEM FLUSH LOGS query_log")
    row = ch_client.query(
        "SELECT countIf(query_kind = 'Insert') AS proofs, "
        "sum(query_duration_ms) / 1000 AS seconds FROM system.query_log "
        "WHERE type = 'QueryFinish' "
        "AND event_time >= toDateTime(fromUnixTimestamp64Micro({since_us:Int64})) "
        "AND event_time_microseconds >= fromUnixTimestamp64Micro({since_us:Int64}) "
        "AND log_comment = 'knowledge.mirror.latch' AND current_database = {db:String}",
        parameters={"since_us": since_us, "db": database()},
    ).first_row
    return int(row[0]), float(row[1])


def _say(test: str, **measured: Any) -> None:
    print(f"\nsession-proof-shared {json.dumps({'test': test, **measured}, sort_keys=True)}")


@pytest.mark.slow
@pytest.mark.asyncio
async def test_undeclared_search_at_ten_and_at_a_hundred_a_second_is_never_refused(
    control_plane_url: str, mint_test_token: Any, ch_client: Any
) -> None:
    """Fails when the session gate refuses an undeclared call at either rate, when a
    hundred calls a second start more than `PROOF_SLOTS + 1` proofs a window or a call is
    not answered once, or when more proofs run at once than the gate has slots: with `S`
    the seconds one proof takes, the proofs a second are at most `PROOF_SLOTS / S` in each
    server process.

    Ten a second are searches over HTTP. A hundred a second are the gate's own calls in a
    child process: a hundred whole requests a second are more than one server process
    answers on a small machine, and a process that busy has no time for a proof either,
    which is the store's limit and not the gate's. The child holds each Keeper statement
    100 ms, so calls arrive while proofs run and share them."""
    org = unique_org("proof-shared")
    token = mint_test_token(org=org, namespaces=["*"])
    probes = 0

    async def a_lone_search_is_admitted_in_a_second() -> bool:
        # On the namespaces the load below does not use: it sends to the first 300.
        nonlocal probes
        probes += 1
        began = time.monotonic()
        first = 10 * SECONDS + probes % (NAMESPACES - 10 * SECONDS)
        (answer,) = await _searches(control_plane_url, token, org, 1, 1, first=first)
        return answer.status == 200 and time.monotonic() - began < 1.0

    # A store still busy with what ran before, such as the saturating reads of the case
    # below, is not what this case measures: the load starts on a store that answers.
    await eventually(
        a_lone_search_is_admitted_in_a_second,
        max_wait=60,
        interval=0.5,
        description="an undeclared search admitted in under a second",
    )
    # In microseconds: from a whole second, the load would also count the proofs that
    # finished earlier in that second, such as the warm-up's and the previous test's.
    since_us = ch_client.query("SELECT toUnixTimestamp64Micro(now64(6))").first_row[0]
    began = time.monotonic()
    answers = await _searches(control_plane_url, token, org, 10, SECONDS)
    window = time.monotonic() - began
    proofs, statement_seconds = _proofs(ch_client, since_us)
    refused = [answer for answer in answers if answer.refused_by_the_gate]
    # What one proof's statements took: above about 2.5 s a request can wait out its
    # five seconds behind two proofs, which is the store's speed and not the gate's.
    proof_seconds = round(statement_seconds / proofs, 2) if proofs else None
    # The statements of every proof together take at most `PROOF_SLOTS` seconds a second
    # in each process: the gate is a process's own, and the sample counts every process.
    async with httpx.AsyncClient(timeout=30) as client:
        shape = (await client.get(f"{control_plane_url}/v1/health")).json()["ratelimit"]
    processes = int(shape["replica_count"]) * int(shape["web_workers"])
    budget = PROOF_SLOTS * processes * window
    _say(
        "ten_a_second",
        calls=len(answers),
        admitted=sum(answer.status == 200 for answer in answers),
        refused_by_the_gate=len(refused),
        proofs=proofs,
        statement_seconds=round(statement_seconds, 2),
        proof_seconds=proof_seconds,
        window_seconds=round(window, 1),
        processes=processes,
        budget_seconds=round(budget, 1),
    )
    measured = f"{len(refused)} refused; {proofs} proofs of {proof_seconds} s each"
    assert not refused, (measured, refused[:3])
    assert [answer.status for answer in answers] == [200] * (10 * SECONDS), measured
    assert 1 <= proofs <= len(answers) and statement_seconds <= budget, (measured, processes)

    measured = await asyncio.to_thread(_child, ch_client, "hundred_a_second")
    assert measured["calls"] == measured["admitted"] == 100 * SECONDS
    # A proof for each call would be `calls` proofs.
    assert 1 <= measured["proofs"] < measured["calls"] / 2


_SATURATING = (
    "SELECT sum(cityHash64(number, number + 1)) FROM numbers_mt(1000000000000) "
    "SETTINGS max_threads = 32, max_execution_time = 4, timeout_overflow_mode = 'break'"
)


async def _saturate(target: dict[str, Any], stop: asyncio.Event, busy: list[float]) -> None:
    """One reader that keeps every core of the store `target` names hashing until
    `stop`; each read ends by itself within four seconds."""
    scheme = "https" if target["secure"] else "http"
    url = f"{scheme}://{target['host']}:{target['port']}/"
    auth = (str(target["username"]), str(target["password"]))
    async with httpx.AsyncClient(timeout=60, auth=auth) as client:
        while not stop.is_set():
            began = time.monotonic()
            response = await client.post(url, content=_SATURATING)
            assert response.status_code == 200, redact(response.text[:300])
            busy.append(time.monotonic() - began)


@pytest.mark.slow
@pytest.mark.asyncio
async def test_a_saturated_store_refuses_with_503_and_recovers(
    control_plane_url: str, mint_test_token: Any
) -> None:
    """Fails when a store too busy for a proof makes the gate answer the 409 of a set
    latch or a 503 without `Retry-After`, or when the gate still refuses a call that
    arrived more than one deadline after the load stopped."""
    org = unique_org("proof-saturated")
    token = mint_test_token(org=org, namespaces=["*"])
    stop = asyncio.Event()
    busy: list[float] = []
    # The store the suite was given by name, never the settings' default of localhost.
    target = ch_target()
    readers = [asyncio.create_task(_saturate(target, stop, busy)) for _ in range(8)]
    try:
        during = await _searches(control_plane_url, token, org, 10, 15)
    finally:
        stop.set()
        await asyncio.gather(*readers)
    stopped = time.monotonic()
    after = await _searches(control_plane_url, token, org, 4, 2 * DEADLINE + 4, first=1000)
    refused = [answer for answer in during + after if answer.refused_by_the_gate]
    _say(
        "saturated_store",
        calls=len(during) + len(after),
        refused_during=sum(answer.refused_by_the_gate for answer in during),
        refused_after=sum(answer.refused_by_the_gate for answer in after),
        saturating_reads=len(busy),
    )
    # The readers ran for the whole of the load.
    assert sum(busy) >= 8 * 15 * 0.8
    for answer in refused:
        assert (answer.status, answer.code, answer.retry_after) == (
            503,
            "BACKEND_UNAVAILABLE",
            "5",
        ), answer
    late = [answer for answer in after if answer.sent > stopped + DEADLINE + 1]
    assert late and not [answer for answer in late if answer.refused_by_the_gate]
    assert any(answer.status == 200 for answer in late)


def _child(ch_client: Any, mode: str) -> dict[str, Any]:
    """Run `mode` in a child whose control-plane database is its own and is dropped after."""
    if ch_secure():
        pytest.skip("the relay forwards plain HTTP; a TLS store is not reached through it")
    name = "it_proof_shared_" + uuid.uuid4().hex
    try:
        ch_client.command("CREATE DATABASE {db:Identifier}", parameters={"db": name})
        env = {
            **os.environ,
            "LOOM_ENV_FILE": "",
            # The ClickHouse-only latch: this job may run the Postgres authority.
            "LOOM_STORAGE_AUTHORITY": "clickhouse",
            "LOOM_PG_DSN": "",
            "LOOM_CH_DATABASE": name,
            "LOOM_CH_TELEMETRY_DATABASE": name + "_telemetry",
            "LOOM_CH_HOST": str(settings.ch_host),
            "LOOM_CH_PORT": str(settings.ch_port),
            "LOOM_CH_USER": str(settings.ch_user),
            "LOOM_CH_PASSWORD": str(settings.ch_password),
            "LOOM_CH_SECURE": "false",
        }
        result = subprocess.run(
            [sys.executable, "-m", __name__, mode],
            env=env,
            capture_output=True,
            text=True,
            timeout=180,
            check=False,
        )
        assert result.returncode == 0, redact(result.stdout[-3000:] + result.stderr[-6000:])
        measured = json.loads(result.stdout.strip().splitlines()[-1])
        _say(mode, **measured)
        return dict(measured)
    finally:
        ch_client.command("DROP DATABASE IF EXISTS {db:Identifier} SYNC", parameters={"db": name})


@pytest.mark.slow
def test_a_latch_set_elsewhere_refuses_every_call_a_window_after_it(ch_client: Any) -> None:
    """Fails when a call is admitted although it arrived `KEPT_SECONDS` or more after
    another client's latch write was acknowledged: an absence was kept past its window,
    or a proof that started before the write answered it."""
    measured = _child(ch_client, "latch_set")
    assert measured["after_the_set"] >= 20 and measured["admitted_before"] >= 1


@pytest.mark.slow
def test_a_black_holed_coordination_connection_refuses_one_deadline_of_arrivals_and_recovers(
    ch_client: Any,
) -> None:
    """Fails when a connection that stops answering admits a call that arrived
    `KEPT_SECONDS` or more after the fault began and ended its wait inside the fault,
    refuses with anything but the retryable refusal, makes a call wait past its deadline,
    keeps a proof slot so that later calls are refused too, or refuses a call that
    arrived more than one deadline after the connection came back."""
    measured = _child(ch_client, "black_hole")
    assert measured["refused"] >= 1 and measured["admitted_late"] >= 10


@pytest.mark.slow
def test_a_slow_keeper_refuses_and_recovers(ch_client: Any) -> None:
    """As the case above, with proofs whose KeeperMap statements take longer than the
    deadline allows."""
    measured = _child(ch_client, "slow_keeper")
    assert measured["refused"] >= 1 and measured["admitted_late"] >= 10


def test_one_absent_proof_is_five_statements_and_two_keeper_writes(ch_client: Any) -> None:
    """Fails when a proof sends a statement more than its five (one for a set latch,
    three for `ensure`), when a real ClickHouse refuses one of its joined reads, when a
    read lists the keys of a KeeperMap table instead of getting its own, or when anything
    but the barrier and the release writes to Keeper."""
    measured = _child(ch_client, "statements")
    absent = measured["absent"]
    assert [kind for kind, _, _ in absent] == ["Select", "Insert", "Select", "Alter", "Select"]
    # The barrier and the release each write to Keeper; no read does, and none lists.
    assert [wrote > 0 for _, _, wrote in absent] == [False, True, False, True, False]
    assert [kind for kind, _, _ in measured["set"]] == ["Select"]
    assert [kind for kind, _, _ in measured["ensure"]] == ["Select", "Insert", "Select"]
    every = absent + measured["set"] + measured["ensure"]
    assert not [lists for _, lists, _ in every if lists]


# ---- the child ----------------------------------------------------------------------


class _Relay:
    """A TCP relay to ClickHouse. With `hole` set no byte passes in either direction;
    with `keeper_delay` a request that names a KeeperMap table waits that long first."""

    def __init__(self, host: str, port: int) -> None:
        self.upstream = (host, port)
        self.hole = False
        self.keeper_delay = 0.0
        self.dropped = self.delayed = 0
        self.server: asyncio.Server | None = None
        self.pumps: set[asyncio.Task[None]] = set()

    async def start(self) -> int:
        self.server = await asyncio.start_server(self._accept, "127.0.0.1", 0)
        return int(self.server.sockets[0].getsockname()[1])

    async def _accept(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            up_reader, up_writer = await asyncio.open_connection(*self.upstream)
        except OSError:
            writer.close()
            return
        for source, sink, request in ((reader, up_writer, True), (up_reader, writer, False)):
            pump = asyncio.create_task(self._pump(source, sink, request))
            self.pumps.add(pump)
            pump.add_done_callback(self.pumps.discard)

    async def _pump(
        self, source: asyncio.StreamReader, sink: asyncio.StreamWriter, request: bool
    ) -> None:
        try:
            while chunk := await source.read(65536):
                if self.hole:
                    self.dropped += 1
                    continue
                if request and self.keeper_delay and _names_keeper_map(chunk):
                    self.delayed += 1
                    await asyncio.sleep(self.keeper_delay)
                sink.write(chunk)
                await sink.drain()
        except (OSError, asyncio.CancelledError):
            pass
        finally:
            sink.close()

    async def stop(self) -> None:
        if self.server is not None:
            self.server.close()
        for pump in list(self.pumps):
            pump.cancel()
        await asyncio.gather(*self.pumps, return_exceptions=True)


def _names_keeper_map(chunk: bytes) -> bool:
    return b"_migration_lock" in chunk or b"knowledge_mirror_latch" in chunk


@dataclass
class _Call:
    arrived: float
    answer: str = ""
    took: float = 0.0


async def _calls(client: CHClient, rate: float, seconds: float, out: list[_Call]) -> None:
    """`mirror_latch.enabled` at `rate` a second: `absent` admits, `set` and the two
    refusals do not."""

    async def one() -> None:
        call = _Call(time.monotonic())
        out.append(call)
        try:
            call.answer = "set" if await mirror_latch.enabled(ch=client) else "absent"
        except mirror_latch.LatchUnreadable:
            call.answer = "unreadable"
        except mirror_latch.LatchUnavailable:
            call.answer = "unavailable"
        call.took = time.monotonic() - call.arrived

    start = time.monotonic()
    tasks = []
    for number in range(int(rate * seconds)):
        await asyncio.sleep(max(0.0, start + number / rate - time.monotonic()))
        tasks.append(asyncio.create_task(one()))
    await asyncio.gather(*tasks)


async def _drained(client: CHClient) -> bool:
    """Whether every proof slot is free and no proof task is alive, within a second: a
    proof's task ends just after its answer."""
    for _ in range(10):
        if client._proof_slots._value == PROOF_SLOTS and not client.proof_tasks:
            return True
        await asyncio.sleep(0.1)
    return False


async def _hundred_a_second(client: CHClient, relay: _Relay) -> dict[str, Any]:
    # Five held statements make a proof at least 0.5 s: calls that arrive while the proofs
    # of an expiry run, with nothing decided in the window, share them.
    relay.keeper_delay = 0.1
    proofs: list[tuple[str, int, float]] = []
    kept: list[str] = []
    record, count_kept = mirror_latch._record, mirror_latch._count_kept

    def counted(proof: str, outcome: str, progress: Any, members: int) -> None:
        record(proof, outcome, progress, members)
        seconds = progress.seconds
        proofs.append(
            (outcome, members, seconds.get("channel_open", 0.0) + seconds.get("statements", 0.0))
        )

    def took_kept(proof: str, outcome: str) -> None:
        count_kept(proof, outcome)
        kept.append(outcome)

    mirror_latch._record = counted  # type: ignore[assignment]
    mirror_latch._count_kept = took_kept  # type: ignore[assignment]
    calls: list[_Call] = []
    began = time.monotonic()
    await _calls(client, 100, SECONDS, calls)
    for _ in range(100):
        if not client.proof_tasks:
            break
        await asyncio.sleep(0.1)
    # To the end of the last proof: each proof held a slot for its seconds inside it.
    window = time.monotonic() - began
    assert {call.answer for call in calls} == {"absent"}, {
        answer: sum(call.answer == answer for call in calls)
        for answer in {call.answer for call in calls}
    }
    # Every call was answered once: by a proof it waited for, or by the kept answer.
    answered = sum(members for outcome, members, _ in proofs if outcome == "absent")
    assert answered + kept.count("absent") == len(calls), (answered, kept.count("absent"))
    # Proofs start only while nothing decided is kept: after each expiry, one a slot and
    # one waiting for a slot.
    expiries = int(SECONDS / mirror_latch.KEPT_SECONDS) + 1
    assert len(proofs) <= expiries * (PROOF_SLOTS + 1), len(proofs)
    assert relay.delayed > 0
    # The proofs together held at most `PROOF_SLOTS` slots for the whole window.
    proof_seconds = sum(seconds for _, _, seconds in proofs)
    assert proof_seconds <= PROOF_SLOTS * window, (proof_seconds, window)
    return {
        "calls": len(calls),
        "admitted": sum(call.answer == "absent" for call in calls),
        "proofs": len(proofs),
        "proof_seconds": round(proof_seconds, 2),
        "window_seconds": round(window, 1),
        "most_calls_a_proof": max(members for _, members, _ in proofs),
        "kept": len(kept),
        "delayed": relay.delayed,
    }


async def _latch_set(client: CHClient, relay: _Relay) -> dict[str, Any]:
    calls: list[_Call] = []
    load = asyncio.create_task(_calls(client, 20, 3 + mirror_latch.KEPT_SECONDS + 4, calls))
    await asyncio.sleep(3)
    # The latch is set by another client, as by another process: this client's kept
    # proof says nothing of it.
    writer = CHClient()
    try:
        await writer.connect()
        await mirror_latch.ensure(ch=writer)
        acknowledged = time.monotonic()
    finally:
        await writer.disconnect()
    await load
    # A kept absence answers calls up to one window after the acknowledgement.
    since = acknowledged + mirror_latch.KEPT_SECONDS
    after = [call for call in calls if call.arrived >= since]
    # A call a busy machine refused retryably is not admitted either.
    assert not [call for call in after if call.answer == "absent"]
    assert {call.answer for call in after} <= {"set", "unreadable"}
    before = [call for call in calls if call.arrived <= acknowledged]
    assert await _drained(client)
    return {
        "calls": len(calls),
        "after_the_set": sum(call.answer == "set" for call in after),
        "admitted_before": sum(call.answer == "absent" for call in before),
        "admitted_in_the_window": sum(
            call.answer == "absent" for call in calls if acknowledged < call.arrived < since
        ),
    }


async def _fault(client: CHClient, relay: _Relay, mode: str) -> dict[str, Any]:
    calls: list[_Call] = []
    # The fault lasts a window, a deadline and two seconds of arrivals whose whole wait
    # falls inside it: calls that arrive a window after it began, and end their wait
    # inside it, cannot take a kept absence.
    held = mirror_latch.KEPT_SECONDS + DEADLINE + 2
    load = asyncio.create_task(_calls(client, 10, 3 + held + 2 * DEADLINE + 4, calls))
    await asyncio.sleep(3)
    began = time.monotonic()
    if mode == "black_hole":
        relay.hole = True
    else:
        # Five KeeperMap statements a proof, 7.5 seconds of delay: none ends inside its
        # deadline.
        relay.keeper_delay = 1.5
    await asyncio.sleep(held)
    relay.hole, relay.keeper_delay = False, 0.0
    ended = time.monotonic()
    await load
    assert (relay.dropped if mode == "black_hole" else relay.delayed) > 0
    refused = [call for call in calls if call.answer != "absent"]
    # A proof that cannot finish refuses retryably and admits nobody; no latch is set.
    assert {call.answer for call in refused} == {"unreadable"}, {c.answer for c in refused}
    # Nobody whose whole wait fell inside the fault was admitted, except a call that
    # arrived within a window of the fault's start: it may take an absence read before it.
    first = began + mirror_latch.KEPT_SECONDS
    inside = [call for call in calls if first <= call.arrived < ended - DEADLINE]
    assert inside and not [call for call in inside if call.answer == "absent"]
    # No call waits past its deadline.
    slowest = max(call.took for call in calls)
    assert slowest < DEADLINE + 1, slowest
    # The refusals end with the arrivals of one deadline after the fault; a second is
    # the refused proof's cleanup of its own key.
    late = [call for call in calls if call.arrived > ended + DEADLINE + 1]
    assert late and {call.answer for call in late} == {"absent"}, [
        (round(call.arrived - ended, 2), call.answer) for call in late if call.answer != "absent"
    ][:5]
    assert await _drained(client)
    return {
        "calls": len(calls),
        "refused": len(refused),
        "admitted_late": len(late),
        "last_refused_s_after_fault": round(max(call.arrived for call in refused) - ended, 2),
        "slowest_call_s": round(slowest, 2),
    }


_SENT = (
    "SELECT toString(query_kind) AS kind, ProfileEvents['ZooKeeperList'] AS lists, "
    "ProfileEvents['ZooKeeperCreate'] + ProfileEvents['ZooKeeperRemove'] "
    "+ ProfileEvents['ZooKeeperSet'] + ProfileEvents['ZooKeeperMultiWrite'] AS wrote "
    "FROM system.query_log WHERE type = 'QueryFinish' AND event_date >= yesterday() "
    "AND current_database = {db:String} "
    "AND (log_comment = {tag:String} OR startsWith(log_comment, concat({tag:String}, ' '))) "
    "AND query_start_time_microseconds >= fromUnixTimestamp64Micro({since:Int64}) "
    "AND query_start_time_microseconds < fromUnixTimestamp64Micro({until:Int64}) "
    "ORDER BY query_start_time_microseconds"
)


async def _statements(client: CHClient, relay: _Relay) -> dict[str, Any]:
    """What one absent proof, one `ensure` and one proof of a set latch each sent, from
    `system.query_log`: the kind of every finished statement in the order it started,
    its Keeper list requests and its Keeper write requests."""

    async def now() -> int:
        row = await client.query_one("SELECT toUnixTimestamp64Micro(now64(6)) AS at")
        assert row is not None
        return int(row["at"])

    marks = [await now()]
    assert not await mirror_latch.enabled(ch=client)
    marks.append(await now())
    await mirror_latch.ensure(ch=client)
    marks.append(await now())
    # Forget the kept absence: this call runs a proof of its own.
    client.kept_answers.clear()
    assert await mirror_latch.enabled(ch=client)
    marks.append(await now())
    await client.execute("SYSTEM FLUSH LOGS query_log")
    sent = {}
    for name, tag, since, until in (
        ("absent", "knowledge.mirror.latch", marks[0], marks[1]),
        ("ensure", "knowledge.mirror.latch_set", marks[1], marks[2]),
        ("set", "knowledge.mirror.latch", marks[2], marks[3]),
    ):
        rows = await client.query_all(
            _SENT, {"db": database(), "tag": tag, "since": since, "until": until}
        )
        sent[name] = [(row["kind"], int(row["lists"]), int(row["wrote"])) for row in rows]
    return sent


async def _main(mode: str) -> None:
    relay = _Relay(str(settings.ch_host), int(settings.ch_port))
    settings.ch_host, settings.ch_port = "127.0.0.1", await relay.start()
    client = CHClient()
    try:
        await client.connect()
        await client.execute(LOCK_DDL)
        migration = MIGRATIONS_DIR / "108_knowledge_mirror_latch.sql"
        await client.execute(migration.read_text(encoding="utf-8"))
        if mode == "hundred_a_second":
            measured = await _hundred_a_second(client, relay)
        elif mode == "latch_set":
            measured = await _latch_set(client, relay)
        elif mode == "statements":
            measured = await _statements(client, relay)
        else:
            measured = await _fault(client, relay, mode)
        print(json.dumps(measured, sort_keys=True))
    finally:
        await client.disconnect()
        await relay.stop()


if __name__ == "__main__":
    asyncio.run(_main(sys.argv[1]))
