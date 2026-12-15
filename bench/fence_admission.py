"""Memory write fence admission under concurrent extractions, with a slow fake model.

Closed-loop writers send `memory.set_from_messages` with 40-sentence transcripts at user
'-' over eight namespaces of one org, while one `memory.delete` every 2 s forgets a fact
they wrote and one user `erasure.request` at 120 s erases a user id no writer uses. Every
extraction then publishes about 40 memory rows, their embeddings, evidence and chunks
through the refusal fence, as a busy org's agents do. Free: the fake embedder and LLM.

- `serve` runs one server process whose fake model sleeps `--llm-delay-ms` before each
  completion and turns each transcript sentence into a fact. It refuses to start unless
  the LLM provider and the embedder resolve to the fake ones and the background workers
  are off. It runs the extraction-queue worker in process (for `--deferred` captures) and
  writes the server log to `--log`.
  Its probes append one JSON line to `--probe` per model completion and per refusal-fenced
  block (`lease_writes.fenced_many` over refusal stripes or gates): the request, the side
  (`publish`, or a deletion: `forget`, `drain`), how long its admission waited and how it
  ended, the last busy fence, each restart of an ordered deletion, when it was admitted and
  released, and for a deletion every stripe and gate it held with when it took each.
- `run` drives the writers for `--seconds` and records each call (request id, start, end,
  status, message), the erasure's request and finish, the deferred captures' final queue
  state, the host's load, and from `system.query_log` a summary of each extraction
  request's statements.
- `report` reads a run, its servers' probe files and logs, and prints each measure and
  its verdict: completions per extraction `k`, the rest of an extraction `w1` and the
  model-bound rate; extractions/min and 503s outside the erasure window, the ones inside
  apart; admission waits from the probes and from the query_log cross-check; lock
  statements per extraction; publisher refusals on a deletion's stripes by scope; the
  forget and gate waits against their bounds; the log-line verdict; and the deferred
  captures.

Run the 1-writer check first and pass its report to later ones as `--baseline`: it
measures `k` (any delay) and prints `llm_delay_ms_for_later_runs` = 12500 / k. Serve every
later run with that `--llm-delay-ms`, so an extraction holds 12.5 s of model time.

    LOOM_LLM_PROVIDER=fake LOOM_EMBEDDING_MODEL=fake-ngram-1024 LOOM_BACKGROUND_WORKERS=off \\
    LOOM_AUTH_REQUIRED=false PYTHONPATH=$PWD .venv/bin/python bench/fence_admission.py \\
        serve --port 7971 --llm-delay-ms 12500 --probe /tmp/fa_probe.jsonl \\
        --log /tmp/fa_server.log
    PYTHONPATH=$PWD .venv/bin/python bench/fence_admission.py run --ports 7971 \\
        --writers 1 --seconds 300 --org fa01 --out /tmp/fa_1.json
    PYTHONPATH=$PWD .venv/bin/python bench/fence_admission.py report --run /tmp/fa_1.json \\
        --probe /tmp/fa_probe.jsonl --log /tmp/fa_server.log > /tmp/fa_1_report.json
    PYTHONPATH=$PWD .venv/bin/python bench/fence_admission.py run --ports 7971 \\
        --writers 32 --deferred 4 --seconds 300 --org fa32 --out /tmp/fa_32.json
    PYTHONPATH=$PWD .venv/bin/python bench/fence_admission.py report --run /tmp/fa_32.json \\
        --probe /tmp/fa_probe.jsonl --log /tmp/fa_server.log --baseline /tmp/fa_1_report.json

`run` refuses a ClickHouse that holds memory of an org whose name does not start with `fa`:
point it only at a server and a store of your own. Give each run its own `--org`: an
erasure a run leaves unfinished refuses its org's intake until it completes.
"""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import itertools
import json
import logging
import os
import random
import re
import string
import subprocess
import time
from collections import Counter, defaultdict
from collections.abc import AsyncIterator, Callable, Iterable, Sequence
from contextlib import asynccontextmanager, suppress
from contextvars import ContextVar
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any, NamedTuple, TextIO

import httpx

from bench.write_contention import _root, memory_stall_pct

log = logging.getLogger(__name__)

EXTRACT_OP = "memory.set_from_messages"
# The harness's orgs: a run on one store may take another org, so an erasure a run left
# open refuses no later run's intake.
ORG_PREFIX = "fa"
NAMESPACES = [f"ns{i}" for i in range(8)]
AGENT = "fa"
# The deferred writers' agent, so the queue's batches of the run are theirs alone.
DEFERRED_AGENT = "fa-queue"
# A user id no writer writes as: the erasure finds no row, but its drain and its open
# ledger row act on the whole org as any user erasure's do.
ERASED_USER = "fa-erased"
SENTENCES = 40  # per transcript, two per user turn
MIN_FACTS = 25  # an extraction writing fewer is not the bulk publication measured
MODEL_TIME_MS = 12_500  # the model time of one extraction the check gives
K_TOLERANCE = 0.10  # a run whose k moved more from the 1-writer run gives no rate verdict
DELETE_EVERY_S = 2.0
ERASURE_AT_S = 120.0
DEFERRED_EVERY_S = 15.0
CALL_TIMEOUT_S = 300.0
QUEUE_PASS_S = 5.0  # the in-process extraction-queue worker's pause between passes
# The query_log cross-check: an admission is a run of a request's lock statements with a
# read, no other statement between them and no gap over RUN_GAP_S (admission polls every
# 0.1 s); a gap over MODEL_GAP_S with no statement is the model.
RUN_GAP_S = 2.0
MODEL_GAP_S = 5.0
KEY_EXISTS = 999  # a strict KeeperMap insert that found its key held: "Node exists"
# A host whose 1-minute load reaches its cores, or whose tasks all waited for memory this
# share of 10 s, times the host, not Loom: no verdict.
MEMORY_STALL_PCT_MAX = 5.0
ADMISSION_DEADLINE_MESSAGE = "write fence admission exceeded its deadline"
INTAKE_MESSAGE = "Memory intake waits for an unfinished erasure that may reach it"
WORDS = (
    "deploy proxy cert rotate cache region shard replica index merge part ledger lease queue "
    "token grant policy budget invoice metric alert runbook rollback canary schema migration "
    "vector embedding chunk document search recall agent session user tenant namespace org"
).split()

# --- the fake model, inside a server process ----------------------------------------------

_SENTENCE = re.compile(r"Fact (\d+) of (\w+): ([a-z ]+)\.")


def transcript(rng: random.Random, call: str) -> list[dict[str, str]]:
    """A 40-sentence transcript, two sentences per user turn. Each sentence names its call
    and its number, and ends in a random token, so no fact restates another anywhere."""

    def sentence(n: int) -> str:
        token = "".join(rng.choice(string.ascii_lowercase) for _ in range(8))
        return f"Fact {n:02d} of {call}: " + " ".join(rng.sample(WORDS, 6)) + f" {token}."

    return [
        {"role": "user", "content": f"{sentence(n)} {sentence(n + 1)}"}
        for n in range(0, SENTENCES, 2)
    ]


def transcript_facts(user: str, *, agent_rules: bool = False) -> dict[str, list[dict[str, object]]]:
    """Stands in for the fake extractor (`server.llm.fake._extract_facts_from_user_prompt`,
    which keeps three facts): one fact per transcript sentence in the prompt. A stored
    value leaves out the sentence's lead, so the prompt's existing memories add none."""
    facts: list[dict[str, object]] = [
        {
            "key": f"{call}_f{int(n):02d}",
            "value": f"{text.capitalize()}.",
            "tags": ["fake-extracted"],
            "entities": [],
        }
        for n, call, text in _SENTENCE.findall(user)
    ]
    return {"facts": facts}


def install_fake_model(delay_s: float, emit: Callable[..., None]) -> None:
    """Every fake completion sleeps `delay_s` first and is recorded with its request; the
    extraction completions return a fact per transcript sentence."""
    from server.llm import fake

    complete = fake.FakeLLMClient.complete

    async def slow_complete(self: Any, *args: Any, **kwargs: Any) -> Any:
        await asyncio.sleep(delay_s)
        emit(kind="completion", **_request())
        return await complete(self, *args, **kwargs)

    fake._extract_facts_from_user_prompt = transcript_facts
    fake.FakeLLMClient.complete = slow_complete  # type: ignore[method-assign]


# --- probes, inside a server process -------------------------------------------------------

_STRIPE_NAME = re.compile(r"memory_refusal/([0-9a-f]{64})/(\d+)")
_GATE_NAME = re.compile(r"memory_gate/([0-9a-f]{64})")


def short_id(name: str) -> str:
    """The id the server logs for a scope fence (`lease_writes.fence_id`): '<8 hex>/<n>'
    for a refusal stripe, '<8 hex>/gate' for a deletion's gate, '' for any other name."""
    if m := _STRIPE_NAME.fullmatch(name):
        return f"{m[1][:8]}/{m[2]}"
    if m := _GATE_NAME.fullmatch(name):
        return f"{m[1][:8]}/gate"
    return ""


@dataclass
class _Block:
    """What the probes learn of one refusal-fenced block, written as one record when it
    ends. Times are wall-clock seconds."""

    side: str  # publish, forget or drain
    fenced_by: str  # names, slots (one stripe of each scope) or gates (a deletion's)
    start: float | None = None  # when its admission began
    admitted: float | None = None  # None: refused
    waited_s: float = 0.0
    outcome: str = "admitted"  # or the refusal's kind
    fence: str = ""  # the last busy fence the admission met
    restarts: list[str] = field(default_factory=list)  # each restart's cause
    names: dict[str, float] = field(default_factory=dict)  # a deletion's: fence id -> taken


# Which side a refusal fence is taken for: a forget's and a drain's wrappers set it.
_side: ContextVar[str] = ContextVar("fence_admission_side", default="publish")
# The refusal-fenced block whose admission is running, for the admission's probe.
_block: ContextVar[_Block | None] = ContextVar("fence_admission_block", default=None)


def _request() -> dict[str, str]:
    """The op and request id of the running call, from its query tag ('<op> <request
    id>'), or the worker's tag and no id."""
    from server.core.ch import current_query_tag

    op, _, rid = current_query_tag().partition(" ")
    return {"op": op, "rid": rid}


def emitter(out: TextIO) -> Callable[..., None]:
    def emit(**record: Any) -> None:
        out.write(json.dumps({"t": round(time.time(), 3), **record}) + "\n")

    return emit


def install_probes(emit: Callable[..., None]) -> None:
    """Record each refusal-fenced block: wrap `fenced_many`, the admissions it calls
    (`_admit`, and `_admit_ordered` and `take_ordered` where the build has them), and the
    forget's and the drain's entry points, which name the side."""
    from server.core import lease_writes, leases
    from server.erasure.store import refusals as erasure_refusals
    from server.memory.store import write_fence

    fenced_many = lease_writes.fenced_many

    @asynccontextmanager
    async def probed_fenced_many(names: list[str], *args: Any, **kwargs: Any) -> AsyncIterator[Any]:
        fenced_by = "gates" if kwargs.get("gates") else "slots" if kwargs.get("slots") else "names"
        if fenced_by == "names" and not any(short_id(n) for n in names):
            # A writer mutex or a key fence alone: no deletion takes it.
            async with fenced_many(names, *args, **kwargs) as mark:
                yield mark
            return
        block = _Block(side=_side.get(), fenced_by=fenced_by)
        token = _block.set(block)
        try:
            async with fenced_many(names, *args, **kwargs) as mark:
                yield mark
        finally:
            _block.reset(token)
            released = time.time() if block.admitted is not None else None
            emit(kind="fence", **_request(), **asdict(block), released=released)

    def probed_admission(admit: Callable[..., Any]) -> Callable[..., Any]:
        async def admission(*args: Any, **kwargs: Any) -> Any:
            block = _block.get()
            if block is None or block.start is not None:
                # Not a refusal block's own admission (a mutex taken inside one).
                return await admit(*args, **kwargs)
            block.start = time.time()
            # A caller counting its admissions itself still gets this one.
            outer = lease_writes._admissions.get()
            with lease_writes.counting_admission() as waits:
                try:
                    held = await admit(*args, **kwargs)
                except BaseException as e:
                    block.outcome = getattr(e, "kind", "") or type(e).__name__
                    raise
                finally:
                    if waits:
                        block.waited_s, block.fence = waits[-1]
                    if outer is not None:
                        outer.extend(waits)
            block.admitted = time.time()
            if block.side != "publish":
                # Each lease's winning attempt, on the monotonic clock, as wall time.
                offset = time.time() - time.monotonic()
                block.names = {
                    fid: round(lease.renewed_at + offset, 3)
                    for lease in held
                    if (fid := short_id(lease.name))
                }
            return held

        return admission

    def recording_restarts(take_ordered: Callable[..., Any]) -> Callable[..., Any]:
        async def take(*args: Any, **kwargs: Any) -> Any:
            restarts = kwargs.get("restarts")
            try:
                return await take_ordered(*args, **kwargs)
            finally:
                block = _block.get()
                if block is not None and restarts:
                    block.restarts = [cause for cause, *_ in restarts]

        return take

    checked_write = write_fence.checked_write

    @asynccontextmanager
    async def probed_checked_write(*args: Any, **kwargs: Any) -> AsyncIterator[None]:
        token = _side.set("forget" if kwargs.get("refuse_values") else "publish")
        try:
            async with checked_write(*args, **kwargs):
                yield
        finally:
            _side.reset(token)

    drain = erasure_refusals._drain

    async def probed_drain(*args: Any, **kwargs: Any) -> None:
        token = _side.set("drain")
        try:
            await drain(*args, **kwargs)
        finally:
            _side.reset(token)

    lease_writes.fenced_many = probed_fenced_many
    lease_writes._admit = probed_admission(lease_writes._admit)
    write_fence.checked_write = probed_checked_write
    erasure_refusals._drain = probed_drain
    # A build whose deletions take their fences in order admits them in `_admit_ordered`,
    # which reports each restart of its wait through `take_ordered`.
    for module, name, wrap in (
        (lease_writes, "_admit_ordered", probed_admission),
        (leases, "take_ordered", recording_restarts),
    ):
        if (original := getattr(module, name, None)) is not None:
            setattr(module, name, wrap(original))


def _build() -> str:
    """The git head this checkout runs, '+dirty' when its server or schemas differ.
    Refused when `server` is imported from another checkout (`write_contention._root`)."""
    root = _root()

    def git(*argv: str) -> str:
        done = subprocess.run(["git", *argv], cwd=root, capture_output=True, text=True, check=True)
        return done.stdout.strip()

    head = git("rev-parse", "HEAD")
    return head + ("+dirty" if git("status", "--porcelain", "--", "server", "schemas") else "")


def _log_to_file(path: str) -> None:
    """The server's log lines to `path` too, each led by its epoch time for `report`."""
    from server.core.diagnostics import public_log

    handler = logging.FileHandler(path)
    handler.addFilter(public_log)
    handler.setFormatter(logging.Formatter("%(created).3f %(levelname)s %(name)s %(message)s"))
    logging.getLogger().addHandler(handler)


async def _replay_deferred_captures(server: Any) -> None:
    """The extraction-queue worker's passes in this process, as a deployment's worker runs
    them; LOOM_BACKGROUND_WORKERS stays off, so no other worker runs."""
    from server.core.ch import set_query_tag
    from server.memory.workers import extraction_queue

    set_query_tag("worker.extraction_queue")
    while not server.started:  # noqa: ASYNC110 — uvicorn's server offers a flag, no event
        await asyncio.sleep(0.5)
    while not server.should_exit:
        try:
            await extraction_queue.run_pass()
        except Exception as e:  # noqa: BLE001 — a failed pass must not stop the server
            log.warning("fence_admission: extraction queue pass failed: %s", e)
        await asyncio.sleep(QUEUE_PASS_S)


async def _serve(server: Any) -> None:
    replays = asyncio.create_task(_replay_deferred_captures(server))
    try:
        await server.serve()
    finally:
        replays.cancel()
        with suppress(asyncio.CancelledError):
            await replays


def serve(args: argparse.Namespace) -> None:
    import uvicorn

    from server.embedding.embedder import embedder_is_fake
    from server.settings import settings

    # Free, and the delay applies: only the fake client sleeps, a provider other than fake
    # would run the extraction's stage models on itself, and a background worker may run
    # a stage model on its own provider.
    if (
        settings.llm_provider != "fake"
        or not embedder_is_fake()
        or settings.background_workers != "off"
    ):
        raise SystemExit(
            f"the LLM provider is {settings.llm_provider!r}, the embedder "
            f"{settings.embedding_model!r}, the background workers "
            f"{settings.background_workers!r}: serve with LOOM_LLM_PROVIDER=fake "
            "LOOM_EMBEDDING_MODEL=fake-ngram-1024 LOOM_BACKGROUND_WORKERS=off"
        )
    # The run's one org sends more calls at once than its default request cap (256), and a
    # call the cap refuses never reaches the fence this check measures.
    settings.tenant_max_concurrent_requests = 0
    probe = open(args.probe, "a", buffering=1)  # open for the process's life
    emit = emitter(probe)
    emit(kind="source", port=args.port, llm_delay_ms=args.llm_delay_ms, build=_build())
    install_fake_model(args.llm_delay_ms / 1000, emit)
    install_probes(emit)
    from server.main import app  # configures the server's logging, which the file joins

    _log_to_file(args.log)
    # No log_config: uvicorn would configure logging again over the server's own.
    config = uvicorn.Config(app, host="127.0.0.1", port=args.port, loop="asyncio", log_config=None)
    asyncio.run(_serve(uvicorn.Server(config)))


# --- the run -----------------------------------------------------------------------------------


class Calls:
    """The run's HTTP calls, round-robin over the servers, each with its own request id."""

    def __init__(self, ports: list[int]) -> None:
        # No pool cap: forgets go out on a fixed beat however long earlier ones wait, and a
        # call queued in the client would count that queueing in its time.
        limits = httpx.Limits(max_connections=None, max_keepalive_connections=None)
        self.http = httpx.AsyncClient(timeout=CALL_TIMEOUT_S, limits=limits)
        self.ports = itertools.cycle(ports)

    async def call(self, op: str, body: dict[str, Any], rid: str) -> tuple[Any, dict[str, Any]]:
        """The answer and the call's record: request id, start and end (wall time), HTTP
        status ('transport' for a dropped connection) and the error's message."""
        start = time.time()
        try:
            r = await self.http.post(
                f"http://127.0.0.1:{next(self.ports)}/v1/{op}",
                json=body,
                headers={"X-Request-Id": rid},
            )
        except httpx.TransportError as e:
            failed = {"rid": rid, "start": start, "end": time.time(), "status": "transport"}
            return {}, {**failed, "message": type(e).__name__}
        end = time.time()
        try:
            out = r.json()
        except ValueError:
            out = {}
        if not isinstance(out, dict):
            out = {}
        detail = out.get("detail") if r.status_code >= 400 else None
        message = str(detail.get("message", "")) if isinstance(detail, dict) else str(detail or "")
        record = {"rid": rid, "start": start, "end": end, "status": str(r.status_code)}
        return out, {**record, "message": message[:200]}


def _ident(org: str, ns: str, agent: str = AGENT) -> dict[str, str]:
    return {"org": org, "namespace": ns, "agent": agent}


@asynccontextmanager
async def _clickhouse() -> AsyncIterator[Any]:
    from server.core.ch import get_client

    ch = get_client()
    await ch.connect()
    try:
        yield ch
    finally:
        await ch.disconnect()


async def _own_store() -> None:
    """Refuse a ClickHouse holding memory of an org whose name does not start with ORG_PREFIX:
    the run forgets and erases in the org it writes to."""
    async with _clickhouse() as ch:
        row = await ch.query_one(
            "SELECT count() AS n FROM loom.memory WHERE NOT startsWith(org, {prefix:String})",
            {"prefix": ORG_PREFIX},
        )
    if row and row["n"]:
        raise SystemExit(
            f"this ClickHouse holds {row['n']} memory rows of orgs not named {ORG_PREFIX}*: "
            "point the harness only at a store of its own"
        )


async def _run(args: argparse.Namespace) -> None:
    if not args.org.startswith(ORG_PREFIX):
        raise SystemExit(f"--org must start with {ORG_PREFIX}")
    await _own_store()
    build = _build()
    rng = random.Random(args.seed if args.seed is not None else time.time_ns())
    calls = Calls(args.ports)
    started = time.time()
    stop = started + args.seconds
    prefix = f"fa{int(started)}"  # each call's id starts with it: keys never repeat a run's
    extractions: list[dict[str, Any]] = []
    deletes: list[dict[str, Any]] = []
    deferred: list[dict[str, Any]] = []
    erasure: dict[str, Any] = {}
    written: list[tuple[str, str]] = []  # (namespace, key) of the facts written, to forget

    async def writer(w: int) -> None:
        ns = NAMESPACES[w % len(NAMESPACES)]
        for n in itertools.count():
            if time.time() >= stop:
                return
            call = f"{prefix}w{w:03d}n{n:05d}"
            body = {**_ident(args.org, ns), "messages": transcript(rng, call), "llm_cache": False}
            out, record = await calls.call(EXTRACT_OP, body, call)
            keys = [str(x["memory_key"]) for x in out.get("written", [])] if out else []
            if record["status"] == "200" and len(keys) < MIN_FACTS:
                raise SystemExit(
                    f"extraction {call} wrote {len(keys)} facts, fewer than {MIN_FACTS}: its "
                    "publications are not the bulk ones this check measures"
                )
            extractions.append({**record, "ns": ns, "written": len(keys)})
            written.extend((ns, key) for key in keys)

    async def forget(n: int) -> None:
        ns, key = written.pop(rng.randrange(len(written)))
        body = {**_ident(args.org, ns), "memory_key": key}
        out, record = await calls.call("memory.delete", body, f"{prefix}d{n:05d}")
        deletes.append({**record, "tombstoned": bool(out.get("tombstoned")) if out else False})

    async def forgetter() -> None:
        # On a fixed beat: a slow forget does not hold back the next one.
        tasks = []
        for n in itertools.count():
            await asyncio.sleep(max(0.0, started + (n + 1) * DELETE_EVERY_S - time.time()))
            if time.time() >= stop:
                break
            if written:
                tasks.append(asyncio.create_task(forget(n)))
        await asyncio.gather(*tasks)

    async def eraser() -> None:
        await asyncio.sleep(ERASURE_AT_S)
        if time.time() >= stop:
            return
        body = {
            "org": args.org,
            "scope_type": "user_id",
            "scope_value": ERASED_USER,
            "requester": "fence-admission-load-check",
        }
        out, record = await calls.call("erasure.request", body, f"{prefix}e")
        status = out.get("status", record["status"]) if out else record["status"]
        ask = {"erasure_id": out.get("erasure_id", "")}
        while status == "in_progress" and time.time() < stop + CALL_TIMEOUT_S:
            await asyncio.sleep(2)
            polled, said = await calls.call("erasure.status", ask, f"{prefix}es{int(time.time())}")
            if said["status"] == "200":  # a failed poll leaves the saga in progress
                out = polled
                status = out.get("status", "in_progress")
        erasure.update(
            requested=record["start"],
            # When the answer came, not the saga's completed_at: that stamp precedes
            # the ledger row's close, and requests read the row until it closes.
            finished=time.time(),
            status=status,
            failure_reason=(out.get("failure_reason") if out else "") or record["message"],
        )

    async def deferred_writer(q: int) -> None:
        ns = NAMESPACES[q % len(NAMESPACES)]
        for n in itertools.count():
            if time.time() >= stop:
                return
            call = f"{prefix}q{q}n{n:04d}"
            body = {
                **_ident(args.org, ns, DEFERRED_AGENT),
                "messages": transcript(rng, call),
                "llm_cache": False,
                "defer": True,
            }
            out, record = await calls.call(EXTRACT_OP, body, call)
            deferred.append(
                {**record, "ns": ns, "queue_id": out.get("queue_id", "") if out else ""}
            )
            await asyncio.sleep(DEFERRED_EVERY_S)

    loads: list[float] = []
    stalls: list[float | None] = []
    stall_unread = ""
    done = asyncio.Event()

    async def sample_host() -> None:
        nonlocal stall_unread
        while not done.is_set():
            loads.append(os.getloadavg()[0])
            stall, why = memory_stall_pct()
            stalls.append(stall)
            stall_unread = stall_unread or why
            with suppress(TimeoutError):
                await asyncio.wait_for(done.wait(), 5)

    sampler = asyncio.create_task(sample_host())
    try:
        await asyncio.gather(
            *(writer(w) for w in range(args.writers)),
            *(deferred_writer(q) for q in range(args.deferred)),
            forgetter(),
            eraser(),
        )
    finally:
        done.set()
        await sampler
    ended = time.time()
    queue = await _queue_state(calls, args.org, deferred)
    out = {
        "org": args.org,
        "build": build,
        "ports": args.ports,
        "writers": args.writers,
        "deferred_writers": args.deferred,
        "seconds": args.seconds,
        "started": started,
        "stop": stop,
        "ended": ended,
        "extractions": extractions,
        "deletes": deletes,
        "erasure": erasure or None,
        "deferred": deferred,
        "queue": queue,
        "host": {
            "load_1m_max": round(max(loads), 1),
            "cores": os.cpu_count(),
            "memory_stall_pct_max": None if None in stalls else max(s or 0.0 for s in stalls),
            "memory_stall_unread": stall_unread,
        },
        "query_log": await _query_log(prefix, args.writers, started, ended),
    }
    Path(args.out).write_text(json.dumps(out))
    print(f"{len(extractions)} extractions, {len(deletes)} forgets; run written to {args.out}")


async def _queue_state(
    calls: Calls, org: str, deferred: list[dict[str, Any]]
) -> list[dict[str, Any]]:
    """The final queue state of each deferred capture of the run: status, attempts and
    last error."""
    ids = {d["queue_id"] for d in deferred if d["queue_id"]}
    batches: list[dict[str, Any]] = []
    for ns in sorted({d["ns"] for d in deferred}):
        body = {**_ident(org, ns, DEFERRED_AGENT), "limit": 500}
        out, _ = await calls.call("memory.extraction_status", body, f"fa-queue-{ns}")
        for b in (out or {}).get("batches", []):
            if b["queue_id"] in ids:
                batches.append({k: b[k] for k in ("queue_id", "status", "attempts", "last_error")})
    return batches


# Each statement of the run's extraction requests: its kind, times and outcome.
_STATEMENTS = """
SELECT splitByChar(' ', log_comment)[2] AS rid,
       toUnixTimestamp64Micro(query_start_time_microseconds) / 1e6 AS start,
       query_duration_ms / 1000 AS seconds,
       position(query, '_migration_lock') > 0 AS is_lock,
       is_lock AND startsWith(query, 'SELECT') AS is_read,
       is_read AND startsWith(query, 'SELECT name,') AND result_rows > 0 AS is_busy,
       type = 'QueryFinish' AS finished,
       exception_code AS code
FROM system.query_log
WHERE event_date >= toDate(toDateTime({a:Float64}))
  AND event_time BETWEEN toDateTime({a:Float64}) AND toDateTime({b:Float64}) + 1
  AND type IN ('QueryFinish', 'ExceptionWhileProcessing')
  AND log_comment LIKE {tag:String}
ORDER BY rid, start
"""
# Every lock statement in the window, any request's: their latency, and the strict inserts
# that found their key held. ClickHouse's memory refusals: a saturated store is no verdict.
_WINDOW = """
SELECT countIf(is_lock AND type = 'QueryFinish') AS lock_n,
       quantilesIf(0.5, 0.9, 0.99)(query_duration_ms, is_lock AND type = 'QueryFinish') AS lock_ms,
       countIf(is_lock AND exception_code = 999) AS key_exists,
       countIf(exception_code = 241) AS memory_refusals
FROM (
    SELECT type, query_duration_ms, exception_code,
           position(query, '_migration_lock') > 0 AS is_lock
    FROM system.query_log
    WHERE event_date >= toDate(toDateTime({a:Float64}))
      AND event_time BETWEEN toDateTime({a:Float64}) AND toDateTime({b:Float64}) + 1
      AND type IN ('QueryFinish', 'ExceptionWhileProcessing')
)
"""


async def _query_log(prefix: str, writers: int, started: float, ended: float) -> dict[str, Any]:
    """Each extraction request's statement summary, read one writer at a time so a long
    run's statements are never held at once, and the window's lock statement latency."""
    window = {"a": started, "b": ended}
    requests: dict[str, Any] = {}
    async with _clickhouse() as ch:
        await ch.execute("SYSTEM FLUSH LOGS query_log")
        for w in range(writers):
            tag = f"{EXTRACT_OP} {prefix}w{w:03d}n%"
            rows = await ch.query_all(_STATEMENTS, {**window, "tag": tag})
            for rid, group in itertools.groupby(rows, key=lambda r: r["rid"]):
                requests[rid] = summarize_request([_statement(r) for r in group])
        totals = await ch.query_one(_WINDOW, window) or {}
    lock_ms = [float(x) for x in totals.get("lock_ms") or [0, 0, 0]]
    return {
        "requests": requests,
        "lock_statements": int(totals.get("lock_n") or 0),
        "lock_ms": dict(zip(("p50", "p90", "p99"), lock_ms, strict=True)),
        "key_exists": int(totals.get("key_exists") or 0),
        "memory_refusals": int(totals.get("memory_refusals") or 0),
    }


class Statement(NamedTuple):
    """One statement of a request, as `system.query_log` records it."""

    start: float  # wall seconds
    end: float
    lock: bool  # on the lease table
    read: bool  # a lock SELECT
    busy: bool  # a lock read that found a held name
    finished: bool  # False: it failed
    code: int  # the failure's exception code


def _statement(row: dict[str, Any]) -> Statement:
    return Statement(
        start=float(row["start"]),
        end=float(row["start"]) + float(row["seconds"]),
        lock=bool(row["is_lock"]),
        read=bool(row["is_read"]),
        busy=bool(row["is_busy"]),
        finished=bool(row["finished"]),
        code=int(row["code"]),
    )


def admission_runs(statements: Sequence[Statement]) -> list[float]:
    """Each admission's wait, read from the request's statements in start order: a run of
    lock statements with a read, no other statement between them and no gap over
    RUN_GAP_S, from its first start to its last end."""
    runs: list[float] = []
    first = last = 0.0
    reads = 0
    open_run = False
    for s in statements:
        if open_run and (not s.lock or s.start - last > RUN_GAP_S):
            if reads:
                runs.append(last - first)
            open_run = False
        if not s.lock:
            continue
        if not open_run:
            first, last, reads, open_run = s.start, s.end, 0, True
        last = max(last, s.end)
        reads += s.read
    if open_run and reads:
        runs.append(last - first)
    return runs


def summarize_request(statements: Sequence[Statement]) -> dict[str, Any]:
    """A request's finished lock and other statements, its busy lock reads, its strict
    inserts that found their key held, its admission waits and the seconds with no
    statement for over MODEL_GAP_S (the model's)."""
    finished = [s for s in statements if s.finished]
    quiet = 0.0
    last_end: float | None = None
    for s in statements:
        if last_end is not None and s.start - last_end > MODEL_GAP_S:
            quiet += s.start - last_end
        last_end = s.end if last_end is None else max(last_end, s.end)
    return {
        "lock": sum(s.lock for s in finished),
        "other": sum(not s.lock for s in finished),
        "busy_reads": sum(s.busy for s in finished),
        "conflicts": sum(s.lock and s.code == KEY_EXISTS for s in statements if not s.finished),
        "admissions_s": admission_runs(statements),
        "quiet_s": quiet,
    }


# --- the report --------------------------------------------------------------------------------


def completions_per_extraction(
    probes: Iterable[dict[str, Any]], extractions: Iterable[dict[str, Any]]
) -> float | None:
    """k: the mean model completions of the extractions that answered."""
    counts = Counter(
        p["rid"] for p in probes if p["kind"] == "completion" and p["op"] == EXTRACT_OP
    )
    answered = [e["rid"] for e in extractions if e["status"] == "200"]
    return sum(counts[rid] for rid in answered) / len(answered) if answered else None


def _seconds(extraction: dict[str, Any]) -> float:
    return float(extraction["end"] - extraction["start"])


def rest_of_extraction_s(
    extractions: Iterable[dict[str, Any]], k: float, delay_ms: float
) -> float | None:
    """w1: the mean time of an extraction that answered, less its model time k·D."""
    times = [_seconds(e) for e in extractions if e["status"] == "200"]
    return sum(times) / len(times) - k * delay_ms / 1000 if times else None


def model_bound_per_min(writers: int, k: float, delay_ms: float, w1_s: float) -> float:
    """The extractions a minute the writers make when nothing but the model and the
    rest of an extraction holds them: writers × 60 / (k·D + w1)."""
    return writers * 60 / (k * delay_ms / 1000 + w1_s)


def erasure_window(
    erasure: dict[str, Any] | None, cycle_s: float, run_end: float
) -> tuple[float, float] | None:
    """When an extraction may be refused for the run's erasure: from one extraction cycle
    before its request (a request started then reaches its policy read after it) until
    the saga finished, or the run's end when it did not complete (its open ledger row
    keeps refusing the org's intake)."""
    if not erasure:
        return None
    end = erasure["finished"] if erasure["status"] == "completed" else run_end
    return (erasure["requested"] - cycle_s, end)


def _refusal_kind(message: str) -> str:
    if message == ADMISSION_DEADLINE_MESSAGE:
        return "admission_deadline"
    if message.startswith(INTAKE_MESSAGE):
        return "intake_waits_for_erasure"
    return message[:80] or "(no message)"


def _tally(extractions: list[dict[str, Any]]) -> dict[str, Any]:
    refused: Counter[str] = Counter()
    other: Counter[str] = Counter()
    for e in extractions:
        if e["status"] == "503":
            refused[_refusal_kind(e["message"])] += 1
        elif e["status"] != "200":
            other[f"{e['status']} {e['message'][:80]}".strip()] += 1
    return {
        "extractions": sum(e["status"] == "200" for e in extractions),
        "refused_503": dict(refused),
        "other_errors": dict(other),
    }


def _started_in(t: float, window: tuple[float, float] | None) -> bool:
    return window is not None and window[0] <= t <= window[1]


def _in_window(e: dict[str, Any], window: tuple[float, float] | None) -> bool:
    """A call started in the window, or an intake refusal of a call in flight during it:
    a call can wait at admission longer than one extraction cycle and meet the open
    ledger row after."""
    if window is not None and _refusal_kind(e["message"]) == "intake_waits_for_erasure":
        return bool(e["start"] <= window[1] and e["end"] >= window[0])
    return _started_in(e["start"], window)


def throughput(
    extractions: list[dict[str, Any]],
    window: tuple[float, float] | None,
    *,
    started: float,
    stop: float,
) -> dict[str, Any]:
    """Extractions that answered, a minute, and the refusals by kind, over the calls
    outside the erasure window; the ones inside it apart."""
    overlap = 0.0 if window is None else max(0.0, min(stop, window[1]) - max(started, window[0]))
    minutes = (stop - started - overlap) / 60
    outside = _tally([e for e in extractions if not _in_window(e, window)])
    inside = _tally([e for e in extractions if _in_window(e, window)])
    per_min = outside["extractions"] / minutes if minutes > 0 else None
    return {
        "outside": {"minutes": minutes, **outside, "per_min": per_min},
        "inside": inside,
    }


def _scope_id(kind: str, org: str, value: str) -> str:
    """The 8 hex characters that start the fence ids of a refusal scope."""
    from server.memory.store import refusals

    return hashlib.sha256(refusals._scope(kind, org, value).encode()).hexdigest()[:8]


def _admission_end(fence: dict[str, Any]) -> float:
    return float(fence["admitted"] if fence["admitted"] is not None else fence["t"])


def refusals_on_deletion_stripes(fences: list[dict[str, Any]], org: str) -> dict[str, int]:
    """Publisher admissions whose last busy fence was a stripe a deletion held during
    them, by the stripe's scope: the org's, user '-''s, or the deletion's own."""
    held: dict[str, list[tuple[float, float]]] = defaultdict(list)
    for f in fences:
        if f["side"] != "publish" and f["released"] is not None:
            for fid, taken in f["names"].items():
                held[fid].append((taken, f["released"]))
    org_id, dash_id = _scope_id("org", org, ""), _scope_id("user_id", org, "-")
    out = {"org": 0, "user '-'": 0, "own": 0}
    for p in fences:
        if p["side"] != "publish" or not p["fence"] or p["fence"].endswith("/gate"):
            continue
        start, end = p["start"], _admission_end(p)
        if any(taken <= end and released >= start for taken, released in held[p["fence"]]):
            scope = p["fence"].split("/")[0]
            out["org" if scope == org_id else "user '-'" if scope == dash_id else "own"] += 1
    return out


def longest_gate_hold(fences: list[dict[str, Any]]) -> float | None:
    """G: the longest time one forget gate was held without a break, overlapping holds
    of one gate joined; None when no forget took a gate."""
    spans: dict[str, list[tuple[float, float]]] = defaultdict(list)
    for f in fences:
        if f["side"] == "forget" and f["released"] is not None:
            for fid, taken in f["names"].items():
                if fid.endswith("/gate"):
                    spans[fid].append((taken, f["released"]))
    longest: float | None = None
    for holds in spans.values():
        holds.sort()
        start, end = holds[0]
        for taken, released in holds[1:]:
            if taken > end:
                longest = max(longest or 0.0, end - start)
                start = taken
            end = max(end, released)
        longest = max(longest or 0.0, end - start)
    return longest


_STAMPED = re.compile(r"(\d+\.\d+) ")
_REFUSED_LINE = re.compile(
    r"lease_writes: admission refused: kind=(?P<kind>\S+) fence=(?P<fence>\S+) "
    r"waited_s=\S+ side=(?P<side>\w+)(?: passes=(?P<passes>\d+))?"
)
_WAITED_AGAIN_LINE = re.compile(r"lease_writes: deletion waited again: passes=(?P<passes>\d+)")


def lines_in_window(lines: Iterable[str], window: tuple[float, float]) -> list[str]:
    """The server log's lines stamped inside the window (`serve` leads each with its
    epoch time)."""
    kept = []
    for line in lines:
        m = _STAMPED.match(line)
        if m and window[0] <= float(m[1]) <= window[1]:
            kept.append(line)
    return kept


def log_line_verdict(fences: list[dict[str, Any]], lines: list[str]) -> dict[str, Any]:
    """Every slot or gate admission the probes saw refused has its `admission refused`
    line with the same kind, fence and side, and every deletion that restarted its wait
    has a `deletion waited again` line, or a refused line, with its passes."""
    expected: Counter[tuple[str, str, str]] = Counter()
    restarted: Counter[tuple[str, int]] = Counter()
    for f in fences:
        side = "publish" if f["side"] == "publish" else "delete"
        refused = f["outcome"] != "admitted"
        if f["fenced_by"] != "names" and f["outcome"] in ("admission_deadline", "left_to_expire"):
            expected[f["outcome"], f["fence"] or "-", side] += 1
        # No line for a take cancelled or ended by a lease store error (design 6.2).
        if f["restarts"] and f["outcome"] in ("admitted", "admission_deadline", "left_to_expire"):
            restarted["refused" if refused else "admitted", len(f["restarts"]) + 1] += 1
    logged: Counter[tuple[str, str, str]] = Counter()
    logged_passes: Counter[tuple[str, int]] = Counter()
    for line in lines:
        if m := _REFUSED_LINE.search(line):
            logged[m["kind"], m["fence"], m["side"]] += 1
            if m["passes"] and int(m["passes"]) > 1:
                logged_passes["refused", int(m["passes"])] += 1
        elif m := _WAITED_AGAIN_LINE.search(line):
            logged_passes["admitted", int(m["passes"])] += 1
    missing = expected - logged
    restart_missing = restarted - logged_passes
    return {
        "refused": sum(expected.values()),
        "refused_logged": sum((expected & logged).values()),
        "missing": sorted(
            f"{k} {fid} side={side}" for (k, fid, side), n in missing.items() for _ in range(n)
        ),
        "restarted": sum(restarted.values()),
        "restart_missing": sorted(
            f"{state} after passes={passes} side=delete"
            for (state, passes), n in restart_missing.items()
            for _ in range(n)
        ),
        "passed": not missing and not restart_missing,
    }


def spread(xs: Iterable[float]) -> dict[str, Any]:
    values = sorted(xs)
    if not values:
        return {"n": 0}

    def at(q: float) -> float:
        return round(values[min(len(values) - 1, int(len(values) * q))], 4)

    return {
        "n": len(values),
        "mean": round(sum(values) / len(values), 4),
        "p50": at(0.5),
        "p90": at(0.9),
        "p99": at(0.99),
        "max": round(values[-1], 4),
    }


def _by_outcome(fences: list[dict[str, Any]]) -> dict[str, Any]:
    outcomes: dict[str, list[float]] = defaultdict(list)
    for f in fences:
        outcomes[f["outcome"]].append(f["waited_s"])
    return {outcome: spread(waits) for outcome, waits in sorted(outcomes.items())}


def _read_probes(
    paths: list[str], window: tuple[float, float]
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """The probe records of the run's window, and each file's last server start before
    it. A server that restarted inside the window served no one build."""
    records: list[dict[str, Any]] = []
    servers: list[dict[str, Any]] = []
    for path in paths:
        lines = [json.loads(line) for line in Path(path).read_text().splitlines() if line]
        starts = [r for r in lines if r["kind"] == "source" and r["t"] <= window[1]]
        if not starts or starts[-1]["t"] >= window[0]:
            raise SystemExit(f"{path}: no server start before the run, or one inside it")
        servers.append(starts[-1])
        records += [r for r in lines if r["kind"] != "source" and window[0] <= r["t"] <= window[1]]
    return records, servers


def summarize(
    run: dict[str, Any],
    probes: list[dict[str, Any]],
    servers: list[dict[str, Any]],
    lines: list[str],
    baseline: dict[str, Any] | None,
) -> dict[str, Any]:
    """The report: every measure, and its bounds as verdicts."""
    delays = {s["llm_delay_ms"] for s in servers}
    builds = {s["build"] for s in servers}
    if len(delays) != 1 or builds != {run["build"]}:
        raise SystemExit(f"the servers ran {builds} at delays {delays}, the run {run['build']}")
    delay_ms = delays.pop()
    extractions = run["extractions"]
    k = completions_per_extraction(probes, extractions)
    forget_p99_1 = None
    if run["writers"] == 1:
        w1 = rest_of_extraction_s(extractions, k, delay_ms) if k is not None else None
        k1 = k
    elif baseline is not None:
        if baseline["writers"] != 1:
            raise SystemExit("the baseline is not a 1-writer run's report")
        w1, k1, forget_p99_1 = baseline["w1_s"], baseline["k"], baseline["forget_op_ms"].get("p99")
    else:
        w1 = k1 = None
    answered = [_seconds(e) for e in extractions if e["status"] == "200"]
    if k is not None and w1 is not None:
        cycle = k * delay_ms / 1000 + w1
    else:
        cycle = sum(answered) / len(answered) if answered else 0.0
    window = erasure_window(run["erasure"], cycle, run["ended"])
    # Outside the window, as the forget admission waits its bound adds are.
    forget_ms = spread(
        1000 * _seconds(d)
        for d in run["deletes"]
        if d["status"] == "200" and not _started_in(d["start"], window)
    )
    if run["writers"] == 1:
        forget_p99_1 = forget_ms.get("p99")
    rate = throughput(extractions, window, started=run["started"], stop=run["stop"])
    predicted = (
        model_bound_per_min(run["writers"], k, delay_ms, w1)
        if k is not None and w1 is not None
        else None
    )
    k_steady = k is not None and k1 is not None and abs(k - k1) <= K_TOLERANCE * k1

    fences = [p for p in probes if p["kind"] == "fence"]

    def outside(f: dict[str, Any]) -> bool:
        return not _started_in(f["start"], window)

    publish = [f for f in fences if f["side"] == "publish" and outside(f)]
    forgets = [f for f in fences if f["side"] == "forget" and outside(f)]
    drains = [f for f in fences if f["side"] == "drain"]
    gated = [f for f in publish if f["fence"].endswith("/gate")]
    holds = [
        f["released"] - f["admitted"] for f in fences if f["side"] == "publish" and f["admitted"]
    ]
    h = max(holds, default=None)
    g = longest_gate_hold(fences)
    forget_bound = min(2 * h + 0.05, h + 1) + 0.1 if h is not None else None
    gated_bound = min(2 * g + 0.05, g + 1) + 0.05 if g is not None else None

    outside_rids = {e["rid"] for e in extractions if not _in_window(e, window)}
    requests = [s for rid, s in run["query_log"]["requests"].items() if rid in outside_rids]
    lock_n = [s["lock"] for s in requests]
    other_n = [s["other"] for s in requests]
    mean_lock = sum(lock_n) / len(lock_n) if lock_n else None
    mean_other = sum(other_n) / len(other_n) if other_n else None
    lock_share = mean_lock / (mean_lock + mean_other) if mean_lock and mean_other else None

    publish_wait = spread(f["waited_s"] for f in publish)
    forget_wait = spread(f["waited_s"] for f in forgets)
    drain_s = [
        (f["released"] if f["released"] is not None else f["t"]) - f["start"] for f in drains
    ]
    deferred_fences = [f for f in fences if f["op"] == "worker.extraction_queue"]
    queue = run["queue"]
    host = run["host"]
    saturated = host["load_1m_max"] >= host["cores"] or (
        host["memory_stall_pct_max"] is not None
        and host["memory_stall_pct_max"] >= MEMORY_STALL_PCT_MAX
    )
    logs = log_line_verdict(fences, lines)
    delete_p99 = forget_ms.get("p99")
    forget_wait_p99 = forget_wait.get("p99")
    out: dict[str, Any] = {
        "build": run["build"],
        "writers": run["writers"],
        "seconds": run["seconds"],
        "llm_delay_ms": delay_ms,
        "k": k,
        "llm_delay_ms_for_later_runs": MODEL_TIME_MS / k if k else None,
        "k_1_writer": k1,
        "w1_s": w1,
        "model_bound_per_min": predicted,
        "erasure": run["erasure"],
        "erasure_window": window,
        "throughput": rate,
        "facts_per_extraction": spread(e["written"] for e in extractions if e["status"] == "200"),
        "extraction_s": spread(answered),
        "admission_wait_s": {
            "publish": _by_outcome(publish),
            "forget": _by_outcome(forgets),
            "drain": _by_outcome(drains),
            "query_log_cross_check": spread(a for s in requests for a in s["admissions_s"]),
        },
        "lock_statements_per_extraction": spread(lock_n),
        "other_statements_per_extraction": spread(other_n),
        "lock_share": lock_share,
        "busy_reads_per_extraction": spread(s["busy_reads"] for s in requests),
        "model_quiet_s_per_extraction": spread(s["quiet_s"] for s in requests),
        "lock_statement_ms": run["query_log"]["lock_ms"],
        "lock_inserts_key_exists": run["query_log"]["key_exists"],
        "drain_s": spread(drain_s),
        "forget_op_ms": forget_ms,
        "forget_admission_wait_s": forget_wait,
        "gated_publisher_waits_s": {
            **spread(f["waited_s"] for f in gated),
            "admission_deadline": sum(f["outcome"] == "admission_deadline" for f in gated),
        },
        "H_longest_publication_hold_s": h,
        "G_longest_forget_gate_hold_s": g,
        "forget_admission_wait_bound_s": forget_bound,
        "gated_publisher_wait_bound_s": gated_bound,
        "publisher_refusals_on_deletion_stripes": refusals_on_deletion_stripes(fences, run["org"]),
        "deletions": {
            "outcomes": dict(
                Counter(f"{f['side']} {f['outcome']}" for f in fences if f["side"] != "publish")
            ),
            "restarts": dict(Counter(f"{f['side']} {c}" for f in fences for c in f["restarts"])),
        },
        "log_lines": logs,
        "deferred_captures": {
            "sent": sum(d["status"] == "200" for d in run["deferred"]),
            "by_status": dict(Counter(b["status"] for b in queue)),
            "attempts": sum(int(b["attempts"]) for b in queue),
            "last_error_admission_deadline": sum(
                ADMISSION_DEADLINE_MESSAGE in b["last_error"] for b in queue
            ),
            "model_completions": sum(
                p["kind"] == "completion" and p["op"] == "worker.extraction_queue" for p in probes
            ),
            "publications_refused_at_admission": sum(
                f["side"] == "publish" and f["outcome"] == "admission_deadline"
                for f in deferred_fences
            ),
        },
        "host": host,
        "clickhouse_memory_refusals": run["query_log"]["memory_refusals"],
    }
    no_verdict = []
    if saturated:
        no_verdict.append("the host was saturated")
    if run["query_log"]["memory_refusals"]:
        no_verdict.append("ClickHouse refused statements for memory")
    if run["writers"] > 1 and k and abs(k * delay_ms - MODEL_TIME_MS) > K_TOLERANCE * MODEL_TIME_MS:
        no_verdict.append(
            f"an extraction held {k * delay_ms / 1000:.1f} s of model time, not "
            f"{MODEL_TIME_MS / 1000} s: serve with --llm-delay-ms {MODEL_TIME_MS / k:.0f}"
        )
    refused_outside = rate["outside"]["refused_503"]
    out["no_verdict"] = no_verdict
    out["verdicts"] = {
        "no_admission_deadline_outside": refused_outside.get("admission_deadline", 0) == 0,
        "publication_admission_wait_p99_at_most_100ms": publish_wait.get("p99", 0) <= 0.1,
        "rate_at_least_0_8_of_model_bound": (
            rate["outside"]["per_min"] >= 0.8 * predicted
            if predicted is not None and k_steady and rate["outside"]["per_min"] is not None
            else None
        ),
        "no_intake_refusal_outside": refused_outside.get("intake_waits_for_erasure", 0) == 0,
        "forget_admission_wait_p99_within_bound": (
            forget_wait_p99 <= forget_bound
            if forget_bound is not None and forget_wait_p99 is not None
            else None
        ),
        "forget_op_p99_within_bound": (
            delete_p99 <= forget_p99_1 + 1000 * (forget_wait_p99 or 0.0)
            if run["writers"] > 1 and delete_p99 is not None and forget_p99_1 is not None
            else None
        ),
        "gated_publisher_waits_within_bound": (
            all(f["waited_s"] <= gated_bound for f in gated)
            if gated_bound is not None
            else not gated
        ),
        "user_erasure_drain_at_most_2s": max(drain_s) <= 2.0 if drain_s else None,
        "log_lines_complete": logs["passed"],
    }
    return out


def report(args: argparse.Namespace) -> None:
    run = json.loads(Path(args.run).read_text())
    window = (run["started"], run["ended"])
    probes, servers = _read_probes(args.probe, window)
    lines: list[str] = []
    for path in args.log:
        lines += lines_in_window(Path(path).read_text(errors="replace").splitlines(), window)
    baseline = json.loads(Path(args.baseline).read_text()) if args.baseline else None
    print(json.dumps(summarize(run, probes, servers, lines, baseline), indent=1))


def main() -> None:
    parser = argparse.ArgumentParser(description=(__doc__ or "").split("\n\n")[0])
    sub = parser.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("serve")
    p.add_argument("--port", type=int, required=True)
    p.add_argument("--llm-delay-ms", type=float, required=True)
    p.add_argument("--probe", required=True)
    p.add_argument("--log", required=True)
    p = sub.add_parser("run")
    p.add_argument("--ports", type=int, nargs="+", required=True)
    p.add_argument("--writers", type=int, required=True)
    p.add_argument("--deferred", type=int, default=0, help="writers of deferred captures")
    p.add_argument("--seconds", type=float, default=300)
    p.add_argument("--org", default="fa00")
    p.add_argument("--seed", type=int)
    p.add_argument("--out", required=True)
    p = sub.add_parser("report")
    p.add_argument("--run", required=True)
    p.add_argument("--probe", nargs="+", required=True)
    p.add_argument("--log", nargs="+", required=True)
    p.add_argument("--baseline", help="the 1-writer run's report: k, w1 and its forget p99")
    args = parser.parse_args()
    if args.cmd == "serve":
        serve(args)
    elif args.cmd == "run":
        asyncio.run(_run(args))
    else:
        report(args)


if __name__ == "__main__":
    main()
