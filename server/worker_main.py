"""The workers child's composition root, as `server/main.py` is the serving
process's: `python -m server.worker_main --lease-fd N --alive-fd M`, started by
`server.workers.child.ChildWorkers`.

It runs the supervisor and only what the workers use: the ClickHouse client,
the provider configuration (and the participant row a provider transition
waits for), the event emitter, the tracker and repository registries, the
provisioned source workers' directory and the similarity gates, and, with `LOOM_CELL`
set, the cell's own rows (its passes verify tokens) and its cell heartbeat
(`instances.start_cell_heartbeat`), and, under the Postgres authority with the
held_admission worker on, the token state its claims check reads. No port, no instance
row, no migrations.
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import os
import signal
import threading
from typing import Any

from server import boot
from server.core import instances, pg, retirement
from server.knowledge.app.mcp_worker_runtime import source_worker_runtime
from server.settings import settings
from server.workers import child, leader
from server.workers.supervisor import get_supervisor

log = logging.getLogger("loom.workers.child")


async def _enroll() -> None:
    from server.core.ch import query_tag
    from server.insights.app.provider_barrier import register_process

    with query_tag("boot.workers_child"):
        retirement.get_gate().install("worker")
        await register_process()


async def _start_services(ch: Any) -> list[asyncio.Task[None]]:
    from server.code.app.index import repo_registry
    from server.core.background import register_buffer_drainer
    from server.core.ch import query_tag, set_query_tag
    from server.core.model_work_gate import get_model_work_gate
    from server.insights.app.provider_runtime import load_active_configuration, refresh_loop
    from server.observability import get_emitter
    from server.tracker.app import registry_sources

    async def _trackers() -> None:
        set_query_tag("tracker.sources_refresh")  # its own task: the tag stays in it
        while True:
            await asyncio.sleep(max(5.0, float(settings.tracker_sources_refresh_seconds)))
            await registry_sources.refresh_db_sources()

    # `with`, not set_query_tag: the supervisor and the shutdown run in this context after.
    with query_tag("boot.workers_child"):
        register_buffer_drainer("boot-writes", boot.drain_writes)
        await load_active_configuration()
        await get_emitter().start()
        await registry_sources.refresh_db_sources(force=True, ch=ch)
        if not get_model_work_gate().closed:
            await boot.calibrate_similarity_gates()
        track = retirement.get_gate().track
        tasks = [
            track(asyncio.create_task(refresh_loop(), name="provider-configuration-refresh")),
            track(asyncio.create_task(_trackers(), name="loom-tracker-sources-refresh")),
            track(await repo_registry.start_refresher(ch)),
            # The workers read LIVE settings too: their passes see the deployment's overrides.
            track(boot.start_runtime_overrides()),
        ]
        tasks += [track(task) for task in await _start_token_state()]
        await boot.await_warm_up(settings.boot_warmup_timeout_s, ("runtime_overrides",))
    return tasks


async def _start_token_state() -> list[asyncio.Task[None]]:
    """The token state the held-write admission's claims check reads, which judges stored
    tokens as the verifier would: loaded only where that worker runs."""
    if not (pg.enabled() and settings.pg_held_admission_enabled):
        return []
    return await boot.start_token_state()


async def _drain() -> None:
    """The child's writes land before its client goes."""
    from server.clients import _http as _http_clients
    from server.observability import get_emitter, langfuse_scores, otel, usage_meter

    await boot.drain_writes()
    await langfuse_scores.drain(timeout_s=5.0)
    await get_emitter().stop()
    # After the last model call, before the exporter's final export.
    await usage_meter.drain()
    otel.shutdown()
    await _http_clients.aclose()


async def _finish_child(
    ch: Any,
    services: list[asyncio.Task[None]],
    beat: asyncio.Task[None],
    original: BaseException | None,
) -> None:
    """Stop owned producers and attempt both store closings without replacing failure."""
    from server.insights.app.provider_barrier import SHUTDOWN_RETIRE_S

    failures: list[tuple[str, BaseException]] = []
    retirement.get_gate().close()
    for producer in tuple(retirement.get_gate().producers):
        producer.cancel()
    for task in services:
        task.cancel()
    try:
        await asyncio.gather(*services, return_exceptions=True)
    except BaseException as error:  # noqa: BLE001 — an outer cancel still closes both stores.
        failures.append(("services", error))
    beat.cancel()
    try:
        await boot.leave_deployment(ch, budget_s=SHUTDOWN_RETIRE_S)
    except BaseException as error:  # noqa: BLE001 — retain failure while closing both stores.
        failures.append(("deployment leave", error))
    try:
        await boot.close_storage_authority()
    except BaseException as error:  # noqa: BLE001 — retain failure while closing both stores.
        failures.append(("storage close", error))
    failure = original
    if failure is None and failures:
        _, failure = failures.pop(0)
    if failure is not None:
        for phase, cleanup_error in failures:
            failure.add_note(
                f"workers child {phase} cleanup also failed: {type(cleanup_error).__name__}"
            )
        if original is None:
            raise failure


async def _serve(fd: int, alive_fd: int) -> None:
    from server import boot
    from server.core.ch import get_client
    from server.memory.app import embedder_calibration

    loop = asyncio.get_running_loop()
    stop = asyncio.Event()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop.set)
    lease = child.ChildLease()
    leader.set_current(lease)
    threading.Thread(
        target=child.read_deadlines,
        args=(fd, lease, lambda: loop.call_soon_threadsafe(stop.set)),
        name="loom-workers-child-lease",
        daemon=True,
    ).start()
    threading.Thread(
        target=child.exit_past_deadline,
        args=(lease, leader.drain_timeout_s()),
        name="loom-workers-child-deadline",
        daemon=True,
    ).start()
    beat = asyncio.create_task(child.beat(alive_fd), name="loom-workers-child-beat")
    ch = get_client()
    await ch.connect()
    await boot.open_storage_authority()
    services = []
    original: BaseException | None = None
    try:
        await _enroll()
        if settings.cell:
            # The passes verify tokens and judge the gate as the parent does: the child
            # reads the cell's rows itself.
            services += await boot.start_cell_state()
            services.append(retirement.get_gate().track(await instances.start_cell_heartbeat(ch)))
        services += await _start_services(ch)
        supervisor = get_supervisor()
        # The source sync's worker copies read through the provisioned source workers; their
        # channels close once the supervised work has stopped.
        async with source_worker_runtime(settings.knowledge_source_worker_routes_file):
            boot.build_embedder()
            supervisor.start_all()
            boot.freeze_startup_heap()  # no await since start_all(): no worker has run yet
            await stop.wait()
            log.info("workers child %s stopping", os.getpid())
            retirement.get_gate().close()
            embedder_calibration.stop_refresh_loop()
            for task in services:
                task.cancel()
            await asyncio.gather(*services, return_exceptions=True)
            await supervisor.stop_all(drain_timeout_s=leader.drain_timeout_s())
        await _drain()
        retirement.get_gate().stopped()
    except BaseException as error:
        original = error
        raise
    finally:
        await _finish_child(ch, services, beat, original)


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(prog="python -m server.worker_main")
    parser.add_argument("--lease-fd", type=int, required=True)
    parser.add_argument("--alive-fd", type=int, required=True)
    args = parser.parse_args(argv)
    child.die_with_parent()
    from server.core.logging_config import configure_logging
    from server.observability import otel
    from server.wiring import wire

    configure_logging()
    wire()
    otel.init_otel()
    asyncio.run(_serve(args.lease_fd, args.alive_fd))


if __name__ == "__main__":
    main()
