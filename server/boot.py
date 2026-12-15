"""The lifespan's boot and shutdown steps: the fenced boot migration, the leader's tracker
namespace rows, the one-shot boot tasks, the revocation snapshot and signing keyring, the
embedder build and the startup heap freeze, the supervisor lease loop, the provider report,
the vector capability probes, the similarity-gate calibration and the write drain before the
ClickHouse client closes. `server.main.lifespan` runs them in order."""

from __future__ import annotations

import asyncio
import gc
import logging
import time
from collections.abc import AsyncIterator, Callable, Coroutine
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from server.core.background import register_deferred_task
from server.core.logging_config import log_value
from server.settings import settings

if TYPE_CHECKING:
    from server.core.cell_probe import Listener
    from server.core.leases import Lease
    from server.core.mode_steps import Step
    from server.erasure.domain.scopes import Unfinished

# What a process that skipped the boot step is serving without — the pending migration files
# named at boot, carried by /v1/health.
SKIPPED_PENDING_MIGRATIONS: tuple[str, ...] = ()
# The Postgres files a process with boot migrations off skipped, as `pg:<file>`.
SKIPPED_PG_MIGRATIONS: tuple[str, ...] = ()


def skipped_migrations() -> tuple[str, ...]:
    """Every migration file this process skipped, of either store."""
    return SKIPPED_PENDING_MIGRATIONS + SKIPPED_PG_MIGRATIONS


def run_boot_migrations_if_enabled(
    migrate: Callable[[list[str]], int],
    *,
    enabled: bool = True,
    pending: Callable[[], list[str]] | None = None,
) -> int:
    """The boot-migration step behind `LOOM_BOOT_MIGRATE`.

    Enabled: `migrate([])`, which takes the deployment's migration lock
    (`server.core.schema.migrate_lease`) before applying. Disabled: apply nothing and
    return 0 — the process serves whatever schema the service has. The
    switch exists for processes that share a ClickHouse service with the
    deployment but run a branch's code (isolated A/B servers), so a branch's
    not-yet-merged migration never reaches the shared service at boot. The
    deployment never sets it; a process that skips the step logs so at
    WARNING.

    The skip names what it skips. `pending` (read-only,
    `server.core.schema.migrate.pending_names`) lists the repo's migration files the
    service's ledger lacks; they go into the WARNING and into
    `SKIPPED_PENDING_MIGRATIONS` for `/v1/health`, so a server missing a
    column its code expects says so at boot instead of failing silently."""
    global SKIPPED_PENDING_MIGRATIONS
    if enabled:
        SKIPPED_PENDING_MIGRATIONS = ()
        return migrate([])
    names: list[str] = []
    if pending is not None:
        try:
            names = [str(n) for n in pending()]
        except Exception as e:  # noqa: BLE001 — a diagnostic, never a boot failure
            logging.getLogger(__name__).warning("pending-migration check failed: %s", e)
    SKIPPED_PENDING_MIGRATIONS = tuple(names)
    log = logging.getLogger(__name__)
    if names:
        log.warning(
            "boot migrations skipped (LOOM_BOOT_MIGRATE=false): %d pending on this service — %s "
            "— every path that reads what they add fails on this process until the deployment "
            "applies them",
            len(names),
            ", ".join(names),
        )
    else:
        log.warning(
            "boot migrations skipped (LOOM_BOOT_MIGRATE=false): this process applies no "
            "schema change; %s",
            "nothing is pending"
            if pending is not None
            else "pending migrations, if any, stay pending",
        )
    return 0


class InsecureBindRefused(RuntimeError):
    """A server others can reach would start without its safeguards."""


def require_safe_bind(
    *,
    bind_host: str,
    public_base_url: str,
    auth_required: bool,
    dev_secret: bool,
    allow_insecure: bool,
    mcp_open: bool,
    open_signup_without_trust_network: bool,
    weak_keys: list[str],
) -> None:
    """Refuse to start on a non-loopback LOOM_BIND_HOST without
    LOOM_PUBLIC_BASE_URL (generated URLs would otherwise echo a request's Host),
    or, unless LOOM_ALLOW_INSECURE=1, with auth off, MCP open (`mcp_open`: every
    tool runs with no principal), self-signup open without
    LOOM_IDENTITY_PROVIDER=trust-network (`open_signup_without_trust_network`:
    anyone who reaches the port gets a writer token), the dev signing secret, or a weak key
    (`weak_keys`: the root secret, gateway or end-user keys below the minimum key size
    of RFC 7518, an HMAC secret under 32 bytes or an RSA key under 2048 bits).
    A loopback bind is not checked."""
    from server.auth import keyring
    from server.auth.public_url import is_loopback_host

    if is_loopback_host(bind_host):
        return
    where = f"LOOM_BIND_HOST={bind_host} is reachable by others"
    if not public_base_url.strip():
        raise InsecureBindRefused(
            f"refusing to start: {where} and LOOM_PUBLIC_BASE_URL is unset. Set it to the "
            "address clients use (e.g. https://loom.example), or bind 127.0.0.1."
        )
    if allow_insecure:
        return
    if not auth_required:
        raise InsecureBindRefused(
            f"refusing to start: {where} and auth is off, so anyone who reaches it has full "
            "access. Turn auth on, bind 127.0.0.1, or set LOOM_ALLOW_INSECURE=1 if the port "
            "is not actually reachable."
        )
    if mcp_open:
        raise InsecureBindRefused(
            f"refusing to start: {where} and LOOM_MCP_AUTH_MODE=open runs every MCP tool "
            "with no principal, whatever auth the HTTP API requires. Set it to required, "
            "bind 127.0.0.1, or set LOOM_ALLOW_INSECURE=1 if the port is not actually reachable."
        )
    if open_signup_without_trust_network:
        raise InsecureBindRefused(
            f"refusing to start: {where} and LOOM_SELF_SIGNUP=open gives anyone who reaches "
            "it a writer token. Set LOOM_IDENTITY_PROVIDER=trust-network if everyone who can "
            "reach the port may have an account, turn self-signup off, bind 127.0.0.1, or set "
            "LOOM_ALLOW_INSECURE=1 if the port is not actually reachable."
        )
    if dev_secret:
        raise InsecureBindRefused(
            f"refusing to start: {where} and LOOM_JWT_SECRET is the checked-in dev default, "
            "which anyone can mint accepted tokens with. Set a private LOOM_JWT_SECRET, bind "
            "127.0.0.1, or set LOOM_ALLOW_INSECURE=1 if the port is not actually reachable."
        )
    if weak_keys:
        raise InsecureBindRefused(
            f"refusing to start: {where} and {', '.join(weak_keys)} "
            f"{'is' if len(weak_keys) == 1 else 'are'} below the minimum key size (an HMAC "
            f"secret shorter than {keyring.MIN_HMAC_BYTES} bytes or an RSA key under "
            f"{keyring.MIN_RSA_BITS} bits). Use {keyring.MIN_HMAC_BYTES} or more random bytes "
            f"or {keyring.MIN_RSA_BITS}-bit keys, bind 127.0.0.1, or set LOOM_ALLOW_INSECURE=1 "
            "if the port is not actually reachable."
        )


async def warn_collection_named_namespaces() -> list[str]:
    """Log one WARNING naming the first 20 active namespaces that use a
    collection's reserved prefix (`col-`) without being one: a `col-` name not in
    the collection tree admits only a platform admin. Returns the names."""
    from server.core.ch import get_client
    from server.core.principals import COLLECTION_PREFIX

    try:
        rows = await get_client().query_all(
            """
            SELECT namespace FROM loom.namespaces FINAL
            WHERE startsWith(namespace, {prefix:String})
              AND kind NOT IN ('collection', 'personal') AND active
            ORDER BY namespace
            LIMIT 20
            """,
            params={"prefix": COLLECTION_PREFIX},
        )
    except Exception as e:  # noqa: BLE001 — a boot report, never a boot failure
        logging.getLogger(__name__).warning("could not check for col- namespaces: %s", e)
        return []
    names = [str(r["namespace"]) for r in rows]
    if names:
        logging.getLogger(__name__).warning(
            "namespaces named like collections admit only a platform admin (the first 20): %s "
            "(move their data to a new name, or recreate them with collection.create)",
            ", ".join(names),
        )
    return names


async def warn_newer_schema() -> list[str]:
    """Log one WARNING naming the ledger's migrations this build does not
    carry: an older build booting on a newer schema (a rolling upgrade's N-1,
    or a rollback). It serves, under the N-1/N rules of
    docs/architecture/rolling-upgrades.md. Returns the files."""
    from server.core.schema.status import schema_status

    status = await schema_status(ttl_s=0.0)
    newer = list(status.get("ledger_only") or [])
    if newer:
        logging.getLogger(__name__).warning(
            "schema is newer than this build: %d applied migration(s) this build does not "
            "carry (%s); serving as the older build of a rolling upgrade",
            len(newer),
            ", ".join(newer),
        )
    return newer


def publish_deployment_config(ch: Any) -> None:
    """The deployment's workers leader publishes its configuration, which every
    process checks itself against (`server.core.deployment_config`). A branch
    or A/B server on the same service (no LOOM_DEPLOYMENT) never does: its env
    is not the deployment's."""
    if not settings.deployment:
        return
    from server.core import instances

    _spawn_boot_task(instances.publish_config(ch), name="loom-deployment-config")


def publish_frontend_assets(ch: Any) -> None:
    """Every writing replica shares its dashboard bundle, so a page from another
    build finds its `/assets/*` here during a rolling upgrade. Boot waits for
    the first round (`await_warm_up`)."""
    from server.core.paths import FRONTEND_DIST
    from server.observability.instance import instance_label
    from server.storage import frontend_assets

    _spawn_boot_loop(
        frontend_assets.publish_loop(
            FRONTEND_DIST / "assets",
            published_by=instance_label() or "",
            ch=ch,
            first_done=_warm_event("frontend_assets"),
        ),
        name="loom-frontend-assets",
    )


def mark_process_start(ch: Any) -> None:
    """A writing process moves the all-orgs write mark at start: one that died
    lost its buffered marks, and a precedent must not outlive them."""
    from server.core import namespace_write_marks

    _spawn_boot_task(namespace_write_marks.mark_process_start(ch=ch), name="loom-write-marks-start")


async def register_tracker_namespaces(ch: Any) -> None:
    """The leader gives every configured tracker namespace its directory row
    (restricted where listed) — at boot when the lease is held, or when this
    process later acquires the lease. Never fatal: a failed registration logs
    and the gate keeps refusing. A pass that skipped a namespace (its account
    claim busy past its wait) or failed is tried again in the background while
    this process leads, so a narrowing does not wait for the next boot."""
    global _TRACKER_RETRY
    from server.workers import leader

    retry = await _register_tracker_namespaces_once(ch)
    if retry and leader.leads_deployment() and (_TRACKER_RETRY is None or _TRACKER_RETRY.done()):
        _TRACKER_RETRY = _spawn_boot_loop(
            _retry_tracker_namespaces(ch), name="loom-tracker-namespaces-retry"
        )


async def _retry_tracker_namespaces(ch: Any) -> None:
    """Retry every claim TTL: by then a busy holder has finished or its claim can be
    taken over."""
    from server.workers import leader

    while True:
        await asyncio.sleep(_tracker_retry_s())
        if not leader.leads_deployment() or not await _register_tracker_namespaces_once(ch):
            return


def _tracker_retry_s() -> float:
    from server.auth.grant_claims import TTL_S

    return float(TTL_S)


async def _register_tracker_namespaces_once(ch: Any) -> bool:
    """One pass at a time in this process, which would otherwise wait on its own
    claims; True when a namespace was skipped or the pass failed. Its queries carry
    their own tag, reset on return: at boot it runs inside the lifespan, whose later
    queries are not registration."""
    from server.core.ch import query_tag
    from server.tracker.app import registry_sources
    from server.tracker.app.registry import (
        configured_pending,
        ensure_configured_tracker_namespaces,
    )

    async with _TRACKER_PASS:
        with query_tag("boot.tracker_namespaces"):
            try:
                await registry_sources.refresh_db_sources(force=True, ch=ch)
                done = await ensure_configured_tracker_namespaces(ch=ch)
                if done:
                    logging.getLogger(__name__).info("qa namespaces registered: %s", done)
                return configured_pending()
            except Exception as e:  # noqa: BLE001 — registration never fails boot; the gate keeps refusing
                logging.getLogger(__name__).warning("qa namespace registration failed: %s", e)
                return True


async def require_clickhouse_ready() -> None:
    """The ClickHouse preflight, before the first connect (which selects the
    `loom` database): a wrong address, an old server or a missing database
    stops boot with one line that names the fix. Every process needs the DDL
    grants (its workers and provider rebuilds use them);
    one that migrates also creates a missing database where its user may."""
    from server.core.schema import preflight

    try:
        server = await asyncio.to_thread(
            preflight.require_ready,
            need="server",
            migrates=settings.boot_migrate,
        )
    except preflight.PreflightError as e:
        # Logged first, so the reason heads the startup failure's traceback.
        logging.getLogger(__name__).error("ClickHouse preflight: %s", e)
        raise RuntimeError(f"ClickHouse preflight: {e}") from None
    if warning := preflight.warnings(server):
        logging.getLogger(__name__).warning("ClickHouse preflight: %s", warning)


async def require_keeper(ch: Any) -> None:
    """Refuse to serve without a ClickHouse Keeper, which holds Loom's KeeperMap tables: the
    boot migrator's lock in both modes, and under ClickHouse-only every lease and claim. The
    check reads `loom._migration_lock`, which the migrator creates."""
    from server.core.leases import ENGINE_SQL
    from server.core.schema.migrate_lease import KeeperRequired

    row = await ch.query_one(ENGINE_SQL, {"table": "_migration_lock"})
    if row is None or row.get("engine") != "KeeperMap":
        raise KeeperRequired("loom._migration_lock is not a KeeperMap table")


def require_identity_settings() -> None:
    """Refuse to start with SCIM that could not deactivate anyone, as a cell without what
    a cell needs, or with org hosts this configuration cannot serve. Settings only: run
    before anything touches a store."""
    from server.auth import org_host
    from server.auth.scim_routes import require_scim_settings
    from server.core import cell

    require_scim_settings(
        settings.scim_token, settings.oauth_login_provider, settings.auth_actually_required()
    )
    cell.require_settings()
    org_host.require_settings()


def warn_body_pools(memory: float | None = None) -> bool:
    """Warn, and still start, when the request-body pools could take more than half of
    this process's memory: the limit over the web workers on a server, half of it on chDB,
    whose engine shares the process. Both pools count peak bytes (`server.core.admission`);
    what a handler builds from a body is not counted. True when it warned."""
    from server.core import admission, web_workers

    if memory is None:
        memory = web_workers.memory_limit()
    if settings.storage == "chdb":
        share = memory / 2
    else:
        share = memory / max(1, settings.web_workers)
    pools = admission.limit(admission.BODY_BYTES) + admission.limit(admission.UPLOAD_BYTES)
    if pools <= share / 2:
        return False
    logging.getLogger(__name__).warning(
        "request bodies may hold %d MiB (LOOM_MAX_IN_FLIGHT_BODY_BYTES + "
        "LOOM_MAX_IN_FLIGHT_UPLOAD_BYTES), over half of this process's %d MiB of memory; "
        "lower them or give the process more memory",
        pools // admission.MIB,
        share // admission.MIB,
    )
    return True


async def require_session_protection(ch: Any) -> None:
    """Persist an on switch before startup can admit clients or start workers."""
    from server.knowledge.app.session_admission import reassert_local_switch

    await reassert_local_switch(ch)


async def refresh_instance_state(ch: Any) -> None:
    """Reassert privacy state on the existing beat before reading the workers lease."""
    from server.workers import leader

    await require_session_protection(ch)
    await leader.read_holder(ch)


async def start_postgres(ch: Any) -> None:
    """Under the Postgres authority, refuse a Postgres that is not the deployment
    ClickHouse records (`pg_profile.check_recorded_deployment`), then open it, apply its
    migrations and check its commit durability (`pg_profile.start`). Before the ClickHouse
    migrations: their fence, the provider configuration lock, is a `loom.leases` row, and
    Postgres's own migrations take no lease."""
    from server.core import pg, pg_profile

    global SKIPPED_PG_MIGRATIONS
    if pg.enabled():
        await pg_profile.check_recorded_deployment(ch)
        SKIPPED_PG_MIGRATIONS = tuple(f"pg:{name}" for name in await pg_profile.start())


async def require_storage_authority(ch: Any) -> None:
    """The memory authority this replica is configured for, checked against the
    deployment's record (`server.core.pg_profile`), once `start_postgres` and the
    ClickHouse migrations have run. Raises to refuse the boot. Under Postgres, a
    replicated ClickHouse needs a cluster listing its replicas, which a confirm asks
    (`unconfirmed.require_listing`)."""
    from server.code.domain.index import repos
    from server.core import cell, pg, pg_profile, unconfirmed

    # The heartbeat reports the fingerprint with or without LOOM_CELL, and prepare
    # accepts it from then: it counts the code orgs in every server process.
    cell.set_code_orgs(repos.operator_orgs)
    await pg_profile.require_authority(ch)
    if pg.enabled():
        # Both stores record it now: the store identity the cell's fingerprint carries,
        # reported before LOOM_CELL is set too, since prepare reads it from then.
        cell.set_deployment_id(await pg_profile.deployment_id())
        await unconfirmed.require_listing(ch)


async def carry_clickhouse_only_rows(ch: Any) -> None:
    """The rows ClickHouse still holds of what Postgres now holds alone, copied before
    this process or a worker it leads serves them from Postgres: the regression suites and
    instance transfers a ClickHouse-only deployment left, then each one-time step's copy.
    Under the ClickHouse authority each returns before any statement."""
    from server.identity.app import transfers_boot
    from server.knowledge.app import suites_boot

    await suites_boot.copy_at_boot(ch)
    await transfers_boot.carry_at_boot(ch)
    await carry_moved_queues(ch)


def _carry_delete_version_checks(ch: Any, unfinished: Unfinished) -> Step:
    from server.memory.app import delete_checks_boot

    return delete_checks_boot.mode_step(ch, unfinished)


# The one-time steps of the first boot under the Postgres authority, in the order they run:
# each step's name and the function that makes its `mode_steps.Step` from the ClickHouse
# client and the scopes it leaves out, importing its plane's module itself. The CLI refuses
# to run a saga until each has passed (`server.cli._ch.check_mode_steps`).
MODE_STEPS: dict[str, Callable[[Any, Unfinished], Step]] = {
    "queue_carried:delete_version_checks": _carry_delete_version_checks,
}


async def carry_moved_queues(ch: Any) -> None:
    """Under the Postgres authority, each step of `MODE_STEPS` that has not passed, before
    this process or a workers child it starts serves: a step carries the rows still owed of
    a table this build moved to Postgres, and may then empty that table. The erasure
    ledger's sagas not completed are read once and handed to each step, which leaves their
    scopes' rows out unless it orders itself against erasure another way. Under the
    ClickHouse authority, nothing."""
    from server.core import mode_steps, pg
    from server.core.ch import query_tag

    if not pg.enabled() or not MODE_STEPS:
        return
    with query_tag("boot.mode_steps"):
        pending = await mode_steps.open_steps(list(MODE_STEPS))
        if not pending:
            return
        from server.erasure.domain.scopes import unfinished
        from server.erasure.store import pg_ledger

        left_out = unfinished(await pg_ledger.uncompleted_scopes())
    for name in pending:
        with query_tag(f"boot.{name}"):
            await mode_steps.run_once(name, MODE_STEPS[name](ch, left_out))


async def open_storage_authority() -> None:
    """A worker process's Postgres pool; the server process checked the rest."""
    from server.core import pg

    if pg.enabled():
        await pg.open_pool()


async def close_storage_authority() -> None:
    from server.core import pg, retirement

    gate = retirement.get_gate()
    if not (gate.role in ("server", "worker") and gate.closed):
        await pg.close_pool()


async def run_fenced_boot_migrations(
    ch: Any,
    migrate: Callable[[list[str]], int],
    *,
    enabled: bool,
    pending: Callable[[], list[str]],
) -> int:
    """`_fenced_boot_migrations`, then forget the schema state this process
    cached before it: a sibling worker may have applied the migrations while
    this one waited, and the no-op paths return without touching the ledger."""
    rc = await _fenced_boot_migrations(ch, migrate, enabled=enabled, pending=pending)
    if rc == 0:
        from server.core.schema.status import reset_cache

        reset_cache()
    return rc


def require_migrated(rc: int, failed: str) -> None:
    """Refuse to start after a failed boot migration, naming `failed`, the file the runner
    stopped on (`migrate.FAILED_MIGRATION`): its own line about that file can scroll out
    of a log tail."""
    if rc == 0:
        return
    at = f" at {failed}" if failed else ""
    raise RuntimeError(
        f"schema migrations failed on boot{at} (exit code {rc}); "
        "refusing to start workers against an inconsistent schema"
    )


async def _fenced_boot_migrations(
    ch: Any,
    migrate: Callable[[list[str]], int],
    *,
    enabled: bool,
    pending: Callable[[], list[str]],
) -> int:
    """Boot DDL must not race provider snapshot/publication on another process.

    The first install predates provider configuration and needs no provider
    fence. An unfinished transition permits same-schema restarts, not applying
    an upgrade's migrations to tables being replaced underneath it.
    """
    if not enabled:
        return run_boot_migrations_if_enabled(migrate, enabled=False, pending=pending)
    if not pending():
        # A no-op restart performs no DDL and needs no provider Keeper lock.
        # In particular, never turn an advisory/fail-open ledger probe into
        # permission to invoke a migration runner that could apply changes.
        return 0
    from server.insights.app.provider_barrier import enroll_before_migrations

    # Refused before it enrolls, a boot leaves no participant behind to block the drain
    # its refusal asks for (a failed boot cannot certify its retirement). Enrolled
    # before the lock: a reconfiguration activated after the locked check waits for
    # this process, and a boot killed while holding the lock leaves a holder a takeover
    # can prove stopped. The migrations then run under the migrate lease alone. A boot
    # waits for the lock as long as for that lease: one web worker failing to start
    # stops the whole server (uvicorn).
    # ponytail: a change saved between the two checks still refuses after enrolling.
    if await _provider_configuration_exists(ch):
        await _admitted(ch, discard_failed=False)
    await enroll_before_migrations(ch)
    async with migrations_fence(
        ch, wait_s=settings.boot_migrate_lease_wait_s, on_wait=_boot_waits_on
    ):
        pass
    return run_boot_migrations_if_enabled(migrate, enabled=True, pending=pending)


def _boot_waits_on(holder: str) -> None:
    logging.getLogger(__name__).warning(
        "the provider configuration lock is held by %s (one whose process "
        "ended: `loom provider-lock clear --holder %s`)",
        log_value(holder),
        log_value(holder),
    )


MIGRATIONS_REFUSED = (
    "A model change is pending: finish or discard it in Admin > Models on the build "
    "that started it, then apply the schema migrations"
)
DISCARDABLE = (
    "; a failed one that stopped before publication is discarded after the files with "
    "`loom migrate --discard-failed-model-change`"
)
# The steps before publication renames a live table: a change failed in one of them
# left the live tables as they were, so the files may change them and its copies go.
_BEFORE_PUBLICATION = ("drain", "snapshot", "rebuild", "verify")


@dataclass(frozen=True)
class Fenced:
    """The held lock, and the failed change the caller discards once its files ran."""

    lock: Lease
    discard: dict[str, Any] | None = None


def _before_publication(row: dict[str, Any]) -> bool:
    from server.insights.domain.provider_setup import failed_phase

    try:
        return row["state"] == "failed" and failed_phase(row) in _BEFORE_PUBLICATION
    except ValueError:
        return False


async def _provider_configuration_exists(ch: Any) -> bool:
    exists = await ch.query_one(
        "SELECT count() AS n FROM system.tables "
        "WHERE database=currentDatabase() AND name='provider_configuration'"
    )
    if exists is None or type(exists.get("n")) is not int or exists["n"] not in (0, 1):
        raise RuntimeError("Cannot establish provider configuration schema before migrations")
    return bool(exists["n"] == 1)


async def _admitted(ch: Any, *, discard_failed: bool) -> dict[str, Any] | None:
    """Refuse while a model change is pending; with `discard_failed`, a change that
    failed before publication is returned for the caller to discard instead."""
    from server.core.ch import sequential_reads
    from server.insights.domain.provider_setup import pending_configuration
    from server.insights.store.provider_configuration import configurations

    # In order: a replica that has not seen the pending row would let the DDL through.
    with sequential_reads():
        pending = pending_configuration(await configurations(ch=ch))
    if pending is None:
        return None
    if discard_failed and _before_publication(pending):
        return pending
    raise RuntimeError(MIGRATIONS_REFUSED + (DISCARDABLE if _before_publication(pending) else ""))


@asynccontextmanager
async def migrations_fence(
    ch: Any,
    *,
    wait_s: float,
    discard_failed: bool = False,
    on_wait: Callable[[str], None] | None = None,
) -> AsyncIterator[Fenced | None]:
    """Hold the provider configuration lock with no model change pending, so none can
    start or advance until the block ends; refuse while one is pending, failed included.
    A migration under a rebuild would change tables it is copying or has replaced, and a
    retry would publish a copy without the rows the migration wrote. `discard_failed`
    lets a change that failed before publication through, for the caller to discard
    under the same lock once the files ran: nothing can retry it in between. Yields
    None, holding nothing, on a database that predates provider configuration.
    `on_wait` hears each holder the lock waits on."""
    if not await _provider_configuration_exists(ch):
        yield None
        return
    from server.insights.store.provider_lock import configuration_lock

    async with configuration_lock(wait_s=wait_s, on_wait=on_wait) as lock:
        yield Fenced(lock, await _admitted(ch, discard_failed=discard_failed))


# Boot tasks and loops nobody awaits. The loop holds only a weak reference to
# a task, so each is kept here until it finishes, and shutdown cancels what is
# still running before the ClickHouse client closes under it.
_BOOT_TASKS: set[asyncio.Task[Any]] = set()
# The background retry of the tracker namespaces a boot pass skipped.
_TRACKER_RETRY: asyncio.Task[Any] | None = None
_TRACKER_PASS = asyncio.Lock()


def _spawn_boot_task(coro: Coroutine[Any, Any, Any], *, name: str) -> None:
    register_deferred_task(_spawn_boot_loop(coro, name=name))


def _spawn_boot_loop(coro: Coroutine[Any, Any, Any], *, name: str) -> asyncio.Task[Any]:
    """A task that runs for the process's life: cancelled at shutdown, never
    registered as deferred, since a model transition's drain waits for those."""
    task = asyncio.get_running_loop().create_task(coro, name=name)
    from server.core.retirement import get_gate

    get_gate().track(task)
    _BOOT_TASKS.add(task)
    task.add_done_callback(_BOOT_TASKS.discard)
    return task


def cancel_boot_tasks() -> None:
    for task in list(_BOOT_TASKS):
        task.cancel()


# The first attempts of the boot loops, which boot awaits before serving.
_WARM: dict[str, asyncio.Event] = {}


def _warm_event(name: str) -> asyncio.Event:
    return _WARM.setdefault(name, asyncio.Event())


async def await_warm_up(timeout_s: float, names: tuple[str, ...]) -> list[str]:
    """Wait (at most `timeout_s` in all) for the first load attempt of each
    loop in `names`; returns the ones still pending. A load that failed or
    timed out does not fail boot: readiness stays false until it lands."""
    events = [_warm_event(n) for n in names]
    try:
        await asyncio.wait_for(asyncio.gather(*(e.wait() for e in events)), timeout=timeout_s)
    except TimeoutError:
        pass
    late = [n for n, e in zip(names, events, strict=True) if not e.is_set()]
    if late:
        logging.getLogger(__name__).warning(
            "boot warm-up: %s not loaded within %.0f s; not ready until they are",
            ", ".join(late),
            timeout_s,
        )
    return late


def start_tracker_sources_refresher(ch: Any) -> asyncio.Task[None]:
    """Every process — not only the leader — loads the
    self-service tracker registry at boot and keeps it within
    `tracker_sources_refresh_seconds`. The read statements resolve their
    namespace from this snapshot before any read (`TrackerSource.repos`,
    `_privacy`), so a process that never refreshed would answer "not a
    configured tracker namespace" for every tracker added from the page. One
    small read a minute."""

    async def _loop() -> None:
        from server.core.ch import set_query_tag
        from server.tracker.app import registry_sources

        set_query_tag("tracker.sources_refresh")  # its own task: the tag stays in it
        try:
            await registry_sources.refresh_db_sources(force=True, ch=ch)
        finally:
            _warm_event("tracker_registry").set()
        from server.tracker.app import contract

        # Its own task, so a slow tracker never delays a refresh
        _spawn_boot_task(contract.warm_at_boot(), name="loom-tracker-warm")
        while True:
            await asyncio.sleep(max(5.0, float(settings.tracker_sources_refresh_seconds)))
            await registry_sources.refresh_db_sources()  # never raises; keeps the last snapshot

    return asyncio.create_task(_loop(), name="loom-tracker-sources-refresh")


async def probe_providers(ch: Any) -> None:
    """The providers' boot checks, once the process is ready to serve: the provider
    report, the vector capabilities and the similarity gates; none while the model work
    gate is closed."""
    from server.core.model_work_gate import get_model_work_gate

    if get_model_work_gate().closed:
        return
    await provider_report()
    await probe_vector_capabilities(ch)
    await calibrate_similarity_gates()


async def provider_report() -> None:
    """What the two providers resolved to, said once at boot.

    One INFO line naming the LLM provider/model an unset
    LOOM_LLM_PROVIDER was inferred to and from what (silent when explicit).
    Then the embedder dim probe, which catches a LOOM_EMBEDDING_MODEL vs
    LOOM_EMBEDDING_DIM mismatch; it falls back gracefully for a fake/keyless
    embedder.
    """
    from server.embedding import embedder as _embedder_mod
    from server.llm.client import log_conflict_resolver_resolution, log_llm_provider_resolution
    from server.settings import log_unknown_env_keys

    log_unknown_env_keys()
    log_llm_provider_resolution()
    log_conflict_resolver_resolution()
    try:
        await _embedder_mod.probe_embedding_dim()
    except Exception as e:  # noqa: BLE001 — an unreachable embedder never fails boot
        logging.getLogger(__name__).warning(
            "embedding dim probe failed (%s); using settings.embedding_dim",
            e,
        )


async def probe_vector_capabilities(ch: Any) -> None:
    """What this ClickHouse supports for vector reads and inserts, probed once
    before the first search: the two-stage codec setting (whether reads carry
    `vector_search_use_quantized_codes`, which columns are coded and at which
    width, and which tables carry patch parts), the fact leg's patch-part
    reading (seeded so the first search does not wait on it and the gauge has
    a value). The codec state is read again:
    `connect()` probed it before the boot migrations created a fresh install's
    tables, and the write guards need their widths from the first request."""
    from server.core.vectors import codes_state, patch_parts

    await codes_state.ensure_probed(ch, reread=True)
    await patch_parts.probe_patch_parts(ch)


# The embedder the scalar similarity gates were tuned for.
_SCALAR_GATES_MODEL = "text-embedding-3-small"


async def calibrate_similarity_gates() -> None:
    """Derive the similarity gate thresholds from the embedder
    (`LOOM_ADAPTIVE_THRESHOLDS`, on by default). Off: warn when a real
    embedder other than the one the scalar gates were tuned for is in use,
    since those gates are then miscalibrated and recall can silently regress.
    Never fails boot; the scalar gates apply. On: adopt the shared
    calibration (probing only when none exists) and keep it refreshed."""
    from server.memory.app import embedder_calibration

    log = logging.getLogger("loom.boot")
    try:
        if settings.adaptive_thresholds:
            await embedder_calibration.adopt_or_probe()
            embedder_calibration.start_refresh_loop()
            return
        model = settings.embedding_model
        if "fake" not in model.lower() and model != _SCALAR_GATES_MODEL:
            log.warning(
                "LOOM_ADAPTIVE_THRESHOLDS is off and LOOM_EMBEDDING_MODEL=%s "
                "is not the model the scalar similarity gates were tuned for "
                "(%s). The hardcoded thresholds "
                "(memory_search_min_similarity, llm_rerank_skip_above, "
                "hyde/query-rewrite/abstain) are likely miscalibrated for "
                "this embedder — enable adaptive thresholds or re-bench and "
                "retune before serving production traffic.",
                model,
                _SCALAR_GATES_MODEL,
            )
    except Exception as e:  # noqa: BLE001 — calibration never fails boot; scalar gates apply
        log.warning("calibration failed (%s); falling back to scalar settings", e)


async def start_cell_state() -> list[asyncio.Task[None]]:
    """The workers child of a cell's process reads its cell's rows before its workers
    start, then on a timer; a failed read leaves it gated."""
    from server.code.domain.index import repos
    from server.core import cell, org_registry, pg_profile

    cell.set_code_orgs(repos.operator_orgs)
    if not cell.deployment_id():
        cell.set_deployment_id(await pg_profile.deployment_id())
    org_registry.hold()  # its workers judge orgs as the parent does
    await cell.refresh()
    _require_cell_scim_settings()
    return [cell.start_refresh_loop()]


async def start_cell_gate() -> list[asyncio.Task[None]]:
    """A server process under the Postgres authority (`cell.gated_by_state`) reads the
    deployment's cell state right after its storage authority opened and migrated,
    before its first heartbeat and its lease decision, then on a timer. A failed first
    read refuses the boot, as a failed Postgres open does, unless Postgres migrations are
    pending; later failures keep the last view. With LOOM_CELL set it also starts the
    router reader (`cell_router.start_reader`) and holds the org registry
    (`org_registry`)."""
    from server.core import cell, org_registry

    if not cell.gated_by_state():
        return []
    cell.expect_first_read()
    if settings.cell:
        org_registry.hold()  # loaded by the first read, before the process serves
    if not await cell.refresh() and not SKIPPED_PG_MIGRATIONS:
        raise RuntimeError(
            "refusing to start: the deployment's cell state could not be read "
            f"({cell.read_error()})"
        )
    # With Postgres migrations pending (LOOM_BOOT_MIGRATE off) the state tables may not
    # exist yet: the process boots, gated and unready until a read lands.
    _require_cell_scim_settings()
    loops = [cell.start_refresh_loop()]
    if settings.cell:
        from server.core import cell_router

        # What the heartbeat's `router` key reports, and what a new org's recording reads.
        loops.append(cell_router.start_reader())
    return loops


def _require_cell_scim_settings() -> None:
    from server.auth.scim_routes import require_scim_settings
    from server.core import cell

    require_scim_settings(
        settings.scim_token,
        settings.oauth_login_provider,
        settings.auth_actually_required(),
        cell_name=settings.cell,
        first=cell.first_identity(),
    )


async def ensure_default_namespace() -> None:
    """An auth-off deployment serves a single configured namespace: give it a
    loom.namespaces row now (and warn about data stranded in others) rather than on the
    first dashboard load, since the warning matters most to an operator who just changed
    LOOM_DEFAULT_NAMESPACE and is watching the boot log. Not while the cell gate keeps
    this process from writing (the row is also created lazily).
    `auth_actually_required`, not `auth_required`: single-user identity mode with
    auth_required=true is still an auth-off deployment."""
    from server.core import cell

    if settings.auth_actually_required() or cell.gate_reason():
        return
    from server.auth.default_namespace import ensure_default_namespace_cached

    await ensure_default_namespace_cached()


def start_probe_listener() -> Listener | None:
    """The probe listener (LOOM_CELL_PROBE_PORT), started by the web lifespan alone, after
    `require_storage_authority` has verified the deployment id (the port needs the
    Postgres authority). The workers child is no web process: outside a cell it holds no
    id, and would answer its share of the probes with none. It runs with or without
    LOOM_CELL, since prepare reads it before LOOM_CELL rolls out."""
    from server.core import cell_probe

    if not settings.cell_probe_port:
        return None
    return cell_probe.start_listener()


async def start_token_state() -> list[asyncio.Task[None]]:
    """Every process that verifies tokens loads the revocation snapshot, the
    signing keyring and the grant watermark at boot and re-reads them on their cadence.
    An issuer's keys are fetched at their first use (`server.auth.issuer_keys`)."""
    from server.auth import keyring, revocation
    from server.core import grant_cache
    from server.core.ch import query_tag

    with query_tag("revocation.refresh"):
        await revocation.load_at_boot()
    with query_tag("auth.keyring_refresh"):
        await keyring.refresh()
    with query_tag("grant_cache.poll"):
        await grant_cache.poll()
    return [
        revocation.start_refresh_loop(settings.jwt_revocation_cache_ttl_seconds),
        keyring.start_refresh_loop(),
        grant_cache.start_poll_loop(settings.acl_watermark_poll_seconds),
    ]


# Set once the runtime overrides were adopted in this process (readiness).
_OVERRIDES_ADOPTED = False


async def adopt_runtime_overrides() -> None:
    """Read loom.runtime_overrides once and apply it: the rate-limit, latency-budget,
    setting, org-limit and org in-flight overrides."""
    from server.core import org_quota, runtime_overrides, settings_overrides, tenant_slots
    from server.core.ratelimit import get_limiter
    from server.observability.budgets import get_overrides

    snapshot = await runtime_overrides.load()
    get_limiter().adopt(snapshot)
    get_overrides().adopt(snapshot)
    settings_overrides.adopt(snapshot)
    org_quota.adopt(snapshot)
    tenant_slots.adopt(snapshot)


def start_transfer_scratch_sweep() -> asyncio.Task[None]:
    """Every process clears the instance transfer scratch a dead run left in its work dir,
    now and hourly: a bundle copy holds password hashes and high memories, and only the
    workers leader runs the passes that clear it too (`instance_jobs.clear_scratch`)."""

    async def _loop() -> None:
        from server.cli import instance_jobs

        while True:
            await instance_jobs.clear_scratch()
            await asyncio.sleep(3600)  # not a setting: a dead run's copy goes within the hour

    return asyncio.create_task(_loop(), name="loom-transfer-scratch")


def start_runtime_overrides() -> asyncio.Task[None]:
    """Every process adopts the deployment's runtime overrides
    (loom.runtime_overrides) now and on a timer."""

    async def _loop() -> None:
        global _OVERRIDES_ADOPTED
        from server.core.ch import set_query_tag

        set_query_tag("runtime_overrides.refresh")
        while True:
            try:
                await adopt_runtime_overrides()
                _OVERRIDES_ADOPTED = True
            except Exception as e:  # noqa: BLE001 — keep the overrides already adopted; retry
                logging.getLogger(__name__).warning("runtime overrides not adopted: %s", e)
            finally:
                _warm_event("runtime_overrides").set()
            await asyncio.sleep(max(1.0, float(settings.runtime_overrides_refresh_seconds)))

    return asyncio.create_task(_loop(), name="loom-runtime-overrides")


def _overrides_ready() -> Any:
    from server.core import readiness

    return readiness.result(_OVERRIDES_ADOPTED, "runtime overrides not loaded")


async def _apply_retention_overrides(ch: Any) -> None:
    """LOOM_RETENTION_*_DAYS, applied by a process that became the leader
    after boot (the boot leader applies them in the lifespan)."""
    from server.core.model_work_gate import get_model_work_gate
    from server.storage import retention_overrides

    if get_model_work_gate().closed:
        return
    async with get_model_work_gate().admit():
        await retention_overrides.apply(settings, ch=ch, leader=bool(settings.deployment))


def start_mirror_loops() -> list[asyncio.Task[None]]:
    """Start this process's mirror loops: the warm-up and host loop, and on a workers pod
    in Postgres mode its code shard presence, which joins once the warm-up is done."""
    from server.code.app.index import mirrors, shards

    return [t for t in (mirrors.start_warmup(), shards.start_presence()) if t is not None]


def start_sharded_workers() -> bool:
    """On a workers pod that does not lead (`leader.runs_shards`), start the code passes
    over the entries it owns and return True; False elsewhere."""
    from server.workers import leader as _leader
    from server.workers.supervisor import get_supervisor

    if not _leader.runs_shards():
        return False
    get_supervisor().start_all(sharded_only=True)
    return True


def start_lease_loop(lease: Any, supervisor: Any, ch: Any) -> asyncio.Task[None] | None:
    """In `auto` mode keep the supervisor lease: the workers start where it is
    acquired (another process's holder died or exited) and stop where it is
    lost. An `on` process that reads the cell state runs the loop too, with no lease:
    the cell's gate starts and stops the workers. Returns the loop task, or None
    otherwise."""
    from server.core import cell

    if lease.mode != "auto" and not (lease.mode == "on" and cell.gated_by_state()):
        return None
    from server.workers import leader as _leader

    def _on_acquired() -> None:
        # The leader's boot duties follow the lease.
        supervisor.start_all()
        # As at boot: only the deployment's leader registers them (an `on` process
        # outside LOOM_DEPLOYMENT is not one).
        if _leader.leads_deployment():
            _spawn_boot_task(register_tracker_namespaces(ch), name="loom-tracker-namespaces")
        _spawn_boot_task(_apply_retention_overrides(ch), name="loom-retention-overrides")
        publish_deployment_config(ch)

    async def _on_lost() -> None:
        drain_s = _leader.drain_timeout_s()
        if _leader.runs_shards():
            # A workers pod (in-process workers) keeps the code passes over its own entries.
            await supervisor.stop_all(drain_timeout_s=drain_s, keep_sharded=True)
        else:
            await supervisor.stop_all(drain_timeout_s=drain_s)

    return asyncio.create_task(
        _leader.keep_lease(lease, _on_acquired, _on_lost), name="loom-supervisor-lease"
    )


async def drain_writes() -> None:
    """Every write still in flight lands before the ClickHouse client goes:
    the service-side tasks, then the drop ledger (last of the services: the
    side effects before it record their drops too), the events stream and
    the buffered write marks."""
    # A request cancelled by the shutdown left its Keeper release, its credential
    # put-back or a 'high' row's fence running: they land first, the fence's drop too.
    from server.core import shielded

    if left := await shielded.drain(timeout_s=5.0):
        logging.getLogger(__name__).warning("shutdown: writes left running: %s", ", ".join(left))
    # Restricted-access audit rows, op audit rows chDB writes in tasks and policy
    # decision rows (an enforced denial among them) still being written land first.
    from server.identity.app import policy_gate as _policy_gate
    from server.identity.app import restricted_access as _restricted_access
    from server.memory.app import drops
    from server.observability import audit as _audit

    await _restricted_access.drain(timeout_s=5.0)
    await _audit.drain(timeout_s=5.0)
    await _policy_gate.drain(timeout_s=5.0)
    # A write's projected side effects and the memory reads' telemetry
    # (exposure ledger, recall credit, trace log, verify mirror, ask credit).
    from server.memory.app import after_write as _after_write

    await _after_write.drain(timeout_s=10.0)
    # Send the queued publications; what misses its lease is the delivery worker's.
    from server.memory.store import pg_batch

    await pg_batch.drain(timeout_s=5.0)
    # The point-write intents those follows finished, resolved in one flush.
    from server.memory.app import intent_marks as _intent_marks

    await _intent_marks.drain()
    # The ends of the graph projections just drained: one left pending holds every
    # walk of its namespace on every process for its full wait.
    from server.memory.app import graph_write_marks as _graph_marks

    await _graph_marks.drain(timeout_s=5.0)
    # Buffered usage labels (used / harm / acted), some recorded by the side
    # effects just drained.
    from server.memory.store import usage as _usage

    await _usage.drain(wait_s=5.0)
    # Coalesced blacklist hit counts.
    from server.memory.app import blacklist_guard as _blacklist

    await _blacklist.flush_hits()
    # Last of the services: the side effects above record their drops too.
    await drops.flush_drops()
    # In-flight events-stream writes finish before the client goes.
    from server.observability import events_stream as _events_stream

    await _events_stream.drain()
    # The buffered write marks land before the client goes.
    from server.core import namespace_write_marks as _marks

    await _marks.flush_now()


# --- readiness, drain and the workers process ---------------------------------

# Of the final cleanup's budget, what retirement leaves for the withdrawal and the
# client close.
_CLOSE_S = 2.0


async def leave_deployment(ch: Any, *, budget_s: float) -> None:
    """The last of a shutdown, under one deadline: retire the provider participant
    (settling cut-off writes while it retries), withdraw the carry acknowledgement,
    close the client. Past the deadline the acknowledgement and the participant row
    are left to expire, never waited on."""
    from server.core import rmt_carry
    from server.insights.app.provider_barrier import retire_at_shutdown

    deadline = time.monotonic() + budget_s
    await retire_at_shutdown(ch, budget_s=max(0.0, budget_s - _CLOSE_S))
    for step in (rmt_carry.withdraw, _disconnect):
        try:
            async with asyncio.timeout(max(0.0, deadline - time.monotonic())):
                await step(ch)
        except Exception as e:  # noqa: BLE001 — the process exits either way
            logging.getLogger(__name__).warning("shutdown: %s cut off (%s)", step.__name__, e)


async def _disconnect(ch: Any) -> None:
    await ch.disconnect()


def register_readiness_checks(ch: Any) -> None:
    """The checks `/v1/health/ready` runs (server/core/readiness.py). Each
    module that keeps a piece of warm-up state owns its check; ClickHouse and
    the ledger are startup gates, read until they first pass."""
    from server.assistant.app import service as assistant_service
    from server.auth import keyring, revocation
    from server.code.app.index import mirrors, repo_registry, sandbox
    from server.core import deployment_config, grant_cache, model_work_gate, pg_profile, readiness
    from server.memory.app import embedder_calibration
    from server.tracker.app import registry_sources

    async def _clickhouse() -> readiness.CheckResult:
        row = await ch.query_one("SELECT 1 AS one")
        return readiness.result(bool(row and row.get("one") == 1), "SELECT 1 did not answer 1")

    async def _migrations() -> readiness.CheckResult:
        from server.core.schema.status import schema_status

        global SKIPPED_PG_MIGRATIONS
        if f"pg:{pg_profile.LEDGER_UNREADABLE}" in SKIPPED_PG_MIGRATIONS:
            # The boot could not read the ledger: read it again on each probe, as the
            # ClickHouse ledger is.
            SKIPPED_PG_MIGRATIONS = tuple(f"pg:{n}" for n in await pg_profile.pending_files())
        pending = SKIPPED_PENDING_MIGRATIONS
        if not pending:
            # A fresh read: the gate passes once, so only on a ledger read that succeeded.
            status = await schema_status(ttl_s=0)
            if "error" in status:
                return readiness.CheckResult(
                    False, f"migrations ledger unreadable: {status['error']}"
                )
            pending = tuple(status.get("pending") or ())
        pending += SKIPPED_PG_MIGRATIONS
        return readiness.result(not pending, "pending: " + ", ".join(map(str, pending)))

    readiness.register("clickhouse", _clickhouse, ttl_s=2.0, startup=True)
    readiness.register("migrations", _migrations, ttl_s=5.0, startup=True)
    readiness.register("revocation", revocation.readiness_check)
    readiness.register("keyring", keyring.readiness_check)
    readiness.register("grant_watermark", grant_cache.readiness_check, required=False)
    readiness.register("tracker_registry", registry_sources.readiness_check)
    readiness.register("code_registry", repo_registry.readiness_check, required=False)
    readiness.register("runtime_overrides", _overrides_ready)
    readiness.register("calibration", embedder_calibration.readiness_check)
    readiness.register("config_drift", deployment_config.readiness_check)
    from server.core import cell, cell_triggers

    if cell.gated_by_state():
        readiness.register("cell", cell.readiness_check)
        if settings.cell:
            readiness.register("cell_marker", cell_triggers.readiness_check)
    readiness.register("sandbox", sandbox.readiness_check)
    # Reported, not required: a provider rebuild closes the gate on every
    # replica at once, and an LB with no ready backend would cut off the
    # /v1/admin/models routes that finish it (the middleware keeps them open).
    readiness.register("model_work_gate", model_work_gate.readiness_check, required=False)
    # Only where an assistant is configured: a missing check means none is.
    if settings.assistant_enabled:
        readiness.register("assistant", assistant_service.readiness_check, required=False)
    if settings.ready_requires_mirrors:
        readiness.register("mirrors", mirrors.readiness_check, ttl_s=5.0)


def install_drain_on_sigterm() -> bool:
    """Put a not-ready phase in front of uvicorn's stop. The first SIGTERM
    marks the process draining (`/v1/health/ready` answers 503, responses
    close their connection, and the lease loop stops the workers and gives
    the lease up: `server/workers/leader.py`); uvicorn gets the signal
    `LOOM_SHUTDOWN_READY_DELAY_S` later and only then closes the port. A
    second SIGTERM or a SIGINT stops at once. Installed only over the handler
    of a `uvicorn.Server` (not in the workers child, not under a test client)."""
    import signal
    import threading

    import uvicorn

    from server.core import readiness

    if threading.current_thread() is not threading.main_thread():
        return False
    prev = signal.getsignal(signal.SIGTERM)
    if not callable(prev) or not isinstance(getattr(prev, "__self__", None), uvicorn.Server):
        return False
    loop = asyncio.get_running_loop()
    delay = float(settings.shutdown_ready_delay_s)
    log = logging.getLogger("loom.boot")

    def _handler(sig: int, frame: Any) -> None:
        already = readiness.draining()
        readiness.begin_drain()
        if already or delay <= 0:
            prev(sig, frame)
            return
        log.info("SIGTERM: not ready; serving %.0f s more before stopping", delay)
        loop.call_soon_threadsafe(loop.call_later, delay, prev, sig, frame)

    signal.signal(signal.SIGTERM, _handler)
    return True


def build_embedder() -> None:
    """Build the process's embedder before the startup heap freeze: it lives until exit, and
    the local one imports its inference runtime as it is built. On a failure its next use
    builds it again and raises."""
    from server.embedding.embedder import get_embedder

    try:
        get_embedder()
    except Exception:  # noqa: BLE001 — its next use raises it again; boot goes on
        pass


def freeze_startup_heap() -> None:
    """Collect, then freeze what is left: startup's objects live until exit, so later full
    collections need not walk them. Collecting first keeps startup's garbage out of the
    frozen set, where nothing would free it. Called once the workers are built (their
    modules live until exit too) and before any has run, so no pass's state is frozen."""
    gc.collect()
    gc.freeze()
