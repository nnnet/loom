"""One ClickHouse connection for the whole of a CLI command, and the orgs it writes.

Every command that connects declares what it writes for: `orgs=`, the orgs a command writes
rows for, or `org_free=`, why it writes for none and whether it `reads`, `writes` (the
cell's settings, a sweep of its own rows) or `revokes`. With `LOOM_CELL` set an org-free
write or revocation is refused on another cell's stores (`check_org_free`), a revocation
running through a Postgres outage. On a cell (`LOOM_CELL`), each declared org must be one
the cell holds before the command runs (`server.auth.tenancy`), judged by the cell's rows
read for the command: recorded while the cell is `recording` and the directory answers that
it is `attaching`, refused once it is `enforced` (or the directory does not say
`attaching`), never placed. With `LOOM_CELL` unset, under the Postgres authority, a command
that declares an org is refused once its deployment is a cell past `recording`
(`check_unset_cell`): its rows would land unchecked in a cell. A command that runs an
erasure saga waits, under the Postgres authority, for the first boot's one-time steps
(`check_mode_steps`).
`tests/unit/test_cell_cli_orgs.py` fails on a connect that declares neither, on an
org-free one that does not say which kind it is, and on a connect under `server/cli/`
outside this module.
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import signal
import sys
from collections.abc import Awaitable, Callable, Iterable
from contextlib import suppress
from dataclasses import dataclass
from typing import TYPE_CHECKING, Literal

from server.cli._proc import run_interruptible

if TYPE_CHECKING:
    from server.boot import Fenced
    from server.core.ch import CHClient, ExternalCHClient


class OrgNotHeld(SystemExit):
    """A command declared an org this cell does not hold, or the cell cannot tell: it
    exits with the message, as an operator error does, not with a traceback."""


def dry_run_orgs(args: object) -> tuple[str | None, ...]:
    """The orgs a command with `--dry-run` writes: its `--org`, and none on a dry run,
    which only reads (a read records no org)."""
    return () if getattr(args, "dry_run", False) else (getattr(args, "org", None),)


@dataclass(frozen=True)
class OrgFree:
    """Why a command writes for no org, and what it does to the cell's stores: `read`
    (not gated), `write` (refused unless the cell's `first` row, where one exists, names
    `LOOM_CELL`) or `revocation` (gated as `write`, but run through a Postgres outage)."""

    kind: Literal["read", "write", "revocation"]
    reason: str


def reads(reason: str) -> OrgFree:
    return OrgFree("read", reason)


def writes(reason: str) -> OrgFree:
    return OrgFree("write", reason)


def revokes(reason: str) -> OrgFree:
    return OrgFree("revocation", reason)


def _declared(orgs: Iterable[str | None] | None, org_free: OrgFree | None) -> tuple[str, ...]:
    """The orgs to check. Passing `orgs` declares them, an unset one (a command's
    optional `--org`) naming none; omitting both `orgs` and `org_free` is refused."""
    if orgs is None and org_free is None:
        raise TypeError(
            "a command that connects declares the orgs it writes (orgs=) or why it writes "
            "for none (org_free=)"
        )
    return tuple(o for o in orgs or () if o)


# Bounds on the one state read a CLI makes (an org-declaring one with LOOM_CELL unset, an
# org-free write or revocation with it set), and on its retries when the role's
# connection limit is reached.
_STATE_READ_S = 10.0  # not a setting: a bound on one CLI read, not on serving
_STATE_STATEMENT_MS = 5000  # not a setting: a bound on one CLI read, not on serving
_BUSY_TRIES = 3  # not a setting: a full connection limit clears in moments
_BUSY_PAUSE_S = 0.5  # not a setting: a full connection limit clears in moments


def _connections_full(e: BaseException | None) -> bool:
    """Whether Postgres refused the connection for too many (SQLSTATE 53300), as the
    driver's error or as the cause of the 503 `pg.dedicated` raises."""
    while e is not None:
        if getattr(e, "sqlstate", None) == "53300":
            return True
        e = e.__cause__
    return False


async def _read_state() -> tuple[str, str]:
    from server.core import cell, pg

    tries = 0
    while True:
        try:
            async with pg.dedicated(statement_timeout_ms=_STATE_STATEMENT_MS) as conn:
                return await cell.read_state_if_present(conn)
        except Exception as e:
            # CI jobs share the role's CONNECTION LIMIT: a full one clears in moments.
            tries += 1
            if tries == _BUSY_TRIES or not _connections_full(e):
                raise
            await asyncio.sleep(_BUSY_PAUSE_S * tries)


async def check_unset_cell() -> None:
    """With `LOOM_CELL` unset, refuse an org-declaring command once its deployment is a
    cell past `recording`, as the transports gate a server process with it unset; under
    the ClickHouse authority no cell runs and nothing is read. A failed read refuses."""
    from server.core import cell, pg

    if not pg.enabled():
        return
    try:
        found, name = await asyncio.wait_for(_read_state(), timeout=_STATE_READ_S)
    except pg.AuthorityMismatch:
        raise  # another deployment's Postgres: refused as `check_configured` refuses it
    except Exception as e:  # noqa: BLE001 — an unread cell state refuses the command
        raise OrgNotHeld(
            f"refusing: this deployment's cell state could not be read "
            f"({type(e).__name__}: {_read_failure(e)})"
        ) from None
    if found in ("open", "recording"):
        return
    if found == "partial":
        raise OrgNotHeld(
            "refusing: this deployment holds a partial cell state and LOOM_CELL is unset "
            f"(see {cell.TROUBLESHOOTING}, and loom doctor)"
        )
    raise OrgNotHeld(
        f"refusing: this deployment is a cell in enforced mode (cell {name!r}) and "
        f"LOOM_CELL is unset: set LOOM_CELL={name} for a command that writes an org"
    )


def _read_failure(e: BaseException) -> str:
    """Why a state read failed, as a refusal names it."""
    if isinstance(e, TimeoutError):
        return f"no answer within {_STATE_READ_S:g} s"
    return str(e) or "no reason given"


def _outage(e: BaseException) -> bool:
    """Whether a state read failed for a Postgres that does not answer: a lost or refused
    connection or no answer within the bound, never a missing grant."""
    from server.core import pg

    return isinstance(e, pg.PostgresUnavailableError) or pg.is_outage(e)


async def check_org_free(
    free: OrgFree,
    *,
    state_reader: Callable[[], Awaitable[tuple[str, str]]] | None = None,
) -> None:
    """With `LOOM_CELL` set, refuse an org-free `write` or `revocation` command whose
    stores belong to another cell: their `first` row names it. A CLI pointed at another
    cell's stores always finds one there; an absent row, or state tables not migrated
    yet, passes, so a later cell runs these before it is prepared. A failed read refuses,
    but a revocation runs through an outage (docs/architecture/cells.md, "Invariants").
    An owned reader keeps its session and total deadline; its timeout escapes to its
    owner with a fixed diagnostic rather than the generic ten-second read refusal.
    """
    from server.core import pg
    from server.settings import settings

    if free.kind == "read" or not settings.cell or not pg.enabled():
        return
    try:
        _found, name = await asyncio.wait_for(
            (state_reader or _read_state)(), timeout=_STATE_READ_S
        )
    except pg.AuthorityMismatch:
        raise  # another deployment's Postgres: refused as `check_configured` refuses it
    except Exception as e:  # noqa: BLE001 — an unread cell state refuses a write
        if free.kind == "revocation" and _outage(e):
            print(
                f"⚠ this cell's state was not checked: its Postgres did not answer "
                f"({type(e).__name__}); revoking anyway",
                file=sys.stderr,
            )
            return
        if state_reader is not None and isinstance(e, TimeoutError):
            # The owner's shorter deadline may have expired; never expose driver text.
            raise TimeoutError("cell state read reached its deadline") from None
        raise OrgNotHeld(
            f"refusing: this cell's state could not be read "
            f"({type(e).__name__}: {_read_failure(e)})"
        ) from None
    if name and name != settings.cell:
        raise OrgNotHeld(
            f"refusing: this Postgres's first row names cell {name!r}, not "
            f"LOOM_CELL={settings.cell!r}: the command would change another cell's stores"
        )


async def check_setup_stores() -> None:
    """For a command that sets up a cell's ClickHouse on a client of its own before any
    gated connect (`loom ch-setup`), the gate a gated connect would run, before it writes:
    its ClickHouse, where it already records a deployment, must record its Postgres's, and
    the Postgres `first` row must not name another cell. A ClickHouse with no Loom
    database or record yet (a service set up before the first boot) passes. This
    diagnostic discards the mode result and never installs an accepting view;
    subsequent Loom row work must verify, enroll and check acceptance afresh."""
    from server.core import pg, pg_profile
    from server.core.ch import get_client
    from server.core.ch_errors import error_code, error_line
    from server.settings import settings

    if not settings.cell or not pg.enabled():
        return
    ch = get_client()
    # The driver logs a line of its own for a failed connect; the refusal below names it.
    driver_log = logging.getLogger("clickhouse_connect")
    level = driver_log.level
    driver_log.setLevel(logging.CRITICAL)
    try:
        try:
            await ch.connect()
            recorded = await pg_profile.recorded_authority(ch)
        except pg.AuthorityMismatch:
            raise
        except Exception as e:  # noqa: BLE001 — every failure is one line, not a traceback
            if error_code(e) != 81:  # UNKNOWN_DATABASE: a service set up before first boot
                raise OrgNotHeld(
                    f"refusing: this ClickHouse could not be read for the cell check "
                    f"({error_line(e)})"
                ) from None
            recorded = None
        finally:
            driver_log.setLevel(level)
        if recorded is not None:
            pg.expect_deployment((str(recorded["deployment_id"]), int(recorded["epoch"])))
        await check_org_free(writes("ClickHouse users and grants, no tenant rows"))
    finally:
        first = sys.exception()
        try:
            await disconnect(ch)
        except BaseException:  # a close failure must not replace the store-check refusal
            if first is None:
                raise


async def check_orgs(orgs: Iterable[str]) -> None:
    """Refuse, before the command does anything, an org this cell does not hold."""
    from server.auth import tenancy
    from server.code.domain.index import repos
    from server.core import cell, pg_profile
    from server.core.errors import (
        ORG_REFUSED,
        BackendUnavailableError,
        ValidationError,
        WrongCellError,
    )
    from server.settings import settings

    orgs = tuple(orgs)
    if not orgs:
        return
    if not settings.cell:
        await check_unset_cell()
        return
    # Boot hands the code orgs' reader in for a server; a CLI process does it here, so
    # its fingerprint is the one its server reports.
    cell.set_code_orgs(repos.operator_orgs)
    # A CLI process has not read the cell's rows. They decide what the transports decide:
    # whether this process may serve at all, and whether a new org is recorded or refused.
    try:
        cell.set_deployment_id(await pg_profile.deployment_id())
    except Exception as e:  # noqa: BLE001 — an unread Postgres refuses the command
        raise OrgNotHeld(f"refusing: this cell's Postgres could not be read ({e})") from None
    await cell.refresh()
    if reason := cell.cli_gate_reason():
        raise OrgNotHeld(f"refusing: {reason}")
    # The router credential can place orgs in the shared directory: a CLI holds it only
    # for the state read a first cell in `recording` makes (a later cell reads `enforced`).
    if settings.cell_router_token and cell.mode() != "recording":
        raise OrgNotHeld(
            "refusing: LOOM_CELL_ROUTER_TOKEN is set in this CLI's configuration, which needs "
            "it only on the first cell while its mode is `recording`; remove it"
        )
    for org in orgs:
        try:
            await tenancy.ensure_held(org, None)
        except (
            WrongCellError,
            BackendUnavailableError,
            ValidationError,
            *ORG_REFUSED,
        ) as e:
            raise OrgNotHeld(f"refusing: {e.message}") from None


async def connect_declared(
    ch: CHClient,
    *,
    orgs: Iterable[str | None] | None = None,
    org_free: OrgFree | None = None,
    check_authority: bool = False,
) -> None:
    """Connect `ch` for a command that writes for `orgs` (or for none, `org_free` saying
    why), refusing, disconnected, an org this cell does not hold. With orgs to check, with
    `check_authority`, or on a cell for an org-free write or revocation, it first refuses a
    deployment other than its own (`check_configured`): an org's rows and its tenancy row
    land only in this deployment's stores, and the cell state is read from this
    deployment's Postgres. An org-free command is then judged by `check_org_free`."""
    from server.settings import settings

    named = _declared(orgs, org_free)
    # A `loom code` command connects again inside the connect `code_run` made.
    if not ch.connected:
        await ch.connect()
    try:
        # On a cell, a write or a revocation also checks its ClickHouse against its
        # Postgres, so a CLI whose ClickHouse is another cell's is refused with the rest.
        gated = org_free is not None and org_free.kind != "read" and bool(settings.cell)
        if check_authority or named or gated:
            from server.core.pg_profile import check_configured

            await check_configured(ch)
        await check_acceptance(orgs=named, org_free=org_free)
    except BaseException:
        with suppress(BaseException):
            await disconnect(ch)
        raise


async def connect_code_plane(ch: CHClient, args: argparse.Namespace) -> None:
    """Connect for a code-index command: it writes the org `code_run._identity` resolves
    (its `--org`, else `LOOM_CODE_ORG`), and on a dry run, which only reads, none. The
    org and namespace are resolved first, so a command that refuses its own arguments
    exits before a `recording` cell records anything."""
    from server.cli.code_run import _identity

    org, _ns = _identity(args)
    await connect_declared(ch, orgs=() if getattr(args, "dry_run", False) else (org,))


async def check_acceptance(
    *, orgs: Iterable[str | None] | None = None, org_free: OrgFree | None = None
) -> None:
    """Fresh post-enrollment gate check on already verified, open paired stores."""
    named = _declared(orgs, org_free)
    if org_free is not None and not named:
        await check_org_free(org_free)
    else:
        await check_orgs(named)


class ModeStepsOpen(SystemExit):
    """A command would run an erasure saga before the first boot under the Postgres
    authority passed its one-time steps: it exits with the message."""


async def check_mode_steps() -> None:
    """Under the Postgres authority, refuse to run an erasure saga while a one-time step
    of the first boot (`boot.MODE_STEPS`) has not passed, or its record cannot be read. A
    step reads a page from ClickHouse before the transaction that inserts it, so a
    saga's Postgres step run between the two would find its scope's rows written back. A
    server process runs the steps before it serves and a CLI process runs none, so a
    command calls this before its first saga. A write that runs no saga is not held
    back: it reaches no table a step copies, and the chart's upgrade hooks write before
    any process of the new build boots."""
    from server import boot
    from server.core import mode_steps, pg

    if not pg.enabled() or not boot.MODE_STEPS:
        return
    try:
        pending = await mode_steps.open_steps(list(boot.MODE_STEPS))
    except Exception as e:  # noqa: BLE001 — an unread record refuses the saga
        raise ModeStepsOpen(
            f"refusing: the first Postgres-mode boot's step records could not be read "
            f"({type(e).__name__}: {_read_failure(e)})"
        ) from None
    if pending:
        raise ModeStepsOpen(
            f"refusing: the first Postgres-mode boot has not finished its one-time step "
            f"{pending[0]}; start a server and run this again once it serves"
        )


async def connect_verified(ch: CHClient) -> None:
    """Verify paired stores without obtaining an acceptance view or admitting work.

    Native commands enroll next, then repeat their accepting org/cell checks.
    Operator-only commands may keep using the org-free checked composition.
    """
    from server.core.pg_profile import check_configured

    if not ch.connected:
        await ch.connect()
    try:
        await check_configured(ch)
    except BaseException:  # Keep the pairing failure while closing its clients.
        with suppress(BaseException):
            await disconnect(ch)
        raise
    from server import boot
    from server.core.background import register_buffer_drainer

    register_buffer_drainer("boot-writes", boot.drain_writes)


async def connect_checked(
    ch: CHClient, *, orgs: Iterable[str | None] | None = None, org_free: OrgFree | None = None
) -> None:
    """`connect_declared`, always refusing a command configured for another memory
    authority than the deployment's, as a replica refuses: an erasure or an import run
    against the wrong one would leave or write the other store's rows."""
    await connect_declared(ch, orgs=orgs, org_free=org_free, check_authority=True)


async def connect_external(
    ch: ExternalCHClient, *, deployment: CHClient, orgs: Iterable[str | None]
) -> None:
    """Gate the deployment and its orgs before connecting a separate record database.

    The external record does not carry the deployment's authority metadata.
    """
    await connect_checked(deployment, orgs=orgs)
    await ch.connect()


async def disconnect(ch: CHClient) -> None:
    """Close the Postgres pool a command opened, then `ch`."""
    from server.core import pg, retirement

    pg.expect_deployment(None)
    try:
        gate = retirement.get_gate()
        if not (gate.role == "command" and gate.closed):
            await pg.close_pool()
    except BaseException:  # Keep the pool close failure while closing ClickHouse.
        with suppress(BaseException):
            await ch.disconnect()
        raise
    else:
        await ch.disconnect()


def run_connected[T](
    run: Callable[[CHClient], Awaitable[T]],
    *,
    orgs: Iterable[str | None] | None = None,
    org_free: OrgFree | None = None,
) -> T:
    """`asyncio.run(run(ch))` on a connected client (`connect_checked`, with the orgs the
    command writes), disconnected on every path — an open client at loop close leaks its
    HTTP session. Ctrl-C reaches it at once (`run_interruptible`)."""
    from server import boot
    from server.auth.account_lifecycle import bind
    from server.core.background import register_buffer_drainer
    from server.core.ch import get_client
    from server.insights.app.provider_command import model_command
    from server.knowledge.app.connected_accounts import stop_subjects

    bind(stop_subjects)
    named = _declared(orgs, org_free)
    register_buffer_drainer("boot-writes", boot.drain_writes)

    async def _go() -> T:
        ch = get_client()
        await connect_verified(ch)
        try:
            async with model_command():
                await check_acceptance(orgs=named, org_free=org_free)
                result = await run(ch)
        except BaseException:  # Keep the command failure while disconnecting its clients.
            with suppress(BaseException):
                await disconnect(ch)
            raise
        else:
            await disconnect(ch)
            return result

    return run_interruptible(_go())


def run_postgres_migrations() -> int:
    """Under Postgres, `loom migrate`'s step after the ClickHouse preflight, as at boot:
    Postgres's pending files, once `LOOM_PG_DSN` is checked against the deployment
    ClickHouse records (`pg_profile.check_recorded_deployment`). They take no lease; the
    provider configuration lock that fences ClickHouse's files is a row of a table they
    create, in the database this step checked."""
    from server.core import pg, pg_profile
    from server.core.ch import get_client
    from server.core.schema import pg_migrate

    async def _go() -> int:
        ch = get_client()
        try:
            await ch.connect()
        except Exception as e:  # noqa: BLE001 — any connect failure exits with a message
            print(f"  ✗ could not connect to ClickHouse: {e}", file=sys.stderr)
            return 1
        try:
            await pg_profile.check_recorded_deployment(ch)
            applied = await pg_migrate.migrate()
        except pg.AuthorityMismatch as e:
            print(f"  ✗ {e}", file=sys.stderr)
            return 1
        except Exception as e:  # noqa: BLE001 — any failure exits with a message
            print(f"  ✗ the Postgres migrations failed: {e}", file=sys.stderr)
            return 1
        finally:
            await disconnect(ch)
        print(f"  ✓ Postgres: {len(applied)} migration(s) applied")
        return 0

    return run_interruptible(_go())


def run_fenced_migrations(
    apply: Callable[[], int], *, wait_s: float, discard_failed: bool = False
) -> int:
    """`apply` (the migration files) on a thread, under `boot.migrations_fence` on a
    client of its own: no model change is pending, and none can start or advance until
    the files end. With `discard_failed`, a change that failed before publication is
    discarded once the files applied, under the same lock. Not a participant: a run
    killed midway leaves only the lock, which `loom provider-lock clear` frees from any
    host. Ctrl-C waits for the files to end, with the lock held: a thread cannot be
    stopped between two statements. Under Postgres the lock is a `loom.leases` row, in
    the database `run_postgres_migrations` checked first."""
    from fastapi import HTTPException

    from server import boot
    from server.core import pg, pg_profile
    from server.core.ch import get_client
    from server.core.leases import LeaseLost
    from server.insights.store.provider_lock import ConfigurationLockUnavailable

    holders: list[str] = []

    def _waiting(holder: str) -> None:
        holders.append(holder)
        print(
            f"  · the provider configuration lock is held by {holder} (one whose process "
            f"ended: `loom provider-lock clear --holder {holder}`)",
            file=sys.stderr,
        )

    async def _go() -> int:
        ch = get_client()
        try:
            await ch.connect()
        except Exception as e:  # noqa: BLE001 — any connect failure exits with a message
            print(f"  ✗ could not connect to ClickHouse: {e}", file=sys.stderr)
            return 1
        try:
            if discard_failed:
                # A discard commits settings and drops tables: refused, before the lock,
                # on stores that are not this deployment's or this cell's. The files alone
                # are not gated.
                await pg_profile.check_configured(ch)
                await check_org_free(writes("a failed model change's settings and copies"))
            async with boot.migrations_fence(
                ch, wait_s=wait_s, discard_failed=discard_failed, on_wait=_waiting
            ) as fenced:
                run = asyncio.ensure_future(asyncio.to_thread(apply))
                if fenced is None:
                    return await _to_the_end(run, lost=lambda: False)
                if fenced.discard is None:
                    return await _to_the_end(run, lost=lambda: fenced.lock.lost)
                return await _then_discard(run, fenced)
        finally:
            await disconnect(ch)

    try:
        return run_interruptible(_go())
    except ConfigurationLockUnavailable as e:
        if e.__cause__ is not None:  # the lock store did not answer
            print(f"  ✗ provider configuration lock unavailable: {e.__cause__}", file=sys.stderr)
            return 1
        if e.args[:1] == ("provider_configuration_lock_lost",):  # after the files
            print("  ✗ the provider configuration lock was lost", file=sys.stderr)
            return 1
        holder = holders[-1] if holders else "<holder>"
        print(
            "  ✗ the provider configuration lock is held by a model change step or another "
            "migration; run again once it is free (a holder that died: "
            f"`loom provider-lock clear --holder {holder}`)",
            file=sys.stderr,
        )
    except LeaseLost:
        print(
            "  ✗ the provider configuration lock was lost; check `loom migrate --status`",
            file=sys.stderr,
        )
    except HTTPException as e:
        print(f"  ✗ the failed model change was not discarded: {e.detail}", file=sys.stderr)
    except (RuntimeError, pg.PostgresUnavailableError) as e:
        print(f"  ✗ {e}", file=sys.stderr)
    return 1


async def _then_discard(run: asyncio.Future[int], fenced: Fenced) -> int:
    """`run` (the files), then Discard's body for the failed change the fence let
    through, under the same lock. However that ends short of the discard, the change
    is still pending and its copies predate the files: say so."""
    from server.insights.app.provider_discard import discard_held

    assert fenced.discard is not None
    config_id = str(fenced.discard["config_id"])
    discarded = False
    try:
        rc = await _to_the_end(run, lost=lambda: fenced.lock.lost)
        if rc == 0:
            await discard_held(config_id, fenced.lock)
            discarded = True
            print(f"  ✓ discarded the failed model change {config_id}")
        return rc
    finally:
        if not discarded:
            print(
                f"  ! the failed model change {config_id} is still pending: run "
                "`loom migrate --discard-failed-model-change` again, or discard it in "
                "Admin > Models on a build that has Discard; never retry it (its copies "
                "predate the files)",
                file=sys.stderr,
            )


async def _to_the_end(run: asyncio.Future[int], *, lost: Callable[[], bool]) -> int:
    """`run`'s result, awaited through every cancellation, which is raised once it ends.
    A cancellation is a lost lock or a Ctrl-C, maybe both at once. A lost lock is reported;
    the key still names this command, which no takeover can prove stopped, until it
    releases it after the files. From the first cancellation Ctrl-C is ignored, since a
    second would stop the loop, and with it the lock's renewal, while a file runs."""
    cancelled = told_lost = False
    while not run.done():
        try:
            await asyncio.shield(run)
        except asyncio.CancelledError:
            if not cancelled:
                with suppress(ValueError):  # not the main thread: no handler to replace
                    signal.signal(signal.SIGINT, signal.SIG_IGN)
            if lost() and not told_lost:
                print(
                    "  ! the provider configuration lock was lost; waiting for the running "
                    "migration files to end",
                    file=sys.stderr,
                )
                told_lost = True
            elif not cancelled:
                print("  … waiting for the running migration files to end", file=sys.stderr)
            cancelled = True
    if cancelled:
        raise asyncio.CancelledError
    return run.result()


def run_control_connected[T](run: Callable[[CHClient], Awaitable[T]], *, org_free: OrgFree) -> T:
    """Connect an operator-only coordinator without admitting model or org work.

    Such a coordinator cannot join the participant set whose retirement it waits
    for. It still verifies paired stores and the explicit org-free write gate.
    """
    from server.core.ch import get_client

    _declared(None, org_free)

    async def go() -> T:
        ch = get_client()
        await connect_verified(ch)
        try:
            await check_acceptance(org_free=org_free)
            result = await run(ch)
        except BaseException:  # Keep the coordinator failure while closing its clients.
            with suppress(BaseException):
                await disconnect(ch)
            raise
        else:
            await disconnect(ch)
            return result

    return run_interruptible(go())
