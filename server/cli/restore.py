"""`loom reconcile`: after a restore of ClickHouse or of the Postgres authority, run again
in the restored store what the other records past the restore point, so nothing erased
or redacted after it comes back (docs/operations/backup-and-recovery.md).

Run it with every server and worker stopped: nothing it does waits for one, and a live
delivery worker would publish what it holds back before the erasures it predates. It
refuses while a worker reported a pass within two workers-lease terms
(`LOOM_SUPERVISOR_LEASE_TTL_S`, a minute by default), unless `--allow-live`, which it
refuses after a ClickHouse restore: the bulk republication holds no lease an erasure
waits on. After a Postgres restore it also refuses when Postgres holds a write committed
after an erasure it would run again completed, in that erasure's scope (`_later_writes`):
the promoted node of a failover holds what the deployment wrote on it before it stopped.

`loom restore-cleanup`: after a restore of a ClickHouse-only deployment or of a Loom Lite
directory, end the connected-account and crawl-source authority the restored copy
brought back. `loom reconcile` runs the same cleanup under the Postgres authority. Both
run the worker-source step first (`server.knowledge.app.worker_restore`), which removes
again what an owner's deletion removed and refuses a worker row it cannot verify."""

from __future__ import annotations

import argparse
import contextlib
import json
import shlex
import sys
import time
from collections.abc import Iterator
from dataclasses import asdict, dataclass
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any

from server.cli._apply import add_apply_flags
from server.cli._ch import OrgFree, reads, run_connected, writes

if TYPE_CHECKING:
    from server.erasure.app.replay import Restored


def _add_reconcile_parser(sub: Any) -> None:
    p = sub.add_parser(
        "reconcile",
        help="After a restore of ClickHouse or Postgres, run again in the restored store "
        "the erasures and redactions the other records past the restore point, and (after "
        "a ClickHouse restore) republish in bulk every memory revision ClickHouse may lack. "
        "Stop every server and worker first. Dry run by default.",
    )
    p.add_argument(
        "--restored",
        choices=["clickhouse", "postgres", "both"],
        required=True,
        help="the store restored from a backup; the other store's records are run again in it. "
        "both is refused: later erasures and redactions are in neither backup",
    )
    p.add_argument(
        "--point",
        required=True,
        help="the restored backup's time (ISO 8601, UTC when no offset), from the backup's "
        "own metadata",
    )
    p.add_argument(
        "--allow-live",
        action="store_true",
        help="run although a worker reported a pass within two workers-lease terms "
        "(LOOM_SUPERVISOR_LEASE_TTL_S, a minute by default); refused with --restored "
        "clickhouse, whose bulk republication no erasure waits on, and on a cell "
        "(LOOM_CELL), where the org stop wait does not cover this command's publishes",
    )
    p.add_argument(
        "--json",
        action="store_true",
        help="print each step's start, end, seconds and rows as one JSON object on stdout, "
        "and the report on stderr",
    )
    add_apply_flags(p, writes="run the erasures and redactions again and publish")
    p.set_defaults(func=_cmd_reconcile)


def _add_restore_cleanup_parser(sub: Any) -> None:
    p = sub.add_parser(
        "restore-cleanup",
        help="After a restore of a ClickHouse-only deployment or a Loom Lite directory, end "
        "the connected-account and crawl-source authority the restored copy brought back. "
        "Stop every server and worker first. Dry run by default.",
    )
    add_apply_flags(
        p, writes="stop and purge this deployment's connected accounts and crawl sources"
    )
    p.set_defaults(func=_cmd_restore_cleanup)


def _cmd_restore_cleanup(args: argparse.Namespace) -> int:
    async def _go(ch: Any) -> int:
        await _restore_private_sources(ch, apply=not args.dry_run, restored=None)
        if not args.dry_run:
            print(
                "connected-account and crawl restore cleanup completed; connections and "
                "crawl sources must be registered again"
            )
        return 0

    try:
        return run_connected(_go, org_free=_restore_cleanup_org_free(args))
    except Exception as e:  # noqa: BLE001 — maintenance errors must not print credentials or stored metadata
        from server.knowledge.app.connected_restore import failure_text

        step = "check" if args.dry_run else "cleanup"
        print(
            f"connected-account or crawl restore {step} failed: {failure_text(e)}; "
            "keep the deployment stopped",
            file=sys.stderr,
        )
        return 1


def _restore_cleanup_org_free(args: argparse.Namespace) -> OrgFree:
    if args.dry_run:
        return reads("plans this deployment's connection and crawl restore cleanup")
    return writes("purges this deployment's restored connection and crawl authority")


def _parse_point(raw: str) -> datetime:
    point = datetime.fromisoformat(raw)
    return point if point.tzinfo else point.replace(tzinfo=UTC)


def _cmd_reconcile(args: argparse.Namespace) -> int:
    from server.core import pg

    if not pg.enabled():
        print("loom reconcile: needs LOOM_STORAGE_AUTHORITY=postgres", file=sys.stderr)
        return 2
    try:
        point = _parse_point(args.point)
    except ValueError:
        print(f"loom reconcile: --point {args.point!r} is not an ISO 8601 time", file=sys.stderr)
        return 2

    from server.cli.hygiene import _bucket_client_installed

    if not args.dry_run and not _bucket_client_installed():
        return 2  # an erasure run again lists the document bucket

    steps: list[StepTime] = []

    async def _go(ch: Any) -> int:
        return await reconcile(
            args.restored, point, apply=not args.dry_run, live=args.allow_live, ch=ch, steps=steps
        )

    with _bulk_deadline(args):
        if not args.json:
            return run_connected(_go, org_free=_reconcile_org_free(args))
        # The step times are then the only thing on stdout, and they print when a step
        # raises too: a failed drill still reads the steps before it.
        try:
            with contextlib.redirect_stdout(sys.stderr):
                return run_connected(_go, org_free=_reconcile_org_free(args))
        finally:
            print(json.dumps({"steps": [asdict(step) for step in steps]}))


def _bulk_deadline(args: argparse.Namespace) -> contextlib.AbstractContextManager[None]:
    """A reconcile that republishes after a ClickHouse restore connects inside the bulk
    statements' deadline, so the driver's read timeout covers them too."""
    if args.dry_run or args.restored != "clickhouse":
        return contextlib.nullcontext()
    from server.core.ch import statement_timeout
    from server.memory.store.restore_backlog import STATEMENT_TIMEOUT_S

    return statement_timeout(STATEMENT_TIMEOUT_S)


def margin() -> timedelta:
    """How far before the point a write may have drawn its time and still committed or
    landed after it: the longest lease a sender holds (a publication lane's or a writer's
    that sends rows of its own, both `pg_publish_lease_seconds`, or the delivery worker's)
    plus the bound on an insert sent under it."""
    from server.core import pg
    from server.settings import settings

    lease = max(settings.pg_publish_lease_seconds, settings.pg_delivery_lease_seconds)
    return timedelta(seconds=lease + pg.insert_bound_s())


async def _refusal(restored: str, point: datetime, *, live: bool, ch: Any) -> str:
    """Why the reconcile may not run, or ''."""
    from server.settings import settings

    now = datetime.now(UTC)
    if point > now:
        return f"the restore point {point.isoformat()} is later than now ({now.isoformat()})"
    if restored == "both":
        return (
            f"both stores restored: erasures and redactions made after {point.isoformat()} "
            "are in neither; issue them again from the audit export, then reconcile each "
            "store from the older of its restore points"
        )
    oldest = now - timedelta(days=settings.erasure_ledger_days)
    if point < oldest:
        return (
            f"the restore point {point.isoformat()} is older than the erasure ledger keeps "
            f"(LOOM_ERASURE_LEDGER_DAYS, back to {oldest.isoformat()}): erasures before then "
            "cannot be run again"
        )
    if live and restored == "clickhouse":
        return (
            "--allow-live with --restored clickhouse: the bulk republication holds no lease "
            "an erasure waits on, so stop every worker and wait two workers-lease terms "
            "(LOOM_SUPERVISOR_LEASE_TTL_S) instead"
        )
    if live and settings.cell:
        return (
            "--allow-live on a cell: the org stop wait does not cover this command's "
            "publishes, so stop every worker and wait two workers-lease terms "
            "(LOOM_SUPERVISOR_LEASE_TTL_S) instead"
        )
    if not live:
        from server.knowledge.app.connected_restore import offline_refusal

        if why := await offline_refusal(ch):
            return why
    from server.knowledge.app import worker_restore
    from server.knowledge.domain.restore import RestoreRefused

    # Checked before anything is held.
    try:
        await worker_restore.check("clickhouse" if restored == "clickhouse" else "postgres", ch)
    except RestoreRefused as e:
        return str(e)
    except Exception:  # noqa: BLE001 — unverified worker history refuses reconcile
        return "source worker history could not be verified"
    if restored == "postgres":
        return await _later_writes(point)
    return ""


async def _later_writes(point: datetime) -> str:
    """Why running again the erasures Postgres lost by a restore to `point` would delete a
    write committed after them, or ''. A restore holds none; the promoted node of a failover
    holds what the deployment committed on it before it stopped."""
    from server.erasure.app import replay as erasure_replay

    found = [
        f"{entry['id']} ({entry['scope_type']}, {count} rows)"
        for entry, count in await erasure_replay.later_writes(point)
    ]
    if not found:
        return ""
    return (
        "Postgres holds writes committed after an erasure it would run again completed, in "
        f"that erasure's scope: {', '.join(found)}. Running it again would delete them, "
        "which no writer asked for. A failover's promoted node took them before the "
        "deployment stopped: restore Postgres to the point from a backup instead "
        "(docs/operations/backup-and-recovery.md, after a Postgres failover)"
    )


async def _private_sources(ch: Any, *, apply: bool, restored: Restored) -> int:
    """The worker-source step and the connected-account and crawl cleanup, or their dry
    run: 0, or 1 with its failure on one line."""
    try:
        await _restore_private_sources(ch, apply=apply, restored=restored)
    except Exception as e:  # noqa: BLE001 — a failure is reported on one line, not a traceback
        from server.knowledge.app.connected_restore import failure_text

        step, after = ("cleanup", "; publication remains held") if apply else ("check", "")
        print(
            f"loom reconcile: connected-account or crawl {step} failed: {failure_text(e)}{after}",
            file=sys.stderr,
        )
        return 1
    return 0


async def _restore_private_sources(ch: Any, *, apply: bool, restored: Restored | None) -> None:
    """The worker-source step, then the connected-account cleanup, then the crawl
    cleanup. `restored` is the store a reconcile restored; None for a cleanup with no
    second store."""
    from server.knowledge.app import worker_restore
    from server.knowledge.app.connected_restore import restore_all
    from server.knowledge.app.crawl_restore import restore_all as restore_crawls

    await worker_restore.restore_all(
        restored, apply=apply, ch=ch, say=lambda line: print(f"  {line}")
    )
    await restore_all(apply=apply, ch=ch)
    await restore_crawls(apply=apply, ch=ch)


async def reconcile(
    restored: str,
    point: datetime,
    *,
    apply: bool,
    live: bool = False,
    ch: Any,
    steps: list[StepTime],
) -> int:
    """The command's body; returns its exit code. Each step it runs is added to `steps`, and
    their times print at its end."""
    why = await _refusal(restored, point, live=live, ch=ch)
    if why:
        print(f"loom reconcile: refused: {why}", file=sys.stderr)
        return 2
    try:
        if apply and restored == "postgres":
            await _forget_leases(steps)
        return await _reconcile(restored, point, apply=apply, ch=ch, steps=steps)
    finally:
        _print_times(steps)


async def _forget_leases(steps: list[StepTime]) -> None:
    """No process holds a lease across a Postgres restore (`leases.RowLease`)."""
    from server.core import leases

    with _timed(steps, "leases"):
        await leases.forget_rows_after_restore()
    print("lease rows: emptied; tokens continue above any drawn before the restore")


async def _reconcile(
    restored: str, point: datetime, *, apply: bool, ch: Any, steps: list[StepTime]
) -> int:
    from server.knowledge.app import restore_reconcile as knowledge_reconcile
    from server.memory.app import restore_reconcile

    store: Restored = "clickhouse" if restored == "clickhouse" else "postgres"
    # Revisions and redactions from `margin()` before the point: one could draw its time
    # before the point and commit after it, and running either again changes nothing
    # else. Erasures from the point alone: every step of one ran before its completion,
    # so one completed before the point is in the restored store, and running it again
    # would delete what the user wrote after it.
    after = point - margin()
    erasures, still_open, redactions = await _listed(store, point, after, steps)
    if store == "clickhouse":
        await _print_republication(after)
    if not apply:
        with _timed(steps, "source_cleanup"):
            return await _private_sources(ch, apply=False, restored=store)
    from server.code.app.index import repo_registry

    # A redaction checks the code registry (`require_registry_read`), which only a
    # server's boot reads otherwise.
    if not await repo_registry.read_registry(ch):
        print(f"loom reconcile: refused: {repo_registry.REGISTRY_UNREAD_MESSAGE}", file=sys.stderr)
        return 2
    if store == "clickhouse":
        # No rows: a head held both from `after` and as a head behind counts twice.
        with _timed(steps, "hold"):
            # Held first: nothing republished lands before the erasures it predates run.
            knowledge = await knowledge_reconcile.hold(after)
            behind = await knowledge_reconcile.hold_documents_behind(ch)
            print(
                f"  knowledge heads held for publication: {knowledge} committed since, "
                f"{behind} ClickHouse holds at an older version"
            )
            # A document's chunks live in ClickHouse alone: the restore lost those of every
            # live head held here, which `loom rechunk` rebuilds from the stored content.
            for line in _rechunk_lines(await knowledge_reconcile.held_sources()):
                print(line)
    # Connection cleanup is fail-fast: no restored document may publish with
    # retained provider authority, even when an unrelated erasure replay can retry.
    with _timed(steps, "source_cleanup"):
        if await _private_sources(ch, apply=True, restored=store):
            return 1
    if store == "postgres" and not await _copy_refusals_back(
        [*erasures, *still_open], point, steps
    ):
        return 1
    failed = await _erasures(store, point, erasures, still_open, steps)
    if store == "clickhouse":
        # After the erasures: a row republished before one ran would be deleted with it.
        with _timed(steps, "republish") as step:
            sent = await restore_reconcile.republish(after, ch)
            step.rows = sent.rows
            print(
                f"  republished: {sent.rows} memory rows; older vectors retired under "
                f"{sent.retired} heads that serve no search document"
            )
        with _timed(steps, "publish") as step:
            step.rows = await knowledge_reconcile.publish_held()
            print(f"  published: {step.rows} knowledge documents")
    with _timed(steps, "redactions") as step:
        step.rows = len(redactions)
        for entry in redactions:
            state = await _run_entry(restore_reconcile.replay_redaction(entry, store))
            print(f"  redaction {entry['memory_id']} v{entry['version']}: {state}")
            failed += state == "failed"
    from server.settings import settings

    if store == "clickhouse" and settings.cell:
        from server.erasure.store import org_deletions

        # A deleted org's rows the restore brought back: its deletion runs its ClickHouse
        # delete again at the next org_delete pass.
        with _timed(steps, "org_deletions") as step:
            reopened = await org_deletions.reopen_completed_since(point)
            step.rows = len(reopened)
            for org in reopened:
                print(f"  org deletion reopened: {org}")
    if failed:
        print(
            f"loom reconcile: {failed} erasure(s) or redaction(s) did not complete; run again",
            file=sys.stderr,
        )
        return 1
    return 0


async def _erasures(
    store: Restored,
    point: datetime,
    erasures: list[dict[str, Any]],
    still_open: list[dict[str, Any]],
    steps: list[StepTime],
) -> int:
    """The completed erasures run again, then the open ones left to the recovery worker:
    how many did not complete. An entry whose run raises is counted and the rest run:
    the republication runs whatever an erasure did."""
    from server.erasure.app import replay as erasure_replay

    failed = 0
    with _timed(steps, "erasures") as step:
        step.rows = len(erasures)
        for entry in erasures:
            status = await _run_entry(erasure_replay.replay(entry, store, point))
            print(f"  erasure {entry['id']} ({entry['scope_type']}): {status}")
            failed += status != "completed"
    with _timed(steps, "open_erasures") as step:
        step.rows = len(still_open)
        for entry in still_open:
            failed += await _run_entry(erasure_replay.requeue(entry, store, point)) == "failed"
    return failed


async def _copy_refusals_back(
    entries: list[dict[str, Any]], point: datetime, steps: list[StepTime]
) -> bool:
    """After a Postgres restore to `point`, before any erasure runs again: the refusals
    the restore undid, copied back from ClickHouse's twin for the erasures listed and
    those abandoned since the point or left pending by a replay. False, with the failure
    printed, when they are not all back; then nothing else runs."""
    from server.erasure.app import replay as erasure_replay

    with _timed(steps, "refusals") as step:
        copied = await _run_entry(erasure_replay.copy_refusals(entries, point))
        if copied == "failed":
            print("loom reconcile: refusals not copied back; run again", file=sys.stderr)
            return False
        step.rows = copied
        print(f"  refusal rows in ClickHouse's twin: {copied}, each copied where missing")
    return True


async def _listed(
    store: Restored, point: datetime, after: datetime, steps: list[StepTime]
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]]]:
    """The erasures to run again, each named with its scope, those still open and the
    redactions to run again, printed with the sources to ingest again."""
    from server.erasure.app import replay as erasure_replay
    from server.erasure.domain.scopes import shown_scope
    from server.knowledge.app import restore_reconcile as knowledge_reconcile
    from server.memory.app import restore_reconcile

    with _timed(steps, "list") as step:
        erasures = await erasure_replay.completed_since(store, point)
        still_open = await erasure_replay.still_open(store)
        redactions = await restore_reconcile.redactions_lost_by(store, after)
        # A dataset's rows live in ClickHouse alone too, and only an ingest builds them.
        lost: list[dict[str, Any]] = []
        if store == "clickhouse":
            lost = await knowledge_reconcile.dataset_sources_lost(after)
        step.rows = len(erasures) + len(still_open) + len(redactions) + len(lost)
    print(f"restored: {store}, point {point.isoformat()}, counting from {after.isoformat()}")
    print(f"  erasures completed since, to run again: {len(erasures)}")
    for e in erasures:
        scope = shown_scope(e["scope_type"], e["scope_value"])
        print(f"    erasure {e['id']}: org {e['org']}, {e['scope_type']} {scope}")
    print(
        f"  erasures still open: {len(still_open)}, left to the recovery worker unless "
        "the restored ledger shows them ended"
    )
    print(f"  redactions to run again: {len(redactions)}")
    for s in lost:
        print(
            f"  to ingest again (its datasets may miss rows): org {s['org']}, "
            f"namespace {s['namespace']}, source_uri {s['source_uri']}"
        )
    return erasures, still_open, redactions


async def _print_republication(after: datetime) -> None:
    """What the republication reads: the journal's window, and every head when the
    journal may lack part of it."""
    from server.memory.app import restore_reconcile
    from server.memory.store import restore_backlog

    start = restore_backlog.window_start(after)
    print(
        f"  memory republication: the journal's rows committed after {start.isoformat()} "
        f"and those delivered late after {after.isoformat()}"
    )
    if not await restore_reconcile.covers(after):
        print(
            "  the journal may lack rows committed after that (older than its horizon): "
            "every head is republished too, and its search document re-embedded where "
            "ClickHouse holds another text"
        )


@dataclass(slots=True)
class StepTime:
    """One step of a reconcile, as `--json` prints it: its start and end in UTC, its
    seconds, and the rows it handled where it counts them."""

    step: str
    started: str
    ended: str = ""
    seconds: float = 0.0
    rows: int | None = None


@contextlib.contextmanager
def _timed(steps: list[StepTime], name: str) -> Iterator[StepTime]:
    """Adds step `name` to `steps` once the block ends; the block sets its `rows` where it
    counts them. A block that raises is not added."""
    step = StepTime(step=name, started=_utc_now())
    start = time.monotonic()
    yield step
    step.ended = _utc_now()
    step.seconds = round(time.monotonic() - start, 3)
    steps.append(step)


def _utc_now() -> str:
    # One width for every time: isoformat() drops the fraction when it is zero.
    return datetime.now(UTC).isoformat(timespec="milliseconds")


def _print_times(steps: list[StepTime]) -> None:
    if not steps:
        return
    print("step times:")
    for step in steps:
        rows = "" if step.rows is None else f", rows: {step.rows}"
        print(f"  {step.step}: {step.seconds:.3f} s{rows}")


# Up to this many sources of one namespace are named one by one; past it, the namespace.
_RECHUNK_SOURCES = 20


def _rechunk_lines(held: list[dict[str, Any]]) -> list[str]:
    """The `loom rechunk` to run, once the deployment is up, for each held source: by
    `--source-uri`, or for a namespace with many, the namespace (which re-embeds every
    live document in it)."""
    by_ns: dict[tuple[str, str], list[str]] = {}
    for h in held:
        by_ns.setdefault((h["org"], h["namespace"]), []).append(h["source_uri"])
    lines = []
    for (org, ns), uris in by_ns.items():
        base = f"loom rechunk --org {shlex.quote(org)} --namespace {shlex.quote(ns)}"
        if len(uris) <= _RECHUNK_SOURCES:
            lines += [f"  to re-chunk: {base} --source-uri {shlex.quote(u)} --apply" for u in uris]
        else:
            lines.append(
                f"  to re-chunk: {base} --apply  ({len(uris)} sources; re-embeds every live "
                "document of the namespace)"
            )
    return lines


async def _run_entry(run: Any) -> Any:
    """`run`'s result, or "failed" with the error printed."""
    try:
        out = await run
    except Exception as e:  # noqa: BLE001 — one entry's failure must not strand the held rest
        from server.core.error_summary import error_with_code

        print(f"  failed: {error_with_code(e)}", file=sys.stderr)
        return "failed"
    return out


def _reconcile_org_free(args: argparse.Namespace) -> OrgFree:
    """What this run does to the cell's stores: its read-only mode reads."""
    if args.dry_run:
        return reads("lists what a reconcile would write")
    return writes("reconciles a restore of the cell's own stores")
