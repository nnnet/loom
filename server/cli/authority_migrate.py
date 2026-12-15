"""`loom authority migrate`: move a deployment's memory authority from ClickHouse to
Postgres (docs/architecture/authority-migration.md). This build runs the pre-copy, the
status and the abort; `server/cli/authority_mover.py` holds the work."""

from __future__ import annotations

import argparse
import math
import os
import sys
from collections.abc import Awaitable
from typing import Any

from server.cli._ch import reads, run_connected, writes

NEXT_PASSWORD_ENV = "LOOM_MIGRATE_NEXT_CH_PASSWORD"


def add_parser(sub: Any) -> None:
    authority = sub.add_parser("authority", help="The deployment's memory authority.")
    asub = authority.add_subparsers(dest="authority_cmd", required=True)
    p = asub.add_parser(
        "migrate",
        help="Move the memory authority from ClickHouse to Postgres. Run it under a "
        "ClickHouse user of its own, with the deployment's LOOM_PG_DSN; every replica runs "
        "this build with that LOOM_PG_DSN before the first --precopy.",
    )
    mode = p.add_mutually_exclusive_group(required=True)
    mode.add_argument(
        "--precopy",
        action="store_true",
        help="copy every scope, and every org's refusals, changed since its last copy into "
        "Postgres and verify it; online and repeatable; it writes only its marker and pass "
        "event to ClickHouse",
    )
    mode.add_argument(
        "--abort",
        action="store_true",
        help="undo the pre-copy, and --apply's freeze and fence before the switch: empty "
        "its Postgres copy, delete its ClickHouse marker, give Loom's ClickHouse user back "
        "the hosts it could connect from, record clickhouse again; repeatable after a stop",
    )
    mode.add_argument(
        "--status",
        action="store_true",
        help="print the scopes and orgs' refusals changed since their last copy and the "
        "window they predict",
    )
    p.add_argument(
        "--threads",
        type=int,
        default=4,
        help="ClickHouse max_threads for the pass's reads (default 4)",
    )
    p.add_argument(
        "--fingerprint-timeout",
        type=float,
        default=3600.0,
        help="the deadline in seconds of each fingerprint read, which covers one whole "
        "partition of a table (default 3600); the copy's reads keep LOOM_CH_TIMEOUT_READ_S",
    )
    p.add_argument(
        "--loom-user",
        help="the ClickHouse user the deployment writes as, which --apply fences "
        "(required with --precopy)",
    )
    p.add_argument(
        "--next-user",
        help="the ClickHouse user the deployment starts on after the switch, with its "
        f"password in {NEXT_PASSWORD_ENV} (required with --precopy)",
    )
    p.add_argument(
        "--pg-capacity-gb",
        type=float,
        help="the free space of the Postgres primary, in GB (required with --precopy)",
    )
    p.set_defaults(func=_cmd_migrate)


def _cmd_migrate(args: argparse.Namespace) -> int:
    from server.cli import authority_mover as mover

    if args.threads < 1:
        print("--threads must be at least 1", file=sys.stderr)
        return 2
    if not 0 < args.fingerprint_timeout < math.inf:
        print("--fingerprint-timeout must be a number of seconds more than 0", file=sys.stderr)
        return 2
    if args.pg_capacity_gb is not None and not 0 < args.pg_capacity_gb < math.inf:
        print("--pg-capacity-gb must be a number of GB more than 0", file=sys.stderr)
        return 2
    try:
        if args.status:
            return run_connected(
                lambda ch: _closing_pg(_status(ch, args)),
                org_free=reads("fingerprints every scope"),
            )
        if args.abort:
            return run_connected(
                lambda ch: _closing_pg(_abort(ch)),
                org_free=writes("empties the pre-copy of every org's memory"),
                migrating=True,
            )
        missing = [
            flag
            for flag, value in (
                ("--loom-user", args.loom_user),
                ("--next-user", args.next_user),
                ("--pg-capacity-gb", args.pg_capacity_gb),
            )
            if value is None
        ]
        if missing:
            print(f"--precopy needs {', '.join(missing)}", file=sys.stderr)
            return 2
        return run_connected(
            lambda ch: _closing_pg(_precopy(ch, args)),
            org_free=writes("copies every org's memory into Postgres"),
        )
    except mover.Refused as e:
        print(f"refused: {e}", file=sys.stderr)
        return 1


async def _closing_pg(work: Awaitable[int]) -> int:
    """`work`, then the Postgres pool it opened closed: under the ClickHouse authority a
    command's shutdown certifies that it holds no Postgres connection."""
    from server.core import pg

    try:
        return await work
    finally:
        await pg.close_pool()


async def _precopy(ch: Any, args: argparse.Namespace) -> int:
    from server.cli import authority_mover as mover

    mover.check_settings()
    ch_authority = await mover.ch_record(ch)
    await mover.check_no_ttl(ch)
    await mover.check_fenceable(ch, args.loom_user)
    await mover.check_next_user(
        ch, args.loom_user, args.next_user, os.environ.get(NEXT_PASSWORD_ENV, "")
    )
    await mover.check_live_builds(ch)
    estimate = await mover.check_capacity(ch, args.pg_capacity_gb)
    # From the first look at the copy to the pass's last write to it: an `--abort` beside it
    # could empty a copy this pass then marks.
    async with mover.pass_lock():
        marked = await mover.one_marker(ch)
        copy = await mover.bind_postgres(ch_authority, marked)
        if marked is None:
            # Before the copy holds any memory: erasures, redactions and org deletions reach
            # it from now on.
            await mover.mark(ch, copy)
            # Read again: another first pass, on another Postgres, may have marked too.
            again = await mover.one_marker(ch)
            if again != copy:
                raise mover.Refused(
                    f"ClickHouse marks {again.copy_id if again else 'no pre-copy'}, not the "
                    f"pre-copy {copy.copy_id} this pass bound"
                )
        report = await mover.precopy(ch, copy, args.threads, args.fingerprint_timeout)
    await mover.record_pass(ch, report)
    changed = ", ".join(f"{t} {n}" for t, n in report.changed.items())
    print(
        f"pre-copy: {report.scopes} scopes and {report.orgs} orgs' refusals copied and "
        f"verified ({changed} changed, {report.deferred} scopes or orgs' refusals left for "
        f"the next pass while their server could hold deleted rows), {report.rows} rows "
        f"sent in {report.seconds:.1f} s ({report.rate:.0f} rows/s copied), {report.added} "
        f"refusals new to Postgres; estimated size {estimate / 1e9:.2f} GB"
    )
    skipped = ", ".join(f"{t} {n}" for t, n in report.skipped.items() if n) or "none"
    print(
        f"not copied: {report.left_out} deleted document heads an erasure reached; rows "
        f"Postgres cannot store: {skipped}; orgs whose name Postgres cannot store, whose "
        f"refusals are skipped: {report.unstorable_orgs}"
    )
    print(
        f"copied with '-': {report.replaced} refusals read with text Postgres cannot store "
        "in a column no match reads, that column stored as '-' where new"
    )
    return 0


async def _abort(ch: Any) -> int:
    from server.cli import authority_mover as mover

    mover.check_postgres_settings()
    ch_authority = await mover.ch_record(ch, migrating=True)
    async with mover.pass_lock():
        undone = await mover.abort(ch, ch_authority)
    if undone is None:
        print("abort: no pre-copy to undo: this Postgres holds none and ClickHouse marks none")
        return 0
    print(
        f"abort: the pre-copy {undone.copy_id} undone: this Postgres holds none of it, and "
        "ClickHouse marks it no more"
    )
    if undone.lifted is not None:
        print(f"abort: {undone.lifted} may connect from the hosts it could before the fence")
    if undone.thawed_at is not None:
        print(f"abort: ClickHouse records clickhouse again, at epoch {undone.thawed_at}")
    return 0


async def _status(ch: Any, args: argparse.Namespace) -> int:
    from server.cli import authority_mover as mover

    mover.check_settings()
    ch_authority = await mover.ch_record(ch)
    state = await mover.status(
        ch, args.threads, str(ch_authority["deployment_id"]), args.fingerprint_timeout
    )
    for table, n in state.changed.items():
        unit = "orgs" if mover.FINGERPRINTED[table].org_unit else "scopes"
        print(f"{table}: {n} {unit} changed since their last copy")
    print(f"rows in the changed scopes and orgs: {state.rows}")
    if state.unstorable:
        print(f"scopes Postgres cannot store, which a pass refuses: {state.unstorable!r}")
    if state.unstorable_orgs:
        print(f"orgs Postgres cannot store, whose refusals a pass skips: {state.unstorable_orgs!r}")
    print(f"fingerprint pass: {state.fingerprint_seconds:.1f} s")
    if state.predicted_seconds is None:
        print("predicted window: unknown until a pre-copy pass has copied rows")
    else:
        print(
            f"last pass copied {state.last_rate:.0f} rows/s; predicted window: "
            f"{state.predicted_seconds:.0f} s"
        )
    return 0
