"""`loom deliveries release`: in Postgres mode, make parked memory deliveries due again
once what refused them is fixed, each with its attempts at 0, so the publication lanes
send them again (docs/operations/postgres.md, "What the boot checks")."""

from __future__ import annotations

import argparse
import sys
from typing import Any

from server.cli._apply import add_apply_flags
from server.cli._ch import run_connected, writes


def _cmd_release(args: argparse.Namespace) -> int:
    from server.core import pg

    if not pg.enabled():
        print("loom deliveries: needs LOOM_STORAGE_AUTHORITY=postgres", file=sys.stderr)
        return 2
    if args.namespace and not args.org:
        print("loom deliveries: --namespace needs --org", file=sys.stderr)
        return 2

    async def _go(_ch: Any) -> int:
        from server.memory.store import pg_memory

        if args.dry_run:
            n = await pg_memory.parked_to_release(args.org, args.namespace)
            print(f"  {n} parked deliveries would be made due again")
        else:
            n = await pg_memory.release_parked(args.org, args.namespace)
            print(f"  ✓ {n} parked deliveries made due again")
        return 0

    return run_connected(
        _go,
        orgs=[args.org] if args.org else None,
        org_free=None if args.org else writes("releases the parked deliveries of every org"),
    )


def register_deliveries_cli(sub: Any) -> None:
    p = sub.add_parser("deliveries", help="Memory deliveries in Postgres mode.")
    dsub = p.add_subparsers(dest="deliveries_cmd", required=True)
    r = dsub.add_parser(
        "release",
        help="Make parked deliveries due again with their attempts at 0, once what refused "
        "them is fixed. Leaves out those whose payload was cleared. Dry run by default.",
    )
    r.add_argument("--org", help="only this org's")
    r.add_argument("--namespace", help="only this namespace's (with --org)")
    add_apply_flags(r, writes="make them due again")
    r.set_defaults(func=_cmd_release)
