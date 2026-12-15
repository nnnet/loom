"""`loom signing-key`: the token keyring in loom.signing_keys."""

from __future__ import annotations

import argparse
import sys
from typing import Any

from server.cli._ch import OrgFree, reads, revokes, run_connected, writes
from server.core.errors import BackendUnavailableError

# What `record-root` and `loom secrets reseal` add while the upgrade's copy of the keyring
# is pending: the publish hook of that upgrade runs them before any process of the new build
# has booted.
PUBLISH_LATER = (
    "the upgrade that makes this copy publishes nothing: keep LOOM_JWT_SECRET as it is "
    "(on Helm, mustMatchChange.publish too) and publish a root change with a later "
    "upgrade, once this build serves"
)


def _cmd_signing_key(args: argparse.Namespace) -> int:
    from server.auth import keyring
    from server.core import pg_copy
    from server.settings import settings

    if args.signing_cmd in ("rotate", "record-root") and settings.jwt_secret_is_dev_default():
        # The servers would not unseal it: every token of the key would be refused.
        print(
            "✗ LOOM_JWT_SECRET here is the dev default; run with the servers' root secret",
            file=sys.stderr,
        )
        return 1

    async def _go(ch: Any) -> int:
        try:
            await keyring.require_copied()
            return await _signing_key_cmd(args, keyring, ch)
        except pg_copy.CopyPending as e:
            # record-root runs in the publish hook of the upgrade that copies.
            later = f"; {PUBLISH_LATER}" if args.signing_cmd == "record-root" else ""
            print(f"✗ {e}{later}", file=sys.stderr)
            return 1
        except (ValueError, BackendUnavailableError) as e:
            print(f"✗ {e}", file=sys.stderr)
            return 1

    return run_connected(_go, org_free=_org_free(args.signing_cmd))


def _org_free(signing_cmd: str) -> OrgFree:
    """What each subcommand does to the cell's stores: `retire` revokes, so the cell check
    lets it through a Postgres outage, though its own write then fails, as Postgres holds
    the keyring; `rotate` and `record-root` seal a key under this CLI's root secret."""
    if signing_cmd == "list":
        return reads("lists the cell's signing keys")
    if signing_cmd == "retire":
        return revokes("retires a signing key: no org's rows")
    return writes("seals a signing key of the cell")


async def _signing_key_cmd(args: argparse.Namespace, keyring: Any, ch: Any) -> int:
    if args.signing_cmd == "rotate":
        if problem := await keyring.too_soon(args.activate_in, ch=ch):
            print(f"✗ {problem}", file=sys.stderr)
            return 1
        key = await keyring.rotate(args.algorithm, activate_in_s=args.activate_in, ch=ch)
        print(f"{key.kid} ({key.algorithm}) signs from {key.activate_at:%Y-%m-%d %H:%M:%S}Z")
    elif args.signing_cmd == "retire":
        if not await keyring.retire(args.kid, ch=ch):
            print(f"no signing key {args.kid!r}", file=sys.stderr)
            return 1
        print(f"{args.kid} retired: its tokens stop verifying within a refresh interval")
    elif args.signing_cmd == "record-root":
        await keyring.record_root(ch=ch, force=True)
        print("recorded this LOOM_JWT_SECRET as the deployment's root secret")
    else:
        rows = await keyring.listing(ch=ch)
        root = next((r for r in rows if r["kid"] == keyring.ROOT_KID), None)
        print("kid  algorithm  activate_at  retired_at")
        retired = (root or {}).get("retired_at") or "-"
        signs = keyring.root_algorithm() or "seals only"
        print(f"{keyring.ROOT_KID}  {signs}  (LOOM_JWT_SECRET)  {retired}")
        for r in rows:
            if r is not root:
                print(f"{r['kid']}  {r['algorithm']}  {r['activate_at']}  {r['retired_at'] or '-'}")
    return 0


def register_signing_key_cli(sub: Any) -> None:
    p_sk = sub.add_parser(
        "signing-key",
        help="The token signing keys beside LOOM_JWT_SECRET, kept in ClickHouse (in "
        "Postgres under the Postgres authority).",
    )
    sk = p_sk.add_subparsers(dest="signing_cmd", required=True)
    p_rot = sk.add_parser("rotate", help="Add a key; it signs once every process has loaded it.")
    p_rot.add_argument("--algorithm", choices=("HS256", "RS256"), default="HS256")
    p_rot.add_argument(
        "--activate-in",
        type=float,
        default=300.0,
        help="seconds until it signs; at least twice the servers' "
        "LOOM_JWT_KEYRING_REFRESH_SECONDS (default 300)",
    )
    p_ret = sk.add_parser("retire", help="Stop a key (or 'default') verifying tokens.")
    p_ret.add_argument("kid")
    sk.add_parser(
        "record-root",
        help="Record this LOOM_JWT_SECRET as the deployment's root secret, after "
        "replacing it on purpose (keys sealed under the old one stay unusable).",
    )
    sk.add_parser("list", help="List the keys.")
    p_sk.set_defaults(func=_cmd_signing_key)
