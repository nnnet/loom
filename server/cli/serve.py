"""`loom serve` (boot the control plane under uvicorn), `loom lite` (the same on
embedded chDB) and `loom migrate` (apply schema migrations through
`server.core.schema.migrate`, under the provider fence).
"""

from __future__ import annotations

import argparse
import os
from collections.abc import Callable
from typing import Any


def _cmd_serve(args: argparse.Namespace) -> int:
    import sys

    import uvicorn

    from server.core import tls
    from server.core.paths import REPO_ROOT
    from server.settings import settings

    try:
        tls_options = tls.uvicorn_options()
    except tls.TLSRefused as e:
        print(f"loom serve: {e}", file=sys.stderr)
        return 2
    # Every process outside the compose deployment carries a
    # label; `loom serve` names itself when the operator did not.
    os.environ.setdefault("LOOM_INSTANCE_LABEL", f"cli:serve:{args.port}")
    # The startup checks read the address actually bound, --host included
    # (the env var reaches a --reload child).
    host = args.host or settings.bind_host
    os.environ["LOOM_BIND_HOST"] = host
    settings.bind_host = host
    uvicorn.run(
        "server.main:app",
        host=host,
        port=args.port,
        # the stdlib loop: uvloop forks the whole process for each git spawn
        loop=os.environ.get("LOOM_UVICORN_LOOP") or "asyncio",
        proxy_headers=True,
        forwarded_allow_ips=settings.trusted_proxies,
        log_level=args.log_level,
        reload=args.reload,
        # only this package: a checkout can hold worktrees under .claude/worktrees/
        reload_dirs=[str(REPO_ROOT / "server")] if args.reload else None,
        **tls_options,
    )
    return 0


def _cmd_lite(args: argparse.Namespace) -> int:
    import sys

    from server.cli import lite

    if args.restore_cleanup:
        return lite.restore_cleanup(args)
    if args.apply:
        print("loom lite: --apply goes with --restore-cleanup", file=sys.stderr)
        return 2
    return lite.run(args)


# `loom migrate` mirrors server/core/schema/migrate.py's flags explicitly:
# an argparse.REMAINDER positional after a subparser rejects a leading
# `--status`, so the help advertised flags the command could not take.
_MIGRATE_STORE_TRUE: tuple[tuple[str, str], ...] = (
    ("status", "Show applied/pending; do not change anything"),
    ("dry-run", "List what would apply; do not change anything"),
    ("strict", "With --dry-run/--status: exit 1 on a ledger-only file or checksum drift"),
)


def _add_migrate_flags(p_migrate: argparse.ArgumentParser) -> None:
    for flag, help_text in _MIGRATE_STORE_TRUE:
        p_migrate.add_argument(f"--{flag}", action="store_true", help=help_text)
    p_migrate.add_argument(
        "--target", type=int, default=None, help="Apply migrations through NNN only"
    )
    p_migrate.add_argument(
        "--migrations-dir", default=None, help="Directory containing NNN_*.sql files"
    )
    p_migrate.add_argument(
        "--discard-failed-model-change",
        action="store_true",
        help="Apply the files beside a model change that failed before publication, "
        "then discard it",
    )


def _migrate_argv(args: argparse.Namespace) -> list[str]:
    """The argv `loom migrate` hands `server.core.schema.migrate.main` — only what the
    user passed, so the runner's own defaults stay authoritative."""
    argv = [f"--{flag}" for flag, _ in _MIGRATE_STORE_TRUE if getattr(args, flag.replace("-", "_"))]
    if args.target is not None:
        argv += ["--target", str(args.target)]
    if args.migrations_dir:
        argv += ["--migrations-dir", args.migrations_dir]
    return argv


def _cmd_migrate(args: argparse.Namespace) -> int:
    """Pending files apply under the provider fence (`run_fenced_migrations`); under
    Postgres, Postgres's pending files apply first (`run_postgres_migrations`), after the
    ClickHouse preflight, and the boot's copies of moved tables run last
    (`run_table_copies`)."""

    from server.cli._ch import run_fenced_migrations, run_postgres_migrations, run_table_copies
    from server.core import pg
    from server.core.schema.migrate import main as migrate_main
    from server.settings import settings

    if args.discard_failed_model_change and (
        args.status or args.dry_run or args.target is not None or args.migrations_dir
    ):
        import sys

        # A preview changes nothing, and the discard follows every file of this build.
        print(
            "  ✗ --discard-failed-model-change applies every pending file, then discards: "
            "it goes without --status, --dry-run, --target and --migrations-dir",
            file=sys.stderr,
        )
        return 2
    fenced: list[bool] = []

    def fence(apply: Callable[[], int]) -> int:
        fenced.append(True)
        return run_fenced_migrations(
            apply,
            wait_s=settings.boot_migrate_lease_wait_s,
            discard_failed=args.discard_failed_model_change,
        )

    rc = migrate_main(
        _migrate_argv(args),
        fence=fence,
        prepare=run_postgres_migrations if pg.enabled() else None,
    )
    if rc == 0 and args.discard_failed_model_change and not fenced:
        # No file was pending: the flag still discards (a rerun after a cut-short discard).
        rc = fence(lambda: 0)
    if rc == 0 and pg.enabled() and not (args.status or args.dry_run or args.target is not None):
        # What the next boot would copy, copied now, with no startup probe to outlast.
        rc = run_table_copies()
    return rc


def _add_serve_and_migrate_parsers(sub: Any) -> None:
    """The `serve`, `lite` and `migrate` subcommands."""
    p_serve = sub.add_parser("serve", help="Boot the control plane (uvicorn).")
    p_serve.add_argument(
        "--host", default=None, help="Address to bind (default: LOOM_BIND_HOST, 127.0.0.1)"
    )
    p_serve.add_argument(
        "--port",
        type=int,
        default=int(os.environ.get("LOOM_BIND_PORT", "7777")),
        help="Port to bind (default: LOOM_BIND_PORT, 7777)",
    )
    p_serve.add_argument("--log-level", default="info", help="uvicorn's log level")
    p_serve.add_argument(
        "--reload",
        action="store_true",
        help="Auto-reload on code changes (dev only).",
    )
    p_serve.set_defaults(func=_cmd_serve)

    p_lite = sub.add_parser(
        "lite",
        help="Run Loom Lite: the server on embedded chDB, for one user on this machine.",
    )
    p_lite.add_argument(
        "--port", type=int, default=7777, help="Loopback port to serve on (default: 7777)"
    )
    p_lite.add_argument(
        "--path", default=None, help="Data directory (default: LOOM_CHDB_PATH, ~/.loom/lite)"
    )
    p_lite.add_argument(
        "--open", action="store_true", help="Open the dashboard in a browser once it is up"
    )
    p_lite.add_argument(
        "--restore-cleanup",
        action="store_true",
        help="With Lite stopped, after restoring its data directory from a backup: apply "
        "this release's migrations, then run `loom restore-cleanup` on it under Lite's "
        "settings and key. The cleanup is a dry run unless --apply, and the migrations "
        "apply either way; serves nothing",
    )
    p_lite.add_argument(
        "--apply", action="store_true", help="With --restore-cleanup: apply the cleanup"
    )
    p_lite.set_defaults(func=_cmd_lite)

    p_migrate = sub.add_parser(
        "migrate",
        help="Apply schema migrations against the configured CH.",
    )
    _add_migrate_flags(p_migrate)
    p_migrate.set_defaults(func=_cmd_migrate)
