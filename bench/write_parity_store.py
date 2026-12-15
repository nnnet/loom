"""The store the write-parity rig measures on, kept as a ClickHouse data folder.

One org, one namespace, `--keys` keys with `--versions-per-key` versions each (250,000
keys of ten versions by default: 2.5 million rows of `loom.memory_versions`) and one
embedding row a key, generated inside ClickHouse by `bench/scale_load.py`. The builder
starts a ClickHouse of its own on an empty folder, boots this checkout's server once so
the folder holds this checkout's schema, loads the rows, waits until no merge runs and
no mutation is unfinished, and stops ClickHouse. The folder that remains is the
snapshot: a round of `bench/write_parity.py` copies it and starts a new container on
the copy, so every round begins on the same parts. Free: fake providers, no model call.

For the Postgres storage authority the builder is given a Postgres container of the
run (`Postgres`): the server boots on it as that authority, `scale_load.py` copies the
rows into its heads and revisions, and the database is kept as a template that each
round's database is created from.

    PYTHONPATH=$PWD .venv/bin/python bench/write_parity_store.py --out /tmp/write-parity-store \\
        [--keys 250000] [--versions-per-key 10]
"""

from __future__ import annotations

import argparse
import contextlib
import os
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from typing import Any

import httpx

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:  # run as a file: this checkout's modules
    sys.path.insert(0, str(ROOT))

from bench import scale_load  # noqa: E402
from scripts.gates import mixed_version as gate  # noqa: E402

KEYS = 250_000
VERSIONS = 10
# Keys an insert generates: one batch holds its keys' vectors in ClickHouse's memory.
LOAD_BATCH = 50_000
# How long ClickHouse may take to start on a data folder, and to finish its merges.
START_S = 180.0
SETTLE_S = 3600.0
AUTHORITIES = ("clickhouse", "postgres")
PG_IMAGE = os.environ.get("LOOM_PG_IMAGE", "postgres:16")
PG_PASSWORD = "loomdev"
# A database of the image that the run never drops: statements on databases go here.
PG_ADMIN_DATABASE = "postgres"
# The image's empty database, the template of a store not yet built.
PG_EMPTY = "template0"


def docker_reachable() -> bool:
    if not shutil.which("docker"):
        return False
    return subprocess.run(["docker", "version"], capture_output=True).returncode == 0


def container_name() -> str:
    """`LOOM_CH_CONTAINER`, or a name of this process: the one container a run starts."""
    return os.environ.get("LOOM_CH_CONTAINER") or f"loom-write-parity-{os.getpid()}"


class Clickhouse:
    """One ClickHouse container named exactly `name`, its data in the host folder
    `data`. It runs as the calling user, so the folder can be copied and removed."""

    def __init__(self, name: str, data: Path) -> None:
        self.name, self.data, self.port = name, data, gate._free_port()
        # Set once `docker run` made the container: only then is it this run's to remove.
        self.created = False

    def start(self) -> None:
        cmd = gate.clickhouse_run_args(self.name, self.port)
        # --rm: the daemon removes a container it created and could not start.
        cmd += ["--rm", "--user", f"{os.getuid()}:{os.getgid()}"]
        cmd += ["-v", f"{self.data}:/var/lib/clickhouse"]
        subprocess.run([*cmd, gate.CH_IMAGE], check=True, capture_output=True)
        self.created = True
        deadline = time.monotonic() + START_S
        while time.monotonic() < deadline:
            with contextlib.suppress(httpx.HTTPError):
                if httpx.get(f"http://127.0.0.1:{self.port}/ping", timeout=2).status_code == 200:
                    return
            time.sleep(1)
        raise RuntimeError(f"ClickHouse did not start on {self.data}")

    def client(self) -> Any:
        return scale_load.ch_client({"LOOM_CH_HOST": "127.0.0.1", "LOOM_CH_PORT": str(self.port)})

    def stop(self) -> None:
        """A clean shutdown, so the folder holds every part, then the container's removal."""
        if self.created:
            subprocess.run(["docker", "stop", "-t", "120", self.name], capture_output=True)
        self.remove()

    def remove(self) -> None:
        if self.created:
            subprocess.run(["docker", "rm", "-f", "-v", self.name], capture_output=True)
            self.created = False


def postgres_name() -> str:
    """`LOOM_PG_CONTAINER`, or a name of this process: the one Postgres a run starts."""
    return os.environ.get("LOOM_PG_CONTAINER") or f"loom-write-parity-pg-{os.getpid()}"


class Postgres:
    """One Postgres container named exactly `name`, for the Postgres storage authority.
    The server's database is `loom`; `keep` saves it as a template and `restore`
    replaces it by a copy of one, so every round begins on the same rows."""

    def __init__(self, name: str) -> None:
        self.name, self.port = name, gate._free_port()
        self.dsn = f"postgres://loom:{PG_PASSWORD}@127.0.0.1:{self.port}/loom"
        # Set once `docker run` made the container: only then is it this run's to remove.
        self.created = False

    def start(self) -> None:
        # --rm: the daemon removes a container it created and could not start.
        cmd = ["docker", "run", "-d", "--rm", "--name", self.name]
        cmd += ["-p", f"127.0.0.1:{self.port}:5432", "-e", "POSTGRES_USER=loom"]
        cmd += ["-e", f"POSTGRES_PASSWORD={PG_PASSWORD}", "-e", "POSTGRES_DB=loom"]
        subprocess.run([*cmd, PG_IMAGE], check=True, capture_output=True)
        self.created = True
        deadline = time.monotonic() + START_S
        # The image's init runs a socket-only server first; TCP answers once it is done.
        ready = ["docker", "exec", self.name, "pg_isready", "-U", "loom", "-d", "loom"]
        while time.monotonic() < deadline:
            if subprocess.run([*ready, "-h", "127.0.0.1"], capture_output=True).returncode == 0:
                return
            time.sleep(1)
        raise RuntimeError(f"Postgres did not start in {self.name}")

    def _run(self, statement: str) -> None:
        cmd = ["docker", "exec", self.name, "psql", "-U", "loom", "-d", PG_ADMIN_DATABASE]
        subprocess.run(
            [*cmd, "-v", "ON_ERROR_STOP=1", "-qc", statement], check=True, capture_output=True
        )

    def keep(self, template: str) -> None:
        """Save the database as `template`; no session may be open on it."""
        self._run(f'CREATE DATABASE "{template}" TEMPLATE loom')

    def restore(self, template: str = PG_EMPTY) -> None:
        """Replace the database by a copy of `template`, or by an empty one."""
        self._run("DROP DATABASE IF EXISTS loom WITH (FORCE)")
        self._run(f'CREATE DATABASE loom TEMPLATE "{template}"')

    def remove(self) -> None:
        if self.created:
            # -v: the image keeps its data in an anonymous volume, which holds the
            # store and outlives a container removed without it.
            subprocess.run(["docker", "rm", "-f", "-v", self.name], capture_output=True)
            self.created = False


class BuildServer(gate.Server):
    """One build from source on the rig's ClickHouse: the fake providers, the store's
    embedding model, no auth and no background worker. With `pg_dsn` set it runs the
    Postgres storage authority on that database. `server_env` holds the settings the
    run passes to both builds; they are applied last."""

    pg_dsn = ""
    server_env: tuple[tuple[str, str], ...] = ()

    def env(self) -> dict[str, str]:
        env = super().env()
        for name in ("LOOM_CONFLICT_THRESHOLD", "LOOM_CH_ANALYSIS_PROBE_INTERVAL_S"):
            del env[name]
        env.update(
            LOOM_AUTH_REQUIRED="false",
            LOOM_OAUTH_ENABLED="false",
            LOOM_EMBEDDING_MODEL=scale_load.EMBED_MODEL,
            LOOM_INSTANCE_LABEL=f"bench:write-parity-{self.name}",
        )
        if self.pg_dsn:
            env.update(LOOM_STORAGE_AUTHORITY="postgres", LOOM_PG_DSN=self.pg_dsn)
            # The run's Postgres has no standby: both builds commit to its disk alone.
            # A write that outlasts its publication lease answers 503 and fails its
            # round: the rig measures the latency, so the lease is long for both builds.
            env.update(LOOM_PG_DURABILITY="local", LOOM_PG_PUBLISH_LEASE_SECONDS="30")
        env.update(self.server_env)
        return env


def settle(ch: Any) -> None:
    """Wait until `system.merges` is empty and no mutation is unfinished."""
    deadline = time.monotonic() + SETTLE_S
    busy = (
        "SELECT (SELECT count() FROM system.merges) "
        "+ (SELECT count() FROM system.mutations WHERE NOT is_done)"
    )
    while int(ch.query(busy).result_rows[0][0]):
        if time.monotonic() > deadline:
            raise SystemExit(f"merges or mutations still run after {SETTLE_S:.0f} s")
        time.sleep(2)


def build(
    snapshot: Path,
    *,
    name: str,
    tree: Path,
    logs: Path,
    keys: int = KEYS,
    versions: int = VERSIONS,
    postgres: Postgres | None = None,
    template: str = "",
) -> None:
    """Fill the empty folder `snapshot` with a ClickHouse data folder on `tree`'s
    schema that holds `keys` keys of `versions` versions each. With `postgres`, the
    store is one of the Postgres authority: its heads and revisions are copied into
    that Postgres, whose database is then kept as `template`."""
    snapshot.mkdir(parents=True)
    ch = Clickhouse(name, snapshot)
    try:
        ch.start()  # inside the block: a start that times out has run the container
        server = BuildServer("schema", tree, ch.port, logs)
        if postgres is not None:
            postgres.restore()
            server.pg_dsn = postgres.dsn
        try:
            server.start()  # an empty database replays the tree's migrations at boot
        finally:
            server.stop()
        client = ch.client()
        load = argparse.Namespace(shape="single", rows=keys, offset=0, tenants=1, orgs=1)
        load.months, load.agents, load.users, load.versions = 12, 1, 0, versions
        load.batch, load.min_free_gb = LOAD_BATCH, 15.0
        scale_load.load_ch(load, client)
        if postgres is not None:
            scale_load.load_pg(load, client, postgres.dsn)
        settle(client)
        client.close()
    finally:
        ch.stop()
    if postgres is not None:
        postgres.keep(template)


def restore(snapshot: Path, data: Path) -> None:
    """Replace the folder `data` by a copy of `snapshot`."""
    shutil.rmtree(data, ignore_errors=True)
    shutil.copytree(snapshot, data, symlinks=True)


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    p.add_argument("--out", required=True, help="the snapshot folder; it must not exist")
    p.add_argument("--keys", type=int, default=KEYS)
    p.add_argument("--versions-per-key", type=int, default=VERSIONS)
    args = p.parse_args(argv)
    if not docker_reachable():
        print("the store builder cannot run: docker is not reachable")
        return 2
    # The folder alone: a Postgres template lives in the container of the run that
    # made it, so `bench/write_parity.py` builds the store of that authority itself.
    logs = Path(tempfile.mkdtemp(prefix="loom-write-parity-store-"))
    try:
        build(
            Path(args.out).resolve(),
            name=container_name(),
            tree=ROOT,
            logs=logs,
            keys=args.keys,
            versions=args.versions_per_key,
        )
    finally:
        shutil.rmtree(logs, ignore_errors=True)
    print(f"snapshot of {args.keys:,} keys x {args.versions_per_key} versions in {args.out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
