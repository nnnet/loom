"""Under the Postgres authority every server reports its cell, tenancy mode and
configuration fingerprint in Postgres's `loom.cell_heartbeats`, beside its ClickHouse
`loom.instances` row, even outside a cell: `loom cell prepare` reads the fingerprint before
`LOOM_CELL` is rolled out (docs/architecture/cells.md). ClickHouse's table of that name gets
no row in either authority. Each test runs on a server of its authority and skips on the
other."""

from __future__ import annotations

import asyncio
import json
import os
from typing import Any

import httpx
import pytest

from tests.integration._resources import ch_client_from_env


def _server(control_plane_url: str) -> tuple[Any, dict[str, Any], str, str]:
    """The ClickHouse client, /v1/health, and the recorded authority and deployment id."""
    if not os.environ.get("LOOM_CH_HOST"):
        pytest.skip("needs LOOM_CH_HOST: the test reads loom.instances")
    with httpx.Client(base_url=control_plane_url, timeout=10.0) as c:
        health = c.get("/v1/health").json()
    ch = ch_client_from_env()
    recorded = ch.query(
        "SELECT authority, deployment_id FROM loom.storage_authority FINAL "
        "ORDER BY epoch DESC LIMIT 1"
    ).result_rows
    authority, deployment_id = recorded[0] if recorded else ("clickhouse", "")
    return ch, health, str(authority), str(deployment_id)


def _instance_id(ch: Any, health: dict[str, Any]) -> str:
    """The live process behind /v1/health, which names it as host:pid."""
    host, _, pid = str(health["instance"]).rpartition(":")
    rows = ch.query(
        "SELECT instance_id FROM loom.instances "
        "WHERE host = {h:String} AND pid = {p:UInt32} AND label = {l:String} "
        # A restarted container keeps its host, pid and label: the live process's row.
        "AND stopped = 0 ORDER BY heartbeat_at DESC LIMIT 1",
        parameters={"h": host, "p": int(pid), "l": health["instance_label"]},
    ).result_rows
    assert rows, f"no instance row for {health['instance']}"
    return str(rows[0][0])


async def _pg_cell_row(instance_id: str) -> Any:
    import asyncpg

    conn = await asyncpg.connect(os.environ["LOOM_PG_DSN"], timeout=5, command_timeout=5)
    try:
        return await conn.fetchrow(
            "SELECT cell, tenancy_mode, fingerprint FROM loom.cell_heartbeats "
            "WHERE instance_id = $1",
            instance_id,
        )
    finally:
        await conn.close()


def _ch_cell_rows(ch: Any, instance_id: str) -> int:
    rows = ch.query(
        "SELECT count() FROM loom.cell_heartbeats WHERE instance_id = {i:String}",
        parameters={"i": instance_id},
    ).result_rows
    return int(rows[0][0])


def test_the_server_reports_its_fingerprint_beside_its_instance_row(
    control_plane_url: str,
) -> None:
    ch, health, storage_authority, deployment_id = _server(control_plane_url)
    if storage_authority != "postgres":
        pytest.skip("needs the Postgres authority: only it writes cell heartbeats")
    if not os.environ.get("LOOM_PG_DSN"):
        pytest.skip("needs LOOM_PG_DSN: the test reads Postgres's loom.cell_heartbeats")
    instance_id = _instance_id(ch, health)
    row = asyncio.run(_pg_cell_row(instance_id))
    assert row is not None, f"no cell heartbeat for {health['instance']}"
    assert _ch_cell_rows(ch, instance_id) == 0
    cell, mode, raw = row["cell"], row["tenancy_mode"], row["fingerprint"]
    # The suite's server is not a cell; its state read derives `open`.
    assert (cell, mode) == ("", "open")
    value = json.loads(raw)
    assert value["v"] == 1
    fields = value["fields"]
    assert set(fields) >= {
        "public_host",
        "oauth_issuer_host",
        "oidc_issuer",
        "oidc_client_id",
        "scim",
        "bearer_issuers",
        "configured_orgs",
        "deployment_id",
        "bucket",
        "bucket_prefix",
    }
    # The store identity a cell's fingerprint carries: the deployment id both stores record.
    assert fields["deployment_id"] == deployment_id


def test_a_clickhouse_only_server_writes_no_cell_heartbeat(control_plane_url: str) -> None:
    ch, health, storage_authority, _ = _server(control_plane_url)
    if storage_authority == "postgres":
        pytest.skip("the ClickHouse authority's case")
    # A fresh id per process, so no row of an earlier process can match.
    assert _ch_cell_rows(ch, _instance_id(ch, health)) == 0
