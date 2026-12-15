"""`loom deliveries release`: a dry run counts what it would make due, `--apply`
makes it due, both scoped by `--org` and `--namespace`; ClickHouse-only mode refuses."""

from __future__ import annotations

import argparse
import asyncio
from typing import Any

import pytest

from server.cli import deliveries
from server.core import paths, pg, pg_lease
from server.memory.store import pg_memory


def _args(*argv: str) -> argparse.Namespace:
    p = argparse.ArgumentParser()
    deliveries.register_deliveries_cli(p.add_subparsers(dest="cmd"))
    return p.parse_args(["deliveries", "release", *argv])


@pytest.fixture
def calls(monkeypatch: pytest.MonkeyPatch) -> list[tuple[str, Any, Any]]:
    seen: list[tuple[str, Any, Any]] = []

    async def counted(org: Any = None, namespace: Any = None) -> int:
        seen.append(("count", org, namespace))
        return 3

    async def released(org: Any = None, namespace: Any = None) -> int:
        seen.append(("release", org, namespace))
        return 3

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg_memory, "parked_to_release", counted)
    monkeypatch.setattr(pg_memory, "release_parked", released)
    monkeypatch.setattr(deliveries, "run_connected", lambda fn, **_: asyncio.run(fn(None)))
    return seen


def test_a_dry_run_counts_and_an_apply_releases(
    calls: list[tuple[str, Any, Any]], capsys: pytest.CaptureFixture[str]
) -> None:
    args = _args()
    assert args.func(args) == 0
    assert "3 parked deliveries would be made due again" in capsys.readouterr().out
    args = _args("--org", "o", "--namespace", "n", "--apply")
    assert args.func(args) == 0
    assert "3 parked deliveries made due again" in capsys.readouterr().out
    assert calls == [("count", None, None), ("release", "o", "n")]


def test_a_namespace_needs_its_org_and_clickhouse_only_refuses(
    calls: list[tuple[str, Any, Any]], monkeypatch: pytest.MonkeyPatch
) -> None:
    args = _args("--namespace", "n")
    assert args.func(args) == 2
    monkeypatch.setattr(pg, "enabled", lambda: False)
    args = _args()
    assert args.func(args) == 2
    assert calls == []


@pytest.mark.asyncio
async def test_the_release_leaves_out_what_reconcile_holds_and_cleared_payloads(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sent: list[tuple[str, tuple[Any, ...]]] = []

    async def execute(sql: str, *args: Any) -> str:
        sent.append((sql, args))
        return "UPDATE 2"

    monkeypatch.setattr(pg, "execute", execute)
    assert await pg_memory.release_parked("o") == 2
    ((sql, args),) = sent
    assert "lease_until = now(), attempts = 0" in sql and "lease_until = 'infinity'" in sql
    assert args == ("o", None, pg_lease.HELD_BY_RECONCILE, pg_memory.PAYLOAD_CLEARED)


def test_the_operator_delete_names_the_park_the_code_writes() -> None:
    """The operator's delete matches a nothing-to-send park by its `last_error` text: a
    reworded PAYLOAD_CLEARED would leave it deleting nothing."""
    page = paths.DOCS_DIR / "operations" / "postgres.md"
    assert f"last_error = '{pg_memory.PAYLOAD_CLEARED}'" in page.read_text()
