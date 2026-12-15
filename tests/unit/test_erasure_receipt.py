"""The erasure receipt: the census of a saga's latest run, every substrate with its
count, carried on the ledger row and returned by erasure.status;
the delete every saga records; and the ledger reads that act on a saga's rows. CH-free."""

from __future__ import annotations

import ast
import inspect
import json
from datetime import UTC, datetime
from typing import Any

import pytest

from server.erasure.api.erasure import ErasureRequestInput
from server.erasure.app import saga
from server.erasure.store import ledger, provider_copies
from server.erasure.store.provider_copies import REBUILD_COPIES, fold_census
from server.erasure.store.rows import LedgerRow, VerifyColumns

_AT = datetime(2026, 1, 2, tzinfo=UTC).replace(tzinfo=None)


@pytest.mark.parametrize(
    ("scope_type", "scope_value", "requested"),
    [
        ("user_id", "alice", False),
        ("namespace", "ns", False),
        ("namespace_list", '{"namespaces": ["a"], "purge": false}', False),
        ("namespace_list", '["a"]', True),
    ],
)
def test_every_saga_records_that_it_deletes(
    scope_type: Any, scope_value: str, requested: bool
) -> None:
    """Whatever `purge` the request sent: the column tells this build's sagas from an
    older build's, which may have tombstoned."""
    input = ErasureRequestInput(
        org="o", scope_type=scope_type, scope_value=scope_value, requester="r", purge=requested
    )
    row = saga.request_row_template(
        erasure_id="e", input=input, actor="a", requested_at=_AT, attempts=1
    )
    assert row["purge"] is True


async def test_the_rebuild_copies_fold_into_one_key() -> None:
    """The keys copy_residue emits, not hand-written ones: the fold and the copy names
    share one prefix."""
    copies = {
        "_provider_rebuild_" + "a" * 32 + "_memory_source": 2,
        "_provider_rebuild_" + "b" * 32 + "_chunks_target": 1,
    }

    class _Fake:
        async def query_all(self, sql: str, params: Any = None) -> list[dict[str, Any]]:
            return [{"table": name, "columns": ["org"]} for name in copies]

        async def query_one(self, sql: str, params: Any = None) -> dict[str, int]:
            return {"n": next(n for name, n in copies.items() if f"`{name}`" in sql)}

    residue = await provider_copies.copy_residue("o", "user_id", "alice", ch=_Fake())  # type: ignore[arg-type]
    per_table = {"loom.memory": 0, "pg:loom.memory_current": 0, **residue}
    assert fold_census(per_table) == {
        "loom.memory": 0,
        "pg:loom.memory_current": 0,
        REBUILD_COPIES: 3,
    }
    assert fold_census({"loom.memory": 0}) == {"loom.memory": 0, REBUILD_COPIES: 0}


def test_a_complete_census_is_kept_whole_and_an_incomplete_one_not() -> None:
    complete = {"per_table": {"loom.memory": 0, "loom.chunks": 0}, "count": 0, "verified_at": _AT}
    columns = saga._verify_columns(complete)
    assert json.loads(columns["census"]) == {"loom.memory": 0, "loom.chunks": 0, REBUILD_COPIES: 0}
    assert json.loads(columns["residue"]) == {}
    found = {"per_table": {"loom.memory": 2}, "count": 2, "verified_at": None}
    # A census that left a store uncounted keeps its residue as evidence, no receipt.
    assert saga._verify_columns(found)["census"] == ""
    # A complete census that found rows fails the saga, and its receipt says where.
    failed = {"per_table": {"loom.memory": 2, "loom.chunks": 0}, "count": 2, "verified_at": _AT}
    columns = saga._verify_columns(failed)
    assert json.loads(columns["census"]) == {"loom.memory": 2, "loom.chunks": 0, REBUILD_COPIES: 0}
    assert json.loads(columns["residue"]) == {"loom.memory": 2}


def test_the_recovery_worker_carries_the_census_it_read() -> None:
    from server.erasure.workers import recovery

    row: Any = {"residue_count": 0, "residue": "{}", "verified_at": _AT, "census": '{"a": 0}'}
    assert recovery._ledger_verify(row)["census"] == '{"a": 0}'


def test_every_ledger_read_that_feeds_a_checkpoint_selects_every_verify_column() -> None:
    """A re-checkpoint writes the verify columns it read: one it left out would land as
    the column's default over the census the saga recorded."""
    source = inspect.getsource(ledger.list_unabandoned_exhausted)
    select = source.split("SELECT", 1)[1].split("FROM loom.erasure_requests", 1)[0]
    selected = {c.strip() for c in select.replace("\n", " ").split(",")}
    assert set(VerifyColumns.__annotations__) <= selected, selected
    assert set(VerifyColumns.__annotations__) <= set(LedgerRow.__annotations__)


# The fences read every row they find: a stale unfinished row keeps fencing, which
# fails closed.
_FENCES = {"unfinished_since", "unfinished_reaching"}


def test_every_ledger_read_but_the_fences_skips_rows_past_the_ttl() -> None:
    tree = ast.parse(inspect.getsource(ledger))
    readers = [
        node
        for node in tree.body
        if isinstance(node, ast.AsyncFunctionDef)
        and "loom.erasure_requests" in ast.unparse(node)
        and "insert" not in node.name
    ]
    assert readers
    for node in readers:
        text = ast.unparse(node)
        if node.name in _FENCES:
            assert "LIVE_LEDGER" not in text, node.name
        else:
            assert "LIVE_LEDGER" in text, node.name


def _status_row(**over: Any) -> dict[str, Any]:
    row = {
        "id": "00000000-0000-4000-8000-000000000001",
        "org": "o",
        "scope_type": "namespace",
        "scope_value": "ns",
        "requester": "ops",
        "status": "completed",
        "current_step": 99,
        "failure_reason": "",
        "requested_at": _AT,
        "completed_at": _AT,
        "residue_count": 0,
        "verified_at": _AT,
        "residue": "{}",
        "census": '{"loom.memory": 0}',
        "purge": False,
    }
    row.update(over)
    return row


async def _status(monkeypatch: pytest.MonkeyPatch, row: dict[str, Any]) -> Any:
    from server.erasure.api.erasure import ErasureStatusInput
    from server.erasure.app import handlers

    async def fetch(*_: Any, **__: Any) -> dict[str, Any]:
        return row

    async def allowed(*_: Any, **__: Any) -> bool:
        return True

    monkeypatch.setattr(handlers.erasure_ledger, "fetch_request_status", fetch)
    monkeypatch.setattr(handlers, "_authorize_status_read", allowed)
    return await handlers.handle_erasure_status(ErasureStatusInput(erasure_id=row["id"]))


async def test_the_status_serves_the_receipt(monkeypatch: pytest.MonkeyPatch) -> None:
    out = await _status(monkeypatch, _status_row())
    assert out.census == {"loom.memory": 0} and out.purge is False


async def test_the_status_serves_when_storage_was_clear(monkeypatch: pytest.MonkeyPatch) -> None:
    """NULL until a compaction pass stamps the row; a withheld receipt hides it."""
    from server.erasure.domain.receipts import codes_only

    assert (await _status(monkeypatch, _status_row(storage_clear_at=None))).storage_clear_at is None
    out = await _status(monkeypatch, _status_row(storage_clear_at=_AT))
    assert out.storage_clear_at == _AT
    assert codes_only(out.model_dump())["storage_clear_at"] is None


async def test_a_row_an_older_build_wrote_has_no_receipt(monkeypatch: pytest.MonkeyPatch) -> None:
    """N-1 writes no census; the column's default reads as no receipt."""
    out = await _status(monkeypatch, _status_row(census=""))
    assert out.census is None


async def test_the_status_answers_the_delete_the_row_records(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """This build's sagas record it; a row an older build wrote may not."""
    assert (await _status(monkeypatch, _status_row(purge=True))).purge is True
    assert (await _status(monkeypatch, _status_row(purge=False))).purge is False
    # a single namespace an older build completed with no census: it recorded the delete
    # asked for and tombstoned
    old = _status_row(purge=True, census="")
    assert (await _status(monkeypatch, old)).purge is False
    # a census this build took, or a saga not completed yet, which this build deletes
    assert (await _status(monkeypatch, {**old, "census": "{}"})).purge is True
    assert (await _status(monkeypatch, {**old, "status": "in_progress"})).purge is True


async def test_the_status_read_stops_at_89_days() -> None:
    """The statement sent, not the source text: the predicate must reach the WHERE."""
    sent: list[str] = []

    class _Fake:
        async def query_one(self, sql: str, params: dict[str, Any]) -> None:
            sent.append(" ".join(sql.split()))

    assert await ledger.fetch_request_status("x", ch=_Fake()) is None  # type: ignore[arg-type]
    assert "WHERE id = {id:UUID} AND requested_at > now() - INTERVAL 89 DAY" in sent[0]


def test_the_re_verify_reads_an_older_bare_array_namespace_list() -> None:
    from server.cli import hygiene

    row = {"scope_type": "namespace_list", "scope_value": '["a", "b"]', "purge": False}
    assert hygiene._re_verify_scope(row) == ("namespace", ["a", "b"], True)


@pytest.mark.parametrize(
    ("scope_type", "purge", "census", "completed", "may_have"),
    [
        ("user_id", False, "{}", True, True),
        ("user_id", True, "", True, False),
        ("namespace_list", True, "", True, False),
        # an older build recorded the purge asked for, and tombstoned a single namespace;
        # only it wrote no census
        ("namespace", True, "", True, True),
        ("namespace", True, '{"loom.memory": 0}', True, False),
        # a saga not completed yet, resumed by this build, deletes
        ("namespace", True, "", False, False),
    ],
)
def test_the_purge_re_verify_takes_the_sagas_an_older_build_may_have_tombstoned(
    scope_type: str, purge: bool, census: str, completed: bool, may_have: bool
) -> None:
    from server.erasure.store.stamped import may_have_tombstoned

    row = {"scope_type": scope_type, "purge": purge, "census": census}
    assert may_have_tombstoned(row, completed=completed) is may_have


def test_the_read_window_ends_a_day_before_the_ledger_ttl() -> None:
    """LIVE_LEDGER must stop reading before the TTL drops a saga's rows part by part: every
    saga's rule (90 days) and a session saga's (7)."""
    import re
    from pathlib import Path

    schema = (Path(__file__).resolve().parents[2] / "schemas" / "schema.sql").read_text()
    table = schema[schema.index("CREATE TABLE IF NOT EXISTS loom.erasure_requests") :]
    ttl_days = re.findall(r"requested_at \+ toIntervalDay\((\d+)\)", table.split(";")[0])
    window_days = re.findall(r"INTERVAL (\d+) DAY", ledger.LIVE_LEDGER)
    assert [int(d) for d in window_days] == [int(d) - 1 for d in ttl_days] == [89, 6]


async def test_a_step_checkpoint_carries_no_census(monkeypatch: pytest.MonkeyPatch) -> None:
    """A resume's in-progress rows write the column's default: the latest row then reads
    as no receipt until the run's own census lands, as the docs say."""
    rows: list[dict[str, Any]] = []

    async def insert(row: dict[str, Any], **_: Any) -> None:
        rows.append(row)

    monkeypatch.setattr(saga.erasure_ledger, "insert_request_checkpoint", insert)
    base: Any = {"id": "x", "org": "o", "scope_type": "user_id", "scope_value": "a"}
    await saga.checkpoint(row=base, status="in_progress", steps_completed=[], current_step=1)
    complete = {"per_table": {"loom.memory": 0}, "count": 0, "verified_at": _AT}
    await saga.checkpoint(
        row=base,
        status="completed",
        steps_completed=[],
        current_step=2,
        extra=saga._verify_columns(complete),
    )
    assert "census" not in rows[0]
    assert json.loads(rows[1]["census"]) == {"loom.memory": 0, REBUILD_COPIES: 0}
