"""The first boot under the Postgres authority carries the compiler-tier batches a
ClickHouse-only build staged (server/code/app/scip_boot.py): a page maps a pending batch to
a ready job and a failed one to a failed job, keeps each part below the batch's part count,
leaves out a batch an unfinished erasure reaches or Postgres cannot store, and ends at the
last batch it read, in a cursor jsonb stores even when that batch's names hold a NUL; the
ClickHouse-only boot sends nothing. A batch with parts recorded without a size has their
bytes summed against the cap (server/code/workers/scip_apply.py). No ClickHouse, no
Postgres."""

from __future__ import annotations

import json
import uuid
from datetime import UTC, datetime
from typing import Any

import pytest

from server import boot
from server.code.app import scip_boot
from server.code.store.index import pg_scip_jobs
from server.code.workers import scip_apply
from server.core import jobs, mode_steps, pg
from server.core.errors import ValidationError
from server.erasure.domain.scopes import Unfinished
from server.settings import settings

CREATED = datetime(2026, 1, 2, 3, 4, 5)
SHA = "d" * 40


def _row(ns: str, status: str = "pending", total: int = 2, **extra: Any) -> dict[str, Any]:
    return {
        "org": "o",
        "namespace": ns,
        "batch_id": uuid.uuid4(),
        "commit_sha": SHA.encode(),  # a FixedString may come back as bytes
        "base_sha": b"\x00" * 40,
        "total_parts": total,
        "status": status,
        "error": "",
        "producer": "scip-clang",
        "created_at": CREATED,
    } | extra


class _Repo:
    """code_scip_batches and the newest part hashes, as the store's reads return them."""

    def __init__(self, rows: list[dict[str, Any]], parts: list[dict[str, Any]]) -> None:
        self.rows = rows
        self.parts = parts
        self.reads: list[Any] = []
        self.asked: list[list[tuple[str, str, str]]] = []

    async def scip_batches_to_carry(self, after: Any, limit: int) -> list[Any]:
        self.reads.append((after, limit))
        return self.rows if after is None else []

    async def scip_part_hashes(self, keys: list[tuple[str, str, str]]) -> list[dict[str, Any]]:
        self.asked.append(keys)
        return [p for p in self.parts if (p["org"], p["namespace"], str(p["batch_id"])) in keys]


def _hex(name: str) -> str:
    return name.encode().hex()


def _part(row: dict[str, Any], seq: int) -> dict[str, Any]:
    digest = f"{seq}".ljust(64, "f").encode()
    return {k: row[k] for k in ("org", "namespace", "batch_id")} | {
        "seq": seq,
        "payload_hash": digest,
    }


async def _page(
    repo: _Repo, left_out: Unfinished, monkeypatch: pytest.MonkeyPatch
) -> tuple[mode_steps.Page, list[pg_scip_jobs.Carried]]:
    carried: list[pg_scip_jobs.Carried] = []

    async def carry(conn: Any, batches: list[pg_scip_jobs.Carried]) -> int:
        carried.extend(batches)
        return len(batches)

    monkeypatch.setattr(pg_scip_jobs, "carry", carry)
    page = await scip_boot._page(repo, left_out, None)  # type: ignore[arg-type]
    if page.insert is not None:
        await page.insert(object())
    return page, carried


@pytest.mark.asyncio
async def test_a_page_carries_pending_and_failed_batches_as_they_were(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    pending = _row("a")
    failed = _row("a", "failed", 1, error="VALIDATION_FAILED: bad delta")
    repo = _Repo(
        [pending, failed],
        [_part(pending, 0), _part(pending, 1), _part(pending, 4), _part(failed, 0)],
    )
    page, carried = await _page(repo, Unfinished(), monkeypatch)
    assert repo.reads == [(None, scip_boot._PAGE)]
    assert page.last == [_hex("o"), _hex("a"), str(failed["batch_id"])]
    assert carried == [
        pg_scip_jobs.Carried(
            org="o",
            namespace="a",
            state="ready",
            batch=pg_scip_jobs.Batch(str(pending["batch_id"]), SHA, "", 2, "scip-clang"),
            error="",
            created_at=CREATED.replace(tzinfo=UTC),
            # seq 4 is outside the batch's 2 parts: an earlier upload's
            parts={0: "0".ljust(64, "f"), 1: "1".ljust(64, "f")},
        ),
        pg_scip_jobs.Carried(
            org="o",
            namespace="a",
            state="failed",
            batch=pg_scip_jobs.Batch(str(failed["batch_id"]), SHA, "", 1, "scip-clang"),
            error="VALIDATION_FAILED: bad delta",
            created_at=CREATED.replace(tzinfo=UTC),
            parts={0: "0".ljust(64, "f")},
        ),
    ]


@pytest.mark.asyncio
async def test_a_page_leaves_out_an_erased_namespace_and_unstorable_text(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    kept = _row("a")
    erased = _row("gone")
    unstorable = _row("a", producer="scip\x00clang")
    last = _row("gone")
    repo = _Repo([kept, erased, unstorable, last], [_part(r, 0) for r in (kept, erased, last)])
    left_out = Unfinished(namespaces=frozenset({("o", "gone")}))
    page, carried = await _page(repo, left_out, monkeypatch)
    assert [c.batch.batch_id for c in carried] == [str(kept["batch_id"])]
    assert repo.asked == [[("o", "a", str(kept["batch_id"]))]]  # no part read for the rest
    # The cursor passes the batches left out, so the next page starts after them.
    assert page.last == [_hex("o"), _hex("gone"), str(last["batch_id"])]


@pytest.mark.asyncio
async def test_a_page_ending_at_a_name_postgres_cannot_store_keeps_a_storable_cursor(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    kept = _row("a")
    last = _row("zz\x00evil")
    repo = _Repo([kept, last], [_part(kept, 0), _part(last, 0)])
    page, carried = await _page(repo, Unfinished(), monkeypatch)
    assert [c.namespace for c in carried] == ["a"]
    assert not pg.unstorable(json.loads(json.dumps(page.last)))  # what jsonb is sent
    # The next page reads past that very batch.
    monkeypatch.setattr(scip_boot, "CodeRepo", lambda _ch: repo)
    await scip_boot.mode_step(object(), Unfinished()).page(page.last)
    assert repo.reads[-1] == (("o", "zz\x00evil", str(last["batch_id"])), scip_boot._PAGE)


@pytest.mark.asyncio
async def test_a_page_past_the_last_batch_ends_the_step(monkeypatch: pytest.MonkeyPatch) -> None:
    repo = _Repo([], [])
    page, carried = await _page(repo, Unfinished(), monkeypatch)
    assert page == mode_steps.Page(None, None) and carried == [] and repo.asked == []


def test_the_boot_names_the_step_and_it_clears_no_table() -> None:
    step = boot.MODE_STEPS[scip_boot.STEP](object(), Unfinished())
    assert step.clear is None


@pytest.mark.asyncio
async def test_the_clickhouse_only_boot_sends_nothing(monkeypatch: pytest.MonkeyPatch) -> None:
    async def refuse(*_: Any) -> Any:
        raise AssertionError("a statement under the ClickHouse authority")

    class _NoClickHouse:
        def __getattr__(self, name: str) -> Any:
            raise AssertionError(f"ClickHouse used under the ClickHouse authority: {name}")

    monkeypatch.setattr(pg, "enabled", lambda: False)
    monkeypatch.setattr(pg, "fetch", refuse)
    monkeypatch.setattr(pg, "migration_session", refuse)
    await boot.carry_moved_queues(_NoClickHouse())


def _job() -> jobs.Job:
    return jobs.Job("o", uuid.uuid4(), "code_scip", "a", {"batch_id": str(uuid.uuid4())}, 1, 1, 0.0)


class _Sizes:
    def __init__(self, stored: int) -> None:
        self.stored = stored
        self.asked: list[dict[int, str]] = []

    async def scip_parts_bytes(
        self, org: str, ns: str, batch_id: str, parts: dict[int, str]
    ) -> int:
        self.asked.append(parts)
        return self.stored


@pytest.mark.asyncio
async def test_unsized_parts_are_summed_with_the_sized_against_the_cap(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(settings, "code_scip_max_batch_bytes", 100)
    recorded = {0: pg_scip_jobs.Recorded("h0", None), 1: pg_scip_jobs.Recorded("h1", 40)}
    under = _Sizes(60)
    await scip_apply._require_under_cap(under, _job(), recorded)  # type: ignore[arg-type]
    assert under.asked == [{0: "h0"}]  # 40 recorded and 60 read: at the cap, not past it
    with pytest.raises(ValidationError, match=r"parts are 101 bytes, past 100 .*scip-retry"):
        await scip_apply._require_under_cap(_Sizes(61), _job(), recorded)  # type: ignore[arg-type]


@pytest.mark.asyncio
async def test_a_batch_whose_every_part_has_a_size_reads_no_size() -> None:
    sized = {0: pg_scip_jobs.Recorded("h0", 40)}
    none = _Sizes(10**9)
    await scip_apply._require_under_cap(none, _job(), sized)  # type: ignore[arg-type]
    assert none.asked == []  # the upload's cap already held these parts
