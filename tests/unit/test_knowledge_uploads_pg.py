"""Knowledge uploads under the Postgres authority (`server/knowledge/store/pg_uploads.py`):
the originals sweep and a user erasure take the uploads' holds from Postgres and bind
no upload into a ClickHouse statement; the first boot's step copies the unexpired
ClickHouse uploads a page at a time, leaves out an unfinished erasure's scope and what
Postgres cannot store, then empties the table; the census and the erasure step reach
the Postgres table. The ClickHouse authority keeps its statements."""

from __future__ import annotations

import asyncio
from datetime import datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any

import pytest

from server import boot
from server.core import authority_copy, pg
from server.erasure.domain.scopes import Unfinished
from server.erasure.store import org_scope, steps_memory, steps_pg
from server.knowledge.app import uploads_boot
from server.knowledge.store import blobs, ingestions, pg_uploads
from server.knowledge.workers import blob_gc
from server.settings import settings
from tests.unit.ch_fake import RecordingCH
from tests.unit.clickhouse_local import CLICKHOUSE, ddl, run

STEP = "queue_carried:knowledge_uploads"


def _sha(i: int) -> str:
    return f"{i:064x}"


def test_the_clickhouse_authority_keeps_its_upload_reads(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(pg, "enabled", lambda: False)
    assert ingestions.held_sql() == ingestions.HELD_SQL
    assert "loom.knowledge_uploads" in ingestions.HELD_SQL
    assert "loom.knowledge_uploads" in steps_memory._users_own_originals()
    monkeypatch.setattr(pg, "enabled", lambda: True)
    assert "loom.knowledge_uploads" not in ingestions.held_sql()
    assert "loom.knowledge_uploads" not in steps_memory._users_own_originals()


@pytest.mark.skipif(CLICKHOUSE is None, reason="clickhouse binary not installed")
@pytest.mark.parametrize("on_pg", [False, True])
def test_a_user_s_own_originals_run_on_clickhouse_in_either_mode(
    monkeypatch: pytest.MonkeyPatch, on_pg: bool
) -> None:
    """The erased user uploaded two originals, and another user's unexpired upload holds the
    second. ClickHouse's statement keeps that one; Postgres's leaves it to
    `_others_owed_originals`."""
    monkeypatch.setattr(pg, "enabled", lambda: on_pg)
    tables = ("blob_uploads", "documents", "knowledge_uploads", "knowledge_ingestions")
    setup = [
        *(ddl(t) for t in tables),
        "INSERT INTO loom.blob_uploads (org, namespace, sha256, user_id)"
        f" VALUES ('o', 'ns', '{_sha(1)}', 'a'), ('o', 'ns', '{_sha(2)}', 'a')",
        "INSERT INTO loom.knowledge_uploads (org, namespace, upload_id, sha256, size, user_id,"
        f" expires_at) VALUES ('o', 'ns', generateUUIDv4(), '{_sha(2)}', 1, 'b',"
        " now64(3) + INTERVAL 1 DAY)",
    ]
    rows = run(setup, steps_memory._users_own_originals(), {"org": "o", "uid": "a"})
    assert {r["sha"] for r in rows} == ({_sha(1), _sha(2)} if on_pg else {_sha(1)})


def test_under_postgres_the_sweep_keeps_what_an_upload_holds_and_binds_no_upload(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The sweep reads its candidates from ClickHouse with no upload in the statement, asks
    Postgres which of each page an upload holds, and drops those; a page the uploads hold
    whole does not end the walk."""
    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(blob_gc, "_BATCH", 2)
    uploads = {_sha(1), _sha(2)}
    candidates = [_sha(1), _sha(2), _sha(9000), _sha(9001)]  # the first page is held whole
    ch = RecordingCH()

    def page(sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        after = params["after"]
        return [{"sha": s} for s in candidates if s > after][: params["lim"]]

    ch.on("FROM loom.document_blobs", page).install(monkeypatch)
    bound: list[list[str]] = []

    async def held_among(org: str, ns: str, shas: list[str]) -> set[str]:
        bound.append(list(shas))
        return uploads & set(shas)

    async def owed(org: str, ns: str) -> set[str]:
        return set()

    deleted: list[str] = []

    async def delete(org: str, ns: str, shas: list[str], **_: Any) -> blobs.Deleted:
        deleted.extend(shas)
        return blobs.Deleted(len(shas))

    monkeypatch.setattr(pg_uploads, "held_among", held_among)
    monkeypatch.setattr(blobs, "owed_originals", owed)
    monkeypatch.setattr(blobs, "delete", delete)
    gone = asyncio.run(blob_gc.sweep_namespace("o", "ns", settings.document_blob_min_age_seconds))
    assert gone == 2 and deleted == [_sha(9000), _sha(9001)]
    assert bound == [[_sha(1), _sha(2)], [_sha(9000), _sha(9001)]]
    assert len(ch.calls) == 3  # the second page was read, then the short third
    assert all("knowledge_uploads" not in call.sql for call in ch.calls)


def test_under_postgres_the_originals_a_move_needs_include_the_uploads(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(pg, "enabled", lambda: True)
    ch = RecordingCH().on("FROM loom.documents FINAL", [{"sha": _sha(1)}])

    async def owed(org: str, ns: str) -> set[str]:
        return set()

    async def held_among(org: str, ns: str, shas: list[str]) -> set[str]:
        return {_sha(2)} & set(shas)

    monkeypatch.setattr(blobs, "owed_originals", owed)
    monkeypatch.setattr(pg_uploads, "held_among", held_among)
    wanted = asyncio.run(blobs.needed("o", "ns", [_sha(1), _sha(2), _sha(3)], ch=ch))
    assert wanted == {_sha(1), _sha(2)}
    assert "knowledge_uploads" not in ch.calls[0].sql


def test_under_postgres_a_user_erasure_keeps_an_original_another_user_s_upload_holds(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The batch's pairs are read again from ClickHouse with no upload in the statement,
    and Postgres names the one another user's unexpired upload holds."""
    monkeypatch.setattr(pg, "enabled", lambda: True)
    mine, theirs = ("docs", _sha(1)), ("docs", _sha(2))
    ch = RecordingCH().on(
        "SELECT namespace, sha FROM (",
        [{"namespace": ns, "sha": sha} for ns, sha in (mine, theirs)],
    )
    sent: list[str] = []

    async def fetch(sql: str, *args: Any) -> list[dict[str, str]]:
        sent.append(sql)
        return [{"namespace": theirs[0], "sha": theirs[1]}]

    monkeypatch.setattr(pg, "fetch", fetch)
    still = asyncio.run(steps_memory._still_own("o", "alice", [mine, theirs], ch))
    assert still == [mine]
    assert "loom.knowledge_uploads" in sent[0] and "expires_at > now()" in sent[0]
    assert "knowledge_uploads" not in ch.calls[0].sql
    assert ch.calls[0].params["pairs"] == [mine, theirs]  # the user's own pairs alone


@pytest.mark.parametrize(
    ("text", "storable"),
    [({}, True), ({"filename": "a\x00.sql"}, False), ({"content_type": "text/\ud800"}, False)],
)
def test_an_upload_is_storable_unless_its_text_holds_a_nul_or_a_lone_surrogate(
    text: dict[str, str], storable: bool
) -> None:
    row = ingestions.upload_row(
        org="o",
        namespace="ns",
        sha256=_sha(1),
        size=1,
        fmt="sql",
        author={"agent": "-", "user_id": "u", "session_id": "-", "actor": "", "source_class": ""},
        ttl_s=60,
        **{"filename": "a.sql", "content_type": "", **text},
    )
    assert pg_uploads.storable(row) is storable


def _upload(i: int, **over: Any) -> dict[str, Any]:
    return {
        "org": "o",
        "namespace": "ns",
        "upload_id": f"00000000-0000-0000-0000-{i:012d}",
        "sha256": _sha(i),
        "size": i,
        "filename": f"f{i}.sql",
        "content_type": "",
        "format": "sql",
        "agent": "-",
        "user_id": "u",
        "session_id": "-",
        "actor": "",
        "source_class": "",
        "created_at": datetime(2026, 1, 1),
        "expires_at": datetime(2026, 1, 2),
        **over,
    }


def test_the_step_copies_the_unexpired_uploads_page_by_page(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A full page names its last key and the next page starts past it; a short page is
    the last. An upload in an unfinished erasure's scope, or one Postgres cannot store, is
    left out; the clear empties the ClickHouse table."""
    rows = [
        _upload(1),
        _upload(2, user_id="erased"),
        _upload(3, filename="x\x00.sql"),
        _upload(4, namespace="gone"),
        _upload(5),
    ]
    reads: list[Any] = []

    ids = [r["upload_id"] for r in rows]

    async def unexpired(after: Any, limit: int, **_: Any) -> list[dict[str, Any]]:
        reads.append(after)
        start = 0 if after is None else ids.index(after[2]) + 1
        return rows[start : start + limit]

    copied: list[dict[str, Any]] = []

    async def copy(conn: Any, page: list[dict[str, Any]]) -> int:
        copied.extend(page)
        return len(page)

    cleared: list[bool] = []

    async def clear(**_: Any) -> None:
        cleared.append(True)

    monkeypatch.setattr(uploads_boot, "_PAGE", 3)
    monkeypatch.setattr(ingestions, "unexpired_uploads", unexpired)
    monkeypatch.setattr(ingestions, "clear_uploads", clear)
    monkeypatch.setattr(pg_uploads, "copy", copy)
    left_out = Unfinished(users=frozenset({("o", "erased")}), namespaces=frozenset({("o", "gone")}))
    step = uploads_boot.mode_step(object(), left_out)

    async def walk() -> None:
        after = None
        while True:
            page = await step.page(after)
            assert page.insert is not None
            await page.insert(object())
            if page.last is None:
                break
            after = page.last
        assert step.clear is not None
        await step.clear()

    asyncio.run(walk())
    assert reads == [None, ["o", "ns", rows[2]["upload_id"]]]
    assert [r["upload_id"] for r in copied] == [rows[0]["upload_id"], rows[4]["upload_id"]]
    assert cleared == [True]


@pytest.mark.skipif(CLICKHOUSE is None, reason="clickhouse binary not installed")
def test_the_step_reads_only_unexpired_uploads_in_key_order_and_its_clear_empties_the_table() -> (
    None
):
    def insert(i: int, ns: str, expires: str) -> str:
        return (
            "INSERT INTO loom.knowledge_uploads (org, namespace, upload_id, sha256, size,"
            f" user_id, expires_at) VALUES ('o', '{ns}', '00000000-0000-0000-0000-{i:012d}',"
            f" '{_sha(i)}', {i}, 'u', now64(3) {expires})"
        )

    with TemporaryDirectory(prefix="loom-uploads-") as path:

        class _CH:
            async def query_all(self, sql: str, params: Any = None, **_: Any) -> Any:
                return run([], sql, params, path=Path(path))

            async def execute(self, sql: str, params: Any = None, **_: Any) -> None:
                run(
                    [sql.replace("mutations_sync = 0", "mutations_sync = 2")],
                    "SELECT 1",
                    path=Path(path),
                )

        run(
            [
                ddl("knowledge_uploads"),
                insert(1, "a", "+ INTERVAL 1 DAY"),
                insert(2, "a", "- INTERVAL 1 HOUR"),  # expired: held nothing, never copied
                insert(3, "a", "+ INTERVAL 1 DAY"),
                insert(4, "b", "+ INTERVAL 1 DAY"),
            ],
            "SELECT 1",
            path=Path(path),
        )
        ch = _CH()
        first = asyncio.run(ingestions.unexpired_uploads(None, 2, ch=ch))
        assert [(r["namespace"], r["sha256"]) for r in first] == [("a", _sha(1)), ("a", _sha(3))]
        last = first[-1]
        after = [last["org"], last["namespace"], last["upload_id"]]
        rest = asyncio.run(ingestions.unexpired_uploads(after, 2, ch=ch))
        assert [(r["namespace"], r["sha256"]) for r in rest] == [("b", _sha(4))]
        asyncio.run(ingestions.clear_uploads(ch=ch))
        left = run([], "SELECT count() AS n FROM loom.knowledge_uploads", path=Path(path))
        assert left == [{"n": 0}]


def test_the_boot_makes_the_uploads_step_from_its_module(monkeypatch: pytest.MonkeyPatch) -> None:
    step = object()
    monkeypatch.setattr(uploads_boot, "mode_step", lambda _ch, _unfinished: step)
    assert boot.MODE_STEPS[STEP](None, Unfinished()) is step


def test_the_census_and_the_knowledge_step_reach_postgres_uploads() -> None:
    assert steps_pg.PG_CENSUS["pg:loom.knowledge_uploads"] == "pg_knowledge.delete"
    assert "pg:loom.knowledge_uploads" in steps_pg.pg_census("user_id")
    assert "loom.knowledge_uploads" in steps_pg.PG_IN_USE_TABLES
    assert authority_copy.TABLE_CLASSES["knowledge_uploads"] == "empty by design"
    assert any(b.table == "loom.knowledge_uploads" for b in org_scope.PG_ORG_BATCHES)
