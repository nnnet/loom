"""loom.document_blobs: an original is addressed by its sha256 per namespace, is
served without being buffered, and leaves only through the sweep's aged delete,
one namespace at a time."""

from __future__ import annotations

import asyncio
import hashlib
from contextlib import asynccontextmanager
from typing import Any

import pytest

from server.core import pg
from server.core.ch import sequential_reads_active
from server.knowledge.store import blobs, pg_documents, pg_uploads
from server.knowledge.workers import blob_gc


class _CH:
    def __init__(self) -> None:
        self.rows: dict[tuple[str, str, str], bytes] = {}
        self.locations: dict[tuple[str, str, str], str] = {}
        self.inserts: list[dict[str, Any]] = []
        self.seen: list[tuple[str, dict[str, Any]]] = []
        self.uploads_deleted: list[str] = []
        self.sizes: dict[tuple[str, str, str], int] = {}

    async def insert(self, table: str, rows: list[dict[str, Any]], settings: Any = None) -> None:
        assert table == "loom.document_blobs" and settings == {"async_insert": 0}
        for r in rows:
            self.inserts.append(r)
            key = (r["org"], r["namespace"], r["sha256"])
            self.rows[key] = r["data"]
            self.locations[key] = r["location"]
            self.sizes[key] = r["size"]

    async def query_one(self, sql: str, params: dict[str, Any]) -> dict[str, Any] | None:
        self.seen.append((sql, params))
        if "AS cutoff_ms" in sql:  # the ClickHouse clock, less the age
            return {"cutoff_ms": 1_000_000 - params["age"] * 1000}
        key = (params["org"], params["ns"], params["sha"])
        if key not in self.rows:
            return None
        return {
            "size": self.sizes.get(key, len(self.rows[key])),
            "location": self.locations.get(key, ""),
        }

    async def query_all(self, sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        self.seen.append((sql, params))
        assert "DISTINCT" in sql and "FROM loom.document_blobs" in sql
        if sql.startswith("SELECT DISTINCT location"):  # rows naming objects: none here
            return []
        return [
            {"sha": s, "location": self.locations.get((params["org"], params["ns"], s), "")}
            for s in params["shas"]
            if (params["org"], params["ns"], s) in self.rows
        ]

    async def execute(self, sql: str, params: dict[str, Any]) -> None:
        self.seen.append((sql, params))
        assert "IN {shas:" in sql
        if sql.startswith("DELETE FROM loom.blob_uploads"):
            self.uploads_deleted.extend(params["shas"])
            return
        assert sql.startswith("DELETE FROM loom.document_blobs")
        for sha in params["shas"]:
            self.rows.pop((params["org"], params["ns"], sha), None)

    async def raw_bytes(self, sql: str, params: dict[str, Any]) -> bytes:
        self.seen.append((sql, params))
        return self.rows.get((params["org"], params["ns"], params["sha"]), b"")

    @asynccontextmanager
    async def raw_stream(self, sql: str, params: dict[str, Any]) -> Any:
        self.seen.append((sql, params))
        data = self.rows.get((params["org"], params["ns"], params["sha"]), b"")

        async def chunks() -> Any:
            for i in range(0, len(data), 100):
                yield data[i : i + 100]

        yield chunks()


def test_put_stream_delete_round_trips_binary_bytes() -> None:
    ch = _CH()
    raw = bytes(range(256)) * 3

    async def go() -> tuple[str, blobs.Stored | None, bytes, int, blobs.Stored | None]:
        sha = await blobs.put("o", "ns", raw, ch=ch)
        stored = await blobs.locate("o", "ns", sha, ch=ch)
        async with blobs.stream("o", "ns", sha, stored=stored, ch=ch) as chunks:
            got = b"".join([c async for c in chunks])
        n = (await blobs.delete("o", "ns", [sha, sha], ch=ch)).gone
        return sha, stored, got, n, await blobs.locate("o", "ns", sha, ch=ch)

    sha, stored, got, n, gone = asyncio.run(go())
    assert sha == hashlib.sha256(raw).hexdigest()
    assert stored == blobs.Stored(len(raw), "") and got == raw and n == 1 and gone is None
    assert ch.uploads_deleted == [sha], "who uploaded it goes with it"
    assert ch.inserts[0]["size"] == len(raw)
    stream_sql = next(sql for sql, _ in ch.seen if "RawBLOB" in sql)
    assert stream_sql.endswith("LIMIT 1 FORMAT RawBLOB") and "base64" not in stream_sql


def test_read_returns_the_whole_original_or_nothing() -> None:
    ch = _CH()
    raw = bytes(range(256))
    sha = asyncio.run(blobs.put("o", "ns", raw, ch=ch))
    stored = asyncio.run(blobs.locate("o", "ns", sha, ch=ch))
    assert asyncio.run(blobs.read("o", "ns", sha, stored=stored, ch=ch)) == raw
    assert asyncio.run(blobs.locate("o", "other", sha, ch=ch)) is None
    raw_reads = [sql for sql, _ in ch.seen if "RawBLOB" in sql]
    assert len(raw_reads) == 1 and raw_reads[0].endswith("LIMIT 1 FORMAT RawBLOB"), (
        "a namespace with no row is not read for data"
    )


def test_an_original_is_read_only_in_its_own_namespace() -> None:
    ch = _CH()
    sha = asyncio.run(blobs.put("o", "ns", b"x", ch=ch))
    assert asyncio.run(blobs.locate("o", "other", sha, ch=ch)) is None


def test_a_delete_with_a_min_age_spares_a_fresh_row_and_counts_what_went() -> None:
    """The sweep races a write of the same bytes that has stored its original
    but not its document row yet: only a row older than the age goes, and the
    count is of the originals gone, not of those asked for."""
    ch = _CH()
    ch.rows[("o", "ns", "a")] = b"a"

    async def spare(sql: str, params: dict[str, Any]) -> None:
        ch.seen.append((sql, params))  # the restamped row survives the aged delete

    ch.execute = spare  # type: ignore[method-assign]
    assert asyncio.run(blobs.delete("o", "ns", ["a"], min_age_s=3600, ch=ch)).gone == 0
    ((clock, _),) = [(sql, p) for sql, p in ch.seen if "AS cutoff_ms" in sql]
    ((aged, p),) = [
        (sql, p) for sql, p in ch.seen if sql.startswith("DELETE FROM loom.document_blobs")
    ]
    assert "now64(3)" in clock and "now64" not in aged  # a replicated table refuses it
    assert "created_at < fromUnixTimestamp64Milli({cutoff_ms:Int64})" in aged
    assert p["cutoff_ms"] == 1_000_000 - 3_600_000
    assert "location = ''" in aged and "mine" not in p, (
        "no bucket: only rows of the ClickHouse store"
    )
    assert not any("blob_uploads" in sql for sql, _ in ch.seen), "a spared one keeps its record"
    assert asyncio.run(blobs.delete("o", "ns", [], min_age_s=3600, ch=ch)).gone == 0


@pytest.mark.parametrize("postgres", [True, False])
def test_unreferenced_is_one_namespace_after_a_cursor(
    monkeypatch: pytest.MonkeyPatch, postgres: bool
) -> None:
    """The candidates read is bounded by the namespace on both sides of the NOT
    IN, so no statement scans every tenant's documents. Under the Postgres authority
    it is sequentially consistent, so a row published after the owed read is seen; under
    ClickHouse's there is no such read before it, and it costs no replica sync."""
    seen: dict[str, Any] = {}
    monkeypatch.setattr(pg, "enabled", lambda: postgres)

    class _Rec:
        async def query_all(self, sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
            seen["sql"], seen["params"] = sql, params
            seen["sequential"] = sequential_reads_active()
            return [{"sha": "a" * 64}]

    got = asyncio.run(blobs.unreferenced("o", "ns", 60, 10, after="0" * 64, ch=_Rec()))
    assert got == ["a" * 64] and seen["sequential"] is postgres
    sql = seen["sql"]
    assert "HAVING max(created_at) < now64(3) - INTERVAL {age:UInt32} SECOND" in sql
    # the originals, the documents naming them, and the uploads and jobs holding them;
    # under the Postgres authority the uploads and the jobs are Postgres's
    # (`uploads_holding`, `owed_originals`)
    assert sql.count("org = {org:String} AND namespace = {ns:String}") == (2 if postgres else 4)
    assert ("loom.knowledge_uploads" in sql) is not postgres
    assert ("loom.knowledge_ingestions" in sql) is not postgres
    assert "sha256 > {after:String}" in sql and "FROM loom.documents FINAL" in sql
    from server.knowledge.store.documents import LIVE_ORIGINAL_SQL

    assert LIVE_ORIGINAL_SQL in sql
    assert seen["params"] == {"org": "o", "ns": "ns", "after": "0" * 64, "age": 60, "lim": 10}


def test_under_postgres_an_unpublished_commits_original_is_spared_and_needed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A committed write whose document row has not landed (owed, or parked for an
    operator) names its new original only in Postgres: the sweep deletes the other
    candidates of the page and spares that one, its cursor moving past both, and the
    move's read counts it needed, however long the row takes. The owed read comes
    before each ClickHouse read it amends, so a row published between them is in the
    second."""
    owed_sha, gone_sha = "b" * 64, "c" * 64
    order: list[str] = []

    async def owed(org: str, ns: str) -> set[str]:
        assert (org, ns) == ("o", "ns")
        order.append("postgres")
        return {owed_sha}

    async def held(org: str, ns: str, shas: list[str]) -> set[str]:
        order.append("uploads")
        return set()

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg_documents, "owed_originals", owed)
    monkeypatch.setattr(pg_uploads, "held_among", held)

    async def unreferenced(org, ns, min_age_s, limit, *, after=""):
        order.append("clickhouse")
        return [owed_sha, gone_sha] if after == "" else []

    deleted: list[list[str]] = []

    async def delete(org, ns, shas, *, min_age_s=0):
        deleted.append(list(shas))
        return blobs.Deleted(len(shas))

    monkeypatch.setattr(blobs, "unreferenced", unreferenced)
    monkeypatch.setattr(blobs, "delete", delete)
    monkeypatch.setattr(blob_gc, "_BATCH", 2)
    assert asyncio.run(blob_gc.sweep_namespace("o", "ns", 60)) == 1
    assert deleted == [[gone_sha]]
    # A page, then the empty one after it.
    assert order == ["postgres", "clickhouse", "uploads", "postgres", "clickhouse"]
    order.clear()

    class _Rec:
        async def query_all(self, sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
            order.append("clickhouse")
            return []

    wanted = asyncio.run(blobs.needed("o", "ns", [owed_sha, "d" * 64], ch=_Rec()))
    assert wanted == {owed_sha} and order == ["postgres", "uploads", "clickhouse"]


def test_upload_records_are_forgotten_a_bounded_number_of_keys_per_statement() -> None:
    sent: list[int] = []

    class _Recorder:
        async def query_one(self, sql: str, params: dict[str, Any]) -> dict[str, Any]:
            return {"cutoff_ms": 0}

        async def query_all(self, sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
            return []  # no row holds any of the keys

        async def execute(self, sql: str, params: dict[str, Any]) -> None:
            assert sql.startswith("DELETE FROM loom.blob_uploads")
            sent.append(len(params["keys"]))

    from server.core.ch_params import chunks

    keys = [("o", "ns", f"{i:064x}") for i in range(2000)]  # more than one parameter carries
    asyncio.run(blobs.forget_uploads(keys, 3600, ch=_Recorder()))
    assert sent == [len(c) for c in chunks(keys)] and len(sent) > 1 and sum(sent) == len(keys)
    before = len(sent)
    asyncio.run(blobs.forget_uploads([], 3600, ch=_Recorder()))
    assert len(sent) == before, "no keys, no statement"


def test_a_held_copy_records_no_location() -> None:
    """The copy's bytes are a ClickHouse row: its upload record locates no object, so no
    other user's erasure keeps one for it."""
    records: list[dict[str, Any]] = []

    class _Copy(_CH):
        async def insert(
            self, table: str, rows: list[dict[str, Any]], settings: Any = None
        ) -> None:
            assert table == "loom.blob_uploads"
            records.extend(rows)

        async def execute(self, sql: str, params: dict[str, Any], **kw: Any) -> None:
            assert sql.startswith("INSERT INTO loom.document_blobs")
            self.rows[(params["org"], params["to_ns"], params["sha"])] = b"abc"

    sha = hashlib.sha256(b"abc").hexdigest()
    copied = asyncio.run(blobs.copy_held("o", "a", sha, "b", size=3, uploader="bob", ch=_Copy()))
    assert copied and [r["location"] for r in records] == [""]
