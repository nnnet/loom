"""`loom authority migrate --precopy` against a real ClickHouse and Postgres: memory,
documents, datasets and refusals written through the ClickHouse-authority write path are
copied into an empty Postgres; `memory.get`, the document heads and what they serve, the
dataset catalog and the refusal check over the copy, under the Postgres authority, answer
what they answered over ClickHouse, and the copied revisions equal ClickHouse's history
field by field. A second pass copies only what changed, a lightweight UPDATE counts as a
change, an erased document head is left out, an erasure and a redaction reach the copy, and
verification catches each wrong copy. `--abort` empties the copy and deletes its marker,
also when run again after a stop, and a pass that lost its lock writes nothing after it.

The test owns its ClickHouse database pair and its Postgres database: a pass reads the whole
deployment and binds the Postgres it fills to it."""

from __future__ import annotations

import asyncio
import contextlib
import os
import random
import re
import string
import subprocess
import sys
import uuid
from collections.abc import AsyncIterator, Iterator
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest

from server.cli import authority_mover as mover
from server.core import authority_copy, pg, pg_profile
from server.core import ch as ch_core
from server.knowledge.api.models_knowledge import KnowledgeAddInput, KnowledgeDeleteInput
from server.knowledge.app.writes import handle_knowledge_add, handle_knowledge_delete
from server.knowledge.domain.live_chunks import live_chunk_sql
from server.knowledge.domain.serving import serves
from server.knowledge.store import datasets as datasets_repo
from server.knowledge.store import documents as documents_repo
from server.knowledge.store import pg_datasets, pg_documents
from server.memory.api.models_crud import (
    MemoryDeleteInput,
    MemoryGetInput,
    MemoryRedactInput,
    MemorySetInput,
)
from server.memory.app.curation import handle_memory_redact
from server.memory.app.handlers import handle_memory_delete, handle_memory_get
from server.memory.app.write import handle_memory_set
from server.settings import settings
from tests.fixtures.previous_usage_fold import fold_alter
from tests.integration._pg_database import create_database, drop_database
from tests.integration._resources import ch_client_from_env, unique_org
from tests.unit.document_admission import admitting

ROOT = Path(__file__).resolve().parents[2]
AGENT = "mover-agent"
NAMESPACES = ("mover-a", "mover-b")


@pytest.fixture(scope="module")
def clickhouse_databases() -> Iterator[tuple[str, str]]:
    """A ClickHouse database pair of this module's own, migrated under the ClickHouse
    authority: the layout `loom authority migrate` copies from, whatever the job's
    LOOM_STORAGE_AUTHORITY."""
    from server.core.schema import migrate

    for name in ("LOOM_PG_DSN", "LOOM_CH_HOST"):
        os.environ.get(name) or pytest.skip(f"{name} not set")
    suffix = uuid.uuid4().hex
    names = (f"loom_it_mover_{suffix}", f"loom_it_movert_{suffix}")
    admin = ch_client_from_env(database="")
    created: list[str] = []
    try:
        for name in names:
            admin.command(f"CREATE DATABASE {name}")
            created.append(name)
        with pytest.MonkeyPatch.context() as patch:
            patch.setattr(settings, "ch_database", names[0])
            patch.setattr(settings, "ch_telemetry_database", names[1])
            patch.setattr(settings, "storage_authority", "clickhouse")
            normal_client = migrate.client
            bootstrap = normal_client()
            patch.setattr(
                migrate, "client", lambda **kwargs: normal_client(**kwargs) if kwargs else bootstrap
            )
            try:
                assert migrate.main([]) == 0
            finally:
                bootstrap.close()
        yield names
    finally:
        for name in reversed(created):
            with contextlib.suppress(Exception):
                admin.command(f"DROP DATABASE {name} SYNC")
        admin.close()


@pytest.fixture
async def stores(
    monkeypatch: pytest.MonkeyPatch, clickhouse_databases: tuple[str, str]
) -> AsyncIterator[Any]:
    """A ClickHouse-authority deployment on the module's databases, and an empty
    Postgres for its copy; yields the connected ClickHouse client."""
    admin_dsn = os.environ["LOOM_PG_DSN"]
    name, dsn = await create_database(admin_dsn)
    for setting, value in {
        "storage_authority": "clickhouse",
        "boot_migrate": True,
        "pg_dsn": dsn,
        "ch_cluster": "",
        "ch_database": clickhouse_databases[0],
        "ch_telemetry_database": clickhouse_databases[1],
        "retention_memory_days": 0,
        "retention_memory_embeddings_days": 0,
        "retention_documents_days": 0,
    }.items():
        monkeypatch.setattr(settings, setting, value)
    await pg.close_pool()
    ch = ch_core.CHClient()
    monkeypatch.setattr(ch_core, "_ch", ch)
    await ch.connect()
    # The last test's marker names the copy in its own Postgres: this one starts afresh.
    await ch.execute(f"TRUNCATE TABLE {clickhouse_databases[0]}.authority_copy")
    try:
        await pg_profile.require_authority(ch)
        yield ch
    finally:
        await pg.close_pool()
        await ch.disconnect()
        if sys.exception() is None:
            await drop_database(admin_dsn, name)
        else:
            with contextlib.suppress(Exception):
                await drop_database(admin_dsn, name)


async def _pass(ch: Any) -> mover.Report:
    """A pass as `--precopy` runs it: under the pass lock, the copy bound and marked."""
    async with mover.pass_lock():
        ch_authority = await mover.ch_record(ch)
        marked = await authority_copy.marker(ch)
        copy = await mover.bind_postgres(ch_authority, marked)
        if marked is None:
            await mover.mark(ch, copy)
        return await mover.precopy(ch, copy, threads=2)


def _set(org: str, ns: str, key: str, value: Any, **more: Any) -> MemorySetInput:
    return MemorySetInput(org=org, namespace=ns, agent=AGENT, memory_key=key, value=value, **more)


async def _write(org: str) -> dict[str, Any]:
    """Sets, revisions, a delete and a conflicting write in each namespace: the keys
    written, and one revised key's first version for a redaction."""
    first: dict[str, Any] = {}
    for ns in NAMESPACES:
        for i in range(6):
            out = await handle_memory_set(_set(org, ns, f"k{i}", f"fact {i} in {ns}"))
            first.setdefault(ns, out)
        await handle_memory_set(_set(org, ns, "k0", {"revised": True, "in": ns}))
        await handle_memory_set(_set(org, ns, "k1", f"fact one revised in {ns}", tags=["t"]))
        await handle_memory_delete(
            MemoryDeleteInput(org=org, namespace=ns, agent=AGENT, memory_key="k2")
        )
    # A user's profile version, whose payload the clearing pass keeps.
    await handle_memory_set(
        MemorySetInput(
            org=org,
            namespace=NAMESPACES[0],
            agent="-",
            memory_key="profile/language",
            value="prefers short answers",
            memory_type="profile",
        )
    )
    return first


def _plain(out: Any) -> dict[str, Any]:
    """A read's answer without what a read itself changes or times."""
    data: dict[str, Any] = out.model_dump(mode="json")
    for volatile in ("recall_count", "last_recalled_at", "served_count", "last_served_at"):
        data.pop(volatile, None)
    return data


async def _reads(org: str) -> dict[tuple[str, str], Any]:
    """Every key's `memory.get` answer. `memory.history` reads ClickHouse's history under
    either authority, so the revisions are compared field by field instead
    (`_revisions_match`)."""
    out: dict[tuple[str, str], Any] = {}
    for ns in NAMESPACES:
        for i in range(6):
            got = await handle_memory_get(
                MemoryGetInput(org=org, namespace=ns, agent=AGENT, memory_key=f"k{i}")
            )
            out[(ns, f"k{i}")] = _plain(got)
    return out


async def _over_the_copy(monkeypatch: pytest.MonkeyPatch, org: str) -> dict[Any, Any]:
    """`_reads` under the Postgres authority, reading the copy."""
    with monkeypatch.context() as patch:
        patch.setattr(settings, "storage_authority", "postgres")
        return await _reads(org)


async def _copy_rows(org: str) -> dict[str, int]:
    out = {}
    for table in ("memory_current", "memory_revisions"):
        out[table] = int(
            await pg.fetchval(f"SELECT count(*) FROM loom.{table} WHERE org = $1", org)
        )
    return out


_REVISION_FIELDS = (
    "namespace, memory_id, version, content_sha256, status, redacted_at, actor, "
    "source_class, agent, user_id, session_id, memory_key"
)


def _hash_text(value: Any) -> str:
    """A `FixedString(64)` hash as the driver answers it, as text."""
    text = value.decode() if isinstance(value, bytes) else str(value)
    return text.rstrip("\x00")


def _instant(value: Any) -> Any:
    """A time as a UTC instant to the second: the copy's `redacted_at` is ISO text."""
    if isinstance(value, str):
        value = datetime.fromisoformat(value)
    if isinstance(value, datetime):
        return (value.astimezone(UTC) if value.tzinfo else value.replace(tzinfo=UTC)).replace(
            microsecond=0
        )
    return value


async def _revisions_match(ch: Any, org: str) -> list[tuple[Any, ...]]:
    """The org's revisions in the copy, which must equal ClickHouse's `memory_versions
    FINAL` field by field; returns them."""
    clickhouse = sorted(
        (
            r["namespace"],
            str(r["memory_id"]),
            int(r["version"]),
            _hash_text(r["content_sha256"]),
            str(r["status"]),
            _instant(r["redacted_at"]),
            *(r[c] for c in ("actor", "source_class", "agent", "user_id", "session_id")),
            r["memory_key"],
        )
        for r in await ch.query_all(
            f"SELECT {_REVISION_FIELDS} FROM loom.memory_versions FINAL WHERE org = {{org:String}}",
            params={"org": org},
        )
    )
    copy = sorted(
        (
            r["namespace"],
            str(r["memory_id"]),
            int(r["version"]),
            r["content_sha256"],
            r["status"],
            _instant(r["redacted_at"]),
            *(r[c] for c in ("actor", "source_class", "agent", "user_id", "session_id")),
            r["memory_key"],
        )
        for r in await pg.fetch(
            f"SELECT {_REVISION_FIELDS} FROM loom.memory_revisions WHERE org = $1", org
        )
    )
    assert copy == clickhouse
    return copy


async def _seq_order(org: str) -> None:
    """Each namespace's revisions take seq 1..n in the documented order."""
    order = ("version", "memory_id", "agent", "user_id", "session_id", "memory_key")
    for ns in NAMESPACES:
        rows = await pg.fetch(
            f"SELECT seq, {', '.join(order)} FROM loom.memory_revisions "
            "WHERE org = $1 AND namespace = $2 ORDER BY seq",
            org,
            ns,
        )
        assert [r["seq"] for r in rows] == list(range(1, len(rows) + 1))
        keys = [tuple(str(r[c]) if c == "memory_id" else r[c] for c in order) for r in rows]
        assert keys == sorted(keys), ns


async def _payloads_as_the_clearing_pass_keeps_them(org: str) -> None:
    """A migrated revision keeps its payload exactly where `pg_memory.CLEARABLE` would
    never clear it: no clearable payload, and the profile's kept."""
    from server.memory.store.pg_memory import CLEARABLE

    clearable = await pg.fetchval(
        f"SELECT count(*) FROM loom.memory_revisions WHERE org = $1 AND {CLEARABLE}", org
    )
    kept = await pg.fetchval(
        "SELECT count(*) FROM loom.memory_revisions WHERE org = $1 AND row IS NOT NULL", org
    )
    assert clearable == 0 and kept >= 1, (clearable, kept)


async def _heads(org: str) -> list[tuple[Any, ...]]:
    rows = await pg.fetch(
        "SELECT namespace, memory_key, version, seq, content_sha256 FROM loom.memory_current "
        "WHERE org = $1 ORDER BY namespace, memory_key",
        org,
    )
    return [tuple(r) for r in rows]


DOCS = ("docs/0.md", "docs/1.md", "docs/2.md")


def _catalog(org: str, ns: str, doc_version: int, **fields: Any) -> dict[str, Any]:
    return datasets_repo.dataset_row(
        None,
        **{
            "org": org,
            "namespace": ns,
            "source_uri": DOCS[2],
            "dataset_id": "ds_sales",
            "doc_version": doc_version,
            "snapshot_id": 1,
            "revision": 1,
            "table_id": "t1",
            "position": 0,
            "name": "sales",
            "sheet": "",
            "row_start": 1,
            "row_end": 3,
            "schema": "[]",
            "schema_state": "needs_clarification",
            "clarifications": "[]",
            "row_count": 2,
            "rejected_rows": 0,
            "rejected": "[]",
            "complete": True,
            "artifact_sha256": "a" * 64,
            "agent": "-",
            "user_id": "uploader",
            "session_id": "-",
            "actor": "user:uploader",
            "source_class": "imported",
            **fields,
        },
    )


async def _write_knowledge(org: str, namespaces: tuple[str, ...] = NAMESPACES) -> None:
    """In each namespace: three documents, one revised by an add that keeps the older
    revision's chunks (as the ClickHouse authority's add does), one deleted by its writer,
    and the catalog row of a dataset of the third."""
    for ns in namespaces:
        for i, uri in enumerate(DOCS):
            await handle_knowledge_add(
                KnowledgeAddInput(
                    org=org,
                    namespace=ns,
                    source_uri=uri,
                    content=f"document {i} in {ns}",
                    title=f"Doc {i}",
                    tags=["t"],
                    metadata={"i": i},
                )
            )
        await handle_knowledge_add(
            KnowledgeAddInput(
                org=org, namespace=ns, source_uri=DOCS[0], content=f"document 0 revised in {ns}"
            )
        )
        await handle_knowledge_delete(
            KnowledgeDeleteInput(org=org, namespace=ns, source_uri=DOCS[1])
        )
        third = await documents_repo.get_one(org, ns, DOCS[2])
        assert third is not None
        await datasets_repo.insert_catalog([_catalog(org, ns, third.version)])


async def _documents(org: str) -> dict[tuple[str, str], Any]:
    """Every source's latest row under the ClickHouse authority, deleted ones too."""
    out = {}
    for ns in NAMESPACES:
        for uri in DOCS:
            got = await documents_repo.get_one(org, ns, uri, include_superseded=True)
            if got is not None:
                out[(ns, uri)] = got.model_dump()
    return out


async def _copied_heads(org: str) -> dict[tuple[str, str], Any]:
    """Every head the copy holds, as a read under the Postgres authority hydrates it."""
    out = {}
    for ns in NAMESPACES:
        for uri, head in (await pg_documents.heads(org, ns, list(DOCS))).items():
            out[(ns, uri)] = documents_repo._hydrate(head.row).model_dump()
    return out


async def _live_chunks(ch: Any, org: str) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = await ch.query_all(
        "SELECT namespace, source_uri, chunk_idx, doc_version, "
        "JSONExtractUInt(chunk_metadata, 'revision') AS revision FROM loom.chunks "
        "WHERE org = {org:String} AND namespace IN {namespaces:Array(String)} AND "
        + live_chunk_sql(namespaces="namespaces"),
        params={"org": org, "namespaces": list(NAMESPACES)},
    )
    return rows


def _chunk(c: dict[str, Any]) -> tuple[Any, ...]:
    return (c["namespace"], c["source_uri"], int(c["chunk_idx"]), int(c["doc_version"]))


async def _served_match(ch: Any, org: str, documents: dict[tuple[str, str], Any]) -> None:
    """The copy's heads serve every chunk ClickHouse serves of their revision, and no other:
    a non-replace add's older revision's chunks, which the ClickHouse authority keeps
    serving, are never served again (the documented difference)."""
    live = await _live_chunks(ch, org)
    heads = await pg_documents.serving(org, list(documents))
    clickhouse = {
        _chunk(c)
        for c in live
        if (doc := documents.get((c["namespace"], c["source_uri"])))
        and doc["superseded_at"] is None
    }
    of_revision = {
        _chunk(c)
        for c in live
        if _chunk(c) in clickhouse
        and int(c["revision"]) in (0, documents[(c["namespace"], c["source_uri"])]["revision"])
    }
    served = {
        _chunk(c)
        for c in live
        if serves(
            heads.get((c["namespace"], c["source_uri"])), int(c["revision"]), int(c["doc_version"])
        )
    }
    assert served == of_revision and served, (served, clickhouse)


async def _catalogs(ch: Any, org: str, documents: dict[tuple[str, str], Any]) -> list[Any]:
    """The third document's catalog under the ClickHouse authority."""
    return [
        await datasets_repo._at_version_ch(
            org, ns, DOCS[2], documents[(ns, DOCS[2])]["version"], "", ch
        )
        for ns in NAMESPACES
    ]


async def _copied_catalogs(org: str, documents: dict[tuple[str, str], Any]) -> list[Any]:
    return [
        await pg_datasets.at_version(org, ns, DOCS[2], documents[(ns, DOCS[2])]["version"])
        for ns in NAMESPACES
    ]


async def _refused(ch: Any, org: str) -> list[bool]:
    """Whether the refusal check refuses each namespace's deleted value, and a value never
    deleted."""
    from server.memory.store import refusals

    return [
        await refusals.refused_values(ch, (org, ns, "-"), [value], erasure_only=False)
        for ns in NAMESPACES
        for value in (f"fact 2 in {ns}", f"a fact never written in {ns}")
    ]


async def _refusal_keys(ch: Any, org: str) -> tuple[int, int]:
    """The org's distinct refusal keys in ClickHouse, and the copy's refusals."""
    held = await ch.query_one(
        f"SELECT count() AS n FROM (SELECT DISTINCT {', '.join(mover.REFUSAL_KEY)} "
        "FROM loom.memory_refusals WHERE org = {org:String})",
        params={"org": org},
    )
    copied = await pg.fetchval(
        "SELECT count(*) FROM loom.memory_refusals WHERE org = $1 AND kind <> 'unmarked'", org
    )
    return int(held["n"]), int(copied)


async def _long_literals(ch: Any, org: str) -> dict[str, Any]:
    """Two long literal refusals in ClickHouse, one with its mark and one without, as builds
    before the mark recorded it; returns the one without."""
    row = {
        "org": org,
        "namespace": NAMESPACES[0],
        "agent": AGENT,
        "user_id": "-",
        "session_id": "-",
        "scope_kind": "identity",
        "scope_value": NAMESPACES[0],
        "actor": "process:memory_refusal",
        "source_class": "derived",
        "kind": "literal",
        "units": 40,
        "digest": "cd" * 32,
    }
    marked = {**row, "digest": "ef" * 32}
    await ch.insert(
        "loom.memory_refusals",
        [row, marked, {**marked, "kind": "anchored"}],
        settings={"async_insert": 0, "wait_for_async_insert": 1},
    )
    return row


@pytest.mark.asyncio
async def test_a_precopy_serves_the_documents_catalog_and_refusals_clickhouse_served(
    stores: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a copied document head differs from ClickHouse's row in any field a read
    answers, serves a chunk ClickHouse does not or drops one of its revision, when the
    catalog or the refusal check over the copy answers otherwise, when a pass copies a unit
    nothing changed in, when a refusal added to an org already copied fails the org's copy
    on the keys Postgres holds, or when a long literal without its mark is copied without
    the 'unmarked' hint a Postgres writer adds beside it, or a marked one with a hint, its
    mark read on an earlier page."""
    org = unique_org("mover-knowledge")
    await _write(org)
    literal = await _long_literals(stores, org)
    await _write_knowledge(org)
    documents = await _documents(org)
    assert documents[(NAMESPACES[0], DOCS[1])]["superseded_at"] is not None
    catalogs = await _catalogs(stores, org, documents)
    assert all(catalogs)
    refused = await _refused(stores, org)
    assert refused == [True, False, True, False]

    with monkeypatch.context() as patch:
        # One row a page: a literal's mark is read on an earlier page.
        patch.setattr(mover, "PAGE_ROWS", 1)
        report = await _pass(stores)
    assert report.orgs >= 1
    # The writer's tombstone is copied, deleted: not left out as an erased head (the pass's
    # count of those covers every org in the module's databases).
    assert await _copied_heads(org) == documents
    await _served_match(stores, org, documents)
    with monkeypatch.context() as patch:
        patch.setattr(settings, "storage_authority", "postgres")
        assert await _copied_catalogs(org, documents) == catalogs
        assert await _refused(stores, org) == refused
    held, copied = await _refusal_keys(stores, org)
    assert held == copied > 0
    hinted = await pg.fetch(
        "SELECT units, digest FROM loom.memory_refusals WHERE org = $1 AND kind = 'unmarked'",
        org,
    )
    assert [(h["units"], h["digest"]) for h in hinted] == [(literal["units"], literal["digest"])]

    again = await _pass(stores)
    assert (again.scopes, again.orgs) == (0, 0), "a pass recopied units nothing changed in"

    await handle_knowledge_add(
        KnowledgeAddInput(
            org=org, namespace=NAMESPACES[1], source_uri=DOCS[2], content="document 2 again"
        )
    )
    changed = await _pass(stores)
    assert (changed.scopes, changed.orgs) == (1, 0)
    assert await _copied_heads(org) == await _documents(org)

    await handle_memory_delete(
        MemoryDeleteInput(org=org, namespace=NAMESPACES[0], agent=AGENT, memory_key="k3")
    )
    refused_again = await _pass(stores)
    assert (refused_again.scopes, refused_again.orgs) == (1, 1)
    held_again, copied_again = await _refusal_keys(stores, org)
    assert held_again == copied_again > copied


@pytest.mark.asyncio
async def test_a_deleted_document_head_an_erasure_reached_is_left_out(stores: Any) -> None:
    """Fails when the copy keeps a document head an erasure of an older build stamped
    deleted in place, whose row still holds the erased text, or counts none left out."""
    org = unique_org("mover-doc-erased")
    ns = NAMESPACES[0]
    await _write_knowledge(org, (ns,))
    await _write_knowledge(org, (NAMESPACES[1],))
    # Every other change copied first: the pass's count covers every org in the module's
    # databases, such as one an earlier test's erasure finished in after its last pass.
    await _pass(stores)
    # The erasure's stamp lands in a later second than the versions. Such an erasure stamped
    # the scope's chunks and documents; this build's erasure deletes them.
    await asyncio.sleep(1.1)
    for table, stamp in (("chunks", "doc_superseded_at"), ("documents", "superseded_at")):
        await stores.execute(
            f"ALTER TABLE loom.{table} UPDATE {stamp} = now() WHERE org = {{org:String}} "
            f"AND namespace = {{ns:String}} AND {stamp} IS NULL SETTINGS mutations_sync = 2",
            params={"org": org, "ns": ns},
        )
    report = await _pass(stores)
    assert report.left_out == len(DOCS)
    heads = await pg.fetch(
        "SELECT namespace, source_uri, deleted FROM loom.knowledge_heads WHERE org = $1 "
        "ORDER BY namespace, source_uri",
        org,
    )
    assert [tuple(r) for r in heads] == [
        (NAMESPACES[1], DOCS[0], False),
        (NAMESPACES[1], DOCS[1], True),
        (NAMESPACES[1], DOCS[2], False),
    ]


@pytest.mark.asyncio
async def test_a_precopy_serves_what_clickhouse_served(
    stores: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a copied head or revision differs from ClickHouse's in any field a read
    answers, when a scope with no documents copies a document head or catalog row, or when a
    pass copies a scope nothing changed in."""
    org = unique_org("mover")
    await _write(org)
    over_clickhouse = await _reads(org)

    await _pass(stores)
    assert await _over_the_copy(monkeypatch, org) == over_clickhouse
    await _revisions_match(stores, org)
    await _seq_order(org)
    await _payloads_as_the_clearing_pass_keeps_them(org)
    # A memory-only org: no document head or catalog row out of an empty read.
    for table in ("knowledge_heads", "knowledge_datasets"):
        assert await pg.fetchval(f"SELECT count(*) FROM loom.{table} WHERE org = $1", org) == 0

    again = await _pass(stores)
    assert again.scopes == 0, "a pass recopied scopes nothing changed in"
    # Every partition read is recorded at its part set, so the next pass skips it.
    unsettled = await pg.fetchval(
        "SELECT count(*) FROM loom.authority_mover_scopes WHERE parts = ''"
    )
    assert unsettled == 0

    await handle_memory_set(_set(org, NAMESPACES[0], "k3", "fact three revised"))
    changed = await _pass(stores)
    assert changed.scopes == 1
    assert await _over_the_copy(monkeypatch, org) == await _reads(org)
    await _revisions_match(stores, org)


@pytest.mark.asyncio
async def test_an_export_right_after_a_move_keeps_the_usage_counts(
    stores: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when the copy takes a head's counters as its write left them: the usage fold
    does not raise `loom.memory`'s, and Postgres has no counter row for the memory until
    its next usage event, so the export and the snapshot would serve the write's counts."""
    from server.cli import instance_export
    from server.memory.app import snapshot_rows

    org, ns = unique_org("mover"), NAMESPACES[0]
    written = await handle_memory_set(_set(org, ns, "recalled", "a fact agents recall"))
    await handle_memory_set(_set(org, ns, "quiet", "a fact nobody recalls"))
    recalled = datetime(2030, 1, 2, 3, 4, 5)
    await stores.insert(
        "loom.memory_usage_totals",
        [
            {
                "org": org,
                "namespace": ns,
                "memory_id": written.memory_id,
                "evidence_count": 2,
                "recall_count": 50,
                "last_recalled_at": recalled,
                "bumped_at": recalled,
            }
        ],
    )
    await _pass(stores)

    with monkeypatch.context() as patch:
        patch.setattr(settings, "storage_authority", "postgres")
        exported = [r async for r in instance_export.memory_heads(stores, org, ns)]
        snapshot = await snapshot_rows.read_namespace(stores, org=org, namespace=ns)
    expected = {"recalled": (3, 50, recalled), "quiet": (1, 0, None)}
    for rows in (exported, snapshot):
        assert {
            r["memory_key"]: (
                r["evidence_count"],
                r["recall_count"],
                r["last_recalled_at"] and _instant(r["last_recalled_at"]).replace(tzinfo=None),
            )
            for r in rows
        } == expected


@pytest.mark.asyncio
async def test_a_pass_over_unchanged_partitions_reads_none_of_them(
    stores: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a pass recomputes the fingerprints of a partition whose part set did
    not change since the pass that read it."""
    org = unique_org("mover-skip")
    read: list[str] = []
    real = mover._partition_fingerprints

    async def counted(ch: Any, table: str, partition: str, *rest: Any) -> Any:
        read.append(partition)
        return await real(ch, table, partition, *rest)

    # A background merge between the passes changes a part set, and the partition is
    # then read again by design.
    tables = [f"{settings.ch_database}.{t}" for t in mover.FINGERPRINTED]
    for table in tables:
        await stores.execute(f"SYSTEM STOP MERGES {table}")
    try:
        await _write(org)
        await _pass(stores)
        monkeypatch.setattr(mover, "_partition_fingerprints", counted)
        await _pass(stores)
        assert read == []
        # A write changes its partition's part set: that partition is read again.
        await handle_memory_set(_set(org, NAMESPACES[0], "later", "a later fact"))
        assert (await _pass(stores)).scopes == 1
        assert read
    finally:
        for table in tables:
            await stores.execute(f"SYSTEM START MERGES {table}")


@pytest.mark.asyncio
async def test_a_partition_the_scope_left_leaves_no_mover_row(stores: Any) -> None:
    """Fails when the empty pending row of a partition the scope no longer holds rows in
    survives verification, which counts the scope as changed on every pass."""
    org = unique_org("mover-left")
    await _write(org)
    await _pass(stores)
    await pg.execute(
        "INSERT INTO loom.authority_mover_scopes "
        "(org, namespace, source_table, partition_id, fingerprint, parts) "
        "VALUES ($1, $2, 'memory', '190001', 'f1:1:1:1', 'gone')",
        org,
        NAMESPACES[0],
    )
    assert (await _pass(stores)).scopes == 1
    left = await pg.fetch(
        "SELECT partition_id, fingerprint FROM loom.authority_mover_scopes "
        "WHERE org = $1 AND (partition_id = '190001' OR NOT fingerprint LIKE 'f1:%')",
        org,
    )
    assert left == []
    assert (await _pass(stores)).scopes == 0


@pytest.mark.asyncio
async def test_a_live_head_read_without_its_revision_refuses_and_keeps_the_copy(
    stores: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a copy that read a live head and not its revision commits: the head
    is dropped, and its count with it, so verification cannot see the loss."""
    monkeypatch.setattr(mover, "TORN_WAIT_S", 0.0)
    org = unique_org("mover-torn")
    await _write(org)
    await _pass(stores)
    before = await _heads(org)
    head = await handle_memory_set(_set(org, NAMESPACES[0], "k5", "fact five revised"))
    await stores.execute(
        "ALTER TABLE loom.memory_versions DELETE WHERE org = {org:String} "
        "AND version = {v:UInt64} SETTINGS mutations_sync = 2",
        params={"org": org, "v": int(head.version)},
    )
    try:
        with pytest.raises(mover.Refused, match="heads read without their revision"):
            await _pass(stores)
        assert await _heads(org) == before
    finally:
        # A later write gives the head its revision again: the other cases' passes read
        # this database too.
        await handle_memory_set(_set(org, NAMESPACES[0], "k5", "fact five again"))


@pytest.mark.asyncio
async def test_verification_names_each_way_a_copy_can_be_wrong(stores: Any) -> None:
    """Fails when `verify_scope` passes a copy whose revisions, heads, document heads or
    catalog rows hash differently or are missing, whose revisions are misnumbered, whose
    head points at no revision, or that owes a memory or a document delivery."""
    org = unique_org("mover-verify")
    await _write(org)
    await _write_knowledge(org, (NAMESPACES[0],))
    await _pass(stores)
    copy = await authority_copy.marker(stores)
    assert copy is not None
    scope = (org, NAMESPACES[0])
    pin = mover.ServerPin()
    tampers = [
        (
            "revisions read back",
            "UPDATE loom.memory_revisions SET status = 'superseded' "
            "WHERE org = $1 AND namespace = $2 AND seq = 1",
        ),
        (
            "numbered out of seq order",
            "UPDATE loom.memory_revisions SET seq = seq + 1000 "
            "WHERE org = $1 AND namespace = $2 AND seq = 1",
        ),
        (
            "point at no revision",
            "UPDATE loom.memory_current SET seq = 999999 "
            "WHERE org = $1 AND namespace = $2 AND memory_key = 'k3'",
        ),
        (
            "a delivery is owed",
            "INSERT INTO loom.memory_deliveries "
            "(org, namespace, seq, targets, lease_until) VALUES ($1, $2, 1, 1, now())",
        ),
        (
            "heads read back",
            "UPDATE loom.memory_current SET content_sha256 = repeat('0', 64) "
            "WHERE org = $1 AND namespace = $2 AND memory_key = 'k3'",
        ),
        (
            "heads read back",
            "DELETE FROM loom.memory_current WHERE org = $1 AND namespace = $2 "
            "AND memory_key = 'k3'",
        ),
        (
            "document heads read back",
            'UPDATE loom.knowledge_heads SET row = row || \'{"title": "tampered"}\' '
            "WHERE org = $1 AND namespace = $2",
        ),
        (
            "catalog rows read back",
            "DELETE FROM loom.knowledge_datasets WHERE org = $1 AND namespace = $2",
        ),
        (
            "a delivery is owed",
            "INSERT INTO loom.knowledge_deliveries "
            "(org, namespace, source_uri, version, user_id, row, targets, lease_until) "
            "VALUES ($1, $2, 'owed', 1, '-', '{}', 1, now())",
        ),
    ]
    for problem, tamper in tampers:
        copied = await mover.copy_scope(stores, copy, scope, {}, 2, pin)
        assert await mover.verify_scope(copy, scope, copied) == []
        await pg.execute(tamper, *scope)
        problems = await mover.verify_scope(copy, scope, copied)
        assert any(problem in p for p in problems), (problem, problems)
        await pg.execute("DELETE FROM loom.memory_deliveries WHERE org = $1", org)
        await pg.execute("DELETE FROM loom.knowledge_deliveries WHERE org = $1", org)


@pytest.mark.asyncio
async def test_a_second_pass_refuses_while_one_runs(stores: Any) -> None:
    """Fails when a pass starts while another `loom authority migrate` command holds this
    Postgres's pass lock: two passes would copy into one copy at once."""
    await _pass(stores)
    async with pg.connection() as other:
        assert await other.fetchval("SELECT pg_try_advisory_lock($1)", mover._PASS_LOCK)
        try:
            with pytest.raises(mover.Refused, match="another `loom authority migrate` command"):
                await _pass(stores)
        finally:
            await other.execute("SELECT pg_advisory_unlock($1)", mover._PASS_LOCK)


@pytest.mark.asyncio
async def test_a_lightweight_update_is_a_change_the_next_pass_copies(
    stores: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a pass skips a partition whose only change is a patch part, which
    leaves the data partition's part set as it was."""
    org = unique_org("mover-patch")
    await _write(org)
    await _pass(stores)
    await stores.execute(
        "UPDATE loom.memory SET pinned = 1 WHERE org = {org:String} "
        "AND namespace = {ns:String} AND memory_key = 'k4'",
        params={"org": org, "ns": NAMESPACES[1]},
    )
    report = await _pass(stores)
    assert report.scopes == 1
    pinned = await pg.fetchval(
        "SELECT row->>'pinned' FROM loom.memory_current "
        "WHERE org = $1 AND namespace = $2 AND memory_key = 'k4'",
        org,
        NAMESPACES[1],
    )
    assert pinned in ("1", "true")


@pytest.mark.asyncio
async def test_a_redaction_reaches_the_copy_and_the_next_pass_copies_it_again(
    stores: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a redaction under the ClickHouse authority leaves the redacted text in
    the copy, or when the next pass does not copy the namespace again."""
    org = unique_org("mover-redact")
    first = await _write(org)
    await _pass(stores)
    ns = NAMESPACES[0]
    redacted = first[ns]
    redact = MemoryRedactInput(
        org=org, memory_id=redacted.memory_id, version=redacted.version, reason="leaked"
    )
    # A replica without the copy's Postgres answers an error once ClickHouse is scrubbed;
    # the caller's retry, on a replica with it, removes the namespace from the copy.
    dsn = settings.pg_dsn
    monkeypatch.setattr(settings, "pg_dsn", "")
    with pytest.raises(RuntimeError, match="set LOOM_PG_DSN"):
        await handle_memory_redact(redact)
    monkeypatch.setattr(settings, "pg_dsn", dsn)
    scrubbed_first = await stores.query_one(
        "SELECT redacted_at FROM loom.memory_versions FINAL WHERE org = {org:String} "
        "AND memory_id = {id:UUID} AND version = {v:UInt64}",
        params={"org": org, "id": str(redacted.memory_id), "v": int(redacted.version)},
    )
    assert scrubbed_first and scrubbed_first["redacted_at"] is not None, (
        "the redaction reached the copy before it scrubbed ClickHouse"
    )
    assert await pg.fetchval(
        "SELECT count(*) FROM loom.memory_current WHERE org = $1 AND namespace = $2", org, ns
    ), "the failed redaction removed the namespace from the copy"
    await handle_memory_redact(redact)
    rows = await _copy_rows(org)
    held = int(
        await pg.fetchval(
            "SELECT count(*) FROM loom.memory_current WHERE org = $1 AND namespace = $2",
            org,
            ns,
        )
    )
    assert held == 0, "the redaction left the namespace's heads in the copy"
    assert rows["memory_current"] > 0, "the redaction removed another namespace"

    report = await _pass(stores)
    assert report.scopes == 1
    assert await _over_the_copy(monkeypatch, org) == await _reads(org)
    revisions = await _revisions_match(stores, org)
    scrubbed = [
        r for r in revisions if r[1] == str(redacted.memory_id) and r[2] == int(redacted.version)
    ]
    assert len(scrubbed) == 1 and scrubbed[0][5] is not None, "the copy lost the redaction"


@pytest.mark.asyncio
async def test_a_users_erasure_step_removes_their_namespaces_from_the_copy(
    stores: Any,
) -> None:
    """Fails when the erasure saga's copy step leaves a row of the erased user."""
    from server.erasure.app import saga_steps

    org = unique_org("mover-erase")
    user = "erased-user"
    for ns in NAMESPACES:
        await handle_memory_set(_set(org, ns, "kept", "another user's fact"))
    await handle_memory_set(_set(org, NAMESPACES[1], "theirs", "their fact", user_id=user))
    await _pass(stores)
    from server.erasure.store import census

    # Before the step the census finds the user in the copy, and reopens the step.
    spellings = await saga_steps.census_spellings(org, "user_id", user)
    before = await census.residue_census(org, "user_id", user, ch=stores, spellings=spellings)
    assert before["copy:loom.memory_current"] == 1 and before["copy:loom.memory_revisions"] == 1
    assert "authority_copy.forget" in census.steps_to_reopen(before, "user_id")
    # The step counts the user's head and revision, not the other writer's in that
    # namespace, which go only to be copied again.
    assert await saga_steps._step_forget_copy_by_user(org, user) == 2
    left = await pg.fetchval(
        "SELECT count(*) FROM loom.memory_revisions WHERE org = $1 AND user_id = $2", org, user
    )
    assert left == 0
    kept = await pg.fetchval(
        "SELECT count(*) FROM loom.memory_current WHERE org = $1 AND namespace = $2",
        org,
        NAMESPACES[0],
    )
    assert kept == 1, "the erasure removed a namespace the user holds nothing in"
    # The census counts the copy, and finds the user gone from it.
    counted = await census.residue_census(org, "user_id", user, ch=stores, spellings=spellings)
    assert {k: counted[k] for k in authority_copy.residue_tables()} == dict.fromkeys(
        authority_copy.residue_tables(), 0
    )
    evidence, errors = await census.evidence_census(
        org, "user_id", user, ch=stores, spellings=spellings
    )
    assert not errors
    assert {k: evidence[k] for k in authority_copy.residue_tables()} == dict.fromkeys(
        authority_copy.residue_tables(), 0
    )


@pytest.mark.asyncio
async def test_an_erased_head_is_left_out_of_the_copy(stores: Any) -> None:
    """Fails when a pass refuses, or copies, a head a ClickHouse-authority erasure
    tombstoned in place and whose own version it deleted while an older one stays (a
    summary quoting the user keeps those)."""
    from server.erasure.store import steps_memory

    org = unique_org("mover-erased")
    ns, user = NAMESPACES[0], "erased-user"
    await handle_memory_set(_set(org, ns, "theirs", "their first fact", user_id=user))
    head = await handle_memory_set(_set(org, ns, "theirs", "their second fact", user_id=user))
    await handle_memory_set(_set(org, ns, "kept", "another user's fact"))
    await steps_memory.tombstone_memory_by_user(org, user, ch=stores)
    await stores.execute(
        "ALTER TABLE loom.memory_versions DELETE WHERE org = {org:String} "
        "AND user_id = {user:String} AND version = {v:UInt64} SETTINGS mutations_sync = 2",
        params={"org": org, "user": user, "v": int(head.version)},
    )
    await _pass(stores)
    heads = await pg.fetch(
        "SELECT memory_key FROM loom.memory_current WHERE org = $1 ORDER BY memory_key", org
    )
    assert [r["memory_key"] for r in heads] == ["kept"]
    older = await pg.fetchval(
        "SELECT count(*) FROM loom.memory_revisions WHERE org = $1 AND user_id = $2", org, user
    )
    assert older == 1


@pytest.mark.asyncio
async def test_a_copy_holding_only_revisions_that_no_marker_names_is_refused(
    stores: Any,
) -> None:
    """Fails when a pass reuses an abandoned copy whose memory is revisions alone (heads
    left out as erased): erasures run while no marker named it did not reach them."""
    org = unique_org("mover-headless")
    await handle_memory_set(_set(org, NAMESPACES[0], "k", "a fact"))
    await _pass(stores)
    await pg.execute("DELETE FROM loom.memory_current")
    assert await pg.fetchval("SELECT count(*) FROM loom.memory_revisions") > 0
    await stores.execute("TRUNCATE TABLE loom.authority_copy")
    with pytest.raises(mover.Refused, match="holds the pre-copy .* with copied rows, .* marks no"):
        await _pass(stores)


@pytest.mark.asyncio
async def test_a_removal_with_clickhouse_unchanged_is_copied_again(
    stores: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a removal from the copy leaves the namespace's mover rows verified: an
    erasure step run again, or a redaction repeated, changes no part set, and the next
    pass would skip the namespace it emptied."""
    org = unique_org("mover-forgot")
    await _write(org)
    await _pass(stores)
    copy = await authority_copy.marker(stores)
    assert copy is not None
    assert await authority_copy.forget(copy, org, [NAMESPACES[0]]) > 0
    assert (await _pass(stores)).scopes == 1
    assert await _over_the_copy(monkeypatch, org) == await _reads(org)


@pytest.mark.asyncio
async def test_an_org_deleted_between_passes_leaves_the_copy_and_the_next_pass_verifies(
    stores: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when an org's deletion leaves the org's rows in the copy, removing them a few
    at a time, when its count misses them, or when the pass after it refuses the org's
    refusals, which a pass only adds, as missing from the server it read."""
    from server.erasure.app import org_delete
    from server.erasure.store.org_deletions import Deletion

    org = unique_org("mover-org-deleted")
    await _write(org)
    await _write_knowledge(org, (NAMESPACES[0],))
    refusal = {
        "org": org,
        "namespace": NAMESPACES[0],
        "agent": AGENT,
        "user_id": "-",
        "session_id": "-",
        "scope_kind": "identity",
        "scope_value": NAMESPACES[0],
        "actor": "process:memory_refusal",
        "source_class": "derived",
        "kind": "literal",
        "units": 3,
    }
    await stores.insert(
        "loom.memory_refusals",
        [refusal | {"digest": d * 64} for d in "abc"],
        settings={"async_insert": 0, "wait_for_async_insert": 1},
    )
    third = await documents_repo.get_one(org, NAMESPACES[0], DOCS[2])
    assert third is not None
    await datasets_repo.insert_catalog(
        [
            _catalog(org, NAMESPACES[0], third.version, dataset_id=d)
            for d in ("ds_costs", "ds_staff")
        ]
    )
    await _pass(stores)
    tables = (*authority_copy.SCOPE_TABLES, *authority_copy.ORG_TABLES, "authority_mover_scopes")

    async def held() -> dict[str, int]:
        return {
            t: await pg.fetchval(f"SELECT count(*) FROM loom.{t} WHERE org = $1", org)
            for t in tables
        }

    # Three or more of the org's rows in each table: removed two at a time, each table's
    # batch past the last key runs on Postgres and removes a row.
    assert all(n >= 3 for n in (await held()).values()), await held()
    copy = await authority_copy.marker(stores)
    assert copy is not None
    # The deletion's count reads what the copy holds of the org.
    assert await authority_copy.org_residue(copy, org, lambda: 60.0) == {
        f"copy:loom.{t}": n for t, n in (await held()).items() if t != "authority_mover_scopes"
    }
    # The org's deletion: its ClickHouse rows go, then its rows of the copy.
    for table in mover.FINGERPRINTED:
        await stores.execute(
            f"ALTER TABLE loom.{table} DELETE WHERE org = {{org:String}} "
            "SETTINGS mutations_sync = 2",
            params={"org": org},
        )
    monkeypatch.setattr(settings, "org_delete_batch_rows", 2)  # several batches a table
    record = Deletion(org=org, stop_from=datetime.now(UTC), d_s=0.0, step="delete")
    work = org_delete._Pass([record], 600.0, datetime.now(UTC))
    assert await org_delete._forget_copy(work.left_s, copy, record)
    assert not any(n for t, n in (await held()).items() if t != "authority_mover_scopes")
    assert not await pg.fetchval(
        "SELECT count(*) FROM loom.authority_mover_scopes WHERE org = $1 AND fingerprint <> $2",
        org,
        authority_copy.FORGOTTEN,
    )
    assert await authority_copy.org_residue(copy, org, work.left_s) == {}
    await _pass(stores)
    # The pass copied the org's units empty and dropped their mover rows.
    assert not any((await held()).values())


@pytest.mark.asyncio
@pytest.mark.parametrize("scope_type", ["user_id", "namespace_list"])
async def test_an_erasure_saga_reaches_the_copy_and_completes(stores: Any, scope_type: str) -> None:
    """Fails when an erasure, run whole while a pre-copy is marked, fails, leaves the
    erased rows in the copy, or reports residue there."""
    import json

    from server.erasure.api.erasure import ErasureRequestInput
    from server.erasure.app import handlers

    org = unique_org("mover-saga")
    user = "erased-user"
    await handle_memory_set(_set(org, NAMESPACES[0], "kept", "another user's fact"))
    await handle_memory_set(_set(org, NAMESPACES[1], "theirs", "their fact", user_id=user))
    for ns, uploader in ((NAMESPACES[0], "-"), (NAMESPACES[1], user)):
        doc = documents_repo.build_document_row(
            org=org,
            namespace=ns,
            source_uri=DOCS[2],
            content=f"a document of {uploader}",
            version=documents_repo.version_past(),
            user_id=uploader,
            prior=None,
        )
        await documents_repo.insert_one(doc, admission=admitting(doc), over=0)
        await datasets_repo.insert_catalog([_catalog(org, ns, doc["version"], user_id=uploader)])
    await _pass(stores)
    knowledge = (
        "SELECT namespace, user_id FROM loom.knowledge_heads WHERE org = $1 UNION ALL "
        "SELECT namespace, user_id FROM loom.knowledge_datasets WHERE org = $1 ORDER BY 1, 2"
    )
    assert len(await pg.fetch(knowledge, org)) == 4
    if scope_type == "user_id":
        request = ErasureRequestInput(
            org=org, scope_type="user_id", scope_value=user, requester="mover-test"
        )
    else:
        names = {"namespaces": [NAMESPACES[1]], "purge": True, "external": False}
        request = ErasureRequestInput(
            org=org,
            scope_type="namespace_list",
            scope_value=json.dumps(names),
            requester="mover-test",
            purge=True,
            external=False,
        )
    out = await handlers.handle_erasure_request(request)
    assert out.status == "completed", out
    assert not {k: n for k, n in out.residue.items() if k.startswith("copy:")}, out.residue
    left = await pg.fetch(
        "SELECT namespace, memory_key FROM loom.memory_revisions WHERE org = $1", org
    )
    assert [(r["namespace"], r["memory_key"]) for r in left] == [(NAMESPACES[0], "kept")]
    # The erased namespace's document heads and catalog rows went from the copy too.
    assert [tuple(r) for r in await pg.fetch(knowledge, org)] == [(NAMESPACES[0], "-")] * 2


@pytest.mark.asyncio
async def test_two_markers_refuse_until_the_one_whose_postgres_is_gone_is_deleted(
    stores: Any,
) -> None:
    """Fails when a pass, or an erasure's reach, picks one of two marked pre-copies, or when
    deleting the other's row by hand does not restore the pass. The refusal allows that only
    for a copy whose Postgres is gone, as no Postgres holds `other` here; another one's
    operator runs `--abort`."""
    org = unique_org("mover-two")
    await handle_memory_set(_set(org, NAMESPACES[0], "k", "a fact"))
    await _pass(stores)
    kept = await authority_copy.marker(stores)
    assert kept is not None
    await authority_copy.mark(stores, authority_copy.Marker(kept.deployment_id, "other"))
    with pytest.raises(
        authority_copy.TwoMarkers,
        match="delete a row by its copy_id only when its Postgres is gone",
    ):
        await authority_copy.marker(stores)
    from server.erasure.app import saga_steps

    with pytest.raises(authority_copy.TwoMarkers):
        await saga_steps._step_forget_copy_by_user(org, "anyone")
    with pytest.raises(authority_copy.TwoMarkers):
        await authority_copy.residue(org, "namespace", NAMESPACES[0])
    await stores.execute(
        "DELETE FROM loom.authority_copy WHERE copy_id = 'other'",
        settings={"mutations_sync": 2},
    )
    assert await authority_copy.marker(stores) == kept
    assert (await _pass(stores)).scopes == 0


@pytest.mark.asyncio
async def test_an_abort_empties_the_copy_and_a_later_pass_starts_a_new_one(stores: Any) -> None:
    """Fails when `--abort` cannot truncate the Postgres tables as a pass left them (the
    deliveries reference the revisions), leaves a row of the copy, its record, its scope
    rows, its id or the marker, refuses or deletes the marker another Postgres's first pass
    wrote beside it, does not answer on a second run that there is nothing to undo, or
    leaves a Postgres a later pass cannot take up afresh."""
    org = unique_org("mover-abort")
    await _write(org)
    await _write_knowledge(org)
    first = await _pass(stores)
    assert first.scopes >= len(NAMESPACES) and first.orgs >= 1
    held = await authority_copy.marker(stores)
    assert held is not None
    other = authority_copy.Marker(held.deployment_id, "other")
    await authority_copy.mark(stores, other)  # a first pass on another Postgres raced it

    assert await _abort(stores) == held.copy_id
    assert await authority_copy.marker(stores) == other
    await stores.execute(
        "DELETE FROM loom.authority_copy WHERE copy_id = 'other'",
        settings={"mutations_sync": 2},
    )
    assert await authority_copy.marker(stores) is None
    async with pg.connection() as conn:
        for table in (*mover.ABORT_TABLES, "authority", "authority_mover_copy"):
            assert await conn.fetchval(f"SELECT count(*) FROM loom.{table}") == 0, table
    assert await _abort(stores) is None

    again = await _pass(stores)
    assert (again.scopes, again.orgs) == (first.scopes, first.orgs)
    marked = await authority_copy.marker(stores)
    assert marked is not None and marked.copy_id != held.copy_id


async def _abort(ch: Any) -> str | None:
    """`--abort` as the command runs it, answering the copy it undid."""
    async with mover.pass_lock():
        undone = await mover.abort(ch, await mover.ch_record(ch, migrating=True))
    return None if undone is None else undone.copy_id


@pytest.mark.asyncio
async def test_an_abort_empties_a_postgres_that_lacks_a_later_table(stores: Any) -> None:
    """Fails when `--abort` truncates a table this Postgres lacks, as one an earlier build
    bound lacks the tables later migrations create: the TRUNCATE fails and the copy stays,
    with nothing in the missing table to undo."""
    await _write(unique_org("mover-abort-early"))
    await _pass(stores)
    async with pg.connection() as conn:
        await conn.execute("DROP TABLE loom.memory_refusals")
    assert await _abort(stores) is not None
    assert await authority_copy.marker(stores) is None
    async with pg.connection() as conn:
        for table in (*mover.ABORT_TABLES, "authority", "authority_mover_copy"):
            if table != "memory_refusals":
                assert await conn.fetchval(f"SELECT count(*) FROM loom.{table}") == 0, table


async def _postgres_empty() -> None:
    async with pg.connection() as conn:
        for table in (*mover.ABORT_TABLES, "authority", "authority_mover_copy"):
            assert await conn.fetchval(f"SELECT count(*) FROM loom.{table}") == 0, table


@pytest.mark.asyncio
async def test_a_stopped_abort_runs_again_and_a_precopy_refuses_until_it_has(
    stores: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when an `--abort` that stopped after emptying the copy, or after deleting the
    marker, cannot be finished by running it again; when a `--precopy` takes such a copy
    back up, which the abort going on would unmark under it; when an erasure's removal from
    the copy, between the emptied copy and the deleted marker, does not fail; or when a pass
    whose lock went writes into the copy the stopped abort emptied, or marks it again."""
    org = unique_org("mover-resume")
    await _write(org)
    await _pass(stores)
    held = await authority_copy.marker(stores)
    assert held is not None

    async def stop(*_: Any) -> None:
        raise RuntimeError("stopped")

    unmark = authority_copy.unmark

    async def stop_unmark(ch: Any, copy_id: str) -> None:
        if copy_id:  # the delete of no copy, before the emptying, runs as it is
            raise RuntimeError("stopped")
        await unmark(ch, copy_id)

    # Stopped after the copy was emptied: the marker still names it.
    with monkeypatch.context() as m:
        m.setattr(authority_copy, "unmark", stop_unmark)
        with pytest.raises(RuntimeError, match="stopped"):
            await _abort(stores)
    assert await authority_copy.marker(stores) == held
    with pytest.raises(RuntimeError, match="a `loom authority migrate --abort` of the pre-copy"):
        await authority_copy.forget(held, org, [NAMESPACES[0]])
    unfinished = f"^an `--abort` of the pre-copy {held.copy_id} on this Postgres has not finished"
    with pytest.raises(mover.Refused, match=unfinished):
        await _pass(stores)
    # A pass whose lock went is still running: the record says `aborting` and the copy's id
    # is still there, and its writes refuse.
    with pytest.raises(mover.Refused, match="no longer holds the pre-copy"):
        await mover.copy_scope(stores, held, (org, NAMESPACES[0]), {}, 1, mover.ServerPin())
    with pytest.raises(mover.Refused, match="no longer holds the pre-copy"):
        await mover.mark(stores, held)
    assert await authority_copy.marker(stores) == held
    # Stopped after the marker went: the copy's id is left, and a pass refuses still.
    with monkeypatch.context() as m:
        m.setattr(mover, "_wait_unmarked", stop)
        with pytest.raises(RuntimeError, match="stopped"):
            await _abort(stores)
    assert await authority_copy.marker(stores) is None
    with pytest.raises(mover.Refused, match=unfinished):
        await _pass(stores)
    # The record keeps the deployment it stopped on.
    assert await pg.fetchval("SELECT authority FROM loom.authority") == "aborting"
    assert await _abort(stores) == held.copy_id
    await _postgres_empty()


async def _connects(ch: Any, user: str, password: str) -> bool:
    """Whether `user` may log in: a refused login answers False."""
    try:
        with ch_core.as_analyst(user, password, {}):
            return (await ch.raw_bytes("SELECT 1")).strip() == b"1"
    except Exception as e:  # a refused login is the answer; anything else raises
        if "AUTHENTICATION_FAILED" not in str(e):
            raise
        return False


@pytest.mark.asyncio
async def test_an_abort_after_the_freeze_and_the_fence_gives_everything_back(
    stores: Any,
) -> None:
    """Fails when `--apply`'s freeze and fence, on real stores, leave Loom's ClickHouse user
    able to log in, or when `--abort` after them does not give the user back the host list
    it had, record `clickhouse` again at the epoch after `migrating`'s, delete the marker
    and leave the Postgres empty."""
    org = unique_org("mover-fence")
    await _write(org)
    await _pass(stores)
    copy = await authority_copy.marker(stores)
    assert copy is not None
    user, password = f"loom_fence_{uuid.uuid4().hex[:8]}", uuid.uuid4().hex
    await stores.execute(f"CREATE USER {user} IDENTIFIED BY '{password}' HOST ANY")
    try:
        assert await _connects(stores, user, password)
        before = await mover.ch_record(stores)
        frozen = await mover.freeze(stores, copy)
        assert (frozen["authority"], frozen["epoch"]) == ("migrating", before["epoch"] + 1)
        # The epoch goes on the copy's row, so the abort thaws only this copy's freeze.
        assert await pg.fetchval("SELECT frozen_epoch FROM loom.authority_mover_copy") == (
            before["epoch"] + 1
        )
        async with mover.pass_lock():
            fenced = await mover.fence(stores, copy, user)
        assert fenced == mover.Fence(user, dict(mover.NO_HOSTS, host_ip=("::/0",)))
        assert not await _connects(stores, user, password)
        async with mover.pass_lock():
            aborted = await mover.abort(stores, await mover.ch_record(stores, migrating=True))
        assert aborted == mover.Aborted(copy.copy_id, user, before["epoch"] + 2)
        assert await _connects(stores, user, password)
        after = await mover.ch_record(stores)
        assert (after["authority"], after["epoch"]) == ("clickhouse", before["epoch"] + 2)
        assert await authority_copy.marker(stores) is None
        await _postgres_empty()
    finally:
        recorded = await pg_profile.ch_record_if_migrated(stores, warn=False)
        if recorded is not None and recorded["authority"] == "migrating":
            await pg_profile.write_ch_record(
                stores, "clickhouse", int(recorded["epoch"]) + 1, str(recorded["deployment_id"])
            )
        await stores.execute(f"DROP USER IF EXISTS {user}")


@pytest.mark.asyncio
async def test_a_pass_that_lost_its_lock_writes_nothing_after_an_abort(
    stores: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when an `--abort`, run beside a pass whose lock went with its connection, does
    not wait for the pass's transaction holding the record `FOR SHARE`, or when the pass,
    after the abort, writes to the Postgres it emptied."""
    # A place for the abort's session beside the pass's: it waits on the record's lock.
    monkeypatch.setattr(settings, "pg_dedicated_max_sessions", 2)
    org = unique_org("mover-lost-lock")
    await _write(org)
    await _pass(stores)
    copy = await authority_copy.marker(stores)
    assert copy is not None
    scope = (org, NAMESPACES[0])
    # A pass's transaction holds the record FOR SHARE: the abort waits for its commit.
    async with pg.dedicated() as conn, conn.transaction():
        await mover._check_held(conn, copy)
        holder = await conn.fetchval("SELECT pg_backend_pid()")
        aborting = asyncio.create_task(_abort(stores))
        blocked = "SELECT count(*) FROM pg_stat_activity WHERE $1 = ANY(pg_blocking_pids(pid))"
        for _ in range(300):
            if await pg.fetchval(blocked, holder):
                break
            await asyncio.sleep(0.1)
        else:
            pytest.fail("the abort did not wait for the pass's lock on the record")
        assert not aborting.done()
    assert await aborting == copy.copy_id
    with pytest.raises(mover.Refused, match=f"no longer holds the pre-copy {copy.copy_id}"):
        await mover.copy_scope(stores, copy, scope, {}, 1, mover.ServerPin())
    with pytest.raises(mover.Refused, match="no longer holds"):
        await mover._verified(copy, scope)
    await _postgres_empty()


@pytest.mark.asyncio
async def test_a_first_pass_whose_lock_went_refuses_and_leaves_no_marker(
    stores: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a first pass whose lock went with its session, beside an `--abort` that
    ran in the meantime, marks the copy the abort emptied (a marker no Postgres holds fails
    every erasure, redaction and org deletion, and both commands refuse it), or ends with
    its dead session's error instead of the refusal that says to run it again."""
    # The abort runs in this process too: a long place for each command's lock.
    monkeypatch.setattr(settings, "pg_dedicated_long_max_sessions", 2)
    with pytest.raises(mover.Refused, match="no longer holds the pre-copy .* run `--precopy`"):
        async with mover.pass_lock():
            copy = await mover.bind_postgres(await mover.ch_record(stores), None)
            # The lock's session ends (a failover, an idle timeout), and an abort runs. This
            # database's lock only; the call returns once the session has ended.
            await pg.execute(
                "SELECT pg_terminate_backend(pid, 5000) FROM pg_locks "
                "WHERE locktype = 'advisory' AND granted AND objsubid = 1 "
                "AND database = (SELECT oid FROM pg_database WHERE datname = current_database()) "
                "AND (classid::bigint << 32 | objid::bigint) = $1",
                mover._PASS_LOCK,
            )
            assert await _abort(stores) == copy.copy_id
            await mover.mark(stores, copy)
    assert await authority_copy.marker(stores) is None
    await _postgres_empty()


@pytest.mark.asyncio
async def test_a_mutation_the_server_is_applying_holds_the_pass_back(
    stores: Any, monkeypatch: pytest.MonkeyPatch, clickhouse_databases: tuple[str, str]
) -> None:
    """Fails when a pass reads while its server still applies a mutation of a copied
    table, which an erasure on another replica may have waited out: the pass's wait
    refuses past its bound, and a copy meeting it under the lock is deferred; or when
    the usage fold's counter-only mutation, as the fold sends it, holds a pass back."""
    org = unique_org("mover-mutating")
    await handle_memory_set(_set(org, NAMESPACES[0], "k", "a fact"))
    await _pass(stores)
    copy = await authority_copy.marker(stores)
    assert copy is not None
    await handle_memory_set(_set(org, NAMESPACES[0], "k2", "a later fact"))
    db = clickhouse_databases[0]
    monkeypatch.setattr(mover, "MUTATION_WAIT_S", 0.5)
    monkeypatch.setattr(mover, "_MUTATION_POLL_S", 0.1)
    await _the_folds_mutation_holds_nothing_back(stores, org, db)
    # A mutation that never finishes: ClickHouse retries it until it is killed.
    await stores.execute(
        f"ALTER TABLE {db}.memory UPDATE pinned = throwIf(1) WHERE org = {{org:String}} "
        "SETTINGS mutations_sync = 0",
        params={"org": org},
    )
    try:
        with pytest.raises(mover.Refused, match="still waits: mutation .* is applying"):
            await mover.precopy(stores, copy, threads=1)
        with pytest.raises(mover.Deferred, match="is applying"):
            await mover.copy_scope(stores, copy, (org, NAMESPACES[0]), {}, 1, mover.ServerPin())
        assert await _head_keys(org) == ["k"], "the deferred copy changed the scope"
    finally:
        await stores.execute(f"KILL MUTATION WHERE database = '{db}' AND table = 'memory' SYNC")
    report = await mover.precopy(stores, copy, threads=1)
    assert report.deferred == 0 and await _head_keys(org) == ["k", "k2"], report


async def _the_folds_mutation_holds_nothing_back(ch: Any, org: str, db: str) -> None:
    """The previous build's usage fold fallback ALTER UPDATE reads on this server as the
    counter-only form a pass does not wait for."""
    [head] = await ch.query_all(
        "SELECT toString(memory_id) AS id FROM loom.memory FINAL "
        "WHERE org = {org:String} AND memory_key = 'k'",
        params={"org": org},
    )
    sql, params = fold_alter(
        org, NAMESPACES[0], head["id"], evidence=3, recall=2, recalled=datetime.now(UTC)
    )
    await ch.execute(sql, params=params)
    rows = await ch.query_all(
        "SELECT match(command, {c:String}) AS counters FROM system.mutations "
        "WHERE database = {db:String} AND table = 'memory' AND command LIKE {org:String}",
        params={"c": mover.COUNTERS_ONLY, "db": db, "org": f"%{org}%"},
    )
    assert rows and all(int(r["counters"]) for r in rows), rows
    await mover.wait_for_mutations(ch, mover.ServerPin())


async def _head_keys(org: str) -> list[str]:
    rows = await pg.fetch(
        "SELECT memory_key FROM loom.memory_current WHERE org = $1 ORDER BY memory_key", org
    )
    return [r["memory_key"] for r in rows]


@pytest.mark.asyncio
async def test_a_loom_user_the_lock_cannot_hold_is_refused(
    stores: Any, clickhouse_databases: tuple[str, str]
) -> None:
    """Fails when the fence check, over real ClickHouse grants, admits a user that could
    give itself its hosts back (a privilege that changes users, or a role that could carry
    one) or one that may not write memory (a reader, or a writer with a partial revoke on
    Loom's database), or refuses the grant `loom ch-setup` gives; or when the next user's
    check reads another user's grants than the next user's."""
    db, suffix = clickhouse_databases[0], uuid.uuid4().hex[:12]
    direct, roled, admin = (f"loom_it_{k}_{suffix}" for k in ("direct", "roled", "admin"))
    alterer, partial = f"loom_it_alterer_{suffix}", f"loom_it_partial_{suffix}"
    role, reader = f"loom_it_role_{suffix}", f"loom_it_reader_{suffix}"
    try:
        await stores.execute(f"CREATE ROLE {role}")
        await stores.execute(f"GRANT INSERT ON {db}.* TO {role}")
        for user in (direct, roled, admin, alterer, partial, reader):
            await stores.execute(f"CREATE USER {user} IDENTIFIED BY '{suffix}'")
        await stores.execute(f"GRANT CURRENT GRANTS ON {db}.* TO {direct}")
        await stores.execute(f"GRANT SELECT ON {db}.* TO {roled}")
        await stores.execute(f"GRANT {role} TO {roled}")
        await stores.execute(f"GRANT INSERT ON {db}.* TO {admin}")
        await stores.execute(f"GRANT ROLE ADMIN ON *.* TO {admin}")
        await stores.execute(f"GRANT INSERT ON {db}.* TO {alterer}")
        await stores.execute(f"GRANT ALTER USER ON *.* TO {alterer}")
        await stores.execute(f"GRANT INSERT ON {db}.* TO {partial}")
        await stores.execute(f"REVOKE INSERT ON {db}.memory FROM {partial}")
        await stores.execute(f"GRANT SELECT ON {db}.* TO {reader}")
        await mover.check_fenceable(stores, direct)
        for user in (reader, partial):
            with pytest.raises(mover.Refused, match=f"{user} may not insert into {db}"):
                await mover.check_fenceable(stores, user)
        with pytest.raises(mover.Refused, match="holds roles"):
            await mover.check_fenceable(stores, roled)
        for user in (admin, alterer):
            with pytest.raises(mover.Refused, match="can change users"):
                await mover.check_fenceable(stores, user)
        # The next user's check connects as it: the mover's own user holds INSERT.
        await mover.check_next_user(stores, direct, admin, suffix)
        with pytest.raises(mover.Refused, match=f"{reader} lacks INSERT"):
            await mover.check_next_user(stores, direct, reader, suffix)
        with pytest.raises(mover.Refused, match=f"cannot connect as {admin}"):
            await mover.check_next_user(stores, direct, admin, "not-its-password")
    finally:
        for user in (direct, roled, admin, alterer, partial, reader):
            await stores.execute(f"DROP USER IF EXISTS {user}")
        await stores.execute(f"DROP ROLE IF EXISTS {role}")


@pytest.mark.asyncio
async def test_a_scope_postgres_cannot_store_refuses_the_pass_before_any_copy(
    stores: Any, clickhouse_databases: tuple[str, str]
) -> None:
    """Fails when a namespace holding a NUL reaches the copy, where Postgres fails it
    mid-pass, instead of refusing the pass by name, or when --status misses it."""
    org = unique_org("mover-unstorable")
    bad = "bad\x00ns"
    await handle_memory_set(_set(org, NAMESPACES[0], "k", "a fact"))
    await handle_memory_set(_set(org, bad, "k", "a fact"))
    db = clickhouse_databases[0]
    try:
        with pytest.raises(mover.Refused, match="cannot store"):
            await _pass(stores)
        assert not await pg.fetchval("SELECT count(*) FROM loom.memory_current WHERE org = $1", org)
        deployment = (await mover.ch_record(stores))["deployment_id"]
        assert (org, bad) in (await mover.status(stores, 1, deployment)).unstorable
    finally:
        # The module's ClickHouse is every later test's: the scope must not refuse theirs.
        for table in mover.FINGERPRINTED:
            await stores.execute(
                f"ALTER TABLE {db}.{table} DELETE WHERE org = {{org:String}} "
                "SETTINGS mutations_sync = 2",
                params={"org": org},
            )
    assert (await mover.status(stores, 1, deployment)).unstorable == []


def _cli(*args: str, env: dict[str, str]) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, "-m", "server.cli", "authority", "migrate", *args],
        cwd=ROOT,
        env=env,
        capture_output=True,
        text=True,
        timeout=600,
    )


@pytest.mark.asyncio
async def test_the_command_copies_and_reports_against_real_stores(
    stores: Any, monkeypatch: pytest.MonkeyPatch, clickhouse_databases: tuple[str, str]
) -> None:
    """Fails when `loom authority migrate --precopy`, run as an operator runs it, refuses a
    deployment its preconditions admit or copies what `memory.get` does not serve, when
    `--status` then reports a change, or when `--abort` does not leave the Postgres empty
    and ClickHouse marking no copy."""
    suffix = uuid.uuid4().hex[:12]
    fenced, following, password = f"loom_it_fence_{suffix}", f"loom_it_next_{suffix}", suffix
    db = clickhouse_databases[0]
    for user in (fenced, following):
        await stores.execute(f"CREATE USER {user} IDENTIFIED BY '{password}'")
        await stores.execute(f"GRANT SELECT, INSERT ON {db}.* TO {user}")
    try:
        org = unique_org("mover-cli")
        await _write(org)
        env = {
            **os.environ,
            "LOOM_CH_DATABASE": db,
            "LOOM_CH_TELEMETRY_DATABASE": clickhouse_databases[1],
            "LOOM_CH_CLUSTER": "",
            "LOOM_PG_DSN": settings.pg_dsn,
            "LOOM_STORAGE_AUTHORITY": "clickhouse",
            "LOOM_RETENTION_MEMORY_DAYS": "0",
            "LOOM_RETENTION_MEMORY_EMBEDDINGS_DAYS": "0",
            "LOOM_RETENTION_DOCUMENTS_DAYS": "0",
            "LOOM_MIGRATE_NEXT_CH_PASSWORD": password,
        }
        precopy = _cli(
            "--precopy",
            f"--loom-user={fenced}",
            f"--next-user={following}",
            "--pg-capacity-gb=100",
            env=env,
        )
        assert precopy.returncode == 0, precopy.stderr
        assert "orgs' refusals copied and verified" in precopy.stdout
        assert await _over_the_copy(monkeypatch, org) == await _reads(org)
        status = _cli("--status", env=env)
        assert status.returncode == 0, status.stderr
        assert "memory: 0 scopes changed" in status.stdout
        assert "memory_versions: 0 scopes changed" in status.stdout
        assert "documents: 0 scopes changed" in status.stdout
        assert "memory_refusals: 0 orgs changed" in status.stdout
        # Other tests' erasures share the database, so only the report's form is fixed here;
        # `_over_the_copy` checks this org's heads.
        assert re.search(r"^not copied: \d+ deleted document heads", precopy.stdout, re.M)
        held = await authority_copy.marker(stores)
        assert held is not None
        aborted = _cli("--abort", env=env)
        assert aborted.returncode == 0, aborted.stderr
        assert f"abort: the pre-copy {held.copy_id} undone" in aborted.stdout
        assert await authority_copy.marker(stores) is None
        await _postgres_empty()
    finally:
        for user in (fenced, following):
            await stores.execute(f"DROP USER IF EXISTS {user}")


async def _held() -> int:
    """The bytes Postgres holds in the tables the copy fills (`SCOPE_TABLES` and
    `ORG_TABLES`)."""
    return int(
        await pg.fetchval(
            "SELECT sum(pg_total_relation_size(('loom.' || t)::regclass)) "
            "FROM unnest($1::text[]) t",
            [*authority_copy.SCOPE_TABLES, *authority_copy.ORG_TABLES],
        )
    )


async def _merged(ch: Any, org: str, ns: str) -> dict[str, int]:
    """The ClickHouse bytes `check_capacity` reads for the namespace `ns` of `org` in each
    source of the copy, once merged: a merge of small parts can shed almost half of their
    uncompressed bytes and keep every row, and a deployment's tables are mostly merged. The
    rows are merged in a scratch copy of each table, as a shared one may hold parts no merge
    joins: a part every row of which an earlier test's lightweight delete removed carries no
    projection rows, and ClickHouse merges no parts whose projections differ."""
    scratch = "growth_" + uuid.uuid4().hex[:12]
    await ch.execute(f"CREATE DATABASE {scratch} ENGINE = Atomic")
    merged = {}
    try:
        for table in mover.FINGERPRINTED:
            await ch.execute(f"CREATE TABLE {scratch}.{table} AS {table}")
            await ch.execute(
                f"INSERT INTO {scratch}.{table} SELECT * FROM {table} "
                "WHERE org = {o:String} AND namespace = {n:String}",
                {"o": org, "n": ns},
            )
            # One part per partition once merged; a merge that does nothing fails.
            await ch.execute(
                f"OPTIMIZE TABLE {scratch}.{table} FINAL", settings={"optimize_throw_if_noop": 1}
            )
            row = await ch.query_one(
                "SELECT sum(data_uncompressed_bytes) AS b, count() AS parts, "
                "uniqExact(partition_id) AS partitions FROM system.parts "
                "WHERE database = {d:String} AND table = {t:String} AND active",
                params={"d": scratch, "t": table},
            )
            assert row is not None and int(row["parts"]) == int(row["partitions"]), (table, row)
            merged[table] = int(row["b"])
    finally:
        await ch.execute(f"DROP DATABASE {scratch} SYNC")
    return merged


def _words(rnd: random.Random, n: int) -> str:
    """`n` words drawn at random, which neither store compresses much."""
    return " ".join(
        "".join(rnd.choices(string.ascii_lowercase, k=rnd.randint(2, 10))) for _ in range(n)
    )


@pytest.mark.asyncio
async def test_postgres_grows_by_at_most_the_estimates_factor(stores: Any) -> None:
    """Fails when the copy's Postgres bytes exceed what `check_capacity` estimates from the
    ClickHouse bytes, each source table's grown by its own `GROWTH` factor; the measured
    Postgres bytes per ClickHouse byte are printed for the comment on `GROWTH`. The tables
    are memory, documents (from a sentence to several kilobytes), catalog rows and refusals.
    Each is measured over a batch of its own after a first batch of all four, each batch in
    a namespace of its own so no scope is copied twice, so the tables' fixed page and index
    overhead cancels."""
    from server.memory.api.models_bulk import MemoryBulkSetInput, _BulkSetEntry
    from server.memory.app.bulk_set import handle_memory_bulk_set

    org = unique_org("mover-size")
    rnd = random.Random(7)

    async def memory(ns: str) -> None:
        await handle_memory_bulk_set(
            MemoryBulkSetInput(
                org=org,
                namespace=ns,
                agent=AGENT,
                entries=[
                    _BulkSetEntry(memory_key=f"k{i}", value=_words(rnd, rnd.randint(5, 60)))
                    for i in range(400)
                ],
            )
        )

    async def documents(ns: str) -> None:
        for i in range(40):
            await handle_knowledge_add(
                KnowledgeAddInput(
                    org=org,
                    namespace=ns,
                    source_uri=f"docs/{i}.md",
                    content=_words(rnd, rnd.choice((8, 60, 400, 1200))),
                    title=_words(rnd, 3),
                )
            )

    async def catalog(ns: str) -> None:
        await datasets_repo.insert_catalog(
            [
                _catalog(org, ns, 1, dataset_id=f"ds_{i}", name=_words(rnd, 2), table_id=f"t{i}")
                for i in range(300)
            ]
        )

    async def refusals(ns: str) -> None:
        await stores.insert(
            "loom.memory_refusals",
            [
                {
                    "org": org,
                    "namespace": ns,
                    "agent": AGENT,
                    "user_id": "-",
                    "session_id": "-",
                    "scope_kind": "identity",
                    "scope_value": ns,
                    "actor": "process:memory_refusal",
                    "source_class": "derived",
                    # Long literals without their marks, as builds before the mark wrote
                    # them: the most a refusal grows, its copy beside its hint.
                    "kind": "literal",
                    "units": rnd.randint(9, 50),
                    "digest": "".join(rnd.choices("0123456789abcdef", k=64)),
                }
                for _ in range(2000)
            ],
            settings={"async_insert": 0, "wait_for_async_insert": 1},
        )

    kinds = {"memory": memory, "documents": documents, "datasets": catalog}
    kinds["memory_refusals"] = refusals
    await _pass(stores)
    for write in kinds.values():
        await write("size-first")
    await _pass(stores)
    ratios, estimates = {}, {}
    for kind, write in kinds.items():
        held = await _held()
        await write(f"size-{kind}")
        await _pass(stores)
        held_after = await _held()
        grown = await _merged(stores, org, f"size-{kind}")
        ratios[kind] = (held_after - held) / sum(grown.values())
        # Postgres's growth per byte `check_capacity` estimates: memory's batch weighs
        # `loom.memory` and `loom.memory_versions` each by its own factor.
        estimates[kind] = (held_after - held) / sum(b * mover.GROWTH[t] for t, b in grown.items())
    print(f"Postgres bytes per ClickHouse byte: {ratios}")
    assert all(r > 0 for r in ratios.values()), ratios
    assert all(e <= 1 for e in estimates.values()), estimates


@pytest.mark.asyncio
async def test_the_staged_text_sorts_as_the_revisions_do(stores: Any) -> None:
    """Fails when a staging table's text column takes the database's default collation
    instead of the one `loom.memory_revisions` sorts by: a recopy could number a version's
    revisions in another order than the revisions table holds them."""
    collation = (
        "SELECT a.attname, coalesce(c.collname, 'default') AS coll FROM pg_attribute a "
        "LEFT JOIN pg_collation c ON c.oid = a.attcollation "
        "WHERE a.attrelid = $1::regclass AND a.atttypid = 'text'::regtype AND a.attnum > 0"
    )
    from server.core.schema import pg_migrate

    await pg_migrate.migrate()
    async with pg.dedicated() as conn, conn.transaction():
        revisions = dict(await conn.fetch(collation, "loom.memory_revisions"))
        for create, _insert in (mover._STAGE_HEADS, mover._STAGE_REVISIONS):
            await conn.execute(create)
            name = create.split()[3]
            staged = dict(await conn.fetch(collation, name))
            assert staged and set(staged.values()) == {"C"}, (name, staged)
    for column in mover.SEQ_ORDER.split(", "):
        if column in revisions:
            assert revisions[column] == "C", column
