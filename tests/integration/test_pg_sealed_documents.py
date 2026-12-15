"""Under the Postgres authority a knowledge document's text and a replay answer are sealed
under content keys (storage-authority.md, "Content keys"): their writers store them
sealed under keys Postgres made, every reader opens them and refuses a row stored plain,
their erasures delete their keys in their transactions, and the boot seals the rows
stored plain once and leaves no page holding their text."""

from __future__ import annotations

import asyncio
import contextlib
import json
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable
from datetime import datetime
from typing import Any

import pytest

from server import boot
from server.core import content_keys, idempotency, pg
from server.core.seal import SEALED, name_key_id
from server.erasure.store import mutations, pg_ledger, steps_pg
from server.knowledge.domain import sealed_documents
from server.knowledge.store import pg_documents, source_documents
from tests.integration._pg_database import own_database
from tests.integration.test_pg_content_keys import _pages_holding
from tests.integration.test_pg_content_keys import admin as admin  # the fixture

pytestmark = pytest.mark.asyncio

CREATED = datetime(2026, 1, 2, 3, 4, 5)
SHA = "c" * 64
# Text Postgres cannot store (a NUL) is kept in base64 (`pg_documents.keep_text`).
ODD = "the text of b\x00 with é" * 20
ANSWER = {"memory_id": "m", "value": "the answer's value"}


@pytest.fixture
async def dsn() -> AsyncIterator[str]:
    """A database its role owns, which is no superuser, as on a managed service."""
    async with own_database(owner=True) as d:
        yield d


@pytest.fixture
async def conn(dsn: str, monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[Any]:
    import asyncpg

    c = await asyncpg.connect(dsn)

    @contextlib.asynccontextmanager
    async def transaction() -> AsyncIterator[Any]:
        async with c.transaction():
            yield c

    @contextlib.asynccontextmanager
    async def session(*_args: Any, **_kw: Any) -> AsyncIterator[Any]:
        yield c

    async def no_documents(*_args: Any) -> AsyncIterator[list[tuple[str, str]]]:
        for page in ():
            yield page

    try:
        await pg.init_connection(c)
        monkeypatch.setattr(pg, "enabled", lambda: True)
        for name in ("fetch", "fetchrow", "fetchval", "execute"):
            monkeypatch.setattr(pg, name, getattr(c, name))
        monkeypatch.setattr(pg, "transaction", transaction)
        monkeypatch.setattr(pg, "dedicated", session)
        monkeypatch.setattr(pg, "migration_session", session)
        monkeypatch.setattr(steps_pg, "documents_in_clickhouse", no_documents)
        await _document(c, "n", "kb://a", "u1", content="the text of a")
        await _document(c, "n", "kb://b", "u2", content=ODD)
        await _document(c, "copy", "kb://a", "u1", content="the text of a")
        await c.execute(
            "INSERT INTO loom.idempotency (org, key_hash, subject, operation, request_digest, "
            "state, status_code, response_body, response_headers, expires_at) VALUES ('o', "
            "'plain', 's', 'memory.set', 'd', 'done', 200, $1, '{}', now() + interval '1 day')",
            ANSWER,
        )
        yield c
    finally:
        await c.close()


def _row(namespace: str, uri: str, user_id: str, *, content: str, version: int) -> dict[str, Any]:
    return {
        "org": "o",
        "namespace": namespace,
        "source_uri": uri,
        "doc_id": str(uuid.uuid4()),
        "title": f"title of {uri}",
        "content": content,
        "description": f"said of {uri}",
        "tags": ["t"],
        "metadata": json.dumps({"source_revision": "r1"}),
        "version": version,
        "revision": 1,
        "superseded_at": None,
        "ingested_at": CREATED,
        "content_sha256": SHA,
        "user_id": user_id,
        "actor": "user:a",
        "hidden_json": "",
        "hidden_visible": [],
        "access_json": "",
    }


async def _document(
    conn: Any, namespace: str, uri: str, user_id: str, *, content: str, version: int = 3
) -> None:
    """A head and its delivery, due, stored plain as a build before content keys stored
    them."""
    row = pg_documents.encode_row(_row(namespace, uri, user_id, content=content, version=version))
    await conn.execute(
        "INSERT INTO loom.knowledge_heads (org, namespace, source_uri, version, revision, "
        "deleted, user_id, row) VALUES ('o', $1, $2, $3, 1, false, $4, $5)",
        namespace,
        uri,
        version,
        user_id,
        row,
    )
    await _delivery(conn, namespace, uri, user_id, row, version)


async def _delivery(
    conn: Any, namespace: str, uri: str, user_id: str, row: dict[str, Any], version: int
) -> None:
    await conn.execute(
        "INSERT INTO loom.knowledge_deliveries (org, namespace, source_uri, version, user_id, "
        "row, targets, lease_until) VALUES ('o', $1, $2, $3, $4, $5, 1, now() - interval '1 s')",
        namespace,
        uri,
        version,
        user_id,
        row,
    )


async def _seal(conn: Any) -> int:
    """The boot's seal, which finds every row stored plain."""
    sealed = await content_keys.seal_at_boot(boot.sealed_tables())
    for table in ("knowledge_heads", "knowledge_deliveries"):
        plain = await conn.fetchval(
            f"SELECT count(*) FROM loom.{table} WHERE NOT row ? '{SEALED}' OR row ? 'content'"
        )
        assert plain == 0
    return sealed


async def _claimed(conn: Any) -> list[tuple[str, str, dict[str, Any]]]:
    claimed, _ = await pg_documents.claim_due(10, refused=[])
    # Due again, for the read after the seal.
    await conn.execute(
        "UPDATE loom.knowledge_deliveries SET lease_until = now() - interval '1 s' "
        "WHERE lease_until <> 'infinity'"
    )
    return sorted((c.namespace, c.source_uri, c.document()) for c in claimed)


async def _replayed(key: str) -> Any:
    owner = idempotency.Scope(key=key, org="o", subject="s")
    got = await idempotency.check_owned(owner, "memory.set", "d")
    assert got.hit is not None
    return got.hit.body


_TEXT = ("content", "superseded_at", "hidden_json", "hidden_visible")
_READERS: dict[str, Callable[[Any], Awaitable[Any]]] = {
    "heads": lambda c: pg_documents.heads("o", "n", ["kb://a", "kb://b"]),
    "heads of the text's columns": lambda c: pg_documents.heads(
        "o", "n", ["kb://a", "kb://b"], columns=_TEXT
    ),
    "heads of plain columns": lambda c: pg_documents.heads(
        "o", "n", ["kb://a", "kb://b"], columns=("title", "tags", "access_json")
    ),
    "head_revisions": lambda c: pg_documents.head_revisions("o", "n", {"kb://a": 0, "kb://b": 0}),
    "claim_due": _claimed,
    "list_projection": lambda c: source_documents.list_projection("o", "n", "kb://b", 3, 1),
    "contents": lambda c: source_documents.contents("o", "n", "kb://b", 3, 1),
    "title_projection": lambda c: source_documents.title_projection("o", "n", "kb://a", 3, 1),
    "a replay answer": lambda c: _replayed("plain"),
}


_A = ("the text of a", "said of kb://a")
_B = (ODD, "said of kb://b")
# The text and description each reader that opens a row serves from it.
_OPENED: dict[str, tuple[Callable[[Any], Any], Any]] = {
    "heads": (
        lambda a: {u: (h.row["content"], h.row["description"]) for u, h in a.items()},
        {"kb://a": _A, "kb://b": _B},
    ),
    "heads of the text's columns": (
        lambda a: {u: h.row for u, h in a.items()},
        {
            u: {"content": text, "superseded_at": None, "hidden_json": "", "hidden_visible": []}
            for u, text in (("kb://a", _A[0]), ("kb://b", _B[0]))
        },
    ),
    "claim_due": (
        lambda a: [(ns, uri, d["content"], d["description"]) for ns, uri, d in a],
        [("copy", "kb://a", *_A), ("n", "kb://a", *_A), ("n", "kb://b", *_B)],
    ),
    "list_projection": (
        lambda a: (a["content_preview"], a["description"]),
        (ODD.encode()[:220].decode("utf-8", "replace"), _B[1]),
    ),
    "contents": (lambda a: (a.content, a.description), _B),
    "a replay answer": (lambda a: a, ANSWER),
}
# What each reader that reads no text serves, from the plain fields.
_PLAIN = {
    "heads of plain columns": (
        lambda a: {u: (h.row["title"], h.row["tags"], "content" in h.row) for u, h in a.items()},
        {"kb://a": ("title of kb://a", ["t"], False), "kb://b": ("title of kb://b", ["t"], False)},
    ),
    "head_revisions": (
        lambda a: {u: (r.version, r.text_bytes) for u, r in a.items()},
        {
            "kb://a": (3, len(b"the text of a")),
            "kb://b": (3, len(json.dumps(pg_documents.keep_text(ODD)))),
        },
    ),
    "title_projection": (lambda a: a["title"], "title of kb://a"),
}


@pytest.mark.parametrize("reader", sorted(_READERS))
async def test_a_reader_serves_the_text_sealed_in_its_rows(conn: Any, reader: str) -> None:
    assert await _seal(conn) == 7  # three heads, three deliveries and the answer
    answer = await _READERS[reader](conn)
    served, want = {**_OPENED, **_PLAIN}[reader]
    assert served(answer) == want, answer


@pytest.mark.parametrize("reader", sorted(_OPENED))
async def test_a_reader_refuses_a_row_stored_plain(conn: Any, reader: str) -> None:
    """The boot seals every row stored plain before anything serves; a read of one fails."""
    with pytest.raises(RuntimeError, match="a row stored plain was read; the boot seal"):
        await _READERS[reader](conn)


async def test_a_sealed_heads_text_is_measured_and_previewed(conn: Any) -> None:
    await _seal(conn)
    revisions = await pg_documents.head_revisions("o", "n", {"kb://a": 0, "kb://b": 3})
    assert revisions["kb://a"].text_bytes == len(b"the text of a")
    assert revisions["kb://b"].text_bytes == 0  # ClickHouse holds that version
    listed = await source_documents.list_projection("o", "n", "kb://b", 3, 1)
    assert listed is not None
    assert listed["content_preview"] == ODD.encode()[:220].decode("utf-8", "replace")
    assert listed["description"] == "said of kb://b" and "content" not in listed


async def _keys(conn: Any) -> set[tuple[str, uuid.UUID]]:
    rows = await conn.fetch("SELECT namespace, key_id FROM loom.content_keys")
    return {(r["namespace"], r["key_id"]) for r in rows}


async def test_a_commit_stores_its_rows_sealed_under_a_key_postgres_made(conn: Any) -> None:
    row = _row("n", "kb://a", "u1", content="the written text", version=4)
    await pg_documents.commit(
        [row], over={"kb://a": 3}, targets={"kb://a": pg_documents.DOCUMENT_ROW}
    )
    stored = await conn.fetch(
        "SELECT row FROM loom.knowledge_heads WHERE namespace = 'n' AND source_uri = 'kb://a' "
        "UNION ALL SELECT row FROM loom.knowledge_deliveries "
        "WHERE namespace = 'n' AND source_uri = 'kb://a' AND version = 4"
    )
    assert len(stored) == 2
    assert all(SEALED in r["row"] and "content" not in r["row"] for r in stored)
    assert await _keys(conn) == {("n", name_key_id("kb://a"))}
    heads = await pg_documents.heads("o", "n", ["kb://a"])
    assert heads["kb://a"].row["content"] == "the written text"


async def _saga(conn: Any) -> str:
    """A saga's ledger row, which a step that deletes a key marks."""
    saga = str(uuid.uuid4())
    await conn.execute(
        "INSERT INTO loom.erasure_ledger (org, id, scope_type, scope_value, requested_at) "
        "VALUES ('o', $1, 'namespace', 'n', now())",
        uuid.UUID(saga),
    )
    return saga


async def test_a_namespace_erasure_deletes_its_sources_keys_and_spares_a_copys(
    conn: Any,
) -> None:
    await _seal(conn)
    saga = await _saga(conn)
    with mutations.saga_scope(saga):
        await steps_pg._erase_knowledge_once("o", ["n"], None)
    # Marked, so the saga's rewrite runs.
    assert await pg_ledger.keys_deleted("o", saga)
    assert ("copy", name_key_id("kb://a")) in await _keys(conn)
    assert ("n", name_key_id("kb://a")) not in await _keys(conn)
    assert ("n", name_key_id("kb://b")) not in await _keys(conn)
    copy = await pg_documents.heads("o", "copy", ["kb://a"])
    assert copy["kb://a"].row["content"] == "the text of a"


async def test_a_user_erasure_keeps_the_key_another_users_head_holds(conn: Any) -> None:
    # The first user's owed delivery of an older version of the second user's source.
    older = pg_documents.encode_row(_row("n", "kb://b", "u1", content=ODD, version=2))
    await _delivery(conn, "n", "kb://b", "u1", older, 2)
    await _seal(conn)
    await steps_pg._erase_knowledge_once("o", None, "u1")
    # The documents' keys; the replay answer's is in no namespace.
    assert {k for k in await _keys(conn) if k[0]} == {("n", name_key_id("kb://b"))}
    heads = await pg_documents.heads("o", "n", ["kb://b"])
    assert heads["kb://b"].row["content"] == ODD


async def test_a_dropped_last_row_takes_its_sources_key(conn: Any) -> None:
    await _seal(conn)
    await pg_documents.drop_version("o", "n", "kb://a", 3)
    assert ("n", name_key_id("kb://a")) not in await _keys(conn)
    assert ("n", name_key_id("kb://b")) in await _keys(conn)


async def test_a_take_back_waits_out_an_erasure_past_the_commit_lock_timeout(
    conn: Any, dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A writer taking its commit back waits for the namespace's document lock while an
    erasure holds it across its ClickHouse reads, however long past a commit's lock
    timeout, and then takes the source's key with its last row."""
    import asyncpg

    from server.settings import settings

    await _seal(conn)
    monkeypatch.setattr(settings, "pg_commit_lock_timeout_ms", 50)
    erasure = await asyncpg.connect(dsn)
    try:
        async with erasure.transaction():
            await erasure.execute(
                f"SELECT pg_advisory_xact_lock({pg.KNOWLEDGE_LOCK_KEY})", "o", "n"
            )
            take_back = asyncio.create_task(pg_documents.drop_version("o", "n", "kb://a", 3))
            await asyncio.sleep(0.5)
            assert not take_back.done()
        await asyncio.wait_for(take_back, 5)
    finally:
        await erasure.close()
    assert ("n", name_key_id("kb://a")) not in await _keys(conn)


async def test_a_read_leaves_an_unbacked_head_while_a_commit_holds_its_namespace(
    conn: Any, dsn: str
) -> None:
    """A read only tries the namespace's document lock before it drops an unbacked head:
    while a commit holds it, the head and its key stay and the read does not wait, and a
    read after the commit drops them."""
    import asyncpg

    await _seal(conn)
    # No delivery is owed, so nothing holds the head back but the lock.
    await conn.execute(
        "DELETE FROM loom.knowledge_deliveries WHERE namespace = 'n' AND source_uri = 'kb://a'"
    )
    commit = await asyncpg.connect(dsn)
    try:
        async with commit.transaction():
            await commit.execute(
                f"SELECT pg_advisory_xact_lock_shared({pg.KNOWLEDGE_LOCK_KEY})", "o", "n"
            )
            await asyncio.wait_for(pg_documents.drop_unbacked("o", "n", "kb://a", 3), 5)
            assert "kb://a" in await pg_documents.heads("o", "n", ["kb://a"])
            assert ("n", name_key_id("kb://a")) in await _keys(conn)
    finally:
        await commit.close()
    await pg_documents.drop_unbacked("o", "n", "kb://a", 3)
    assert await pg_documents.heads("o", "n", ["kb://a"]) == {}
    assert ("n", name_key_id("kb://a")) not in await _keys(conn)


@pytest.mark.parametrize("user_id", [None, "u1"])
async def test_an_erasure_deletes_the_key_a_source_clickhouse_alone_holds_kept(
    conn: Any, monkeypatch: pytest.MonkeyPatch, user_id: str | None
) -> None:
    """A namespace's erasure, and a user's, which locks the namespace only ClickHouse
    holds the user's source in once it finds the key there."""
    # The writer takes the head back while an older delivery is owed, which keeps the key;
    # once that delivery is published, only ClickHouse holds the source.
    older = pg_documents.encode_row(_row("n", "kb://a", "u1", content="older", version=2))
    await _delivery(conn, "n", "kb://a", "u1", older, 2)
    await _seal(conn)
    await pg_documents.drop_version("o", "n", "kb://a", 3)
    assert ("n", name_key_id("kb://a")) in await _keys(conn)
    await conn.execute(
        "DELETE FROM loom.knowledge_deliveries WHERE namespace = 'n' AND source_uri = 'kb://a'"
    )

    async def published(*_args: Any) -> AsyncIterator[list[tuple[str, str, str]]]:
        # ClickHouse also holds an address Postgres cannot store, which has no key.
        yield [("n", "kb://a", str(uuid.uuid4())), ("n", "kb://a\x00.md", str(uuid.uuid4()))]

    monkeypatch.setattr(steps_pg, "documents_in_clickhouse", published)
    await steps_pg._erase_knowledge_once("o", None if user_id else ["n"], user_id)
    # The user's scope leaves the second user's source and its key.
    left = {("n", name_key_id("kb://b"))} if user_id else set()
    assert {k for k in await _keys(conn) if k[0] == "n"} == left


async def test_a_seal_page_past_its_first_row_stops_at_its_byte_bound(conn: Any) -> None:
    """A document's text can be megabytes: a page of the boot's seal takes rows past its
    first only while the bytes stored before them are under the bound."""

    async def page(after: Any, max_bytes: int) -> tuple[int, Any]:
        async with conn.transaction():
            return await content_keys.seal_plain(
                conn, sealed_documents.HEADS, after, 1000, max_bytes
            )

    assert await page(None, 1) == (1, ("o", "copy", "kb://a"))
    assert await page(("o", "copy", "kb://a"), 1 << 20) == (2, ("o", "n", "kb://b"))
    assert await page(("o", "n", "kb://b"), 1 << 20) == (0, None)
    # A sealed row counts toward its page, which moves past it.
    assert await page(None, 1) == (0, ("o", "copy", "kb://a"))
    heads = await pg_documents.heads("o", "n", ["kb://b"])
    assert heads["kb://b"].row["content"] == ODD


async def _claim(conn: Any, key: str) -> None:
    """A request's claim of `key`, which its answer's store finds under token 1."""
    await conn.execute(
        "INSERT INTO loom.idempotency (org, key_hash, subject, operation, request_digest, "
        "state, lease_until, expires_at) VALUES ('o', $1, 's', 'memory.set', 'd', 'running', "
        "now() + interval '1 min', now() + interval '1 day')",
        key,
    )
    idempotency._bound.set(("o", key, 1))


async def test_an_answer_is_stored_sealed_and_replays_as_sent(conn: Any) -> None:
    await _claim(conn, "k")
    await idempotency._pg_store("o", "k", 200, ANSWER, {"X-Loom-H": "1"})
    stored = await conn.fetchval("SELECT response_body FROM loom.idempotency WHERE key_hash = 'k'")
    assert set(stored) == {SEALED} and "the answer's value" not in json.dumps(stored)
    assert ("", name_key_id("k")) in await _keys(conn)
    assert await _replayed("k") == ANSWER


async def test_an_answers_erasure_and_expiry_delete_their_keys(conn: Any) -> None:
    for key in ("k", "t"):
        await _claim(conn, key)
        await idempotency._pg_store("o", key, 200, ANSWER, None)
    await _seal(conn)
    assert {k for k in await _keys(conn) if k[0] == ""} == {
        ("", name_key_id("k")),
        ("", name_key_id("t")),
        ("", name_key_id("plain")),
    }
    await conn.execute("UPDATE loom.idempotency SET expires_at = now() WHERE key_hash = 'k'")
    assert (await idempotency.sweep_expired(10))[0] == 1
    # An expired key's takeover deletes the stored answer and its key before it claims.
    await conn.execute("UPDATE loom.idempotency SET expires_at = now() WHERE key_hash = 't'")
    owner = idempotency.Scope(key="t", org="o", subject="s")
    assert (await idempotency.check_owned(owner, "memory.set", "d")).hit is None
    assert await conn.fetchval("SELECT count(*) FROM loom.idempotency WHERE key_hash = 't'") == 0
    assert {k for k in await _keys(conn) if k[0] == ""} == {("", name_key_id("plain"))}
    saga = await _saga(conn)
    with mutations.saga_scope(saga):
        assert await steps_pg.delete_pg_idempotency("o") == 1
    assert {k for k in await _keys(conn) if k[0] == ""} == set()
    assert await pg_ledger.keys_deleted("o", saga)


async def _held(conn: Any) -> bool:
    """Whether a session waits on a row lock."""
    for _ in range(200):
        if await conn.fetchval("SELECT EXISTS (SELECT 1 FROM pg_locks WHERE NOT granted)"):
            return True
        await asyncio.sleep(0.05)
    return False


async def test_an_answers_erasure_deletes_the_key_a_store_made_while_it_waited(
    conn: Any, dsn: str
) -> None:
    """A claim a commit marked `committed` is not fenced, so its answer's store goes on.
    The erasure's delete of the row waits on the store's row lock, and deletes the
    answer the store committed: the store's key goes too."""
    import asyncpg

    await conn.execute(
        "INSERT INTO loom.idempotency (org, key_hash, subject, operation, request_digest, "
        "state, lease_token, expires_at) VALUES ('o', 'raced', 's', 'memory.set', 'd', "
        "'committed', 1, now() + interval '1 day')"
    )
    store = await asyncpg.connect(dsn)
    try:
        await pg.init_connection(store)
        stored = store.transaction()
        await stored.start()
        ref = idempotency._answer_key("o", "raced")
        key = (await content_keys.keys_for(store, [ref]))[ref]
        await store.execute(
            "UPDATE loom.idempotency SET state = 'done', status_code = 200, "
            "response_body = $1 WHERE org = 'o' AND key_hash = 'raced'",
            idempotency._seal_answer(ANSWER, key),
        )
        saga = await _saga(conn)
        with mutations.saga_scope(saga):
            erased = asyncio.create_task(steps_pg.delete_pg_idempotency("o"))
            assert await _held(store)
            await stored.commit()
            assert await erased == 2  # this answer and the plain one
    finally:
        await store.close()
    assert await conn.fetchval("SELECT count(*) FROM loom.idempotency") == 0
    assert {k for k in await _keys(conn) if k[0] == ""} == set()
    assert await pg_ledger.keys_deleted("o", saga)


async def test_the_boot_leaves_no_page_holding_the_text_it_sealed(conn: Any, admin: Any) -> None:
    pages = {
        "loom.knowledge_heads": b"the text of a",
        "loom.knowledge_deliveries": b"the text of a",
        "loom.idempotency": b"the answer's value",
    }
    for table, text in pages.items():
        assert await _pages_holding(admin, table, text) == 1
    await _seal(conn)
    for table, text in pages.items():
        assert await _pages_holding(admin, table, text) == 0
    # Marked: the next boot seals nothing.
    await _document(conn, "n", "kb://late", "u1", content="late")
    assert await content_keys.seal_at_boot(boot.sealed_tables()) == 0
