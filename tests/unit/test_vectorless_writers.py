"""Every module that inserts loom.memory rows says what happens to the row's vector.

A searchable row stored with no loom.memory_embeddings row of its own is not in the
embedding worker's queue: the worker's orphan scan finds it only when its key holds no
live embedding row, and the embed backlog reads 0 while the row cannot be searched. A
writer therefore writes the vector, queues a stub (`queue_for_embedding`), or writes
rows that need neither. The table below fails on a module it does not list, so a new
writer is classified when it is added.
"""

from __future__ import annotations

import ast
from pathlib import Path
from typing import Any

import pytest

from server.memory import store as memory_repo

SERVER = Path(__file__).resolve().parents[2] / "server"
INSERTS = frozenset({"insert_memory_versions", "insert_versions_over_heads"})

# The module stores each new searchable row with its loom.memory_embeddings row, or owes
# the row's document to the delivery worker under the Postgres authority.
WRITES_THE_VECTOR = "writes the vector"
# The module stores a searchable row without its vector and queues an
# `embedding_dim = 0` row for the embedding worker in the same call.
QUEUES_A_STUB = "queues a stub"
# The module writes a new version of a key that is already stored (a status, a lock, a
# tag, an expiry, a tombstone): the value is the head's, and so is its vector.
CHANGES_NO_SEARCHABLE_ROW = "changes no searchable row"
# The module writes only rows of a type that has no vector (`NON_SEARCHABLE_TYPES`).
NEVER_EMBEDDED = "never embedded"

# A module with sites of more than one class is listed under the class that owes the
# most (a vector, then a stub), and its comment names the other sites.
CLASSIFIED: dict[str, str] = {
    "cli/import_clickgap.py": WRITES_THE_VECTOR,
    # The correction is historical and the live head keeps its text and vector.
    "memory/app/amend.py": CHANGES_NO_SEARCHABLE_ROW,
    "memory/app/apply.py": CHANGES_NO_SEARCHABLE_ROW,  # tags and confidence of a stored key
    "memory/app/bulk_set.py": WRITES_THE_VECTOR,
    "memory/app/consolidate.py": WRITES_THE_VECTOR,
    # memory.copy_to, memory.cross_promote and a copy rule's run: the copy is embedded
    # by the target's embedder, after the call.
    "memory/app/copy_ops.py": QUEUES_A_STUB,
    "memory/app/expiry.py": CHANGES_NO_SEARCHABLE_ROW,
    # Pin, unpin, touch and tombstones; memory.delete_version puts back a head whose own
    # writer stored its vector.
    "memory/app/handlers.py": CHANGES_NO_SEARCHABLE_ROW,
    "memory/app/lock.py": CHANGES_NO_SEARCHABLE_ROW,
    "memory/app/move.py": CHANGES_NO_SEARCHABLE_ROW,  # the source's redirect; memory.set writes the destination
    "memory/app/namespace_rollback.py": QUEUES_A_STUB,  # its own stub per reinstated key
    # observe.record writes an episodic row; observe.crystallize tags stored ones.
    "memory/app/observe.py": NEVER_EMBEDDED,
    "memory/app/proposals.py": CHANGES_NO_SEARCHABLE_ROW,  # a decision's status
    "memory/app/restore.py": WRITES_THE_VECTOR,  # the key's vector or stub, restored with it
    "memory/app/sensitivity_sweep.py": CHANGES_NO_SEARCHABLE_ROW,  # a label; `high` retires
    "memory/app/set_commit.py": WRITES_THE_VECTOR,
    # namespace.restore and the instance import's created namespaces: every restored row
    # is embedded by the target's embedder, after the call.
    "memory/app/snapshot_rows.py": QUEUES_A_STUB,
    "memory/app/update.py": WRITES_THE_VECTOR,
    "memory/app/verify.py": CHANGES_NO_SEARCHABLE_ROW,
    "memory/app/write_fence.py": WRITES_THE_VECTOR,  # a lifted row's vectors are lifted with it
    "memory/store/dedup.py": CHANGES_NO_SEARCHABLE_ROW,  # a duplicate's status
    "memory/store/entities.py": CHANGES_NO_SEARCHABLE_ROW,  # extracted entities of a stored key
    # `insert_documented_versions` writes each row's document; the other sites change a
    # status, a tombstone or a redaction of a stored key.
    "memory/store/lifecycle.py": WRITES_THE_VECTOR,
    # The publication of rows the Postgres authority committed, with the documents the
    # commit owes.
    "memory/store/pg_publish.py": WRITES_THE_VECTOR,
    "memory/workers/observe_extract.py": NEVER_EMBEDDED,  # marks on episodic observations
}


def _inserting_modules() -> set[str]:
    found: set[str] = set()
    for path in SERVER.rglob("*.py"):
        for node in ast.walk(ast.parse(path.read_text())):
            if not isinstance(node, ast.Call):
                continue
            called = node.func
            name = called.attr if isinstance(called, ast.Attribute) else getattr(called, "id", "")
            if name in INSERTS:
                found.add(path.relative_to(SERVER).as_posix())
                break
    return found


def test_every_memory_insert_site_is_classified() -> None:
    inserting = _inserting_modules()
    assert inserting, "the scan found no loom.memory writer: the insert funnels were renamed"
    assert inserting - set(CLASSIFIED) == set(), (
        "a module inserts loom.memory rows and is not classified: say whether it writes "
        "the vector, queues a stub, changes no searchable row or writes a type that is "
        "never embedded"
    )
    assert set(CLASSIFIED) - inserting == set(), "a classified module no longer inserts"
    classes = {WRITES_THE_VECTOR, QUEUES_A_STUB, CHANGES_NO_SEARCHABLE_ROW, NEVER_EMBEDDED}
    assert set(CLASSIFIED.values()) <= classes


def _calls(path: Path) -> set[str]:
    return {
        node.func.attr if isinstance(node.func, ast.Attribute) else getattr(node.func, "id", "")
        for node in ast.walk(ast.parse(path.read_text()))
        if isinstance(node, ast.Call)
    }


@pytest.mark.parametrize(
    "module",
    ["memory/app/copy_ops.py", "memory/app/snapshot_rows.py"],
)
def test_a_module_that_leaves_the_vector_to_the_worker_queues_it(module: str) -> None:
    assert CLASSIFIED[module] == QUEUES_A_STUB
    assert "queue_written" in _calls(SERVER / module), (
        f"{module} stores searchable rows with no vector and queues none of them"
    )


def _mirror(key: str, sha: str, version: int) -> dict[str, Any]:
    """An embedding-mirror row as `memory_mirror_rows_for_keys` answers it."""
    from datetime import UTC, datetime

    return {
        "org": "o",
        "namespace": "team",
        "agent": "-",
        "user_id": "-",
        "session_id": "-",
        "memory_key": key,
        "memory_type": "semantic",
        "content_excerpt": f"text of {key}",
        "run_id": "-",
        "entities": [],
        "tags": ["share"],
        "files": [],
        "concepts": [],
        "valid_at": None,
        "valid_to": None,
        "expires_at": None,
        "temporal_anchor": None,
        "temporal_confidence": 0.0,
        "reinforcement_count": 1,
        "last_reinforced_at": None,
        "mentioned_at": None,
        "source_resource_id": "",
        "status": "proposed",
        "confidence": 1.0,
        "source_class": "imported",
        "invalid_at": None,
        "verified": 0,
        "content_sha256": sha,
        "created_at": datetime(2026, 3, 1, 9, 30, tzinfo=UTC),
        "version": version,
    }


def test_a_stub_is_the_memory_row_at_its_version_with_no_vector() -> None:
    """The fill replaces a stub only under the same sort key and above its version."""
    mirror = _mirror("k", "a" * 64, 1_700_000_000_000_000_123)
    stub = memory_repo.embedding_stub_row(mirror, embedding_model="fake-ngram-1024")

    assert stub["embedding_model"] == "fake-ngram-1024"
    assert stub["embedding_dim"] == 0 and stub["tombstoned_at"] is None
    assert stub["embed_attempts"] == 0 and stub["embed_failed_at"] is None
    assert stub["version"] == mirror["version"]
    assert stub["created_at"] == mirror["created_at"]
    for column in ("org", "namespace", "agent", "user_id", "session_id", "memory_key"):
        assert stub[column] == mirror[column]
    for column in ("status", "source_class", "content_sha256", "content_excerpt", "tags"):
        assert stub[column] == mirror[column]


def _vector(
    key: str, sha: str, version: int, *, model: str = "fake-ngram-1024", scope: str = "private"
) -> dict[str, Any]:
    """A live embedding row as the keyed read answers it. The hash column is a
    FixedString: the driver answers it as bytes."""
    return {
        **_mirror(key, sha, version),
        "scope": scope,
        "embedding_model": model,
        "content_sha256": sha.encode().ljust(64, b"\x00"),
    }


class _Store:
    """The two reads and the insert `queue_for_embedding` makes, over rows in memory."""

    def __init__(self, heads: list[dict[str, Any]], vectors: list[dict[str, Any]]) -> None:
        self.heads, self.vectors = heads, vectors
        self.inserted: list[dict[str, Any]] = []

    async def mirror(self, keys: list[Any], **kw: Any) -> list[dict[str, Any]]:
        return [h for h in self.heads if memory_repo.identity_key(h) in set(keys)]

    async def live(self, ch: Any, keys: list[Any], **kw: Any) -> list[dict[str, Any]]:
        return [
            {c: v[c] for c in kw["columns"]}
            for v in self.vectors
            if memory_repo.identity_key(v) in set(keys)
        ]

    async def insert(self, rows: list[dict[str, Any]], **kw: Any) -> list[dict[str, Any]]:
        self.inserted += rows
        return rows


@pytest.fixture
def stored(monkeypatch: pytest.MonkeyPatch) -> _Store:
    from server.memory.store import embeddings

    store = _Store([], [])
    monkeypatch.setattr(embeddings, "memory_mirror_rows_for_keys", store.mirror)
    monkeypatch.setattr(embeddings, "_live_rows_for_keys", store.live)
    monkeypatch.setattr(embeddings, "insert_embedding_rows", store.insert)
    return store


async def _queue(keys: list[str]) -> list[dict[str, Any]]:
    return await memory_repo.queue_for_embedding(
        [("o", "team", "-", "-", "-", k) for k in keys],
        embedding_model="fake-ngram-1024",
        ch=object(),  # type: ignore[arg-type]
    )


@pytest.mark.asyncio
async def test_a_key_with_no_embedding_row_is_queued_and_one_that_mirrors_its_text_is_not(
    stored: _Store,
) -> None:
    """A copy over a key that holds the same text keeps its vector; one that carries
    another text is queued above the old vector, at the copy's version."""
    stored.heads = [
        _mirror("new", "a" * 64, 300),
        _mirror("same", "b" * 64, 300),
        _mirror("changed", "c" * 64, 300),
    ]
    stored.vectors = [_vector("same", "b" * 64, 101), _vector("changed", "d" * 64, 101)]

    queued = await _queue(["new", "same", "changed", "absent"])

    assert sorted(q["memory_key"] for q in queued) == ["changed", "new"]
    assert [s is q for s, q in zip(stored.inserted, queued, strict=True)] == [True, True]
    assert {(q["embedding_dim"], q["version"]) for q in queued} == {(0, 300)}


@pytest.mark.asyncio
async def test_a_row_of_another_model_or_scope_does_not_stand_in_for_the_served_vector(
    stored: _Store,
) -> None:
    """The stub is one row of the sort key (scope, model). A live row that holds the
    head's text under another model, or as a shared copy, leaves the served slot without
    it: the key is queued. With the served row holding the text as well, it is not."""
    stored.heads = [
        _mirror("other-model", "a" * 64, 300),
        _mirror("shared-copy", "b" * 64, 300),
        _mirror("served-too", "c" * 64, 300),
    ]
    stored.vectors = [
        _vector("other-model", "a" * 64, 101, model="fake-ngram-256"),
        _vector("other-model", "e" * 64, 100),
        _vector("shared-copy", "b" * 64, 101, scope="shared"),
        _vector("served-too", "c" * 64, 101, model="fake-ngram-256"),
        _vector("served-too", "c" * 64, 102),
    ]

    queued = await _queue(["other-model", "shared-copy", "served-too"])

    assert sorted(q["memory_key"] for q in queued) == ["other-model", "shared-copy"]
    assert {(q["scope"], q["embedding_model"]) for q in queued} == {("private", "fake-ngram-1024")}


@pytest.mark.asyncio
async def test_the_orphan_scans_rows_are_judged_by_the_writers_rule_without_a_second_head_read(
    stored: _Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The embedding worker hands the rows its orphan scan returned, read under the
    grace, to the rule a writer's queue applies. A row the scan returned whose served
    slot holds its text by now gets no stub, so the scan may return too much; the heads
    are not read again, so a head stored since the scan, perhaps between its two
    inserts, is never the one a stub is built from."""
    from server.memory.store import embeddings

    async def no_head_read(*a: Any, **kw: Any) -> list[dict[str, Any]]:
        raise AssertionError("the scan's rows are the heads: they are not read again")

    monkeypatch.setattr(embeddings, "memory_mirror_rows_for_keys", no_head_read)
    scanned = [
        _mirror("orphan", "a" * 64, 300),
        _mirror("stale", "b" * 64, 300),
        _mirror("queued-since", "c" * 64, 300),
    ]
    stored.vectors = [_vector("stale", "d" * 64, 101), _vector("queued-since", "c" * 64, 300)]

    queued = await memory_repo.queue_heads_for_embedding(
        scanned,
        embedding_model="fake-ngram-1024",
        ch=object(),  # type: ignore[arg-type]
    )

    assert [q["memory_key"] for q in queued] == ["orphan", "stale"]
    assert {(q["embedding_dim"], q["version"]) for q in queued} == {(0, 300)}
    assert stored.inserted == queued
    assert await memory_repo.queue_heads_for_embedding([], embedding_model="m") == []


@pytest.mark.asyncio
async def test_a_head_stored_without_a_content_hash_is_not_taken_as_mirrored(
    stored: _Store,
) -> None:
    """Two rows that both hold the default hash do not prove they hold the same text: the
    head's stub is handed to the insert, which decides."""
    stored.heads = [_mirror("old", "0", 300)]
    stored.vectors = [_vector("old", "0", 101)]

    assert [q["memory_key"] for q in await _queue(["old"])] == ["old"]
    assert [s["memory_key"] for s in stored.inserted] == ["old"]


@pytest.mark.asyncio
async def test_a_stub_the_insert_refuses_is_counted(
    stored: _Store, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """The insert answers the rows it admitted. A stub it left out is not reported as
    queued, and the count is logged: nothing else says the row has no stub."""
    from server.memory.store import embeddings

    async def admit_hashed(rows: list[dict[str, Any]], **kw: Any) -> list[dict[str, Any]]:
        return [r for r in rows if r["content_sha256"] != "0"]

    monkeypatch.setattr(embeddings, "insert_embedding_rows", admit_hashed)
    stored.heads = [_mirror("a", "a" * 64, 300), _mirror("b", "0", 300), _mirror("c", "0", 300)]

    with caplog.at_level("WARNING", logger="server.memory.store.embeddings"):
        queued = await _queue(["a", "b", "c"])

    assert [q["memory_key"] for q in queued] == ["a"]
    assert "2 of 3 embedding stubs were not admitted" in caplog.text


@pytest.mark.asyncio
async def test_every_admitted_stub_logs_nothing(
    stored: _Store, caplog: pytest.LogCaptureFixture
) -> None:
    stored.heads = [_mirror("a", "a" * 64, 300)]

    with caplog.at_level("WARNING", logger="server.memory.store.embeddings"):
        assert [q["memory_key"] for q in await _queue(["a"])] == ["a"]

    assert caplog.text == ""


@pytest.mark.asyncio
async def test_no_key_and_no_live_head_write_nothing(stored: _Store) -> None:
    assert await _queue([]) == []
    assert await _queue(["gone"]) == []
    assert stored.inserted == []
