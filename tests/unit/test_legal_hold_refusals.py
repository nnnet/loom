"""The three layers that keep a held document: the ops' refusal and its wording (a
write that drops a held source tag before its claim and again under it, a move over a
held deleted document), the funnel's backstop under every tombstone, and the callers
that keep the document on the backstop's error (a move's delete, a restore's undo, the
sync's and a repository's retirements)."""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from datetime import datetime
from types import SimpleNamespace
from typing import Any

import pytest

from server.auth import authz
from server.core import leases
from server.core.errors import HoldsUnreadableError, LegalHoldError, error_class
from server.core.pg_lease import PublicationPending
from server.knowledge.api.models_knowledge import (
    KnowledgeAddInput,
    KnowledgeBulkAddInput,
    KnowledgeBulkDeleteInput,
    KnowledgeDeleteInput,
    KnowledgeRestoreInput,
    KnowledgeUpdateMetadataInput,
    KnowledgeUpsertInput,
)
from server.knowledge.app import legal_holds, move, restore, source_claims, writes
from server.knowledge.domain.legal_holds import unreadable_message
from server.knowledge.domain.sources import SYNC_WORKER_ACTOR
from server.knowledge.store import documents
from server.knowledge.store.documents import DocumentRow
from tests.unit.legal_holds_fake import NS, ORG, HoldsWorld
from tests.unit.legal_holds_fake import world as world  # the fixture
from tests.unit.test_knowledge_delete_looks_again import _Deletes
from tests.unit.test_knowledge_move import URI as MOVED
from tests.unit.test_knowledge_move import _doc as move_doc
from tests.unit.test_knowledge_move import _run as run_move
from tests.unit.test_knowledge_move import store as store  # the fixture
from tests.unit.test_knowledge_restore import _AT as AT
from tests.unit.test_knowledge_restore import _doc as deleted_doc
from tests.unit.test_knowledge_restore import _World as RestoreWorld


@pytest.fixture
def held(world: HoldsWorld) -> HoldsWorld:
    world.doc("docs://a/1", "a", title="Weekly planning")
    world.doc("docs://a/2", "a")
    world.doc("docs://free", "b")
    world.doc("docs://contract.pdf", title="Acme MSA")
    world.seed(7, ("source", "a"))
    world.seed(9, ("document", "docs://contract.pdf"), reason="Matter 2026-15")
    return world


def refuse(uris: list[str], verb: str = "delete", admin: bool | None = None) -> LegalHoldError:
    with pytest.raises(LegalHoldError) as e:
        asyncio.run(legal_holds.assert_not_held(ORG, NS, uris, verb=verb, caller_is_admin=admin))
    return e.value


def test_an_admin_reads_the_matter_the_placer_and_the_date(held: HoldsWorld) -> None:
    e = refuse(["docs://a/1"], admin=True)
    assert e.message == (
        "'Weekly planning' is on legal hold H-7 (Matter 2026-14), placed by ana@acme.com on "
        "2026-12-03, so it can't be deleted while the hold covers it."
    )
    assert "release" not in e.message.lower()
    assert e.extra == {
        "namespace": NS,
        "source_uri": "docs://a/1",
        "held": ["docs://a/1"],
        "held_count": 1,
        "hold_ids": ["H-7"],
    }


def test_a_document_target_is_refused_by_address(held: HoldsWorld) -> None:
    e = refuse(["docs://contract.pdf"], verb="move", admin=True)
    assert e.message.startswith("'Acme MSA' is on legal hold H-9 (Matter 2026-15)")
    assert e.message.endswith("so it can't be moved while the hold covers it.")


def test_anyone_else_reads_no_hold(held: HoldsWorld) -> None:
    held.admin = False
    e = refuse(["docs://a/1"])
    assert e.message == (
        "A namespace admin has preserved this document, so it can't be deleted or moved now."
    )
    assert "hold_ids" not in e.extra


def test_several_documents_name_every_held_one(held: HoldsWorld) -> None:
    uris = ["docs://a/1", "docs://free", "docs://contract.pdf", "docs://a/2"]
    admin = refuse(uris, admin=True)
    assert (
        admin.message
        == "3 of these 4 documents are on legal hold (H-7, H-9), so nothing was deleted."
    )
    assert admin.extra["held"] == ["docs://a/1", "docs://contract.pdf", "docs://a/2"]
    assert admin.extra["held_count"] == 3 and admin.extra["hold_ids"] == ["H-7", "H-9"]
    other = refuse(uris, verb="move", admin=False)
    assert (
        other.message
        == "A namespace admin has preserved 3 of these 4 documents, so nothing was moved."
    )


def test_a_retag_says_to_keep_the_tags(held: HoldsWorld) -> None:
    assert refuse(["docs://a/1"], verb="retag", admin=False).message.endswith(
        "Keep them in the write."
    )
    assert refuse(["docs://a/1", "docs://a/2"], verb="retag", admin=True).message.endswith(
        "Keep their source tags in the write."
    )


def test_one_held_of_several_is_said_in_the_singular(held: HoldsWorld) -> None:
    assert refuse(["docs://a/1", "docs://free"], admin=True).message == (
        "1 of these 2 documents is on legal hold (H-7), so nothing was deleted."
    )


def test_nothing_held_passes(held: HoldsWorld) -> None:
    asyncio.run(legal_holds.assert_not_held(ORG, NS, ["docs://free"], verb="delete"))


def test_nothing_held_asks_no_role(held: HoldsWorld, monkeypatch: pytest.MonkeyPatch) -> None:
    async def asked(*_: Any, **__: Any) -> bool:
        raise AssertionError("the caller's role is asked only when something is held")

    monkeypatch.setattr(authz, "row_reach", asked)
    asyncio.run(legal_holds.assert_not_held(ORG, NS, ["docs://free"], verb="delete"))


def test_a_hold_is_the_callers_to_leave_and_an_unread_one_is_retried() -> None:
    assert error_class(LegalHoldError.code, LegalHoldError.status_code) == ("input", False)
    assert error_class(HoldsUnreadableError.code, HoldsUnreadableError.status_code) == (
        "dependency",
        True,
    )


def test_no_address_reads_no_hold(held: HoldsWorld) -> None:
    held.unreadable = True  # a read would refuse
    asyncio.run(legal_holds.assert_not_held(ORG, NS, [], verb="delete"))


def test_unreadable_holds_refuse_with_the_verbs_words(held: HoldsWorld) -> None:
    held.unreadable = True
    with pytest.raises(HoldsUnreadableError) as e:
        asyncio.run(legal_holds.assert_not_held(ORG, NS, ["docs://free"], verb="move"))
    assert "nothing was moved" in e.value.message


def test_more_holds_than_a_build_takes_read_as_unreadable(held: HoldsWorld) -> None:
    for n in range(10, 211):
        held.seed(n, ("document", f"docs://x/{n}"))
    with pytest.raises(HoldsUnreadableError):
        asyncio.run(legal_holds.assert_not_held(ORG, NS, ["docs://free"], verb="delete"))


# ---- the ops call it before any claim ----


@pytest.fixture
def no_claims(monkeypatch: pytest.MonkeyPatch) -> None:
    @asynccontextmanager
    async def never(*_: Any, **__: Any) -> Any:
        raise AssertionError("a held document must be refused before its claim")
        yield

    monkeypatch.setattr(source_claims, "holding_source", never)
    monkeypatch.setattr(source_claims, "holding_sources", never)


def test_delete_and_bulk_delete_refuse_first(held: HoldsWorld, no_claims: None) -> None:
    with pytest.raises(LegalHoldError):
        asyncio.run(
            writes.handle_knowledge_delete(
                KnowledgeDeleteInput(org=ORG, namespace=NS, source_uri="docs://a/1")
            )
        )
    with pytest.raises(LegalHoldError) as e:
        asyncio.run(
            writes.handle_knowledge_bulk_delete(
                KnowledgeBulkDeleteInput(
                    org=ORG, namespace=NS, source_uris=["docs://free", "docs://a/2", "docs://a/2"]
                )
            )
        )
    assert e.value.extra["held"] == ["docs://a/2"]
    assert held.writes == []


def test_unread_holds_refuse_a_delete_with_nothing_deleted(
    held: HoldsWorld, no_claims: None
) -> None:
    held.unreadable = True
    with pytest.raises(HoldsUnreadableError) as e:
        asyncio.run(
            writes.handle_knowledge_delete(
                KnowledgeDeleteInput(org=ORG, namespace=NS, source_uri="docs://free")
            )
        )
    assert e.value.status_code == 503 and e.value.message == unreadable_message("delete")
    assert held.writes == []


def test_a_document_held_by_its_second_source_tag_is_refused(
    world: HoldsWorld, no_claims: None
) -> None:
    world.doc("docs://ab", "a", "b")
    world.seed(9, ("source", "b"))
    with pytest.raises(LegalHoldError) as e:
        asyncio.run(
            writes.handle_knowledge_delete(
                KnowledgeDeleteInput(org=ORG, namespace=NS, source_uri="docs://ab")
            )
        )
    assert e.value.status_code == 423 and e.value.extra["hold_ids"] == ["H-9"]


def test_a_bulk_delete_names_every_held_address(world: HoldsWorld, no_claims: None) -> None:
    uris = [f"docs://n/{i:03}" for i in range(500)]
    held_uris = uris[::13][:37]
    world.seed(3, *(("document", u) for u in held_uris))
    with pytest.raises(LegalHoldError) as e:
        asyncio.run(
            writes.handle_knowledge_bulk_delete(
                KnowledgeBulkDeleteInput(org=ORG, namespace=NS, source_uris=uris)
            )
        )
    assert e.value.extra["held"] == held_uris and e.value.extra["held_count"] == 37
    assert e.value.message == (
        "37 of these 500 documents are on legal hold (H-3), so nothing was deleted."
    )


def _row(uri: str, tags: list[str]) -> Any:
    return SimpleNamespace(source_uri=uri, tags=tags)


def test_dropping_a_held_source_tag_is_refused(held: HoldsWorld) -> None:
    keep = {"docs://a/1": (_row("docs://a/1", ["source:a"]), ["source:a", "team"])}
    asyncio.run(legal_holds.assert_tags_kept(ORG, NS, keep))
    drop = {"docs://a/1": (_row("docs://a/1", ["source:a"]), ["team"])}
    with pytest.raises(LegalHoldError):
        asyncio.run(legal_holds.assert_tags_kept(ORG, NS, drop))
    fresh = {"docs://new": (None, [])}
    asyncio.run(legal_holds.assert_tags_kept(ORG, NS, fresh))


def test_a_held_tag_of_the_live_row_counts_before_clickhouse_has_it(held: HoldsWorld) -> None:
    # Under the Postgres authority the live row carries `source:a` while the ClickHouse
    # head (here an older one without it) waits for publication.
    held.doc("docs://unpublished", "b")
    prior = _row("docs://unpublished", ["source:a", "source:b"])
    with pytest.raises(LegalHoldError) as e:
        asyncio.run(
            legal_holds.assert_tags_kept(ORG, NS, {"docs://unpublished": (prior, ["source:b"])})
        )
    assert e.value.extra["held"] == ["docs://unpublished"]


# ---- the funnel's backstop ----


def _tombstone(uri: str, tags: list[str] | None = None, ns: str = NS) -> dict[str, Any]:
    return {
        "org": ORG,
        "namespace": ns,
        "source_uri": uri,
        "tags": tags or [],
        "superseded_at": "2026-12-04 10:00:00",
    }


@pytest.fixture
def no_publish(monkeypatch: pytest.MonkeyPatch) -> list[Any]:
    published: list[Any] = []

    async def publish(rows: Any, **_: Any) -> None:
        published.extend(rows)

    monkeypatch.setattr(documents, "publish", publish)
    from server.core import pg

    monkeypatch.setattr(pg, "enabled", lambda: False)
    return published


class _Admits:
    def admits(self, row: Any) -> bool:
        return True


def test_the_funnel_refuses_a_held_tombstone_by_head_tags(
    held: HoldsWorld, no_publish: list[Any]
) -> None:
    with pytest.raises(LegalHoldError) as e:
        asyncio.run(
            documents.insert_many(
                [_tombstone("docs://free"), _tombstone("docs://a/1")],
                admission=_Admits(),  # type: ignore[arg-type]
                over={},
            )
        )
    assert e.value.extra == {
        "namespace": NS,
        "source_uri": "docs://a/1",
        "held": ["docs://a/1"],
        "held_count": 1,
    }
    assert "hold_ids" not in e.value.extra
    assert no_publish == []


def test_the_funnel_reads_the_holds_of_each_namespace_it_tombstones_in(
    held: HoldsWorld, no_publish: list[Any]
) -> None:
    held.doc("docs://o/1", "a", ns="other")
    held.seed(3, ("source", "a"), ns="other")
    with pytest.raises(LegalHoldError) as e:
        asyncio.run(
            documents.insert_many(
                [_tombstone("docs://free"), _tombstone("docs://o/1", ns="other")],
                admission=_Admits(),  # type: ignore[arg-type]
                over={},
            )
        )
    assert e.value.extra["held"] == ["docs://o/1"]
    assert no_publish == []


def test_the_funnel_reads_the_rows_own_tags(held: HoldsWorld, no_publish: list[Any]) -> None:
    with pytest.raises(LegalHoldError):
        asyncio.run(
            documents.insert_many(
                [_tombstone("docs://not-in-clickhouse-yet", ["source:a"])],
                admission=_Admits(),  # type: ignore[arg-type]
                over={},
            )
        )


def test_the_funnel_lets_a_free_tombstone_and_any_live_row_through(
    held: HoldsWorld, no_publish: list[Any]
) -> None:
    live = {**_tombstone("docs://a/1", ["source:a"]), "superseded_at": None}
    asyncio.run(
        documents.insert_many(
            [_tombstone("docs://free"), live],
            admission=_Admits(),  # type: ignore[arg-type]
            over={},
        )
    )
    assert len(no_publish) == 2


def test_the_funnel_reads_no_hold_for_live_rows(held: HoldsWorld, no_publish: list[Any]) -> None:
    held.unreadable = True  # a read of the holds would refuse
    live = [{**_tombstone(u, ["source:a"]), "superseded_at": None} for u in ("docs://a/1", "x")]
    asyncio.run(
        documents.insert_many(
            live,
            admission=_Admits(),  # type: ignore[arg-type]
            over={},
        )
    )
    assert len(no_publish) == 2


def test_the_funnel_fails_closed(held: HoldsWorld, no_publish: list[Any]) -> None:
    held.unreadable = True
    with pytest.raises(HoldsUnreadableError) as e:
        asyncio.run(
            documents.insert_many(
                [_tombstone("docs://free")],
                admission=_Admits(),  # type: ignore[arg-type]
                over={},
            )
        )
    assert "nothing was deleted" in e.value.message
    assert no_publish == []


# ---- internal callers keep the document ----


@pytest.fixture
def delete_refused(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    tried: list[str] = []

    async def refused(input: Any, *, review_route: str = "") -> Any:
        tried.append(input.source_uri)
        raise LegalHoldError(
            "held", source_uri=input.source_uri, held=[input.source_uri], held_count=1
        )

    monkeypatch.setattr(writes, "handle_knowledge_delete", refused)
    return tried


def test_a_sync_retirement_keeps_a_held_document(
    monkeypatch: pytest.MonkeyPatch, delete_refused: list[str]
) -> None:
    from server.knowledge.app import source_sync

    async def free(src: Any, uri: str) -> bool:
        return True

    monkeypatch.setattr(source_sync, "_free", free)
    monkeypatch.setattr(source_sync, "home", lambda src: (NS, None))
    src = SimpleNamespace(org=ORG, namespace=NS, name="a", source_id="id-a")
    assert asyncio.run(source_sync.retire(src, "docs://a/1")) is False  # type: ignore[arg-type]
    assert delete_refused == ["docs://a/1"]


@pytest.mark.parametrize(
    "refusal",
    [LegalHoldError("held", held=["docs://a/1"], held_count=1), HoldsUnreadableError("unread")],
)
def test_a_repository_retirement_keeps_a_held_document_and_logs_why(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    refusal: LegalHoldError | HoldsUnreadableError,
) -> None:
    from server.code.app.index import repo_documents

    async def ours(org: str, ns: str, uri: str) -> Any:
        return SimpleNamespace(actor=repo_documents.ACTOR)

    async def refused(input: Any, *, review_route: str = "") -> Any:
        raise refusal

    monkeypatch.setattr(repo_documents.address_copies, "held", ours)
    monkeypatch.setattr(writes, "handle_knowledge_delete", refused)
    cfg = SimpleNamespace(org=ORG, namespace=NS)
    with caplog.at_level("INFO", logger=repo_documents.logger.name):
        assert asyncio.run(repo_documents._retire(cfg, "docs://a/1")) is False
    assert f"repo document docs://a/1 kept: {refusal.code}" in caplog.text


# ---- the writes' retag checks, before the claim and under it ----


def _entry(uri: str, tags: list[str], content: str = "new text") -> dict[str, Any]:
    return {"source_uri": uri, "content": content, "title": "T", "tags": tags}


@pytest.fixture
def written(held: HoldsWorld, monkeypatch: pytest.MonkeyPatch) -> _Deletes:
    """The held documents as the document store keeps them: docs://a/1 written by the
    sync of source a, docs://a/2 (source a) and docs://free (source b) by a person. A
    rewrite of new text makes its writer the author, so the sync's tag lock
    (SOURCE_TAGS_LOCKED) does not answer for docs://a/1."""
    docs = _Deletes(monkeypatch)
    entries = [
        _entry("docs://a/1", ["source:a"], "text"),
        _entry("docs://a/2", ["source:a"], "text"),
        _entry("docs://free", ["source:b"], "text"),
    ]
    body = KnowledgeBulkAddInput(org=ORG, namespace=NS, entries=entries)
    asyncio.run(writes.handle_knowledge_bulk_add(body))
    synced = docs.documents["docs://a/1"]
    docs.documents["docs://a/1"] = synced.model_copy(update={"actor": SYNC_WORKER_ACTOR})
    return docs


def _add(uri: str, tags: list[str]) -> Any:
    body = KnowledgeAddInput(
        org=ORG, namespace=NS, source_uri=uri, content="new text", title="T", tags=tags
    )
    return writes.handle_knowledge_add(body)


def _upsert(uri: str, tags: list[str]) -> Any:
    body = KnowledgeUpsertInput(
        org=ORG, namespace=NS, source_uri=uri, content="new text", title="T", tags=tags
    )
    return writes.handle_knowledge_upsert(body)


def _bulk_add(*entries: dict[str, Any]) -> Any:
    body = KnowledgeBulkAddInput(org=ORG, namespace=NS, entries=list(entries))
    return writes.handle_knowledge_bulk_add(body)


def _metadata(uri: str, **edit: Any) -> Any:
    body = KnowledgeUpdateMetadataInput(org=ORG, namespace=NS, source_uri=uri, **edit)
    return writes.handle_knowledge_update_metadata(body)


def _done(docs: _Deletes) -> tuple[int, int, int]:
    """What the store saw: document rows written, texts embedded, claims taken."""
    return docs.document_inserts, len(docs.embedder.texts), len(docs.claims.takes)


@pytest.mark.parametrize("write", [_add, _upsert])
def test_a_rewrite_that_drops_a_held_source_tag_writes_nothing(
    written: _Deletes, write: Any
) -> None:
    before = _done(written)
    with pytest.raises(LegalHoldError) as e:
        asyncio.run(write("docs://a/1", ["team"]))
    assert e.value.message.endswith(
        "its source tags can't be removed while the hold covers it. Keep them in the write."
    )
    assert e.value.extra["held"] == ["docs://a/1"]
    assert _done(written) == before  # refused before its embedding and its claim
    assert written.documents["docs://a/1"].tags == ["source:a"]
    with pytest.raises(LegalHoldError):
        asyncio.run(
            writes.handle_knowledge_delete(
                KnowledgeDeleteInput(org=ORG, namespace=NS, source_uri="docs://a/1")
            )
        )


@pytest.mark.parametrize("write", [_add, _upsert])
@pytest.mark.parametrize("tags", [["source:a"], ["source:a", "team"]])
def test_a_rewrite_that_keeps_or_adds_a_source_tag_is_written(
    written: _Deletes, write: Any, tags: list[str]
) -> None:
    asyncio.run(write("docs://a/1", tags))
    assert written.documents["docs://a/1"].tags == tags


def test_a_metadata_edit_that_drops_a_held_source_tag_writes_nothing(written: _Deletes) -> None:
    before = _done(written)
    with pytest.raises(LegalHoldError):
        asyncio.run(_metadata("docs://a/2", tags=["team"]))
    assert _done(written) == before
    asyncio.run(_metadata("docs://a/2", tags=["source:a", "team"]))
    assert written.documents["docs://a/2"].tags == ["source:a", "team"]


def test_a_bulk_add_with_one_retag_writes_nothing(written: _Deletes) -> None:
    before = _done(written)
    with pytest.raises(LegalHoldError) as e:
        asyncio.run(
            _bulk_add(
                _entry("docs://a/1", []),
                _entry("docs://a/2", ["source:a"]),
                _entry("docs://free", ["source:b"]),
            )
        )
    assert e.value.extra["held"] == ["docs://a/1"] and e.value.extra["held_count"] == 1
    assert _done(written) == before


def test_an_unread_hold_state_refuses_a_retag_and_writes_nothing(
    held: HoldsWorld, written: _Deletes
) -> None:
    held.unreadable = True
    before = _done(written)
    with pytest.raises(HoldsUnreadableError) as e:
        asyncio.run(_add("docs://a/1", ["team"]))
    assert e.value.message == unreadable_message("retag")
    assert "so nothing was written" in e.value.message
    assert _done(written) == before


# A write that drops docs://a/1's (or docs://a/2's) tag, run while no hold covers it.
DROPS = {
    "add": lambda: _add("docs://a/1", []),
    "bulk_add": lambda: _bulk_add(_entry("docs://a/1", []), _entry("docs://free", ["source:b"])),
    "update_metadata": lambda: _metadata("docs://a/2", tags=[]),
}


@pytest.mark.parametrize("write", list(DROPS))
def test_a_hold_placed_before_the_claim_refuses_under_it(
    held: HoldsWorld, written: _Deletes, monkeypatch: pytest.MonkeyPatch, write: str
) -> None:
    held.rows.clear()  # the check before the claim reads no hold
    take = written.claims.holding_all

    @asynccontextmanager
    async def placed_meanwhile(names: Any, **kw: Any) -> Any:
        held.seed(7, ("source", "a"))
        async with take(names, **kw) as ok:
            yield ok

    monkeypatch.setattr(leases, "holding_all", placed_meanwhile)
    inserts, _, takes = _done(written)
    with pytest.raises(LegalHoldError):
        asyncio.run(DROPS[write]())
    assert written.document_inserts == inserts and len(written.claims.takes) == takes + 1


# A write that keeps every source tag of docs://a/1 (or docs://a/2).
KEEPS = {
    "add": lambda: _add("docs://a/1", ["source:a"]),
    "bulk_add": lambda: _bulk_add(_entry("docs://a/1", ["source:a", "team"])),
    "update_metadata": lambda: _metadata("docs://a/2", title="New"),
}


@pytest.mark.parametrize("write", list(KEEPS))
def test_a_write_that_keeps_its_source_tags_reads_no_hold(
    held: HoldsWorld, written: _Deletes, write: str
) -> None:
    held.unreadable = True  # a read of the holds, before the claim or under it, would refuse
    inserts = written.document_inserts
    asyncio.run(KEEPS[write]())
    assert written.document_inserts == inserts + 1


# ---- a move ----


async def test_a_move_with_one_held_document_moves_nothing(
    held: HoldsWorld, store: dict[str, Any]
) -> None:
    uris = ["doc://1", "doc://2", "doc://3"]
    store["src"] = {u: move_doc("src", u, tags=[]) for u in uris}
    held.doc("doc://2", ns="src")
    held.seed(4, ("document", "doc://2"), ns="src")
    with pytest.raises(LegalHoldError) as e:
        await run_move(uris=uris)
    assert e.value.extra["held"] == ["doc://2"] and e.value.extra["namespace"] == "src"
    assert "moved" not in e.value.extra  # refused before anything moved
    assert store["copied"] == [] and store["deleted"] == []


async def test_unread_holds_refuse_a_move_with_nothing_moved(
    held: HoldsWorld, store: dict[str, Any]
) -> None:
    held.unreadable = True
    with pytest.raises(HoldsUnreadableError) as e:
        await run_move()
    assert e.value.status_code == 503 and e.value.message == unreadable_message("move")
    assert store["copied"] == [] and store["deleted"] == []


@pytest.mark.parametrize("error", [LegalHoldError, HoldsUnreadableError])
async def test_a_hold_placed_before_the_moves_delete_takes_its_copy_back(
    held: HoldsWorld,
    store: dict[str, Any],
    monkeypatch: pytest.MonkeyPatch,
    error: type[Exception],
) -> None:
    async def refused(doc: DocumentRow) -> None:  # the funnel's backstop
        raise error("held")

    monkeypatch.setattr(move, "_delete_source", refused)
    with pytest.raises(error) as e:
        await run_move()
    assert store["copied"] == [MOVED] and store["taken_back"] == [MOVED]
    assert store["deleted"] == [] and e.value.extra["moved"] == []
    if error is HoldsUnreadableError:  # the funnel words a delete; the move answers a move
        assert e.value.message == unreadable_message("move")


# The funnel's refusals of a tombstone, as `documents._refuse_held_in` words them.
FUNNEL = {
    LegalHoldError: lambda uri: LegalHoldError(
        "A namespace admin has preserved this document, so it can't be deleted or moved now.",
        namespace="src",
        source_uri=uri,
        held=[uri],
        held_count=1,
    ),
    HoldsUnreadableError: lambda uri: HoldsUnreadableError(unreadable_message("delete")),
}


@pytest.mark.parametrize("error", list(FUNNEL))
async def test_a_refusal_under_one_documents_claims_says_the_others_moved(
    held: HoldsWorld,
    store: dict[str, Any],
    monkeypatch: pytest.MonkeyPatch,
    error: type[LegalHoldError | HoldsUnreadableError],
) -> None:
    uris = [MOVED, "doc://2", "doc://3"]
    store["src"].update({u: move_doc("src", u, title=f"Plan {u[-1]}") for u in uris[1:]})

    async def refused_one(doc: DocumentRow) -> None:
        if doc.source_uri == "doc://2":
            raise FUNNEL[error](doc.source_uri)
        store["deleted"].append(doc.source_uri)

    monkeypatch.setattr(move, "_delete_source", refused_one)
    with pytest.raises(error) as e:
        await run_move(uris=uris)
    # Only doc://2 stays, its copy taken back; the call's other documents moved.
    assert set(store["deleted"]) == {MOVED, "doc://3"} and store["taken_back"] == ["doc://2"]
    assert e.value.extra["moved"] == [MOVED, "doc://3"]
    said = "'Plan 2' was not moved; the call moved 2 of its 3 documents."
    if error is LegalHoldError:
        assert e.value.message == (
            f"{said} A namespace admin has preserved this document, so it can't be deleted or "
            "moved now."
        )
        assert e.value.extra["held"] == ["doc://2"] and e.value.extra["namespace"] == "src"
    else:
        assert e.value.message == (
            f"Loom couldn't check legal holds, so {said} Try again in a minute."
        )
        assert e.value.extra["source_uri"] == "doc://2"


DELETED_AT = datetime(2026, 12, 4, 10)


@pytest.fixture
def held_there(held: HoldsWorld, store: dict[str, Any]) -> HoldsWorld:
    """A deleted document at the moved one's address in the destination, which carries
    source:a, a source a hold there covers."""
    store["dst"][MOVED] = move_doc("dst", MOVED, tags=["source:a"], superseded_at=DELETED_AT)
    held.doc(MOVED, "a", ns="dst", deleted=True, title="Old plan")
    held.seed(5, ("source", "a"), ns="dst")
    return held


async def test_a_move_over_a_held_deleted_document_that_drops_its_tag_moves_nothing(
    held_there: HoldsWorld, store: dict[str, Any]
) -> None:
    with pytest.raises(LegalHoldError) as e:
        await run_move()
    assert e.value.extra["held"] == [MOVED] and e.value.extra["namespace"] == "dst"
    assert e.value.message == (
        "The deleted document 'Old plan' at this address in dst is on legal hold H-5 "
        "(Matter 2026-14), placed by ana@acme.com on 2026-12-03, so a document moved over it "
        "must keep its source tags while the hold covers it."
    )
    assert store["originals"] == [] and store["copied"] == [] and store["deleted"] == []
    held_there.admin = False
    with pytest.raises(LegalHoldError) as e:
        await run_move()
    assert e.value.message == (
        "A namespace admin has preserved a deleted document at this address in dst, so a "
        "document moved over it must keep its source tags now."
    )
    assert "hold_ids" not in e.value.extra


async def test_a_move_of_several_counts_every_document_it_names(
    held_there: HoldsWorld, store: dict[str, Any]
) -> None:
    uris = [MOVED, "doc://2", "doc://3"]
    store["src"].update({u: move_doc("src", u) for u in uris[1:]})
    with pytest.raises(LegalHoldError) as e:
        await run_move(uris=uris)
    assert e.value.extra["held"] == [MOVED]
    assert e.value.message == (
        "1 of these 3 documents would drop the source tags of a deleted document on legal "
        "hold (H-5) at its address in dst, so nothing was moved."
    )
    assert store["copied"] == []


async def test_an_unread_hold_state_where_the_move_writes_moves_nothing(
    held_there: HoldsWorld, store: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    read = legal_holds.store.active_rows

    async def dst_down(org: str, ns: str) -> list[dict[str, Any]]:
        if ns == "dst":
            raise ConnectionError("clickhouse is down")
        return await read(org, ns)

    monkeypatch.setattr(legal_holds.store, "active_rows", dst_down)
    with pytest.raises(HoldsUnreadableError) as e:
        await run_move()
    assert e.value.message == unreadable_message("move_over") == unreadable_message("move")
    assert store["originals"] == [] and store["copied"] == []


async def test_a_move_that_keeps_the_held_deleted_documents_tag_moves(
    held_there: HoldsWorld, store: dict[str, Any]
) -> None:
    store["src"][MOVED] = move_doc("src", MOVED, tags=["source:a", "team"])
    await run_move()
    assert store["copied"] == [MOVED] and store["deleted"] == [MOVED]


async def test_a_hold_placed_on_the_deleted_document_there_refuses_under_the_claims(
    held_there: HoldsWorld, store: dict[str, Any]
) -> None:
    held_there.rows.clear()  # the call's check reads no hold
    store["on_claim"] = lambda: held_there.seed(5, ("source", "a"), ns="dst")
    with pytest.raises(LegalHoldError) as e:
        await run_move()
    assert e.value.message.startswith("The deleted document 'Old plan' at this address in dst")
    assert store["copied"] == [] and store["deleted"] == []


async def test_a_hold_placed_there_meanwhile_refuses_that_document_alone(
    held_there: HoldsWorld, store: dict[str, Any]
) -> None:
    held_there.rows.clear()  # the call's check reads no hold
    store["on_claim"] = lambda: held_there.seed(5, ("source", "a"), ns="dst")
    store["src"]["doc://2"] = move_doc("src", "doc://2")
    with pytest.raises(LegalHoldError) as e:
        await run_move(uris=[MOVED, "doc://2"])
    assert e.value.message.startswith(
        "'A' was not moved; the call moved 1 of its 2 documents. The deleted document "
        "'Old plan' at this address in dst is on legal hold H-5"
    )
    assert e.value.extra["moved"] == ["doc://2"] and e.value.extra["namespace"] == "dst"
    assert store["deleted"] == ["doc://2"]


# ---- a restore's undo ----


def _undo_refused(monkeypatch: pytest.MonkeyPatch, w: RestoreWorld) -> restore._Call:
    """The caller leaves once the restored row is in, so the restore is taken back; the
    funnel refuses the undo's retired row (a hold placed meanwhile)."""
    call = restore._Call(asyncio.Event())
    insert = restore.documents_repo.insert_one

    async def refused_undo(row: dict[str, Any], **kw: Any) -> None:
        if w.inserted:
            raise LegalHoldError("held")
        await insert(row, **kw)
        call.caller_gone.set()

    monkeypatch.setattr(restore.documents_repo, "insert_one", refused_undo)
    return call


def _restore_with(call: restore._Call) -> Any:
    body = KnowledgeRestoreInput(org="acme", namespace="team", source_uri="doc://a")
    return asyncio.run(restore._restore(body, call))


def test_a_restore_whose_undo_a_hold_refuses_stands(monkeypatch: pytest.MonkeyPatch) -> None:
    w = RestoreWorld(monkeypatch, deleted_doc())
    live = deleted_doc(version=8, superseded_at=None)
    w.reads = [deleted_doc(), deleted_doc(), live]  # the first read, the claim's, the undo's
    out = _restore_with(_undo_refused(monkeypatch, w))
    assert out.restored is True
    (row,) = w.inserted
    assert row["superseded_at"] is None and w.retired_again == []  # its chunks stay live


def test_a_refused_undo_over_a_retired_row_retires_the_chunks(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    w = RestoreWorld(monkeypatch, deleted_doc())  # the undo reads the row retired already
    out = _restore_with(_undo_refused(monkeypatch, w))
    assert (out.restored, out.reason) == (False, "not_restorable")
    assert w.retired_again == [(41, AT)]


def test_a_restore_a_hold_keeps_after_its_commit_did_not_publish_says_it_is_committed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Under the Postgres authority the write-back commits and its publication fails; the
    undo's retired row is refused because the holds can't be read, so the document stays
    restored, and the answer says it is committed, never that it was taken back."""
    w = RestoreWorld(monkeypatch, deleted_doc())
    w.reads = [deleted_doc(), deleted_doc(), deleted_doc(version=8, superseded_at=None)]
    written: list[dict[str, Any]] = []

    async def insert_one(row: dict[str, Any], **_: Any) -> None:
        written.append(row)
        if len(written) == 1:
            raise PublicationPending()
        raise HoldsUnreadableError(unreadable_message("delete"))

    monkeypatch.setattr(restore.documents_repo, "insert_one", insert_one)
    with pytest.raises(PublicationPending) as e:
        _restore_with(restore._Call(asyncio.Event()))
    assert "taken back" not in e.value.message
    restored, undo = written
    assert restored["superseded_at"] is None and undo["superseded_at"] is not None
    assert w.retired_again == []  # its chunks stay live with it
