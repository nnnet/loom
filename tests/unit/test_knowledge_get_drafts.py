"""knowledge.get and the document's drafts: a failed drafts read leaves the drafts out of
the answer with a degradation note, and never fails the read of the document; a writer
who names a draft by id reads what publishing it does (`review`)."""

from __future__ import annotations

from dataclasses import replace
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock

import pytest

from server.knowledge.api.models_knowledge import KnowledgeGetInput
from server.knowledge.app import document_reads, drafts, source_access
from server.knowledge.app.links_read import PageLinks
from server.knowledge.domain import sections
from server.knowledge.domain.drafts import OpenRow
from server.knowledge.store import documents
from server.observability import degradations
from tests.unit.test_document_drafts import _row

URI = "runbooks/deploy.md"


async def test_a_failed_drafts_read_leaves_the_drafts_out(monkeypatch: pytest.MonkeyPatch) -> None:
    row = documents.DocumentRow(
        org="acme",
        namespace="team",
        source_uri=URI,
        doc_id="22222222-2222-4222-8222-222222222222",
        content="# Deploy\n",
        title="Deploy",
        version=10,
        revision=3,
        content_sha256="a" * 64,
        ingested_at=datetime(2025, 1, 1, tzinfo=UTC),
        change_note="adds the wait",
    )
    monkeypatch.setattr(source_access, "prepare", AsyncMock(return_value=SimpleNamespace()))
    monkeypatch.setattr(documents, "get_one", AsyncMock(return_value=row))
    monkeypatch.setattr(drafts, "get_reads", AsyncMock(side_effect=ConnectionError("cut off")))
    degradations.begin()
    out = await document_reads.handle_knowledge_get(
        KnowledgeGetInput(org="acme", namespace="team", source_uri=URI, draft="mine")
    )
    assert (out.found, out.revision, out.content, out.change_note) == (
        True,
        3,
        "# Deploy\n",
        "adds the wait",
    )
    assert (out.your_draft, out.draft, out.drafts) == (None, None, None)
    assert "knowledge.get: drafts_unread (ConnectionError)" in degradations.current()


def _head(**over: object) -> documents.DocumentRow:
    fields: dict[str, object] = {
        "org": "acme",
        "namespace": "team",
        "source_uri": URI,
        "doc_id": "22222222-2222-4222-8222-222222222222",
        "content": "# Deploy\n",
        "title": "Deploy",
        "version": 10,
        "revision": 3,
        "content_sha256": "a" * 64,
        "ingested_at": datetime(2025, 1, 1, tzinfo=UTC),
        "actor": "human:dana",
    }
    return documents.DocumentRow(**(fields | over))  # type: ignore[arg-type]


class _Review:
    """The document's open marks, its sections, its effective-open drafts and its edges
    (none), as the review reads them; `reads` counts the reads, `opened` the drafts
    reads."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        from tests.unit.test_marks_read import _mark

        text = "# Deploy\n## Wait\n\nw\n## Rollback\n\nr\n## Owners\n\no\n"
        self.sections = sections.keyed(URI, text, [])
        _, wait, rollback, owners = (s.key for s in self.sections)
        self.cleared = _mark(wait, ("Deploy", "Wait"), mark_id="m1")
        self.later = _mark(rollback, ("Deploy", "Rollback"), mark_id="m2")
        self.kept = _mark(owners, ("Deploy", "Owners"), mark_id="m3")
        self.reads = self.opened = 0
        monkeypatch.setattr(drafts.document_marks, "open_of_documents", self._marks)
        monkeypatch.setattr(drafts.store, "open_rows", self._open)
        monkeypatch.setattr(drafts.document_parses, "sections_of_many", self._sections)
        monkeypatch.setattr(drafts.links_read, "page_links", self._links)

    async def _links(self, org: str, docs: object, **_: object) -> PageLinks:
        self.reads += 1
        return PageLinks({})

    async def _marks(self, org: str, docs: object) -> dict[tuple[str, str], list[object]]:
        self.reads += 1
        return {("team", URI): [self.cleared, self.later, self.kept]}

    async def _sections(self, org: str, docs: object) -> dict[tuple[str, str], Any]:
        self.reads += 1
        return {("team", URI): sections.to_record(self.sections)}

    async def _open(self, org: str, namespaces: object, **_: object) -> list[OpenRow]:
        self.reads += 1
        self.opened += 1
        clears = tuple((self.cleared.mark_id, p["key"]) for p in self.cleared.parts)
        return [_open_row(1), replace(_open_row(2), clears=clears)]


def _open_row(n: int) -> OpenRow:
    return OpenRow(
        namespace="team",
        source_uri=URI,
        draft_id=f"00000000-0000-4000-8000-00000000000{n}",
        actor="process:ci-bot",
        session_id="s1",
        base_revision=3,
        change_note=f"note {n}",
        created_at=datetime(2025, 1, 2),
        bytes=12,
        live_bytes=9,
        clears=(),
        keeps_open=(),
    )


async def test_a_writer_reviewing_a_draft_reads_what_publishing_it_does(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when the review does not list the marks the draft's dry run clears whole,
    and apart those it does not address (opened after it), names a mark it leaves open
    as either, names a section otherwise than the document's marks do (a nested one by
    its title alone), misses the other open drafts publishing outdates, or the live
    revision's author, or reads or serves any of that for a draft that can no longer be
    published."""
    review = _Review(monkeypatch)
    row = _row(
        namespace="team",
        source_uri=URI,
        draft_id="00000000-0000-4000-8000-000000000001",
        clears=tuple((review.cleared.mark_id, p["key"]) for p in review.cleared.parts),
        keeps_open=("m3",),
    )
    out = await drafts.reviewed("acme", row, _head(), synced_from="")
    assert [(m.mark_id, m.section) for m in out.clears_marks] == [("m1", "Wait")]
    assert [(m.mark_id, m.section) for m in out.after_draft_marks] == [("m2", "Rollback")]
    assert [(d.draft_id, d.clears_marks) for d in out.outdates] == [
        ("00000000-0000-4000-8000-000000000002", ["Wait"])
    ]
    assert (out.live_revision, out.published_author, out.published_author_kind) == (
        3,
        "human:dana",
        "person",
    )
    # An outdated draft can no longer be published: what publishing does is neither read
    # nor served.
    reads = review.reads
    stale = await drafts.reviewed("acme", row, _head(revision=4), synced_from="")
    assert (stale.clears_marks, stale.after_draft_marks, stale.outdates) == ([], [], [])
    assert (stale.live_revision, review.reads) == (4, reads)


async def test_a_links_only_drafts_review_reads_no_other_drafts(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when the review of a draft of the live text that carries links, whose publish
    writes no revision and so outdates no other draft, reads the document's open drafts."""
    review = _Review(monkeypatch)
    monkeypatch.setattr(drafts.links_read, "named_sources", AsyncMock(return_value=[]))
    row = _row(
        namespace="team",
        source_uri=URI,
        title="Deploy",
        content="# Deploy\n",
        derived_from='[{"namespace": null, "revision": 1, "source_uri": "s.md"}]',
    )
    out = await drafts.reviewed("acme", row, _head(source_class="direct"), synced_from="")
    assert (out.writes_revision, out.outdates, review.opened) == (False, [], 0)


@pytest.mark.parametrize(("writer", "reviewed"), [(True, True), (False, False)])
async def test_only_a_writer_naming_the_draft_gets_its_review(
    monkeypatch: pytest.MonkeyPatch, writer: bool, reviewed: bool
) -> None:
    """Fails when a draft read by its author who does not write the namespace, or by
    `draft: "mine"`, carries the review a writer naming it by id gets."""
    _Review(monkeypatch)
    row = _row(
        namespace="team",
        source_uri=URI,
        draft_id="00000000-0000-4000-8000-000000000001",
        actor="process:ci-bot",
    )
    reads = drafts.GetReads("process:ci-bot", writer, [row], row, [], datetime(2025, 1, 3))
    served = await reads.served("acme", _head())
    assert served.draft is not None
    assert (served.draft.review is not None) == reviewed
    # `draft: "mine"`: the author's open draft read with its text beside the drafts.
    mine = drafts.GetReads("process:ci-bot", True, [row], None, [row], datetime(2025, 1, 3))
    served = await mine.served("acme", _head())
    assert served.draft is not None and served.draft.review is None
