"""`knowledge.synthesize` reads its documents' marks once: the first window chunk of a
section a demoting mark ranks lower is led by the line that says the section may be
stale, and each cited chunk carries its section's code state."""

from __future__ import annotations

from typing import Any

import pytest

from server.knowledge.app import hit_documents, marks_read, synthesize
from server.knowledge.app.marks_read import ServedDocumentMarks
from server.knowledge.store.documents import PageDocument
from server.memory.domain.corpus_synthesis import CorpusChunk
from tests.unit._served_marks import LATEST, check, mark

ORG, NS = "acme", "docs"
MIRRORED = ("mirror-docs", "doc://auth.md#wiki")  # where a mirrored copy is stored


def _row(uri: str, namespace: str = NS) -> PageDocument:
    return PageDocument(
        namespace=namespace,
        source_uri=uri,
        title="",
        source_link="",
        source_modified_at="",
        actor="human:dana",
        metadata="{}",
        version=1,
        content_sha256="sha",
        tags=[],
        format="",
        source_class="asserted",
        protected_by="",
    )


@pytest.fixture
def marked(monkeypatch: pytest.MonkeyPatch) -> None:
    """`doc://auth.md`'s section `Auth` holds a demoting code mark, and so does the
    mirrored copy stored at `MIRRORED`."""

    async def rows(_org: str, keys: list[tuple[str, str]]) -> list[PageDocument]:
        return [_row(uri, ns) for ns, uri in keys]

    async def marks_for(_org: str, _keys: Any) -> object:
        return object()

    def served(_page: object) -> dict[Any, ServedDocumentMarks]:
        return {
            key: ServedDocumentMarks(key, None, (mark(),), (), {"r1": check()})
            for key in ((NS, "doc://auth.md"), MIRRORED)
        }

    monkeypatch.setattr(hit_documents, "page_rows", rows)
    monkeypatch.setattr(marks_read, "marks_for", marks_for)
    monkeypatch.setattr(marks_read, "served", served)


async def test_a_marked_section_is_flagged_in_window_text_and_cited_chunks(marked: None) -> None:
    chunks = [
        CorpusChunk("doc://auth.md", 0, "Tokens are checked.", ("Auth",)),
        CorpusChunk("doc://auth.md", 1, "By validateToken.", ("Auth",)),
        CorpusChunk("doc://auth.md", 2, "Billing text.", ("Billing",)),
    ]
    out, states = await synthesize._marked(ORG, NS, chunks)
    line = (
        f"[Loom: this section may be stale: the code this section describes changed, {LATEST[:12]}]"
    )
    assert out[0].text == f"{line}\nTokens are checked."
    assert [c.text for c in out[1:]] == ["By validateToken.", "Billing text."]  # once a section
    assert states == {
        ("doc://auth.md", 0): "changed",
        ("doc://auth.md", 1): "changed",
        ("doc://auth.md", 2): "",
    }
    by_key = {(c.source_uri, c.idx): c for c in out}
    cited = synthesize._located(NS, by_key, [("doc://auth.md", 1), ("doc://auth.md", 2)], states)
    assert [c.code_state for c in cited] == ["changed", ""]


async def test_a_mirrored_copys_marks_are_read_where_it_is_stored(marked: None) -> None:
    chunks = [CorpusChunk("doc://copy.md", 0, "Tokens are checked.", ("Auth",), stored_at=MIRRORED)]
    out, states = await synthesize._marked(ORG, NS, chunks)
    assert out[0].text.startswith("[Loom: this section may be stale: ")
    assert states == {("doc://copy.md", 0): "changed"}


async def test_a_failed_marks_read_reads_every_chunk_unknown(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def fails(*_a: Any, **_k: Any) -> Any:
        raise ConnectionError("clickhouse is away")

    monkeypatch.setattr(hit_documents, "page_rows", fails)
    chunks = [CorpusChunk("doc://a.md", 0, "text", ("A",))]
    out, states = await synthesize._marked(ORG, NS, chunks)
    assert out == chunks and states == {("doc://a.md", 0): "unknown"}
