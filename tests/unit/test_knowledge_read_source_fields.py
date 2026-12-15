"""`knowledge.get` and `knowledge.list` answer a document's source link and source
date from what its `metadata` holds, and serve neither value unchecked: a stored link
that `display_link` refuses, or a date `stored_date` refuses, reads as None."""

from __future__ import annotations

import json
from datetime import datetime
from typing import Any

import pytest

from server.core.seal import SEALED
from server.knowledge.api.models_knowledge import KnowledgeListInput
from server.knowledge.app import document_reads, source_listing
from server.knowledge.domain import source_fields
from server.knowledge.domain.sealed_documents import CONTENT_BYTES, seal_document
from server.knowledge.store import documents as documents_repo
from server.knowledge.store import source_documents
from tests.unit.ch_fake import RecordingCH

AT = datetime(2026, 5, 17, 12, 0, 0)
LINK = "https://pages.example.com/page-1?tab=2"
DATE = "2024-05-01T10:00:00+00:00"

# What a document may hold under the two keys, and what a read serves for it.
REFUSED_LINKS = [
    "http://pages.example.com/page-1",
    "javascript:alert(1)",
    "https://reader@pages.example.com/page-1",
    "https://pages.example.com/a b",
    "https:///page-1",
    "",
]
REFUSED_DATES = ["last Tuesday", "2024-05-01T10:00:00", "2100-01-01T00:00:00+00:00", ""]


def _document(metadata: Any) -> documents_repo.DocumentRow:
    stored = metadata if isinstance(metadata, str) else json.dumps(metadata)
    return documents_repo.DocumentRow(
        org="acme",
        namespace="docs",
        source_uri="plan",
        doc_id="d1",
        content="The retention plan.",
        metadata=stored,
        version=1,
        ingested_at=AT,
    )


def _list_row(link: str, date: str) -> documents_repo.DocumentListRow:
    return {
        "namespace": "docs",
        "source_uri": "plan",
        "title": "Plan",
        "description": "",
        "tags": [],
        "ingested_at": AT,
        "superseded_at": None,
        "blob_path": "",
        "blob_size": 0,
        "blob_content_type": "",
        "original_filename": "",
        "content_preview": "",
        "source_link": link,
        "source_modified_at": date,
        "chunk_count": 1,
    }


def _listed(link: str, date: str, fields: list[str] | None = None) -> dict[str, Any]:
    request = document_reads.ListRequest(
        KnowledgeListInput(org="acme", namespace="docs", fields=fields), ("docs",), None
    )
    facts = document_reads.ListFacts()
    [row] = document_reads._list_output([_list_row(link, date)], request, facts).rows
    return dict(row.model_dump(mode="json"))


def test_get_and_list_serve_the_link_and_the_date() -> None:
    """Fails when either read drops a field, or the two reads name different values
    for one document."""
    got = document_reads._get_output(
        _document({"team": "db", "source_link": LINK, "source_modified_at": DATE}), "plan"
    )
    assert (got.source_link, got.source_modified_at) == (LINK, DATE)
    # The metadata is served as before, beside the two fields.
    assert got.metadata == {"team": "db", "source_link": LINK, "source_modified_at": DATE}
    listed = _listed(LINK, DATE)
    assert (listed["source_link"], listed["source_modified_at"]) == (LINK, DATE)

    # A document with neither answers None for both, on both reads.
    bare = document_reads._get_output(_document({}), "plan")
    assert (bare.source_link, bare.source_modified_at) == (None, None)
    listed = _listed("", "")
    assert (listed["source_link"], listed["source_modified_at"]) == (None, None)
    missing = document_reads._get_output(None, "plan")
    assert (missing.source_link, missing.source_modified_at) == (None, None)


@pytest.mark.parametrize("link", REFUSED_LINKS)
def test_a_stored_link_that_is_not_https_is_served_as_null(link: str) -> None:
    """Fails when a link no reader may be shown leaves either read, or takes the date
    beside it down with it."""
    got = document_reads._get_output(
        _document({"source_link": link, "source_modified_at": DATE}), "plan"
    )
    assert (got.source_link, got.source_modified_at) == (None, DATE)
    listed = _listed(link, DATE)
    assert (listed["source_link"], listed["source_modified_at"]) == (None, DATE)


@pytest.mark.parametrize("date", REFUSED_DATES)
def test_a_stored_date_that_is_no_time_is_served_as_null(date: str) -> None:
    """Fails when a text that is not a time with an offset from 1970 up to 2100 is
    served as the document's date."""
    got = document_reads._get_output(
        _document({"source_link": LINK, "source_modified_at": date}), "plan"
    )
    assert (got.source_link, got.source_modified_at) == (LINK, None)
    listed = _listed(LINK, date)
    assert (listed["source_link"], listed["source_modified_at"]) == (LINK, None)


@pytest.mark.parametrize(
    "metadata",
    [
        {"source_link": 7, "source_modified_at": {"at": 1}},
        {"source_link": [LINK], "source_modified_at": None},
        "not json",
        "[1, 2]",
    ],
)
def test_a_metadata_that_holds_no_text_there_serves_neither(metadata: Any) -> None:
    """Fails when a value that is not text, a metadata no parser reads or one that is
    not an object fails the read or is served."""
    got = document_reads._get_output(_document(metadata), "plan")
    assert got.found and (got.source_link, got.source_modified_at) == (None, None)
    stored = metadata if isinstance(metadata, str) else json.dumps(metadata)
    neither = {"source_link": "", "source_modified_at": "", "source_name": "", "repo_path": ""}
    assert source_documents._metadata_fields(stored) == neither
    assert source_documents._metadata_fields("[1, 2]") == neither
    assert source_documents._metadata_fields(None) == neither


def test_list_fields_accepts_the_two_names() -> None:
    """Fails when `fields` refuses either name, when a projected row leaves out a link
    or a date its document has, which a reader cannot name in front of a build without
    them, or when a projected row of a document without one grows a key nobody named."""
    named = _listed(LINK, DATE, ["title", "source_link", "source_modified_at"])
    assert named == {
        "namespace": "docs",
        "source_uri": "plan",
        "title": "Plan",
        "source_link": LINK,
        "source_modified_at": DATE,
    }
    assert _listed(LINK, DATE, ["title"]) == named
    # Without one, a row carries its key only when `fields` names it.
    bare = {"namespace": "docs", "source_uri": "plan", "title": "Plan"}
    assert _listed("", "", ["title"]) == bare
    assert _listed("", DATE, ["title"]) == {**bare, "source_modified_at": DATE}
    assert _listed("", "", ["title", "source_link"]) == {**bare, "source_link": None}


async def test_the_list_statement_reads_the_link_column_and_the_metadata_date() -> None:
    """Fails when the page read stops selecting the `source_link` column or the
    metadata's date, or reads the document's text or its whole metadata for them."""
    page = [{**_list_row(LINK, DATE), "chunk_count": None}]
    ch = RecordingCH().on("FROM loom.documents FINAL", page).on("FROM loom.chunks", [])
    rows = await documents_repo.list_with_chunk_counts("acme", ["docs"], ch=ch)
    assert (rows[0]["source_link"], rows[0]["source_modified_at"]) == (LINK, DATE)
    selected = ch.calls[0].sql.split("FROM loom.documents")[0]
    assert "source_link" in selected
    assert "JSONExtractString(metadata, 'source_modified_at') AS source_modified_at" in selected
    assert ", metadata" not in selected and " content," not in selected


async def test_a_mirrored_copy_lists_its_link_and_date_under_both_authorities(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when a mirrored copy's list row reads its link or date under one storage
    authority and not the other, or the row the page serves drops them."""
    from unittest.mock import AsyncMock

    held = {"source_link": LINK, "source_modified_at": DATE}
    monkeypatch.setattr(source_documents.pg, "enabled", lambda: False)
    ch = RecordingCH().on("FROM loom.documents FINAL", [{"title": "Plan", **held}])
    ch.install(monkeypatch, "server.knowledge.store.source_documents")
    from_ch = await source_documents.list_projection("acme", "acl-1", "gdrive:file#1", 3, 1)
    assert from_ch is not None and {k: from_ch[k] for k in held} == held
    selected = ch.calls[-1].sql.split(" FROM ")[0]
    assert "source_link" in selected
    assert "JSONExtractString(metadata, 'source_modified_at') AS source_modified_at" in selected

    monkeypatch.setattr(source_documents.pg, "enabled", lambda: True)
    stored = {"title": "Plan", "description": "", "metadata": json.dumps({"team": "db", **held})}
    key = bytes(32)
    # The statement reads the plain fields and the preview sealed apart, not the text.
    listed = {
        k: v for k, v in seal_document(stored, key).items() if k not in (SEALED, CONTENT_BYTES)
    }
    fetch = AsyncMock(return_value={"row": listed, "content_key": key})
    monkeypatch.setattr(source_documents.pg, "fetchrow", fetch)
    from_pg = await source_documents.list_projection("acme", "acl-1", "gdrive:file#1", 3, 1)
    assert from_pg == {
        "title": "Plan",
        "description": "",
        "content_preview": "",
        **held,
        "source_name": "",
        "repo_path": "",
    }
    assert "'metadata', h.row -> 'metadata'" in fetch.await_args.args[0]

    class _Item:
        namespace = "docs"
        candidate = {"namespace": "acl-1", "source_uri": "gdrive:file#1"}
        document = {"dated_at": AT, "version": 3, "content_sha256": "c" * 64}

    monkeypatch.setattr(source_listing, "_family", lambda item: ("docs", "gdrive:file"))
    public = source_listing._public(
        {**from_pg, "tags": [], "ingested_at": AT, "chunk_count": 2},
        _Item(),  # type: ignore[arg-type]
    )
    assert (public["source_link"], public["source_modified_at"]) == (LINK, DATE)


def test_served_reads_text_only() -> None:
    """Fails when `served` passes a value that is not text to a check that reads text."""
    assert source_fields.served(LINK, DATE) == (LINK, DATE)
    assert source_fields.served(None, None) == (None, None)
    assert source_fields.served(7, ["2024"]) == (None, None)
    # A stored time with an offset is served in UTC.
    assert source_fields.served("", "2024-05-01T12:00:00+02:00") == (None, DATE)
