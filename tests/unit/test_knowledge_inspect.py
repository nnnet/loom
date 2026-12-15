"""knowledge.inspect — a namespace's documents, their chunks and what was extracted.

Each section is read through its store function (stubbed here; the statements run on
clickhouse-local in test_knowledge_inspect_sql.py): the totals fold the format and scheme
groups; the findings say which documents search cannot serve and carry the findings
contract; the listed documents carry their chunks, retired versions and decisions; the job
totals fold the states and carry the server's settings; each ingest state (a backlog, an
extractor unavailable, missing access, rejected content, a job failed on the server's side,
an extraction that lost structure) is its own finding with its kind and the job id of each
sample; a listed document carries its extraction's coverage and its jobs (the newest, and
the open one a caller passes to knowledge.ingest_status); the audit is called in process
and cited by code. A failed section is named in `skipped` with its fields null or empty, a
store outage fails the call, and a narrowed scope runs no audit and reads decisions inside
the scope.
"""

from __future__ import annotations

import asyncio
import re
import uuid
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any

import pydantic
import pytest

from server.core.errors import BackendUnavailableError, ValidationError
from server.identity.api.models_findings import ReportCoverage
from server.identity.api.models_namespace_catalog import (
    NamespaceAuditFinding,
    NamespaceAuditOutput,
    NamespaceAuditSummary,
)
from server.identity.domain.read_scope import WHOLE_NAMESPACE, ReadFilters, honours_read_scope
from server.knowledge.api.models_anchors import CheckStateOut
from server.knowledge.api.models_inspect import (
    AnchorTotals,
    CheckTextResult,
    ConfirmShares,
    DocumentFinding,
    FindingSection,
    KnowledgeInspectInput,
    RepoAnchorTotals,
    RepoPrecision,
)
from server.knowledge.app import anchor_views, document_rules
from server.knowledge.app import inspect as ki
from server.knowledge.app.document_checks import DocumentChecks, TextChecks
from server.knowledge.app.inspect_living import document_living
from server.knowledge.app.marks_read import DocumentMarks, PageMarks
from server.knowledge.domain import check_rules
from server.knowledge.domain.check_rules import CODES
from server.knowledge.domain.document_review import NO_RULES
from server.knowledge.store import inspect as store
from server.knowledge.store.documents import DocumentRow
from server.operations.registry import OPERATIONS_BY_NAME
from tests.unit import clickhouse_local
from tests.unit.ch_fake import RecordingCH
from tests.unit.test_marks_read import _check, _mark, _read

T0, T1 = datetime(2026, 1, 1), datetime(2026, 1, 2)

# The ingestion stamps of docs/b.md, as nanoseconds: the live one and the one before it.
V_LIVE = 1_767_312_000_000_000_000
V_FIRST = 1_767_225_600_000_000_000
INGESTIONS = [
    {"source_uri": "docs/b.md", "doc_version": V_LIVE, "revision": 3, "passages": 4},
    {"source_uri": "docs/b.md", "doc_version": V_FIRST, "revision": 0, "passages": 2},
]
RETIREMENTS = {("docs/b.md", V_FIRST): T1}
MODEL = "embed-a"
# What the stubbed check_texts did not check.
TEXTS_CUT = "document_link_broken: links past the bound were not checked"


def _group(fmt: str, scheme: str, live: int, deleted: int, newest: datetime, **kw: int):
    return {
        "doc_format": fmt,
        "source_scheme": scheme,
        "live": live,
        "deleted": deleted,
        "newest": newest,
        "earlier_revisions": kw.get("earlier", 0),
        "unnumbered": kw.get("unnumbered", 0),
    }


GROUPS = [
    _group("application/pdf", "https", 2, 1, T0, earlier=3),
    _group(".md", "(none)", 3, 0, T1, earlier=1, unnumbered=1),
    _group("pdf", "(none)", 1, 0, T0, earlier=2),
    # Only deleted documents: its zero `newest` is not the newest live ingest.
    _group(".txt", "s3", 0, 2, datetime(1970, 1, 1)),
]


def _health(**hits: tuple[list[str], list[str]]) -> dict[str, Any]:
    """Per check, (matching URIs, the ones knowledge.ingest published)."""
    out: dict[str, Any] = {"live_docs": 6}
    for name in ("without_chunks", "unembedded", "other_model", "mixed_versions"):
        uris, ingested = hits.get(name, ([], []))
        out |= {
            name: len(uris),
            f"{name}_uris": uris,
            f"{name}_ingested": len(ingested),
            f"{name}_ingested_uris": ingested,
        }
    return out


HEALTH = _health(
    without_chunks=(["docs/empty.md"], []),
    other_model=(["a", "b", "c"], ["b", "c"]),
    mixed_versions=(["docs/b.md"], []),
)
_NO_COVERAGE = {
    "has_coverage": 0,
    "cov_unit": "",
    "cov_total": 0,
    "cov_extracted": 0,
    "cov_failed": 0,
    "cov_lost": [],
}
NEWEST = [
    {
        "source_uri": "docs/b.md",
        "title": "B",
        "version": 9,
        "revision": 3,
        "ingestion_id": "",
        "ingested_at": T1,
        "doc_format": ".md",
        "source_scheme": "(none)",
        **_NO_COVERAGE,
    },
    {
        "source_uri": "docs/b.md#v2",
        "title": "B2",
        "version": 4,
        "revision": 1,
        "ingestion_id": "job-1",
        "ingested_at": T0,
        "doc_format": "pdf",
        "source_scheme": "(none)",
        "has_coverage": 1,
        "cov_unit": "statements",
        "cov_total": 9,
        "cov_extracted": 8,
        "cov_failed": 1,
        "cov_lost": ["sql_structure"],
    },
]


def _job_fields(prefix: str, **over: Any) -> dict[str, Any]:
    job = {
        "ingestion_id": "",
        "state": "",
        "stage": "",
        "attempts": 0,
        "error_code": "",
        "failure_class": "",
        "queued_at": datetime(1970, 1, 1),
        "updated_at": datetime(1970, 1, 1),
        "next_attempt_at": datetime(1970, 1, 1),
        "stalled": 0,
    } | over
    return {f"{prefix}{k}": v for k, v in job.items()}


def _source(
    uri: str,
    jobs: int,
    latest: dict[str, Any],
    open_: dict[str, Any] | None = None,
    replaced: int = 0,
):
    """A source_jobs row: its newest job, and its oldest open one when `open_` is given."""
    return {
        "source_uri": uri,
        "jobs": jobs,
        "open_jobs": 1 if open_ else 0,
        "has_document": 0,
        "replaced": replaced,
        **_job_fields("latest_", **latest),
        **_job_fields("open_", **(open_ or {})),
    }


# docs/b.md#v2: published by job-1; job-2 stalled at embed past its lease, job-3 queued
# behind it.
SOURCE_JOBS = [
    _source(
        "docs/b.md#v2",
        3,
        {
            "ingestion_id": "job-3",
            "state": "pending",
            "queued_at": T1,
            "updated_at": T1,
            "next_attempt_at": T1,
        },
        {
            "ingestion_id": "job-2",
            "state": "processing",
            "stage": "embed",
            "attempts": 1,
            "queued_at": T0,
            "updated_at": T0,
            "stalled": 1,
        },
    )
]
WITHOUT_DOCUMENT = [
    _source(
        "files/bad.sql",
        1,
        {
            "ingestion_id": "job-9",
            "state": "failed",
            "error_code": "encoding",
            "failure_class": "bad_content",
            "queued_at": T0,
            "updated_at": T1,
            "attempts": 1,
        },
    )
]


def _ingest_health(**hits: list[tuple[str, str]]) -> dict[str, Any]:
    out: dict[str, Any] = {
        "sources": 8,
        "without_document": 3,
        "replaced": 2,
        "pending": 2,
        "processing": 1,
        "stalled": 1,
        "ready": 4,
        "partial": 1,
        "failed": 3,
        "cancelled": 0,
        "open_jobs": 3,
        "oldest_open_queued_at": T0,
    }
    for code in store.INGEST_CHECKS:
        samples = hits.get(code, [])
        out |= {
            code: len(samples),
            f"{code}_samples": samples,
            f"{code}_without_document": sum(1 for u, _ in samples if u.startswith("new/")),
        }
    return out


INGEST_HEALTH = _ingest_health(
    ingest_backlog=[("docs/b.md#v2", "job-2"), ("new/q.md", "job-5")],
    extractor_unavailable=[("new/x.pdf", "job-6")],
    ingest_missing_access=[("docs/c.md", "job-7")],
    ingest_content_rejected=[("files/bad.sql", "job-9"), ("new/y.sql", "job-8")],
    ingest_failed_on_server=[("new/z.md", "job-10")],
)
EXTRACTION = {
    "documents": 4,
    "incomplete": 2,
    "incomplete_uris": ["docs/b.md#v2", "files/c.toml"],
    "lost_names": ["sql_structure", "exact_keys"],
    "lost_counts": [2, 1],
}
CHUNKS = [
    {
        "source_uri": "docs/b.md",
        "live": 5,
        "searchable": 4,
        "unembedded": 1,
        "other_model": 0,
        "versions": 2,
        "min_chars": 10,
        "median_chars": 400,
        "max_chars": 900,
        "models": [MODEL],
    }
]


def _stage_row(uri: str, proposed: int, total: int, confirmed: int, changed: int, known: int):
    return {
        "source_uri": uri,
        "proposed": proposed,
        "total": total,
        "confirmed": confirmed,
        "source_changed": changed,
        "outcome_known": known,
    }


# The namespace's postings as the store reads them: every rankable chunk has its
# postings, and a check found them complete.
POSTINGS = [
    {
        "namespace": "ns",
        "state": "complete",
        "chunk_rows": 9,
        "rankable_chunks": 9,
        "checked_at": T1,
        "filled_by_last_check": 0,
        "orphans_found_by_last_check": 0,
        "reset_requested_at": None,
    }
]

# docs/b.md: three decided rows and one proposed (pinned) row; two decided rows cite
# documents that are not listed.
DECISIONS = [
    _stage_row("docs/b.md", 0, 3, 1, 1, 0),
    _stage_row("docs/b.md", 1, 1, 1, 0, 0),
    _stage_row("", 0, 2, 2, 0, 1),
]


def _audit(**over: Any) -> NamespaceAuditOutput:
    def finding(code: str, count: int) -> NamespaceAuditFinding:
        return NamespaceAuditFinding(
            code=code,
            severity="warning" if count else "info",
            count=count,
            share=0.1 if count else 0.0,
            detail=f"{code} detail",
            remedy="knowledge.upsert",
            kind="usage_heuristic",
            rule_version=1,
            source_op="namespace.audit",
            sample_limit=0,
            samples_complete=not count,
        )

    fields: dict[str, Any] = {
        "org": "o",
        "namespace": "ns",
        "computed_at": T1,
        "window_seconds": 1,
        "summary": NamespaceAuditSummary(),
        "findings": [finding("oversized_values", 4), finding("episodic_blobs", 0)],
        "coverage": ReportCoverage(rules_run=["oversized_values"], complete=True),
        "healthy": True,
        "criticals": 0,
        "warnings": 1,
        "infos": 1,
    }
    return NamespaceAuditOutput(**{**fields, **over})


HIDDEN_HEALTH = {
    "checkable": 4,
    "holding": 2,
    "not_checked": 2,
    "not_checked_no_original": 1,
    "new_since_review": 1,
    "not_checked_uris": ["docs/a.docx", "docs/b.pdf"],
    "no_original_uris": ["docs/b.pdf"],
}
HIDDEN_BY_REASON = [
    {"reason": "low_contrast", "documents": 2, "samples": ["docs/c.docx", "docs/d.html"]},
    {"reason": "hidden_slide", "documents": 1, "samples": ["docs/e.pptx"]},
]


class Stubs:
    """Every read the handler makes, each replaceable, with the calls recorded."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self.calls: dict[str, list[tuple[Any, ...]]] = {}
        self.answers: dict[str, Any] = {
            "document_groups": GROUPS,
            "retired_versions": 7,
            "chunk_models": [
                {"model": MODEL, "live": 10, "embedded": 9},
                {"model": "embed-old", "live": 4, "embedded": 4},
            ],
            "chunk_health": HEALTH,
            "newest_documents": NEWEST,
            "document_chunks": CHUNKS,
            "document_retired_versions": {"docs/b.md": 2},
            # docs/b.md#v3 extends a listed document and is not listed itself.
            "longer_document_uris": ["docs/b.md#v2", "docs/b.md#v3"],
            "ingestion_health": INGEST_HEALTH,
            "sources_without_document": WITHOUT_DOCUMENT,
            "source_jobs": SOURCE_JOBS,
            "extraction_health": EXTRACTION,
            "hidden_text_health": HIDDEN_HEALTH,
            "hidden_text_by_reason": HIDDEN_BY_REASON,
        }
        for name in self.answers:
            monkeypatch.setattr(store, name, self._stub(name))
        # The reads behind a listed document's revisions: its ingestions, their
        # retirements, and their change notes (the live row's, the published drafts').
        self.answers |= {"document_ingestions": INGESTIONS, "retirements": RETIREMENTS}
        for name in ("document_ingestions", "retirements"):
            monkeypatch.setattr(ki.past_store, name, self._stub(name))
        # The reads behind a listed document's links: it names none and none names it.
        self.answers |= {
            "page_links": ki.links_read.PageLinks({}),
            "serve": ki.links_read.NO_LINKS,
        }
        for name in ("page_links", "serve"):
            monkeypatch.setattr(ki.links_read, name, self._stub(name))
        self.answers["head_notes"] = {("docs/b.md", 3): ("Says the new limit", "human:dana")}
        monkeypatch.setattr(store, "head_notes", self._stub("head_notes"))
        self.answers["published_notes"] = {("docs/b.md", 0): ("never numbered", "human:bo")}
        monkeypatch.setattr(ki.document_drafts, "published_notes", self._stub("published_notes"))

        async def derived_into(org: str, docs: Any) -> Any:
            return {k: ([], False) for k in docs}

        monkeypatch.setattr(ki.links_read, "derived_into", derived_into)
        # The read behind the postings section.
        self.answers["postings"] = POSTINGS
        monkeypatch.setattr(ki.chunk_terms_store, "postings", self._stub("postings"))
        self.decisions: Any = DECISIONS
        self.audit: Any = _audit()
        self.scope = WHOLE_NAMESPACE
        self.model: Any = MODEL

        async def decisions(org: str, ns: str, uris: list[str]) -> Any:
            self.calls.setdefault("decisions", []).append((org, ns, uris))
            return self._answer(self.decisions)

        async def audit(inp: Any) -> Any:
            self.calls.setdefault("audit", []).append((inp,))
            return self._answer(self.audit)

        async def model() -> str:
            return self._answer(self.model)

        async def marks_for(
            org: str,
            keys: list[Any],
            *,
            tracking: bool = True,
            history: bool = False,
            replaced_by: bool = False,
        ) -> PageMarks:
            call = (org, keys, tracking, history, replaced_by)
            self.calls.setdefault("marks_for", []).append(call)
            return PageMarks(org, {k: DocumentMarks(k, None, (), ()) for k in keys}, {}, {}, {})

        monkeypatch.setattr(ki, "document_decision_tally", decisions)
        monkeypatch.setattr(ki, "handle_namespace_audit", audit)
        monkeypatch.setattr(ki.marks_read, "marks_for", marks_for)
        # The living sections read stores of their own (test_inspect_living_totals.py).
        monkeypatch.setattr(ki.document_parses, "repos_of_namespaces", self._living([]))
        monkeypatch.setattr(ki.inspect_living, "anchor_totals", self._living(AnchorTotals()))
        monkeypatch.setattr(ki.inspect_living, "repositories", self._living([]))
        monkeypatch.setattr(ki.inspect_living, "document_living", self._living(None))
        monkeypatch.setattr(ki, "request_scope", lambda: self.scope)
        monkeypatch.setattr(ki, "_embedder_model", model)
        # The document check reads stores of its own (test_document_checks.py); by default
        # every code asked runs and finds nothing.
        self.checks: Any = None

        async def run_checks(org: str, ns: str, **kw: Any) -> Any:
            self.calls.setdefault("run_checks", []).append((org, ns, kw))
            if self.checks is not None:
                return self._answer(self.checks)
            return DocumentChecks(rules_run=[c for c in CODES if c in kw["codes"]])

        monkeypatch.setattr(ki.document_checks, "run_checks", run_checks)

        async def check_texts(org: str, texts: Any) -> Any:
            self.calls.setdefault("check_texts", []).append((org, texts))
            results = [
                CheckTextResult(repo=t.repo, repo_path=t.repo_path, known=False) for t in texts
            ]
            return TextChecks(results, [TEXTS_CUT])

        monkeypatch.setattr(ki.document_checks, "check_texts", check_texts)

    @staticmethod
    def _living(value: Any) -> Any:
        async def read(*_args: Any) -> Any:
            return value

        return read

    @staticmethod
    def _answer(value: Any) -> Any:
        if isinstance(value, Exception):
            raise value
        return value

    def _stub(self, name: str) -> Any:
        async def read(*args: Any, **kw: Any) -> Any:
            self.calls.setdefault(name, []).append((*args, kw))
            return self._answer(self.answers[name])

        return read


@pytest.fixture
def stubs(monkeypatch: pytest.MonkeyPatch) -> Stubs:
    return Stubs(monkeypatch)


def _inp(**kw: Any) -> KnowledgeInspectInput:
    return KnowledgeInspectInput(**{"org": "o", "namespace": "ns", **kw})


def test_the_op_is_a_read_only_viewer_op_a_narrowed_token_may_call() -> None:
    op = OPERATIONS_BY_NAME["knowledge.inspect"]
    assert op.read_only and op.maturity == "experimental" and not op.audit
    assert honours_read_scope("knowledge.inspect")


@pytest.mark.asyncio
async def test_a_listed_document_carries_its_ingestions_newest_first(stubs: Stubs) -> None:
    """Fails when a retired ingestion reads as live, when a document with no stored
    ingestion reads as unknown, or when a failed read lists none instead of null."""
    out = await ki.handle_knowledge_inspect(_inp())
    b, v2 = out.listed
    assert [r.model_dump() for r in b.revisions or []] == [
        {
            "doc_version": V_LIVE,
            "revision": 3,
            "recorded_at": datetime(2026, 1, 2, tzinfo=UTC),
            "retired_at": None,
            "passages": 4,
            # The live revision's, from its row.
            "change_note": "Says the new limit",
            "published_by": "human:dana",
        },
        {
            "doc_version": V_FIRST,
            "revision": 0,
            "recorded_at": datetime(2026, 1, 1, tzinfo=UTC),
            "retired_at": T1.replace(tzinfo=UTC),
            "passages": 2,
            # An earlier one's, from the draft published as it.
            "change_note": "never numbered",
            "published_by": "human:bo",
        },
    ]
    assert v2.revisions == [] and b.deleted_at is None
    assert stubs.calls["document_ingestions"] == [("o", "ns", ["docs/b.md", "docs/b.md#v2"], {})]
    assert not [line for line in out.skipped if line.startswith("revisions")]
    # More than the bound: the newest are listed and the report says how many were cut.
    many = [{**INGESTIONS[0], "doc_version": V_LIVE - n} for n in range(51)]
    stubs.answers["document_ingestions"] = many
    out = await ki.handle_knowledge_inspect(_inp())
    assert len(out.listed[0].revisions or []) == 50
    assert "revisions: cut at 50 for 1 documents" in out.skipped
    stubs.answers["document_ingestions"] = RuntimeError("down")
    out = await ki.handle_knowledge_inspect(_inp())
    assert [d.revisions for d in out.listed] == [None, None]
    assert "revisions: RuntimeError" in out.skipped


@pytest.mark.asyncio
async def test_a_report_of_one_document_reads_no_other_section(
    stubs: Stubs, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a report of one document reads the namespace's totals, lists another
    document, or shows a deleted document as live."""
    row = {**NEWEST[0], "superseded_at": T1}

    async def one_document(org: str, ns: str, uri: str) -> list[dict[str, Any]]:
        stubs.calls.setdefault("one_document", []).append((org, ns, uri))
        return [row] if uri == "docs/b.md" else []

    monkeypatch.setattr(store, "one_document", one_document)
    out = await ki.handle_knowledge_inspect(_inp(source_uri="docs/b.md"))
    (doc,) = out.listed
    assert (doc.source_uri, doc.deleted_at) == ("docs/b.md", T1.replace(tzinfo=UTC))
    assert [r.doc_version for r in doc.revisions or []] == [V_LIVE, V_FIRST]
    # its revisions with their change notes, its marks and its links: the edges it
    # declares and the pages built from it; and the document check over it
    assert set(stubs.calls) == {
        "one_document",
        "document_ingestions",
        "retirements",
        "marks_for",
        "page_links",
        "serve",
        "run_checks",
        "head_notes",
        "published_notes",
    }
    # a history names no tracking section, so none is read; its `replaced` closes name
    # their replacers
    assert stubs.calls["marks_for"] == [("o", [("ns", "docs/b.md")], False, True, True)]
    # The document check runs over the one document alone; the chunk checks do not run.
    assert [(kw["source_uri"], kw["codes"]) for *_, kw in stubs.calls["run_checks"]] == [
        ("docs/b.md", CODES)
    ]
    assert out.coverage.rules_run == list(CODES)
    assert out.skipped and all(line.endswith(": not read for one document") for line in out.skipped)
    assert doc.stale_history == []
    none = await ki.handle_knowledge_inspect(_inp(source_uri="docs/none.md"))
    assert none.listed == []


@pytest.mark.asyncio
async def test_a_report_of_one_document_reads_its_marks_beside_its_history(
    stubs: Stubs, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when the document's anchors and marks wait for its mark history: each read
    here waits for the other to start, so reads made one after the other time out."""
    started = {"history": asyncio.Event(), "living": asyncio.Event()}

    async def meet(own: str, other: str) -> None:
        started[own].set()
        await asyncio.wait_for(started[other].wait(), 1)

    page = ki.marks_read.marks_for

    async def marks_for(*args: Any, **kw: Any) -> PageMarks:
        await meet("history", "living")
        return await page(*args, **kw)

    async def document_living(*_args: Any) -> None:
        await meet("living", "history")

    async def one_document(*_args: Any) -> list[dict[str, Any]]:
        return [{**NEWEST[0], "superseded_at": None}]

    monkeypatch.setattr(ki.marks_read, "marks_for", marks_for)
    monkeypatch.setattr(ki.inspect_living, "document_living", document_living)
    monkeypatch.setattr(store, "one_document", one_document)
    out = await ki.handle_knowledge_inspect(_inp(source_uri="docs/b.md"))
    assert [d.source_uri for d in out.listed] == ["docs/b.md"]
    assert all(line.endswith(": not read for one document") for line in out.skipped)


@pytest.mark.asyncio
async def test_an_agents_report_of_a_protected_document_words_its_marks_as_its_history(
    stubs: Stubs, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when the open marks of a protected document tell an agent to fix it with
    knowledge.upsert, which refuses it, while the same marks in its history say it is
    protected: both are worded for the verdict the agent's write would get, from one read
    of the namespace's review rules."""
    ns, uri, by = "ns", "docs/b.md", "human:ada"
    rules_read: list[Any] = []

    async def rules_for_reader(org: str, namespaces: Any, **_: Any) -> dict[str, Any]:
        rules_read.append(list(namespaces))
        return dict.fromkeys(namespaces, NO_RULES)

    async def marks_for(org: str, keys: list[Any], **_: Any) -> PageMarks:
        docs = {k: DocumentMarks(k, None, (_read(_mark()),), ()) for k in keys}
        return PageMarks(org, docs, {"widgets": True}, {"r1": _check()}, {"r1": "widgets"})

    async def owner_rows_at(org: str, keys: Any) -> list[dict[str, Any]]:
        return [
            {
                "namespace": ns,
                "source_uri": uri,
                "superseded_at": None,
                "tags": [],
                "protected_by": by,
            }
        ]

    async def get_one(*_args: Any, **_kw: Any) -> DocumentRow:
        return DocumentRow(
            org="o",
            namespace=ns,
            source_uri=uri,
            doc_id="d",
            content="x",
            version=9,
            ingested_at=T1,
            protected_by=by,
        )

    async def anchors(*_args: Any) -> dict[str, Any]:
        return {}

    async def one_document(*_args: Any) -> list[dict[str, Any]]:
        return [{**NEWEST[0], "superseded_at": None}]

    monkeypatch.setattr(ki.inspect_living, "document_living", document_living)
    monkeypatch.setattr(ki.marks_read, "marks_for", marks_for)
    monkeypatch.setattr(ki.documents_repo, "owner_rows_at", owner_rows_at)
    monkeypatch.setattr(ki.documents_repo, "get_one", get_one)
    monkeypatch.setattr(anchor_views, "documents_served", anchors)
    monkeypatch.setattr(store, "one_document", one_document)
    monkeypatch.setattr(document_rules, "review_actor", lambda: "process:ci-bot")
    monkeypatch.setattr(document_rules, "rules_for_reader", rules_for_reader)
    out = await ki.handle_knowledge_inspect(_inp(source_uri=uri))
    (doc,) = out.listed
    assert doc.marks is not None and doc.stale_history is not None
    assert [m.note for m in doc.marks] == [m.note for m in doc.stale_history]
    assert doc.marks[0].note.endswith("protected: tell the user what should change")
    assert rules_read == [[ns]]


@pytest.mark.asyncio
@pytest.mark.parametrize("source_uri", ["docs/b.md", ""], ids=["one document", "namespace"])
async def test_a_report_cancels_the_rules_read_a_failed_section_left(
    stubs: Stubs, monkeypatch: pytest.MonkeyPatch, source_uri: str
) -> None:
    """Fails when the review rules read a section started outlives the report: the
    section failed before it awaited the read, and no other section did."""
    started: list[asyncio.Task[Any]] = []

    async def agent_rules(*_args: Any) -> dict[str, Any]:
        await asyncio.Event().wait()
        return {}

    async def document_living(*args: Any) -> None:
        started.append(args[-1]())  # the shared rules read, never awaited
        raise RuntimeError("marks unread")

    async def one_document(*_args: Any) -> list[dict[str, Any]]:
        return [{**NEWEST[0], "superseded_at": None}]

    monkeypatch.setattr(ki.inspect_living, "agent_rules", agent_rules)
    monkeypatch.setattr(ki.inspect_living, "document_living", document_living)
    monkeypatch.setattr(store, "one_document", one_document)
    out = await ki.handle_knowledge_inspect(_inp(source_uri=source_uri))
    assert "listed.anchors_and_marks: RuntimeError" in out.skipped
    (rules,) = started
    await asyncio.wait([rules], timeout=1)
    assert rules.cancelled()


@pytest.mark.asyncio
async def test_a_report_of_one_withheld_copy_names_no_document(
    stubs: Stubs, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a report of one document reads or names a copy of a source nobody
    verified within the bound, or answers it differently from an address that holds
    nothing. A copy of a source verified within the bound is the control: it is listed."""
    from server.knowledge.domain.assigned_source import assigned_uri
    from tests.unit.withheld_copies import withhold

    uri = withhold("o", "ns")
    # A copy of another source of the namespace, which holds no stamp past the bound.
    verified = assigned_uri("7b1e2c3d-4f5a-4b6c-8d7e-9f0a1b2c3d4e", "doc-2")

    async def one_document(org: str, ns: str, asked: str) -> list[dict[str, Any]]:
        stubs.calls.setdefault("one_document", []).append((org, ns, asked))
        # The store holds a row at both copy addresses and none elsewhere.
        return [{**NEWEST[0], "source_uri": asked, "superseded_at": None}] if ":" in asked else []

    monkeypatch.setattr(store, "one_document", one_document)
    control = await ki.handle_knowledge_inspect(_inp(source_uri=verified))
    assert [d.source_uri for d in control.listed] == [verified]
    none = await ki.handle_knowledge_inspect(_inp(source_uri="docs/none.md"))
    stubs.calls.clear()
    out = await ki.handle_knowledge_inspect(_inp(source_uri=uri))
    # The document check answers a withheld copy as an empty address itself
    # (test_document_checks.py); here it is the one call made.
    assert (out.listed, out.skipped) == ([], none.skipped) and set(stubs.calls) == {"run_checks"}
    assert out.model_dump(exclude={"computed_at"}) == none.model_dump(exclude={"computed_at"})


@pytest.mark.asyncio
async def test_a_report_of_one_document_reads_the_withheld_copies_once(
    stubs: Stubs, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when the document check reads the namespace's withheld copies again after the
    report read them for the document itself."""
    reads: list[list[str]] = []
    withheld = ki.copy_freshness.withheld

    async def counted(org: str, namespaces: list[str], **kw: Any) -> Any:
        reads.append(namespaces)
        return await withheld(org, namespaces, **kw)

    monkeypatch.setattr(ki.copy_freshness, "withheld", counted)
    await ki.handle_knowledge_inspect(_inp(source_uri="docs/b.md"))
    ((*_, kw),) = stubs.calls["run_checks"]
    assert not await kw["hides"]("docs/b.md")
    assert reads == [["ns"]]


@pytest.mark.asyncio
async def test_the_totals_fold_the_format_and_scheme_groups(stubs: Stubs) -> None:
    out = await ki.handle_knowledge_inspect(_inp())
    d = out.documents
    assert (d.live, d.deleted, d.retired_versions) == (6, 3, 7)
    # Revisions come from the rows; the retired chunk versions are counted apart.
    assert (d.earlier_revisions, d.unnumbered) == (6, 1)
    assert d.newest_ingested_at == T1
    assert [(c.name, c.live, c.deleted) for c in d.by_format] == [
        (".md", 3, 0),
        ("application/pdf", 2, 1),
        ("pdf", 1, 0),
        (".txt", 0, 2),
    ]
    assert [(c.name, c.live, c.deleted) for c in d.by_source_scheme] == [
        ("(none)", 4, 0),
        ("https", 2, 1),
        ("s3", 0, 2),
    ]
    assert out.skipped == []


@pytest.mark.asyncio
async def test_searchable_chunks_are_the_embedded_ones_under_the_servers_model(
    stubs: Stubs,
) -> None:
    c = (await ki.handle_knowledge_inspect(_inp())).chunks
    assert (c.embedder_model, c.live, c.searchable, c.unembedded) == (MODEL, 14, 9, 1)
    assert [m.model for m in c.by_model] == [MODEL, "embed-old"]


@pytest.mark.asyncio
async def test_each_check_is_a_finding_with_its_kind_and_clean_ones_are_info(
    stubs: Stubs,
) -> None:
    out = await ki.handle_knowledge_inspect(_inp(sample_limit=2))
    by_code = {f.code: f for f in out.findings}
    assert list(by_code) == list(ki._CHECKS)
    assert out.coverage.rules_run[: len(ki._CHECKS)] == list(ki._CHECKS)
    assert out.coverage.complete
    missing = by_code["documents_without_chunks"]
    assert (missing.kind, missing.severity, missing.count, missing.population) == (
        "system_state",
        "warning",
        1,
        6,
    )
    assert missing.samples == ["docs/empty.md"] and missing.samples_complete
    clean = by_code["unembedded_chunks"]
    assert (clean.severity, clean.count, clean.share) == ("info", 0, 0.0)
    # The samples are cut to the request's limit and say so.
    other = by_code["chunks_under_other_model"]
    assert other.samples == ["a", "b"] and not other.samples_complete
    # The two ingested documents are named apart, and the remedy says to ingest them.
    assert (other.ingested, other.ingested_samples) == (2, ["b", "c"])
    assert any("--source-uri" in r for r in other.refs)
    assert all("knowledge.ingest" in f.refs for f in out.findings)
    # The exact names ride `refs`; the detail and remedy say them in words (a name that is
    # a plain word, such as `ingested`, may be said as one).
    assert all(
        not any(
            r in f.detail + f.remedy + f.exceptions + f.uncertainty
            for r in f.refs
            if not r.isalpha()
        )
        for f in out.findings
    )
    assert other.share == pytest.approx(0.5)
    mixed = by_code["mixed_live_versions"]
    assert mixed.kind == "usage_heuristic" and mixed.source_op == "knowledge.inspect"
    # An ingest's publish window passes through this state too.
    assert "An ingestion passes through this state" in mixed.uncertainty
    assert all(f.rule_version == 1 and f.sample_limit == 2 for f in out.findings)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("code", "named_first"),
    [
        ("documents_without_chunks", []),
        ("unembedded_chunks", []),
        ("chunks_under_other_model", ["documents_without_chunks"]),
    ],
)
async def test_a_chunk_findings_remedy_names_the_readers_reindex_before_the_operators_command(
    stubs: Stubs, code: str, named_first: list[str]
) -> None:
    """The rechunk command reads and writes ClickHouse from the server host, and a
    metadata update with `reindex` set cuts and embeds one text document's stored text
    again, so a reader of the namespace has a step of their own. Fails when the remedy
    sends the reader to a command of the server host, when it does not name the
    deployment's operator as the one to ask, when it offers a write of the text, when it
    names the command before the reader's step, when it spells a command line or an
    exact name of `refs`, when `refs` loses, gains or reorders a name, and when the
    wording alone raises the rule's version."""
    from server.knowledge.api.models_knowledge import KnowledgeUpdateMetadataInput
    from server.operations.base import Role

    out = await ki.handle_knowledge_inspect(_inp())
    [hit] = [f for f in out.findings if f.code == code]

    assert hit.remedy.startswith(
        "For a text document, a metadata update with the re-index flag set"
    )
    assert "its stored text" in hit.remedy and "takes the writer role" in hit.remedy
    assert "write it again" not in hit.remedy
    assert "ask the deployment's operator" in hit.remedy
    commands = [s for s in hit.remedy.split(". ") if "rechunk command" in s]
    assert commands and all("server host" in s for s in commands)
    assert hit.remedy.index("re-index flag") < hit.remedy.index("rechunk command")
    assert "loom " not in hit.remedy
    # Stricter than the rule over every finding: no plain word of `refs` but `ingested`.
    assert not [r for r in hit.refs if r != "ingested" and r in hit.remedy]
    assert hit.remedy.endswith(ki._INGESTED)
    assert hit.refs == [
        "knowledge.search",
        *named_first,
        "knowledge.update_metadata",
        "reindex",
        "loom rechunk --org <org> --namespace <namespace> --source-uri <uri> --apply",
        "ingested",
        "GET /v1/knowledge.download",
        "POST /v1/knowledge.upload",
        "knowledge.ingest",
    ]
    assert hit.rule_version == 1
    # The step the text names exists as named.
    assert OPERATIONS_BY_NAME["knowledge.update_metadata"].required_role is Role.WRITER
    assert "reindex" in KnowledgeUpdateMetadataInput.model_fields


@pytest.mark.asyncio
async def test_the_listed_documents_carry_chunks_versions_and_decisions(stubs: Stubs) -> None:
    out = await ki.handle_knowledge_inspect(_inp(sample_limit=5))
    b, v2 = out.listed
    assert (b.source_uri, b.version, b.retired_versions) == ("docs/b.md", 9, 2)
    assert (b.revision, b.ingestion_id, b.format) == (3, "", ".md")
    assert (v2.revision, v2.ingestion_id, v2.format) == (1, "job-1", "pdf")
    assert b.chunks is not None
    assert (b.chunks.live, b.chunks.searchable, b.chunks.unembedded, b.chunks.versions) == (
        5,
        4,
        1,
        2,
    )
    assert (b.chunks.min_chars, b.chunks.median_chars, b.chunks.max_chars) == (10, 400, 900)
    assert b.decisions is not None
    decided, proposed = b.decisions.decided, b.decisions.proposed
    assert (decided.total, decided.confirmed, decided.unconfirmed) == (3, 1, 2)
    assert decided.source_changed == 1
    # A proposal is counted apart: its pin confirms the proposal, not a choice.
    assert (proposed.total, proposed.confirmed, proposed.unconfirmed) == (1, 1, 0)
    # A listed document with no chunk and no decision reads zero, not unknown.
    assert v2.chunks is not None and v2.chunks.live == 0 and v2.retired_versions == 0
    assert v2.decisions is not None
    assert v2.decisions.decided.total == 0 and v2.decisions.proposed.total == 0
    # The namespace total counts rows citing documents that are not listed too.
    total = out.decisions.all_documents
    assert total is not None
    d = total.decided
    assert (d.total, d.confirmed, d.outcome_known) == (5, 3, 1)
    assert (total.proposed.total, total.proposed.confirmed) == (1, 1)
    # The longer URI is matched first, so a section of `docs/b.md#v2` is its own.
    # The listed documents and every longer one go to the decision read (which sorts them
    # longest first), so a row citing `docs/b.md#v3#...` is not counted under `docs/b.md`.
    assert stubs.calls["decisions"] == [("o", "ns", ["docs/b.md", "docs/b.md#v2", "docs/b.md#v3"])]
    ((_, _, longer_of, _kw),) = stubs.calls["longer_document_uris"]
    assert longer_of == ["docs/b.md", "docs/b.md#v2"]
    ((_, _, uris, model, _kw),) = stubs.calls["document_chunks"]
    assert uris == ["docs/b.md", "docs/b.md#v2"] and model == MODEL
    assert out.listed_complete is False  # 2 listed of 6 live


@pytest.mark.asyncio
async def test_the_listing_is_complete_when_it_holds_every_live_document(stubs: Stubs) -> None:
    stubs.answers["document_groups"] = [_group(".md", "(none)", 2, 5, T1)]
    assert (await ki.handle_knowledge_inspect(_inp())).listed_complete


@pytest.mark.asyncio
async def test_no_sample_reads_no_document(stubs: Stubs) -> None:
    out = await ki.handle_knowledge_inspect(_inp(sample_limit=0))
    assert out.listed == [] and "newest_documents" not in stubs.calls
    # The namespace's decision total is still read.
    assert stubs.calls["decisions"] == [("o", "ns", ["docs/b.md#v2", "docs/b.md#v3"])]


@pytest.mark.asyncio
async def test_the_audit_is_cited_by_code_and_count(stubs: Stubs) -> None:
    out = await ki.handle_knowledge_inspect(_inp())
    assert [(m.code, m.count, m.source_op) for m in out.memory_findings] == [
        ("oversized_values", 4, "namespace.audit"),
        ("episodic_blobs", 0, "namespace.audit"),
    ]
    ((audit_input,),) = stubs.calls["audit"]
    assert (audit_input.org, audit_input.namespace, audit_input.sample_limit) == ("o", "ns", 0)


@pytest.mark.asyncio
async def test_an_audit_check_that_did_not_run_is_skipped(stubs: Stubs) -> None:
    stubs.audit = _audit(
        findings=[],
        skipped=["oversized_values: scan cap", "episodic_blobs: the value read failed"],
        coverage=ReportCoverage(
            rules_skipped=["oversized_values", "episodic_blobs"], complete=False
        ),
    )
    out = await ki.handle_knowledge_inspect(_inp())
    assert out.memory_findings == []
    # The audit's own reason for each rule it skipped reaches `skipped`.
    assert "memory_findings.oversized_values: scan cap" in out.skipped
    assert "memory_findings.episodic_blobs: the value read failed" in out.skipped


@pytest.mark.asyncio
async def test_a_skipped_audit_rule_keeps_no_finding_the_audit_still_listed(
    stubs: Stubs,
) -> None:
    stubs.audit = _audit(
        skipped=["episodic_blobs: scan cap"],
        coverage=ReportCoverage(rules_skipped=["episodic_blobs"], complete=False),
    )
    out = await ki.handle_knowledge_inspect(_inp())
    assert [m.code for m in out.memory_findings] == ["oversized_values"]
    assert "memory_findings.episodic_blobs: scan cap" in out.skipped


@pytest.mark.asyncio
async def test_a_rule_the_audit_did_not_report_says_so(stubs: Stubs) -> None:
    stubs.audit = _audit(findings=[])
    out = await ki.handle_knowledge_inspect(_inp())
    assert "memory_findings.oversized_values: not reported by the namespace audit" in out.skipped


@pytest.mark.asyncio
async def test_a_narrowed_scope_runs_no_audit(stubs: Stubs) -> None:
    stubs.scope = ReadFilters(scope="own_user", user_id="u1", session_id=None)
    out = await ki.handle_knowledge_inspect(_inp())
    assert "audit" not in stubs.calls and out.memory_findings == []
    assert any(s.startswith("memory_findings: ") for s in out.skipped)
    # The documents are still the namespace's.
    assert out.documents.live == 6


@pytest.mark.parametrize(
    ("read", "section"),
    [
        ("document_groups", "documents"),
        ("retired_versions", "documents.retired_versions"),
        ("chunk_models", "chunks"),
        ("chunk_health", "findings"),
        ("newest_documents", "listed"),
        ("document_chunks", "listed.chunks"),
        ("document_retired_versions", "listed.retired_versions"),
        ("longer_document_uris", "decisions.longer_documents"),
        ("ingestion_health", "ingestions"),
        ("sources_without_document", "ingestions.without_document"),
        ("source_jobs", "listed.jobs"),
        ("extraction_health", "extraction"),
    ],
)
@pytest.mark.asyncio
async def test_a_failed_store_read_is_skipped_and_its_fields_are_null(
    stubs: Stubs, read: str, section: str
) -> None:
    stubs.answers[read] = RuntimeError("boom")
    out = await ki.handle_knowledge_inspect(_inp())
    assert f"{section}: RuntimeError" in out.skipped
    if read == "document_groups":
        assert out.documents.live is None and out.documents.by_format == []
        assert not out.listed_complete
    elif read == "retired_versions":
        assert out.documents.retired_versions is None
    elif read == "chunk_models":
        assert out.chunks.live is None and out.chunks.searchable is None
    elif read == "chunk_health":
        assert out.findings == [] and out.coverage.rules_skipped == list(ki._CHECKS)
        assert not out.coverage.complete
    elif read == "newest_documents":
        assert out.listed == []
    elif read == "longer_document_uris":
        assert out.decisions.all_documents is None and "decisions" not in stubs.calls
    elif read == "document_chunks":
        assert all(d.chunks is None for d in out.listed)
    elif read == "ingestion_health":
        i = out.ingestions
        assert i.sources is None and i.pending is None and i.without_document is None
        assert {f.code for f in out.ingest_findings} == {"extraction_incomplete"}
        assert set(out.coverage.rules_skipped) == set(store.INGEST_CHECKS)
        # Without the count, nothing says a source has no document: none is listed.
        assert i.without_document_listed == [] and "sources_without_document" not in stubs.calls
    elif read == "sources_without_document":
        assert out.ingestions.without_document_listed == []
        assert out.ingestions.without_document == 3
    elif read == "source_jobs":
        assert all(d.jobs is None for d in out.listed)
    elif read == "extraction_health":
        assert out.extraction.documents is None and out.extraction.lost == []
        assert "extraction_incomplete" in out.coverage.rules_skipped
        assert "extraction_incomplete" not in {f.code for f in out.ingest_findings}
        # The listed documents' own coverage comes from their rows.
        assert out.listed[1].extraction is not None
    else:
        assert all(d.retired_versions is None for d in out.listed)


@pytest.mark.asyncio
async def test_failed_decision_and_audit_reads_are_skipped(stubs: Stubs) -> None:
    stubs.decisions = RuntimeError("boom")
    stubs.audit = ValueError("boom")
    out = await ki.handle_knowledge_inspect(_inp())
    assert "decisions: RuntimeError" in out.skipped and "memory_findings: ValueError" in out.skipped
    assert out.decisions.all_documents is None and all(d.decisions is None for d in out.listed)
    assert out.decisions.definition and out.memory_findings == []
    # The definition says it in words; the exact names ride the refs.
    assert out.decisions.refs == ki._DECISIONS_REFS
    assert not any(r in out.decisions.definition for r in out.decisions.refs)


@pytest.mark.asyncio
async def test_without_the_embedder_no_chunk_is_judged(stubs: Stubs) -> None:
    stubs.model = RuntimeError("no embedder")
    out = await ki.handle_knowledge_inspect(_inp())
    assert "embedder: RuntimeError" in out.skipped
    assert out.chunks.live is None and out.findings == []
    assert out.coverage.rules_skipped == [*ki._CHECKS, ki.TEXT_RANKING]
    # The document check reads no chunk: it runs without the model.
    assert [c for c in out.coverage.rules_run if c in CODES] == list(CODES)
    assert out.listed and all(d.chunks is None for d in out.listed)
    assert "chunk_models" not in stubs.calls and "document_chunks" not in stubs.calls
    # The rankable chunks are those of the server's model: without it none is counted.
    assert out.postings is None and "postings" not in stubs.calls
    assert "postings: not read without the server's embedding model" in out.skipped


@pytest.mark.asyncio
async def test_too_many_groups_leave_the_totals_unknown(stubs: Stubs) -> None:
    stubs.answers["document_groups"] = GROUPS * (store.MAX_GROUPS // len(GROUPS) + 1)
    out = await ki.handle_knowledge_inspect(_inp())
    assert out.documents.live is None and not out.listed_complete
    assert any(s.startswith("documents: more than") for s in out.skipped)


@pytest.mark.asyncio
async def test_exactly_the_cap_of_groups_is_a_full_read(stubs: Stubs) -> None:
    rows = [{**GROUPS[0], "doc_format": f"f{n}"} for n in range(store.MAX_GROUPS)]
    stubs.answers["document_groups"] = rows
    out = await ki.handle_knowledge_inspect(_inp())
    assert out.documents.live is not None
    assert not any(s.startswith("documents: more than") for s in out.skipped)


@pytest.mark.asyncio
async def test_a_store_outage_fails_the_call(stubs: Stubs) -> None:
    stubs.answers["chunk_models"] = BackendUnavailableError("down")
    with pytest.raises(BackendUnavailableError):
        await ki.handle_knowledge_inspect(_inp())


@pytest.mark.parametrize(
    ("scope", "bound"),
    [
        (WHOLE_NAMESPACE, False),
        (ReadFilters(scope="own_user", user_id="u9", session_id=None), True),
    ],
)
@pytest.mark.asyncio
async def test_the_decision_read_takes_the_scope(
    monkeypatch: pytest.MonkeyPatch, scope: ReadFilters, bound: bool
) -> None:
    from server.memory.store import document_decisions

    ch = RecordingCH().on("FROM loom.memory FINAL", [])
    await document_decisions.decisions_by_document("o", "ns", ["d"], scope=scope, ch=ch)
    (s,) = ch.statements("FROM loom.memory FINAL")
    assert ("user_id = {scope_uid:String}" in s.sql) is bound
    assert s.params["prefix"] == "knowledge:ns/" and s.params["uris"] == ["d"]


@pytest.mark.asyncio
async def test_the_decision_read_sorts_the_uris_longest_first() -> None:
    from server.memory.store import document_decisions

    ch = RecordingCH().on("FROM loom.memory FINAL", [])
    await document_decisions.decisions_by_document(
        "o", "ns", ["a", "a#b", "b", "a#bc"], scope=WHOLE_NAMESPACE, ch=ch
    )
    (s,) = ch.statements("FROM loom.memory FINAL")
    assert s.params["uris"] == ["a#bc", "a#b", "a", "b"]


@pytest.mark.asyncio
async def test_too_many_longer_documents_say_the_attribution_may_be_off(stubs: Stubs) -> None:
    stubs.answers["longer_document_uris"] = [f"docs/b.md#{n}" for n in range(store.MAX_LONGER + 1)]
    out = await ki.handle_knowledge_inspect(_inp())
    assert any(s.startswith("decisions: more than") for s in out.skipped)
    assert out.decisions.all_documents is not None
    # The extra row only says the read was cut; the tally reads the capped list.
    assert (
        len(stubs.calls["decisions"][0][2])
        <= len(stubs.answers["newest_documents"]) + store.MAX_LONGER
    )


@pytest.mark.asyncio
async def test_exactly_the_cap_of_longer_documents_is_a_full_read(stubs: Stubs) -> None:
    stubs.answers["longer_document_uris"] = [f"docs/b.md#{n}" for n in range(store.MAX_LONGER)]
    out = await ki.handle_knowledge_inspect(_inp())
    assert not any(s.startswith("decisions: more than") for s in out.skipped)


@pytest.mark.asyncio
async def test_the_jobs_are_counted_by_state_with_the_servers_settings(
    stubs: Stubs, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(ki.settings, "knowledge_ingest_enabled", False)
    monkeypatch.setattr(ki.settings, "document_extractor_url", "")
    monkeypatch.setattr(ki.settings, "document_extractors_json", '{"sql": "http://x:1"}')
    i = (await ki.handle_knowledge_inspect(_inp())).ingestions
    assert (i.sources, i.without_document, i.replaced) == (8, 3, 2)
    assert (i.pending, i.processing, i.stalled, i.ready, i.partial, i.failed, i.cancelled) == (
        2,
        1,
        1,
        4,
        1,
        3,
        0,
    )
    assert i.oldest_open_queued_at == T0
    assert (i.worker_enabled, i.extractor_configured) == (False, True)
    (bad,) = i.without_document_listed
    assert (bad.source_uri, bad.open_ingestion_id, bad.current.ingestion_id) == (
        "files/bad.sql",
        "",
        "job-9",
    )
    assert bad.current.failure_class == "bad_content" and bad.current.ended_at == T1
    assert bad.current.next_attempt_at is None
    monkeypatch.setattr(ki.settings, "document_extractors_json", "{}")
    i = (await ki.handle_knowledge_inspect(_inp())).ingestions
    assert i.extractor_configured is False


@pytest.mark.asyncio
async def test_no_open_job_leaves_the_oldest_queued_at_unknown(stubs: Stubs) -> None:
    stubs.answers["ingestion_health"] = INGEST_HEALTH | {"open_jobs": 0}
    i = (await ki.handle_knowledge_inspect(_inp())).ingestions
    assert i.oldest_open_queued_at is None


@pytest.mark.asyncio
async def test_each_ingest_state_is_its_own_finding_with_its_kind(stubs: Stubs) -> None:
    out = await ki.handle_knowledge_inspect(_inp(sample_limit=1))
    by = {f.code: f for f in out.ingest_findings}
    assert list(by) == [*store.INGEST_CHECKS, "extraction_incomplete"]
    assert out.coverage.rules_run[-len(by) :] == list(by) and out.coverage.complete
    kinds = {code: f.kind for code, f in by.items()}
    assert kinds == {
        "ingest_backlog": "system_state",
        "extractor_unavailable": "system_state",
        "ingest_missing_access": "system_state",
        "ingest_content_rejected": "contract_violation",
        "ingest_failed_on_server": "system_state",
        "extraction_incomplete": "usage_heuristic",
    }
    backlog = by["ingest_backlog"]
    assert (backlog.count, backlog.population, backlog.without_document) == (2, 8, 1)
    # Cut to the limit, the job ids follow their samples.
    assert (backlog.samples, backlog.ingestion_ids) == (["docs/b.md#v2"], ["job-2"])
    assert not backlog.samples_complete and backlog.share == pytest.approx(0.25)
    assert backlog.uncertainty and backlog.severity == "warning"
    access = by["ingest_missing_access"]
    assert (access.samples, access.ingestion_ids, access.samples_complete) == (
        ["docs/c.md"],
        ["job-7"],
        True,
    )
    incomplete = by["extraction_incomplete"]
    assert (incomplete.count, incomplete.population, incomplete.ingestion_ids) == (2, 4, [])
    # Each remedy names the real op or setting it takes.
    assert "knowledge.ingest_cancel" in backlog.refs
    assert "LOOM_KNOWLEDGE_INGEST_ENABLED" in backlog.refs
    assert "LOOM_DOCUMENT_EXTRACTORS_JSON" in by["extractor_unavailable"].refs
    assert "LOOM_DOCUMENT_EXTRACTOR_TOKEN" in access.refs
    assert "allow an incomplete extraction to publish" in by["ingest_content_rejected"].remedy
    server = by["ingest_failed_on_server"]
    assert (server.samples, server.ingestion_ids, server.without_document) == (
        ["new/z.md"],
        ["job-10"],
        1,
    )
    assert "attempt limit" in server.detail and "server defect" in server.detail
    assert "LOOM_KNOWLEDGE_INGEST_MAX_ATTEMPTS" in server.refs
    # Every remedy's exact names ride `refs`; the remedy itself says them in words (a code
    # that is a plain word, such as `encoding`, may be said as one).
    assert all(
        f.refs
        and not any(
            r in f.detail + f.remedy + f.exceptions + f.uncertainty
            for r in f.refs
            if not r.isalpha()
        )
        for f in by.values()
    )
    assert all(f.source_op == "knowledge.inspect" for f in by.values())


@pytest.mark.asyncio
async def test_a_clean_namespace_has_info_ingest_findings(stubs: Stubs) -> None:
    stubs.answers["ingestion_health"] = _ingest_health() | {"sources": 0, "without_document": 0}
    stubs.answers["extraction_health"] = EXTRACTION | {"incomplete": 0, "incomplete_uris": []}
    out = await ki.handle_knowledge_inspect(_inp())
    assert all(f.severity == "info" and f.count == 0 for f in out.ingest_findings)
    assert all(f.share == 0.0 and f.samples_complete for f in out.ingest_findings)
    # No source lacks a document: none is read.
    assert "sources_without_document" not in stubs.calls


@pytest.mark.asyncio
async def test_the_extraction_totals_count_lost_capabilities(stubs: Stubs) -> None:
    e = (await ki.handle_knowledge_inspect(_inp())).extraction
    assert (e.documents, e.incomplete) == (4, 2)
    assert [(c.name, c.live) for c in e.lost] == [("sql_structure", 2), ("exact_keys", 1)]


@pytest.mark.asyncio
async def test_too_many_lost_capabilities_are_cut_and_say_so(stubs: Stubs) -> None:
    n = store.MAX_GROUPS + 1
    stubs.answers["extraction_health"] = EXTRACTION | {
        "lost_names": [f"c{k}" for k in range(n)],
        "lost_counts": [1] * n,
    }
    out = await ki.handle_knowledge_inspect(_inp())
    assert len(out.extraction.lost) == store.MAX_GROUPS
    assert any(s.startswith("extraction: more than") for s in out.skipped)


@pytest.mark.asyncio
async def test_a_listed_document_carries_its_extraction_and_jobs(stubs: Stubs) -> None:
    b, v2 = (await ki.handle_knowledge_inspect(_inp())).listed
    # A text write has no extraction and no job.
    assert b.extraction is None and b.jobs is None
    e = v2.extraction
    assert e is not None
    assert (e.unit, e.total, e.extracted, e.failed, e.lost, e.complete) == (
        "statements",
        9,
        8,
        1,
        ["sql_structure"],
        False,
    )
    j = v2.jobs
    assert j is not None and (j.jobs, j.open_jobs, j.open_ingestion_id) == (3, 1, "job-2")
    # The source waits on its oldest open job; the newest is queued behind it.
    assert (j.current.ingestion_id, j.current.stage, j.current.stalled) == ("job-2", "embed", True)
    assert j.current.ended_at is None and j.current.next_attempt_at is None
    assert (j.latest.ingestion_id, j.latest.state, j.latest.next_attempt_at) == (
        "job-3",
        "pending",
        T1,
    )
    ((_, _, uris, kw),) = stubs.calls["source_jobs"]
    assert uris == ["docs/b.md", "docs/b.md#v2"] and kw["lease_s"] == ki.JOB_LEASE_S


def test_the_extractor_client_messages_fall_in_their_failure_class() -> None:
    """Every ExtractorUnavailable the extractor client raises starts as the job
    classifier expects, and only the refused-credential answers read as access."""
    import re
    from pathlib import Path

    from server.knowledge.app import extractors

    source = Path(extractors.__file__).read_text()
    raised = re.findall(r'(?:ExtractorUnavailable|FormatUnavailable)\(\s*f?"([^"]*)"', source)
    assert len(raised) >= 8
    for message in raised:
        assert re.match(store.EXTRACTOR_MESSAGE_RE, message), message
    access = re.compile(store.REFUSED_CREDENTIAL_RE)
    for status in (401, 403, 407):
        assert access.match(f"the extractor answered {status}")
        assert access.match(f"the extractor's capabilities answered {status}")
    assert not access.match("the extractor answered 503")
    assert not access.match("the extractor answered 4031")


@pytest.mark.asyncio
async def test_a_job_whose_retries_ran_out_reads_its_own_class(stubs: Stubs) -> None:
    """A failed job whose outage was not the extractor's is `retries_exhausted`, not
    `retrying`, which only an open job carries."""
    stubs.answers["sources_without_document"] = [
        _source(
            "files/exhausted.md",
            1,
            {
                "ingestion_id": "job-14",
                "state": "failed",
                "error_code": "retries_exhausted",
                "failure_class": "retries_exhausted",
                "queued_at": T0,
                "updated_at": T1,
                "attempts": 5,
            },
        )
    ]
    (row,) = (await ki.handle_knowledge_inspect(_inp())).ingestions.without_document_listed
    assert (row.current.failure_class, row.current.state, row.current.ended_at) == (
        "retries_exhausted",
        "failed",
        T1,
    )
    assert row.open_ingestion_id == ""


@pytest.mark.asyncio
async def test_malformed_extractor_routes_skip_only_that_field(
    stubs: Stubs, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(ki.settings, "document_extractor_url", "")
    monkeypatch.setattr(ki.settings, "document_extractors_json", "[1, 2]")
    out = await ki.handle_knowledge_inspect(_inp())
    assert out.ingestions.extractor_configured is None
    assert "ingestions.extractor_configured: ValueError" in out.skipped
    # The jobs are still read.
    assert out.ingestions.sources == 8 and out.ingest_findings


@pytest.mark.asyncio
async def test_a_source_a_later_write_replaced_says_so(stubs: Stubs) -> None:
    stubs.answers["source_jobs"] = [
        {**SOURCE_JOBS[0], "open_jobs": 0, "replaced": 1},
    ]
    (_, v2) = (await ki.handle_knowledge_inspect(_inp())).listed
    assert v2.jobs is not None and v2.jobs.replaced
    assert v2.jobs.open_ingestion_id == "" and v2.jobs.current.ingestion_id == "job-3"


@pytest.mark.asyncio
async def test_decisions_and_memory_findings_are_read_at_one_projection_wait(
    stubs: Stubs, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The decision rows and the audit's findings are memory rows: both are read inside one
    wait for ClickHouse to publish what the namespace committed, the audit run in
    process waits no second time, and a wait that runs out still reads them and names
    the projection in `skipped`."""
    from server.core.ch import sequential_reads_active
    from server.memory.app.pg_admission import ProjectionBehindError
    from server.memory.app.search import pg_validation

    waits: list[str] = []

    async def behind(org: str, namespaces: Any) -> bool:
        waits.append(org)
        raise ProjectionBehindError()

    audited: list[bool] = []

    async def audit(inp: Any) -> Any:
        async with pg_validation.published_reads(inp.org, [inp.namespace]):
            audited.append(sequential_reads_active())
            return _audit()

    monkeypatch.setattr(pg_validation, "admit", behind)
    monkeypatch.setattr(ki, "handle_namespace_audit", audit)
    out = await ki.handle_knowledge_inspect(_inp())
    assert waits == ["o"] and audited == [True]
    assert out.decisions.all_documents is not None and stubs.calls["decisions"]
    assert out.memory_findings
    assert [s.split(": ")[:2] for s in out.skipped] == [["projection", "PROJECTION_BEHIND"]]


# Each check's `refs` list as written: a change to one is made here too, on purpose.
_PINNED_REFS = {
    "documents_without_chunks": [
        "knowledge.search",
        "knowledge.update_metadata",
        "reindex",
        "loom rechunk --org <org> --namespace <namespace> --source-uri <uri> --apply",
        "ingested",
        "GET /v1/knowledge.download",
        "POST /v1/knowledge.upload",
        "knowledge.ingest",
    ],
    "unembedded_chunks": [
        "knowledge.search",
        "knowledge.update_metadata",
        "reindex",
        "loom rechunk --org <org> --namespace <namespace> --source-uri <uri> --apply",
        "ingested",
        "GET /v1/knowledge.download",
        "POST /v1/knowledge.upload",
        "knowledge.ingest",
    ],
    "chunks_under_other_model": [
        "knowledge.search",
        "documents_without_chunks",
        "knowledge.update_metadata",
        "reindex",
        "loom rechunk --org <org> --namespace <namespace> --source-uri <uri> --apply",
        "ingested",
        "GET /v1/knowledge.download",
        "POST /v1/knowledge.upload",
        "knowledge.ingest",
    ],
    "mixed_live_versions": [
        "knowledge.search",
        "knowledge.add",
        "source_uri",
        "knowledge.upsert",
        "knowledge.ingest",
        "knowledge.ingest_status",
        "ingested",
        "POST /v1/knowledge.upload",
    ],
    "ingest_backlog": [
        "knowledge.search",
        "knowledge.ingest",
        "LOOM_KNOWLEDGE_INGEST_ENABLED",
        "LOOM_KNOWLEDGE_INGEST_INTERVAL_SECONDS",
        "LOOM_KNOWLEDGE_INGEST_IDLE_INTERVAL_SECONDS",
        "LOOM_KNOWLEDGE_INGEST_MAX_ATTEMPTS",
        "pending",
        "processing",
        "ingestions.worker_enabled",
        "ingestions.stalled",
        "failure_class",
        "retrying",
        "knowledge.ingest_status",
        "ingestion_ids",
        "jobs",
        "error_code",
        "knowledge.ingest_cancel",
        "extractor_unavailable",
        "ingest_missing_access",
    ],
    "extractor_unavailable": [
        "LOOM_DOCUMENT_EXTRACTOR_URL",
        "LOOM_DOCUMENT_EXTRACTORS_JSON",
        "LOOM_DOCUMENT_EXTRACTOR_TIMEOUT_S",
        "ingestions.extractor_configured",
        "pending",
        "format_unavailable",
        "invalid_artifact",
        "POST /v1/knowledge.upload",
        "knowledge.ingest",
        "knowledge.ingest_status",
        "ingestion_ids",
        "jobs",
        "error_code",
    ],
    "ingest_missing_access": [
        "LOOM_DOCUMENT_EXTRACTOR_TOKEN",
        "LOOM_DOCUMENT_EXTRACTOR_TOKENS_JSON",
        "original_gone",
        "POST /v1/knowledge.upload",
        "knowledge.ingest",
        "knowledge.ingest_status",
        "ingestion_ids",
        "jobs",
        "error_code",
    ],
    "ingest_content_rejected": [
        "knowledge.search",
        "knowledge.ingest_status",
        "error_code",
        "format",
        "format_mismatch",
        "encoding",
        "corrupt",
        "unsupported_format",
        "too_large",
        "incomplete_extraction",
        "no_text",
        "resource_limit",
        "sql_dialect",
        "allow_partial",
        "extraction_incomplete",
        "LOOM_EXTRACTOR_MEMORY_MB",
        "LOOM_EXTRACTOR_MAX_ARTIFACT_BYTES",
        "LOOM_DOCUMENT_EXTRACTOR_MAX_ARTIFACT_BYTES",
        "settings.set knowledge_ingest_max_chunks",
        "POST /v1/knowledge.upload",
        "knowledge.ingest",
    ],
    "ingest_failed_on_server": [
        "LOOM_KNOWLEDGE_INGEST_MAX_ATTEMPTS",
        "LOOM_KNOWLEDGE_INGEST_MAX_PASS_SECONDS",
        "LOOM_DOCUMENT_EXTRACTOR_TIMEOUT_S",
        "retries_exhausted",
        "internal",
        "POST /v1/knowledge.upload",
        "knowledge.ingest",
        "knowledge.ingest_status",
        "ingestion_ids",
        "jobs",
        "error_code",
        "extractor_unavailable",
        "ingest_missing_access",
    ],
    "extraction_incomplete": [
        "knowledge.search",
        "extraction",
        "extraction.lost",
        "sql_structure",
        "exact_keys",
        "section_path",
        "LOOM_DOCUMENT_EXTRACTORS_JSON",
        "POST /v1/knowledge.upload",
        "knowledge.ingest",
    ],
}


def test_each_checks_refs_list_is_pinned() -> None:
    by = {code: t[-1] for code, t in {**ki._CHECKS, **ki._INGEST_CHECKS}.items()}
    assert by == _PINNED_REFS


def test_every_ref_list_names_registered_ops_and_settings_as_they_are_changed() -> None:
    from server.identity.app import namespace_tune
    from server.knowledge.app import tune as knowledge_tune
    from server.memory.app import inspect as memory_inspect
    from server.operations.registry import ALL_OPERATIONS
    from server.settings import Settings
    from server.settings._live import is_live

    lists = [t[-1] for t in {**ki._CHECKS, **ki._INGEST_CHECKS}.values()]
    lists += [ki._DECISIONS_REFS, knowledge_tune._CHUNKS_REFS, knowledge_tune._ROUTES_REFS]
    lists += [
        namespace_tune._EXTRACTION_REFS,
        namespace_tune._CATEGORY_REFS,
        namespace_tune._GUIDE_REFS,
    ]
    lists += [memory_inspect.InspectSettings().extraction_instructions_refs]
    lists += list(memory_inspect._DEFINITION_REFS.values())
    lists += [list(namespace_tune._FINDING_RULE_REFS.values())]
    refs = {r for refs in lists for r in refs}
    ops = {op.name for op in ALL_OPERATIONS}
    fields = Settings.model_fields
    planes = ("knowledge.", "memory.", "namespace.", "context.", "working_memory.", "decision.")
    for r in refs:
        if r.startswith("settings.set "):
            # A setting `settings.set` changes live.
            assert is_live(fields[r.removeprefix("settings.set ")]), r
        elif r.startswith("LOOM_") and not r.startswith("LOOM_EXTRACTOR_"):
            # A setting only the environment sets (the extractor service's own are not ours).
            name = r.removeprefix("LOOM_").lower()
            assert name in fields and not is_live(fields[name]), r
        elif r.startswith(planes) and " " not in r:
            assert r in ops, r


def test_an_exception_names_another_finding_by_its_label_on_the_page() -> None:
    import re
    from pathlib import Path

    page = Path(__file__).parents[2] / "frontend/src/views/assistant/DocumentInspection.tsx"
    body = page.read_text(encoding="utf-8").split("const FINDING_LABEL", 1)[1].split("};", 1)[0]
    labels = dict(re.findall(r'(\w+): "([^"]+)"', body))
    assert f"counted under {labels['documents_without_chunks']}." in (
        ki._CHECKS["chunks_under_other_model"][0].exceptions
    )
    assert f"counted under {labels['extraction_incomplete']}." in (
        ki._INGEST_CHECKS["ingest_content_rejected"][0].exceptions
    )


class _Authority:
    """The Postgres authority as knowledge.inspect reads it: its unpublished document
    commits, what `knowledge.get` serves for each listed source, and how many jobs
    ClickHouse holds at an older version (and whether more jobs were left uncompared)."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        from server.core import pg
        from server.knowledge.app import ingest_jobs
        from server.knowledge.store import documents, pg_documents, pg_jobs
        from server.memory.app.search import pg_validation

        self.unpublished: Any = (0, 0)
        self.jobs: Any = (0, False)
        self.jobs_reads = 0
        self.cancels: Any = ([], False)
        self.served: Any = {"docs/b.md": (9, False), "docs/b.md#v2": (4, False)}

        async def unpublished(org: str, ns: str) -> tuple[int, int]:
            return Stubs._answer(self.unpublished)

        async def get_many(org: str, ns: str, uris: list[str]) -> Any:
            # As knowledge.get reads: a deleted document is not served.
            served = Stubs._answer(self.served)
            return [
                SimpleNamespace(source_uri=u, version=v)
                for u, (v, deleted) in served.items()
                if u in uris and not deleted
            ]

        async def unprojected(org: str, ns: str) -> tuple[int, bool]:
            self.jobs_reads += 1
            return Stubs._answer(self.jobs)

        async def cancelled_open(org: str, ns: str, limit: int) -> tuple[list[str], bool]:
            assert limit == ki.CANCELS_PAGE
            return Stubs._answer(self.cancels)

        async def nothing_behind(*_: object) -> bool:
            return False  # the memory rows are all in ClickHouse

        monkeypatch.setattr(pg, "enabled", lambda: True)
        monkeypatch.setattr(pg_documents, "unpublished", unpublished)
        monkeypatch.setattr(documents, "get_many_by_uris", get_many)
        monkeypatch.setattr(ingest_jobs, "unprojected", unprojected)
        monkeypatch.setattr(pg_jobs, "cancelled_open", cancelled_open)
        monkeypatch.setattr(pg_validation, "admit", nothing_behind)


def _not_compared(reason: str) -> str:
    return (
        f"ingestions.projection: {reason}: the jobs were not compared with ClickHouse's copy; "
        "the ingestion sections and the listed jobs may miss jobs or show an older state"
    )


@pytest.fixture
def authority(monkeypatch: pytest.MonkeyPatch) -> _Authority:
    return _Authority(monkeypatch)


def _whole(stubs: Stubs) -> None:
    """A namespace whose two listed documents are all of its live ones."""
    stubs.answers["document_groups"] = [_group(".md", "(none)", 2, 5, T1)]


@pytest.mark.asyncio
async def test_under_postgres_a_published_namespace_reads_as_on_clickhouse(
    stubs: Stubs, authority: _Authority
) -> None:
    _whole(stubs)
    out = await ki.handle_knowledge_inspect(_inp())
    assert [d.source_uri for d in out.listed] == ["docs/b.md", "docs/b.md#v2"]
    assert out.listed_complete and not [s for s in out.skipped if "projection" in s]


@pytest.mark.asyncio
async def test_under_postgres_unpublished_document_commits_are_counted_and_said(
    stubs: Stubs, authority: _Authority
) -> None:
    """Commits ClickHouse does not have yet, owed or parked, are named in `skipped`, and
    the listing is not called complete: the document sections read ClickHouse."""
    _whole(stubs)
    authority.unpublished = (2, 1)
    out = await ki.handle_knowledge_inspect(_inp())
    lines = [s for s in out.skipped if s.startswith("documents.projection: ")]
    assert lines == [
        "documents.projection: 3 document commit(s) whose publication to ClickHouse has not "
        "finished, 1 of them parked after LOOM_PG_DELIVERY_MAX_ATTEMPTS refusals; the "
        "document sections may miss them or still count older versions"
    ]
    assert len(out.listed) == 2 and not out.listed_complete


@pytest.mark.asyncio
@pytest.mark.parametrize("busy", [False, True])
async def test_under_postgres_an_unanswering_authority_reads_on_and_says_so(
    stubs: Stubs, authority: _Authority, monkeypatch: pytest.MonkeyPatch, busy: bool
) -> None:
    """Postgres down, or this process's pool full: the unpublished count and the
    listing's check go unread, the report still answers from ClickHouse, and says why it
    may be short."""
    from server.core import pg
    from server.memory.app.search import pg_validation

    async def down(*_: object) -> bool:
        raise AssertionError("the memory sections' wait is not tried against a dead pool")

    _whole(stubs)
    error = pg.PgPoolBusyError("busy") if busy else pg.PostgresUnavailableError()
    authority.unpublished = error
    authority.served = AssertionError("the listing's check is not tried against a dead pool")
    monkeypatch.setattr(pg_validation, "admit", down)
    out = await ki.handle_knowledge_inspect(_inp())
    assert [d.source_uri for d in out.listed] == ["docs/b.md", "docs/b.md#v2"]
    outages = [s for s in out.skipped if s.startswith(f"documents.projection: {error.code}: ")]
    assert len(outages) == 1  # said once, waited out once
    assert authority.jobs_reads == 0  # the job comparison is not tried against a dead pool
    assert [s for s in out.skipped if s.startswith("ingestions.projection: ")] == [
        _not_compared(error.code)
    ]
    assert stubs.calls["decisions"] and out.memory_findings  # the memory sections still read
    # The listing's check is not tried again against a Postgres already found down.
    assert not [s for s in out.skipped if s.startswith("listed.heads")]
    assert not out.listed_complete


@pytest.mark.asyncio
@pytest.mark.parametrize("moved", [(10, False), (9, True), None])
async def test_under_postgres_a_listed_document_the_authority_moved_past_is_not_listed(
    stubs: Stubs, authority: _Authority, moved: Any
) -> None:
    """A listed ClickHouse row is kept only while knowledge.get serves it at that version,
    live: rewritten, deleted or gone in the authority, it leaves the listing, its chunks
    are not read, and `skipped` counts it."""
    _whole(stubs)
    authority.served = {"docs/b.md#v2": (4, False)}
    if moved is not None:
        authority.served["docs/b.md"] = moved
    out = await ki.handle_knowledge_inspect(_inp())
    assert [d.source_uri for d in out.listed] == ["docs/b.md#v2"]
    ((_, _, uris, _, _),) = stubs.calls["document_chunks"]
    assert uris == ["docs/b.md#v2"]
    assert (
        "listed.heads: 1 document(s) rewritten or deleted in the Postgres authority since "
        "ClickHouse's copy; not listed"
    ) in out.skipped
    # The dashboard's match for a dropped row (DocumentInspection.tsx `documentsMayBeShort`).
    assert [s for s in out.skipped if re.match(r"^listed\.heads: \d+ ", s)]
    assert not out.listed_complete


@pytest.mark.asyncio
async def test_under_postgres_a_listing_whose_every_row_moved_reads_nothing_more(
    stubs: Stubs, authority: _Authority
) -> None:
    """Every listed row rewritten or deleted in the authority: nothing is listed, no
    chunk, version or job read runs for an empty listing, and `skipped` counts both."""
    _whole(stubs)
    authority.served = {"docs/b.md": (10, False), "docs/b.md#v2": (4, True)}
    out = await ki.handle_knowledge_inspect(_inp())
    assert out.listed == [] and not out.listed_complete
    assert not {"document_chunks", "document_retired_versions", "source_jobs"} & set(stubs.calls)
    assert any(s.startswith("listed.heads: 2 document(s) ") for s in out.skipped)


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", ["down", "error"])
async def test_under_postgres_a_failed_listing_check_lists_clickhouses_rows(
    stubs: Stubs, authority: _Authority, monkeypatch: pytest.MonkeyPatch, failure: str
) -> None:
    """The count answered but the listing's check did not: the rows are listed as
    ClickHouse holds them, the failure is named once, and the listing is not complete.
    Postgres down there is said as an outage, and the memory sections do not wait on it
    again."""
    from server.core import pg
    from server.memory.app.search import pg_validation

    async def no_wait(*_: object) -> bool:
        raise AssertionError("the memory sections' wait is not tried against a dead pool")

    _whole(stubs)
    if failure == "down":
        authority.served = pg.PostgresUnavailableError()
        monkeypatch.setattr(pg_validation, "admit", no_wait)
    else:
        authority.served = ValueError("bad row")
    out = await ki.handle_knowledge_inspect(_inp())
    assert [d.source_uri for d in out.listed] == ["docs/b.md", "docs/b.md#v2"]
    expected = (
        [s for s in out.skipped if s.startswith("documents.projection: POSTGRES_UNAVAILABLE: ")]
        if failure == "down"
        else [s for s in out.skipped if s == "listed.heads: ValueError"]
    )
    assert len(expected) == 1
    assert not out.listed_complete


@pytest.mark.asyncio
async def test_under_postgres_jobs_clickhouse_holds_at_an_older_version_are_counted(
    stubs: Stubs, authority: _Authority
) -> None:
    """Jobs whose latest version ClickHouse does not hold are counted in `skipped`, the
    ingestion sections still answer from ClickHouse, and the document listing is not
    affected."""
    _whole(stubs)
    authority.jobs = (2, False)
    out = await ki.handle_knowledge_inspect(_inp())
    lines = [s for s in out.skipped if s.startswith("ingestions.projection: ")]
    assert lines == [
        "ingestions.projection: 2 ingestion job(s) whose latest state ClickHouse does not "
        "hold (an ended one's until it expires); the ingestion sections and the listed jobs "
        "may miss them or show an older state"
    ]
    assert out.ingestions.sources is not None and stubs.calls["source_jobs"]
    assert out.listed_complete


@pytest.mark.asyncio
async def test_under_postgres_a_full_job_page_says_the_comparison_was_bounded(
    stubs: Stubs, authority: _Authority
) -> None:
    from server.knowledge.app import ingest_jobs

    _whole(stubs)
    authority.jobs = (0, True)
    out = await ki.handle_knowledge_inspect(_inp())
    page = ingest_jobs.UNPROJECTED_PAGE
    (line,) = [s for s in out.skipped if s.startswith("ingestions.projection: ")]
    assert line == (
        f"ingestions.projection: at most {page} open jobs and at most {page} of the most "
        "recently saved non-pending ones were compared with ClickHouse"
    )
    # The dashboard's one exception (DocumentInspection.tsx `jobsMayBeOlder`).
    assert line.startswith(ki.JOBS_BOUNDED)


@pytest.mark.asyncio
async def test_under_postgres_the_job_sections_bind_the_cancels_postgres_holds(
    stubs: Stubs, authority: _Authority
) -> None:
    """The open jobs with a cancel are read once from Postgres and bound into every job
    read of the report; a page that holds more is said."""
    _whole(stubs)
    authority.cancels = (["job-2"], True)
    out = await ki.handle_knowledge_inspect(_inp())
    for read in ("ingestion_health", "sources_without_document", "source_jobs"):
        ((*_, kw),) = stubs.calls[read]
        assert kw["cancels"] == ["job-2"], read
    assert [s for s in out.skipped if s.startswith("ingestions.cancels")] == [
        f"ingestions.cancels: more than {ki.CANCELS_PAGE} open jobs carry a cancel; the "
        "ingestion sections and the listed jobs show the other cancelled jobs as pending"
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", ["down", "error"])
async def test_under_postgres_cancels_that_cannot_be_read_bind_none_and_are_said_once(
    stubs: Stubs, authority: _Authority, failure: str
) -> None:
    """The cancels are read with the job comparison: one that fails is said as that
    comparison's failure, an outage once, and the job sections bind no cancel."""
    from server.core import pg

    _whole(stubs)
    authority.cancels = pg.PostgresUnavailableError() if failure == "down" else ValueError()
    out = await ki.handle_knowledge_inspect(_inp())
    for read in ("ingestion_health", "sources_without_document", "source_jobs"):
        ((*_, kw),) = stubs.calls[read]
        assert kw["cancels"] == [], read
    reason = "POSTGRES_UNAVAILABLE" if failure == "down" else "ValueError"
    assert [s for s in out.skipped if s.startswith("ingestions.")] == [_not_compared(reason)]


@pytest.mark.asyncio
async def test_under_clickhouse_the_job_sections_read_its_cancels_table(stubs: Stubs) -> None:
    _whole(stubs)
    await ki.handle_knowledge_inspect(_inp())
    for read in ("ingestion_health", "sources_without_document", "source_jobs"):
        ((*_, kw),) = stubs.calls[read]
        assert kw["cancels"] is None, read


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", ["down", "error"])
async def test_under_postgres_a_failed_job_comparison_reads_the_jobs_on(
    stubs: Stubs, authority: _Authority, monkeypatch: pytest.MonkeyPatch, failure: str
) -> None:
    """The comparison failed: the job sections answer from ClickHouse, and the failure is
    named once. Postgres down there is said as an outage, and nothing after it asks
    Postgres again."""
    from server.core import pg
    from server.memory.app.search import pg_validation

    async def no_wait(*_: object) -> bool:
        raise AssertionError("the memory sections' wait is not tried against a dead pool")

    _whole(stubs)
    if failure == "down":
        authority.jobs = pg.PostgresUnavailableError()
        authority.served = AssertionError("the listing's check is not tried against a dead pool")
        monkeypatch.setattr(pg_validation, "admit", no_wait)
    else:
        authority.jobs = ValueError("bad row")
    out = await ki.handle_knowledge_inspect(_inp())
    assert out.ingestions.sources is not None
    if failure == "down":
        outages = [
            s for s in out.skipped if s.startswith("documents.projection: POSTGRES_UNAVAILABLE: ")
        ]
        assert len(outages) == 1
        assert not [s for s in out.skipped if s.startswith("listed.heads")]
        # Said under the section's own name too: nothing was compared.
        assert [s for s in out.skipped if s.startswith("ingestions.projection")] == [
            _not_compared("POSTGRES_UNAVAILABLE")
        ]
        assert not out.listed_complete
    else:
        assert [s for s in out.skipped if s.startswith("ingestions.projection")] == [
            _not_compared("ValueError")
        ]
        assert out.listed_complete


@pytest.mark.asyncio
async def test_unprojected_counts_jobs_clickhouse_holds_older_or_not_at_all(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.knowledge.app import ingest_jobs
    from server.knowledge.store import ingestions, pg_jobs

    asked: list[Any] = []

    async def held(org: str, ns: str, limit: int) -> tuple[dict[str, int], bool]:
        asked.append(limit)
        return {"a": 3, "b": 2, "c": 1}, True

    async def projected(org: str, ns: str, ids: list[str]) -> dict[str, int]:
        asked.append(ids)
        return {"a": 3, "b": 1}  # b behind, c not projected

    monkeypatch.setattr(pg_jobs, "versions", held)
    monkeypatch.setattr(ingestions, "versions", projected)
    assert await ingest_jobs.unprojected("o", "n") == (2, True)
    assert asked == [ingest_jobs.UNPROJECTED_PAGE, ["a", "b", "c"]]


@pytest.mark.asyncio
@pytest.mark.parametrize(("found", "more"), [((2, 2), False), ((3, 1), True), ((1, 3), True)])
async def test_postgres_job_versions_read_open_and_newest_saved_jobs_on_their_indexes(
    monkeypatch: pytest.MonkeyPatch, found: tuple[int, int], more: bool
) -> None:
    """Each read asks one more than the page: one that finds it says there are more,
    and only the page of each is compared. A job both reads find counts once."""
    from server.core import pg
    from server.knowledge.domain.owed_originals import OPEN_JOB
    from server.knowledge.store import pg_jobs

    calls: list[tuple[str, tuple[Any, ...]]] = []
    answers = iter(
        [
            [{"ingestion_id": f"open{n}", "version": n} for n in range(found[0])],
            # open0 saved between the two statements: the later read's version is compared.
            [{"ingestion_id": "open0", "version": 9}]
            + [{"ingestion_id": f"saved{n}", "version": n} for n in range(found[1] - 1)],
        ]
    )

    async def fetch(sql: str, *args: Any) -> list[dict[str, Any]]:
        calls.append((" ".join(sql.split()), args))
        return next(answers)

    monkeypatch.setattr(pg, "fetch", fetch)
    got, said_more = await pg_jobs.versions("o", "n", 2)
    assert said_more is more
    assert set(got) == {f"open{n}" for n in range(min(found[0], 2))} | {
        f"saved{n}" for n in range(min(found[1], 2) - 1)
    }
    assert got["open0"] == 9
    (open_sql, open_args), (saved_sql, saved_args) = calls
    assert open_args == saved_args == ("o", "n", 3)
    assert "org = $1 AND namespace = $2" in open_sql and OPEN_JOB in open_sql
    # knowledge_jobs_open's predicate and order: its LIMIT is an index scan.
    assert pg_jobs._LIVE in open_sql
    assert open_sql.endswith("ORDER BY source_uri, created_at, ingestion_id LIMIT $3")
    # knowledge_jobs_served's predicate, in its order.
    assert "state <> 'pending'" in saved_sql and pg_jobs._LIVE in saved_sql
    assert saved_sql.endswith("ORDER BY updated_at DESC LIMIT $3")


@pytest.mark.asyncio
async def test_clickhouse_job_versions_are_read_by_namespace_and_id_in_batches() -> None:
    """In key order, in chunks that fit one form field."""
    from clickhouse_connect.driver.binding import format_bind_value

    from server.core.ch_params import FIELD_BYTES
    from server.knowledge.store import ingestions

    ids = [str(uuid.uuid4()) for _ in range(2001)]
    ch = RecordingCH().on("knowledge_ingestions FINAL", [{"id": ids[0], "version": 4}])
    got = await ingestions.versions("o", "n", ids, ch=ch)
    assert got == {ids[0]: 4}
    assert len(ch.calls) == 2  # 2,001 rendered ids are more than one field holds
    assert "ingestion_id IN {ids:Array(UUID)}" in ch.calls[0].sql
    sent = [i for call in ch.calls for i in call.params["ids"]]
    assert sent == sorted(ids, key=ingestions.uuid_key_order)
    for call in ch.calls:
        assert (call.params["org"], call.params["ns"]) == ("o", "n")
        assert len(format_bind_value(call.params["ids"]).encode()) <= FIELD_BYTES
    assert await ingestions.versions("o", "n", [], ch=ch) == {}
    assert len(ch.calls) == 2  # no ids, no read


@pytest.mark.asyncio
async def test_under_postgres_an_outage_after_the_job_comparison_says_nothing_of_the_jobs(
    stubs: Stubs, authority: _Authority, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The comparison answered (nothing behind) and the listing's check found Postgres
    down: the outage is said, and nothing about the jobs, which were compared."""
    from server.core import pg
    from server.memory.app.search import pg_validation

    async def no_wait(*_: object) -> bool:
        raise AssertionError("the memory sections' wait is not tried against a dead pool")

    _whole(stubs)
    authority.served = pg.PostgresUnavailableError()
    monkeypatch.setattr(pg_validation, "admit", no_wait)
    out = await ki.handle_knowledge_inspect(_inp())
    assert authority.jobs_reads == 1
    assert [s for s in out.skipped if s.startswith("documents.projection: POSTGRES_UNAVAILABLE")]
    assert not [s for s in out.skipped if s.startswith("ingestions.projection")]


@pytest.mark.asyncio
async def test_postgres_job_versions_of_an_unstorable_key_read_nothing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A namespace Postgres cannot store holds no job there: nothing to compare."""
    from server.core import pg
    from server.knowledge.store import pg_jobs

    async def fetch(*_: object) -> list[dict[str, Any]]:
        raise AssertionError("no read for a key Postgres cannot store")

    monkeypatch.setattr(pg, "fetch", fetch)
    assert await pg_jobs.versions("o", "n\x00s", 5) == ({}, False)


def test_job_ids_sort_as_clickhouse_orders_a_uuid_key() -> None:
    """Five ids in the order `ORDER BY ingestion_id` returned them from ClickHouse 26.10:
    a batch of neighbours reads one stretch of the namespace's granules."""
    from server.knowledge.store import ingestions

    by_clickhouse = [
        "089cd1c7-4287-45ba-8000-0ada4721feb5",
        "46868193-7cc9-42cb-8000-0fa1857273c4",
        "ee81a148-3022-4561-8000-3938b0007b03",
        "55f6022b-7a18-4eca-8000-532b2d4f8eb5",
        "779c8795-b3af-455f-8000-6b066abed91f",
    ]
    assert sorted(reversed(by_clickhouse), key=ingestions.uuid_key_order) == by_clickhouse
    # Ids sharing their last 8 bytes, in the order ClickHouse 26.10 returned them.
    tied = [
        "00000001-0000-4000-8000-000000000001",
        "7fffffff-0000-4000-8000-000000000001",
        "ffffffff-0000-4000-8000-000000000001",
    ]
    assert sorted(reversed(tied), key=ingestions.uuid_key_order) == tied


def test_the_dashboard_keys_on_the_servers_job_line_names() -> None:
    """DocumentInspection.tsx `jobsMayBeOlder` spells the prefixes it keys on."""
    from pathlib import Path

    page = Path(__file__).parents[2] / "frontend/src/views/assistant/DocumentInspection.tsx"
    text = page.read_text(encoding="utf-8")
    assert f'"{ki.INGESTIONS_PROJECTION}: "' in text
    assert f'"{ki.JOBS_BOUNDED}"' in text


@pytest.mark.skipif(clickhouse_local.CLICKHOUSE is None, reason="clickhouse binary not installed")
def test_job_ids_sort_as_clickhouse_local_orders_uuids() -> None:
    from server.knowledge.store import ingestions

    # Ids sharing their last 8 bytes too: their first 8 then decide.
    tied = [f"{n:08x}-0000-4000-8000-000000000001" for n in (0xFFFFFFFF, 1, 0x7FFFFFFF)]
    ids = [str(uuid.uuid4()) for _ in range(300)] + tied
    rows = clickhouse_local.run(
        [],
        "SELECT toString(u) AS id FROM (SELECT arrayJoin({ids:Array(UUID)}) AS u) ORDER BY u",
        {"ids": ids},
    )
    assert [r["id"] for r in rows] == sorted(ids, key=ingestions.uuid_key_order)


@pytest.mark.asyncio
async def test_under_postgres_a_clickhouse_outage_at_the_job_comparison_fails_the_call(
    stubs: Stubs, authority: _Authority
) -> None:
    """ClickHouse down or overloaded fails the report, as any section's read does."""
    _whole(stubs)
    authority.jobs = BackendUnavailableError("ClickHouse is down")
    with pytest.raises(BackendUnavailableError):
        await ki.handle_knowledge_inspect(_inp())


@pytest.mark.asyncio
async def test_a_withheld_copy_answers_as_a_missing_document(stubs: Stubs) -> None:
    """Fails when the inspection names a copy of a source nobody verified within the
    bound: when the statement of the listed documents is not told to leave the source
    out, so its page of the newest documents could hold nothing but withheld copies, or
    in a finding's samples. The totals count what is stored, so they still count it."""
    from tests.unit.withheld_copies import SOURCE_ID, withhold

    before = await ki.handle_knowledge_inspect(_inp(sample_limit=5))
    uri = withhold("o", "ns")
    stubs.answers["chunk_health"] = _health(
        without_chunks=([uri, "docs/empty.md"], [uri]),
        other_model=(["a", "b", "c"], ["b", "c"]),
        mixed_versions=(["docs/b.md"], []),
    )
    ingest = dict(INGEST_HEALTH)
    code = next(iter(store.INGEST_CHECKS))
    ingest[f"{code}_samples"] = [(uri, "job-withheld"), *ingest[f"{code}_samples"]]
    stubs.answers["ingestion_health"] = ingest
    stubs.answers["extraction_health"] = {
        **EXTRACTION,
        "incomplete_uris": [uri, *EXTRACTION["incomplete_uris"]],
    }
    stubs.answers["sources_without_document"] = [
        {**WITHOUT_DOCUMENT[0], "source_uri": uri},
        *WITHOUT_DOCUMENT,
    ]
    stubs.calls.clear()

    out = await ki.handle_knowledge_inspect(_inp(sample_limit=5))
    assert [d.source_uri for d in out.listed] == [d.source_uri for d in before.listed]
    ((_org, _ns, listing),) = stubs.calls["newest_documents"]
    params: dict[str, Any] = {}
    assert listing["exclude"](params) and params["wh_pairs"] == [("ns", SOURCE_ID)]
    named = [
        *(u for f in out.findings for u in (*f.samples, *f.ingested_samples)),
        *(u for f in out.ingest_findings for u in f.samples),
        *(s.source_uri for s in out.ingestions.without_document_listed),
    ]
    assert uri not in named and "job-withheld" not in repr(out.ingest_findings)
    without = next(f for f in out.findings if f.code == "documents_without_chunks")
    # Counted, not named: the samples no longer hold every match.
    assert (without.count, without.samples, without.samples_complete) == (
        2,
        ["docs/empty.md"],
        False,
    )
    assert (without.ingested, without.ingested_samples) == (1, [])
    assert out.documents == before.documents and out.chunks == before.chunks


@pytest.mark.asyncio
async def test_a_section_whose_postgres_read_finds_the_pool_full_is_skipped() -> None:
    """A full pool is a section's failure, as an outage is; ClickHouse down still fails
    the call."""
    from server.core import pg

    run = ki._Inspect(_inp())

    async def busy() -> int:
        raise pg.PgPoolBusyError("busy")

    async def gone() -> int:
        raise BackendUnavailableError("down")

    assert await run.guarded("documents", busy, 0) == 0
    assert run.skipped == ["documents: PgPoolBusyError"]
    with pytest.raises(BackendUnavailableError):
        await run.guarded("documents", gone, 0)


def _document_finding(code: str, count: int = 1) -> DocumentFinding:
    return DocumentFinding(
        code=code,
        kind="contract_violation",
        rule_version=1,
        source_op="knowledge.inspect",
        severity="warning",
        count=count,
        sample_limit=20,
        samples=["docs/b.md"],
        share=0.5,
        samples_complete=True,
        sections=[FindingSection(source_uri="docs/b.md", section="Setup", detail="d", line=3)],
        detail="d",
        remedy="r",
    )


@pytest.mark.asyncio
async def test_the_document_checks_follow_the_chunk_checks_in_order(
    stubs: Stubs, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when the document check's findings or rules come before the chunk checks', a
    repository's precision is not served beside its totals, or the two read each
    repository's mark namespaces apart."""
    precision = RepoPrecision(
        confirms=ConfirmShares(confirms=3, by_person=1, by_agent=2), open_over_window=4
    )
    stubs.checks = DocumentChecks(
        findings=[_document_finding(c) for c in CODES],
        rules_run=list(CODES),
        precision={"a1b2c3d4e5": precision},
    )
    checked = CheckStateOut(repo="a1b2c3d4e5", state="checked")
    repos = [RepoAnchorTotals(repo="a1b2c3d4e5", checked=checked)]
    totals_read: list[Any] = []

    async def repositories(*args: Any) -> list[RepoAnchorTotals]:
        totals_read.append(args[-1])
        return repos

    monkeypatch.setattr(ki.inspect_living, "repositories", repositories)
    out = await ki.handle_knowledge_inspect(_inp())
    codes = [f.code for f in out.findings]
    assert codes[-len(CODES) :] == list(CODES)
    assert codes[: -len(CODES)] and set(codes[: -len(CODES)]) <= {*ki._CHECKS, ki.TEXT_RANKING}
    ran = out.coverage.rules_run
    assert ran[ran.index(CODES[0]) :][: len(CODES)] == list(CODES) and out.coverage.complete
    assert max(ran.index(c) for c in ki._CHECKS) < ran.index(CODES[0])
    ((*_, kw),) = stubs.calls["run_checks"]
    assert kw.pop("hides").__func__ is ki._Inspect.hides
    shared = kw.pop("mark_namespaces")
    assert isinstance(shared, ki.marks_read.MarkNamespaces) and totals_read == [shared]
    assert kw == {
        "codes": CODES,
        "sample_limit": 20,
        "source_uri": "",
        "after": None,
        "budgets": check_rules.Budgets(),
        "full": False,
    }
    assert [t.precision for t in out.repositories] == [precision]


@pytest.mark.asyncio
async def test_a_skipped_document_check_rule_leaves_the_report_incomplete(stubs: Stubs) -> None:
    stubs.checks = DocumentChecks(
        rules_run=["anchor_broken"],
        rules_skipped={"anchor_invalid": "TypeError"},
        skipped=["anchor_invalid: TypeError"],
    )
    out = await ki.handle_knowledge_inspect(_inp())
    assert out.coverage.rules_skipped == ["anchor_invalid"] and not out.coverage.complete
    assert "anchor_invalid: TypeError" in out.skipped


@pytest.mark.asyncio
async def test_a_failed_document_check_skips_every_code(stubs: Stubs) -> None:
    stubs.checks = ValueError("bad row")
    out = await ki.handle_knowledge_inspect(_inp())
    assert out.coverage.rules_skipped == list(CODES)
    assert "document_checks: ValueError" in out.skipped


@pytest.mark.asyncio
async def test_a_namespace_of_copies_served_per_reader_is_not_checked(
    stubs: Stubs, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when the document check reads a namespace whose documents are copies served
    per reader, or reads as clean there."""

    async def prepare(org: str, namespaces: list[str]) -> Any:
        return SimpleNamespace(marked=True)

    monkeypatch.setattr(ki.source_access, "prepare", prepare)
    out = await ki.handle_knowledge_inspect(_inp(sample_limit=0))
    assert "run_checks" not in stubs.calls
    assert out.coverage.rules_skipped == list(CODES) and not out.coverage.complete
    assert f"document_checks: {ki._COPIES}" in out.skipped
    found = await ki.handle_knowledge_inspect(_inp(finding="anchor_broken"))
    assert "run_checks" not in stubs.calls and found.coverage.rules_skipped == ["anchor_broken"]


@pytest.mark.asyncio
async def test_one_finding_is_reported_alone_from_its_cursor(stubs: Stubs) -> None:
    """Fails when a report of one finding reads another section, runs another code, or
    resumes anywhere but after the cursor's key."""
    stubs.checks = DocumentChecks(
        findings=[_document_finding("document_link_broken")], rules_run=["document_link_broken"]
    )
    key = ("docs/b.md", 7)
    cursor = check_rules.encode_cursor("document_link_broken", 1, key)
    out = await ki.handle_knowledge_inspect(
        _inp(
            finding="document_link_broken",
            sample_cursor=cursor,
            source_uri="docs/b.md",
            document_budget_bytes=4096,
            section_budget_bytes=1024,
        )
    )
    assert set(stubs.calls) == {"run_checks"}
    ((*_, kw),) = stubs.calls["run_checks"]
    assert kw.pop("hides").__func__ is ki._Inspect.hides
    assert isinstance(kw.pop("mark_namespaces"), ki.marks_read.MarkNamespaces)
    assert kw == {
        "codes": ["document_link_broken"],
        "sample_limit": 20,
        "source_uri": "docs/b.md",
        "after": key,
        "budgets": check_rules.Budgets(4096, 1024),
        "full": True,
    }
    assert [f.code for f in out.findings] == ["document_link_broken"] and out.listed == []
    assert out.coverage.rules_run == ["document_link_broken"]
    assert out.skipped and all(line.endswith(": not read for one finding") for line in out.skipped)
    assert "listed: not read for one finding" in out.skipped
    assert "findings: not read for one finding" not in out.skipped  # it holds the finding


@pytest.mark.asyncio
async def test_under_postgres_a_report_of_one_finding_says_what_clickhouse_lacks(
    stubs: Stubs, authority: _Authority
) -> None:
    """A page read right after a fix is told of the commits ClickHouse does not hold yet,
    as the full and one-document reports are."""
    stubs.checks = DocumentChecks(
        findings=[_document_finding("anchor_broken")], rules_run=["anchor_broken"]
    )
    authority.unpublished = (1, 0)
    out = await ki.handle_knowledge_inspect(_inp(finding="anchor_broken", source_uri="docs/b.md"))
    assert [s for s in out.skipped if s.startswith("documents.projection: 1 document commit")]


@pytest.mark.parametrize(
    ("fields", "reason", "extra"),
    [
        (
            {"sample_cursor": "abc"},
            "field_combination",
            {"fields": ["sample_cursor", "finding"]},
        ),
        ({"finding": "near_miss"}, "unknown_finding", {"codes": list(CODES)}),
        ({"finding": "anchor_broken", "sample_cursor": "not a cursor"}, "bad_cursor", {}),
        # a cursor of another finding, and one whose key is not that finding's
        (
            {
                "finding": "anchor_broken",
                "sample_cursor": check_rules.encode_cursor("derived_from_gone", 1, ("a", "1")),
            },
            "bad_cursor",
            {},
        ),
        (
            {
                "finding": "anchor_invalid",
                "sample_cursor": check_rules.encode_cursor("anchor_invalid", 1, ("a", "1")),
            },
            "bad_cursor",
            {},
        ),
    ],
)
@pytest.mark.asyncio
async def test_a_finding_or_cursor_the_check_cannot_answer_is_a_422(
    stubs: Stubs, fields: dict[str, Any], reason: str, extra: dict[str, Any]
) -> None:
    with pytest.raises(ValidationError) as caught:
        await ki.handle_knowledge_inspect(_inp(**fields))
    assert caught.value.status_code == 422
    assert caught.value.extra == {"reason": reason, **extra}
    assert stubs.calls == {}


def _text(
    path: str = "docs/a.md", content: str = "# A\n", repo: str = "acme/app"
) -> dict[str, str]:
    return {"repo": repo, "repo_path": path, "content": content}


@pytest.mark.asyncio
async def test_check_texts_answer_alone(stubs: Stubs) -> None:
    """Fails when a check of a checkout's texts reads a section of the namespace, answers
    out of the order the texts were sent in, or drops what the check did not check."""
    texts = [_text("docs/b.md"), _text("README.md", repo="other")]
    out = await ki.handle_knowledge_inspect(_inp(check_texts=texts))
    assert set(stubs.calls) == {"check_texts"}
    assert [(r.repo, r.repo_path) for r in out.check_results] == [
        ("acme/app", "docs/b.md"),
        ("other", "README.md"),
    ]
    assert out.findings == [] and out.listed == []
    assert out.skipped[0] == TEXTS_CUT
    assert "listed: not read with check_texts" in out.skipped
    assert all(line.endswith(": not read with check_texts") for line in out.skipped[1:])


@pytest.mark.parametrize(
    ("fields", "extra"),
    [
        ({"source_uri": "docs/a.md"}, {"fields": ["check_texts", "source_uri"]}),
        (
            {"finding": "anchor_broken", "sample_cursor": "abc"},
            {"fields": ["check_texts", "finding", "sample_cursor"]},
        ),
    ],
)
@pytest.mark.asyncio
async def test_check_texts_with_another_modes_field_are_refused(
    stubs: Stubs, fields: dict[str, Any], extra: dict[str, Any]
) -> None:
    with pytest.raises(ValidationError) as caught:
        await ki.handle_knowledge_inspect(_inp(check_texts=[_text()], **fields))
    assert caught.value.extra == {"reason": "field_combination", **extra}
    assert "answered alone" in caught.value.message
    assert stubs.calls == {}


@pytest.mark.asyncio
async def test_check_texts_over_one_mib_are_refused(stubs: Stubs) -> None:
    """Fails when one call parses more than 1 MiB of text: the bound is on the UTF-8
    bytes of all the texts, so 50 texts each under it can pass it together."""
    half = "é" * (check_rules.CHECK_TEXTS_BYTES_MAX // 4)  # 2 bytes a character
    at_bound = [_text("a.md", half), _text("b.md", half)]
    await ki.handle_knowledge_inspect(_inp(check_texts=at_bound))
    with pytest.raises(ValidationError) as caught:
        await ki.handle_knowledge_inspect(_inp(check_texts=[*at_bound, _text("c.md", "x")]))
    total = check_rules.CHECK_TEXTS_BYTES_MAX + 1
    assert caught.value.extra == {
        "reason": "check_texts_too_large",
        "limit_bytes": check_rules.CHECK_TEXTS_BYTES_MAX,
        "total_bytes": total,
    }
    assert caught.value.message == (
        f"check_texts hold {total} bytes of text; one call takes at most 1048576: send them "
        "in batches"
    )
    assert len(stubs.calls["check_texts"]) == 1


def test_a_repo_path_over_1024_characters_is_refused_by_the_wire_model() -> None:
    _inp(check_texts=[_text("x" * check_rules.REPO_PATH_CHARS_MAX)])
    with pytest.raises(pydantic.ValidationError):
        _inp(check_texts=[_text("x" * (check_rules.REPO_PATH_CHARS_MAX + 1))])


@pytest.mark.parametrize(
    "path", ["/abs.md", "a/../b.md", "a//b.md", "./a.md", "a\\b.md", "a\tb.md"]
)
@pytest.mark.asyncio
async def test_a_bad_repo_path_is_refused_with_its_index(stubs: Stubs, path: str) -> None:
    with pytest.raises(ValidationError) as caught:
        await ki.handle_knowledge_inspect(_inp(check_texts=[_text(), _text(path)]))
    assert caught.value.extra == {"reason": "bad_repo_path", "index": 1}
    assert caught.value.message.startswith("check_texts[1]: repo_path ")
    assert stubs.calls == {}
