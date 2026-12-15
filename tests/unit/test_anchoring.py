"""`anchoring`: resolving a revision's declarations on the code index, the warnings the
writer is answered, the fast path that plans nothing but a record whose link warnings
changed, and no mark opening on a document another one replaces. The registry, the code
index and the stores are in-memory fakes."""

from __future__ import annotations

import asyncio
import json
import time
from collections.abc import Callable, Sequence
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from server.code.app import memory_links, repo_scope
from server.code.app.repo_scope import AnchorTarget, Repository
from server.code.domain.anchor import Definition
from server.code.domain.anchor_globs import matches_re2
from server.code.domain.index import repo_documents
from server.core.hashing import sha256_document_text
from server.knowledge.app import anchor_views, anchoring
from server.knowledge.app.document_rules import NamespaceAnchorRules
from server.knowledge.domain import hidden_text
from server.knowledge.domain.anchor_grammar import (
    PARSE_VERSION,
    WARNINGS_MAX,
    AnchorWarning,
    AutoPolicy,
)
from server.knowledge.domain.anchor_rows import AnchorRow
from server.knowledge.domain.document_links import UNVERIFIED, LinkWarning
from server.knowledge.domain.frontmatter import read_frontmatter
from server.knowledge.domain.hidden_text import Part
from server.knowledge.domain.marks import Mark
from server.knowledge.domain.md_links import LINKS_MAX
from server.knowledge.domain.sections import SectionLookup, from_record
from server.knowledge.domain.sources import SYNC_WORKER_ACTOR
from server.knowledge.store import (
    document_anchors,
    document_links,
    document_marks,
    document_parses,
)
from server.knowledge.store.document_marks import DocIdentity
from server.knowledge.store.document_parses import ParseRow
from server.knowledge.store.documents import DocumentRow

ORG = "acme"
BILLING = Repository("0123456789", "acme/billing", "acme-billing")
PRIVATE = Repository("abcdef0123", "acme/private", "acme-private")
HEAD = "c" * 40
PRIVATE_HEAD = "d" * 40
PRIVATE_NEXT = "e" * 40
T0 = datetime(2026, 1, 5, 12, 0, tzinfo=UTC)


_ANON = DocIdentity("-", "-", "-")


class _World:
    """The registry, the code index and the stored rows the fakes answer from."""

    def __init__(self) -> None:
        self.repos = {BILLING.repo_id: BILLING, PRIVATE.repo_id: PRIVATE}
        self.heads = {BILLING.repo_id: HEAD, PRIVATE.repo_id: HEAD}
        self.defs = [
            Definition("src/billing.py", "charge", "charge", start_line=3, end_line=9),
            Definition(
                "src/billing.py", "Invoice", "Invoice", start_line=12, end_line=40, kind="class"
            ),
            Definition("src/billing.py", "Invoice.total", "total", start_line=20, end_line=25),
            Definition("src/refund.py", "refund", "refund", start_line=1, end_line=5),
            Definition("src/a.py", "dup", "dup", start_line=1, end_line=2),
            Definition("src/b.py", "dup", "dup", start_line=1, end_line=2),
        ]
        self.files = {"src/billing.py", "src/refund.py", "src/a.py", "src/b.py"}
        self.indexed = {BILLING.code_namespace}  # the code namespaces holding defs and files
        self.only: dict[str, str] = {}  # path -> the one indexed code namespace holding it
        self.private_defs: list[Definition] = []  # what PRIVATE's index defines
        self.records: dict[str, ParseRow] = {}
        self.rows: list[AnchorRow] = []
        self.marks: list[Mark] = []  # the open marks
        self.namespace_rules = NamespaceAnchorRules()
        self.tips: dict[str, str] = {}  # the fetched tip, when the index trails it
        self.options: dict[str, repo_documents.Options] = {}

    def holds(self, code_namespace: str, path: str) -> bool:
        return (
            code_namespace in self.indexed and self.only.get(path, code_namespace) == code_namespace
        )

    def store(self, plan: anchoring.RevisionPlan) -> None:
        if plan.parse is not None:
            self.records[plan.source_uri] = plan.parse
        for t in plan.marks.transitions:
            self.marks = [m for m in self.marks if m.mark_id != t.after.mark_id]
            self.marks += [t.after] if t.after.open else []
        keys = {r["anchor_key"] for r in plan.anchors}
        self.rows = [r for r in self.rows if r["anchor_key"] not in keys] + plan.anchors


@pytest.fixture
def world(monkeypatch: pytest.MonkeyPatch) -> _World:
    w = _World()

    def resolve(org: str, ref: str) -> Repository | None:
        return next((r for r in w.repos.values() if ref in (r.name, r.code_namespace)), None)

    async def targets(org: str, ids: Sequence[str]) -> dict[str, AnchorTarget]:
        return {
            rid: AnchorTarget(
                w.repos[rid],
                w.heads.get(rid, ""),
                w.tips.get(rid, ""),
                w.options.get(rid, repo_documents.Options()),
            )
            for rid in dict.fromkeys(ids)
            if rid in w.repos
        }

    async def candidates(org: str, ns: str, *, names: list[str]) -> list[Definition]:
        private = w.private_defs if ns == PRIVATE.code_namespace else []
        held = [d for d in w.defs if w.holds(ns, d.path)]
        return [d for d in [*held, *private] if d.name in names]

    async def present(org: str, ns: str, paths: Sequence[str]) -> set[str]:
        return {p for p in set(paths) & w.files if w.holds(ns, p)}

    async def glob_hits(org: str, ns: str, globs: Sequence[tuple[str, str]]) -> set[int]:
        return {
            i
            for i, (prefix, re2) in enumerate(globs)
            if any(f.startswith(prefix) and matches_re2(re2, f) and w.holds(ns, f) for f in w.files)
        }

    async def records(org: str, ns: str, uris: Sequence[str]) -> dict[str, ParseRow]:
        return {u: w.records[u] for u in uris if u in w.records}

    async def for_documents(
        org: str,
        ns: str,
        uris: Sequence[str],
        *,
        code_namespaces: Sequence[str],
        with_tombstones: bool = True,
    ) -> dict[str, list[AnchorRow]]:
        found: dict[str, list[AnchorRow]] = {}
        for r in w.rows:
            if r["code_namespace"] in code_namespaces and (
                with_tombstones or r["tombstoned_at"] is None
            ):
                found.setdefault(r["source_uri"], []).append(r)
        return found

    async def open_marks(
        org: str, docs: Sequence[tuple[str, str]]
    ) -> dict[tuple[str, str], list[Mark]]:
        return {d: [m for m in w.marks if (m.namespace, m.source_uri) == d] for d in docs}

    def trunk(org: str, ns: str) -> str:
        return ns if ns == BILLING.code_namespace else ""

    async def namespace_rules(org: str, ns: str) -> NamespaceAnchorRules:
        return w.namespace_rules

    async def unreplaced(org: str, docs: Sequence[tuple[str, str]]) -> set[tuple[str, str]]:
        return set()  # no live document replaces any of them

    monkeypatch.setattr(anchoring, "repositories_by_id", lambda org: dict(w.repos))
    monkeypatch.setattr(anchoring, "resolve_repository", resolve)
    monkeypatch.setattr(anchoring, "anchor_targets", targets)
    monkeypatch.setattr(anchoring, "trunk_namespace_of", trunk)
    monkeypatch.setattr(anchoring, "anchor_rules_of", namespace_rules)
    monkeypatch.setattr(anchoring, "namespace_repo_tag", lambda org, ns: f"repo:{BILLING.repo_id}")
    monkeypatch.setattr(memory_links, "candidates", candidates)
    monkeypatch.setattr(memory_links, "present_paths", present)
    monkeypatch.setattr(memory_links, "glob_hits", glob_hits)
    monkeypatch.setattr(document_parses, "records", records)
    monkeypatch.setattr(document_anchors, "for_documents", for_documents)
    monkeypatch.setattr(document_marks, "open_of_documents", open_marks)
    monkeypatch.setattr(document_links, "replaced", unreplaced)
    return w


def _doc(
    text: str,
    *,
    namespace: str = BILLING.code_namespace,
    version: int = 1,
    tags: Sequence[str] = (),
    actor: str = "ada",
    source_uri: str = "doc://guide.md",
) -> DocumentRow:
    return DocumentRow(
        org=ORG,
        namespace=namespace,
        source_uri=source_uri,
        doc_id="d1",
        content=text,
        **_titled("Guide", text),
        tags=list(tags),
        version=version,
        ingested_at=T0,
        actor=actor,
        revision=version,
    )


def _titled(title: str, text: str) -> dict[str, str]:
    """A row's title and its `content_sha256`, which loom.documents hashes from the title
    and the text."""
    return {"title": title, "content_sha256": sha256_document_text(f"{title}\n{text}")}


def _reads(*namespaces: str) -> anchoring.WriterReads:
    async def reads(code_namespace: str) -> bool:
        return code_namespace in namespaces

    return reads


async def _plan(
    row: DocumentRow,
    *,
    reads: anchoring.WriterReads | None = None,
    prior: DocumentRow | None = None,
    at: datetime = T0,
) -> anchoring.RevisionPlan:
    return await anchoring.plan_revision(
        row,
        writer="ada",
        writer_reads=_reads(BILLING.code_namespace) if reads is None else reads,
        at=at,
        close=anchoring.close_of(row, "ada", at, channel="http"),
        prior=prior,
    )


async def _reconciled(row: DocumentRow, at: datetime) -> anchoring.RevisionPlan:
    """The reconcile leg's plan of `row`: written by no principal, through the worker."""
    return await anchoring.plan_revision(
        row,
        writer="ada",
        writer_reads=None,
        at=at,
        close=anchoring.close_of(row, "ada", at, channel="worker"),
    )


def _unknown_tag(repo_id: str) -> AnchorWarning:
    return AnchorWarning("repository_unknown", f"repo:{repo_id}", detail="tag")


def _by_declared(plan: anchoring.RevisionPlan) -> dict[str, AnchorRow]:
    return {r["declared"]: r for r in plan.anchors if r["tombstoned_at"] is None}


def _counted_mark_reads(monkeypatch: pytest.MonkeyPatch) -> list[Sequence[tuple[str, str]]]:
    """The documents of each open-marks read from here on, answered by the world's fake."""
    reads: list[Sequence[tuple[str, str]]] = []
    open_of_documents = document_marks.open_of_documents

    async def counted(org: str, docs: Sequence[tuple[str, str]]) -> Any:
        reads.append(docs)
        return await open_of_documents(org, docs)

    monkeypatch.setattr(document_marks, "open_of_documents", counted)
    return reads


GUIDE = (
    "# Guide\n\n## Billing\n\n"
    "<!-- loom:covers src/billing.py#charge src/billing.py src/** -->\n\n"
    "Call `charge` and `refund`.\n"
)


async def test_declarations_resolve_on_the_index_at_its_head(world: _World) -> None:
    plan = await _plan(_doc(GUIDE))
    rows = _by_declared(plan)
    symbol = rows["src/billing.py#charge"]
    assert (symbol["state"], symbol["reason"], symbol["resolvable"]) == ("fresh", "", 1)
    assert (symbol["repo_id"], symbol["code_namespace"]) == (BILLING.repo_id, "acme-billing")
    assert (symbol["path"], symbol["qualified_name"], symbol["def_kind"]) == (
        "src/billing.py",
        "charge",
        "leaf",
    )
    assert (symbol["start_line"], symbol["end_line"], symbol["tracks"]) == (3, 9, 1)
    assert (symbol["anchored_commit"], symbol["checked_commit"]) == (HEAD, HEAD)
    file = rows["src/billing.py"]
    assert (file["state"], file["path"], file["qualified_name"]) == ("fresh", "src/billing.py", "")
    # the file defines `charge`, which its section anchors as a symbol; `refund` lives elsewhere
    assert (file["cited_names"], file["tracks"]) == ([], 0)
    glob = rows["src/**"]
    assert (glob["state"], glob["path"], glob["qualified_name"]) == ("fresh", "src/", "#subtree:")
    assert (glob["glob_class"], glob["glob_key"], glob["tracks"]) == ("subtree", "", 0)
    assert plan.outcome.warnings == []
    assert plan.read_index
    assert plan.parse is not None
    assert (plan.parse["repo_ids"], plan.parse["scope_via"]) == ([BILLING.repo_id], "trunk")
    assert plan.parse["explicit_anchors"] == 3


# `memory_links.candidates` itself: the fixture replaces it
_index_candidates = memory_links.candidates


class _Overloads:
    """The code index: `charge` overloaded in src/billing.py (lines 12-20, then 3-9) and
    defined once in src/b.py."""

    async def parser_definitions(self, org: str, ns: str, **_: Any) -> list[dict[str, Any]]:
        spans = (("src/billing.py", 12, 20), ("src/billing.py", 3, 9), ("src/b.py", 1, 2))
        return [
            {
                "path": path,
                "qualified_name": "charge",
                "name": "charge",
                "symbol_id": f"{path}:{start}",
                "start_line": start,
                "end_line": end,
            }
            for path, start, end in spans
        ]


async def test_the_overloads_of_a_name_in_a_file_are_one_candidate_spanning_them(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when a name's overloads in one file answer one of them, not the first start
    to the last end, or when a definition in another file joins them."""
    monkeypatch.setattr(memory_links, "CodeRepo", _Overloads)
    found = await _index_candidates(ORG, BILLING.code_namespace, names=["charge"])
    assert sorted((d.path, d.start_line, d.end_line) for d in found) == [
        ("src/b.py", 1, 2),
        ("src/billing.py", 3, 20),
    ]


async def test_an_anchor_on_an_overloaded_name_spans_its_overloads(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a symbol anchor on an overloaded name stores the lines of one overload:
    a change to any of them is a change to the code the section describes."""
    monkeypatch.setattr(memory_links, "candidates", _index_candidates)
    monkeypatch.setattr(memory_links, "CodeRepo", _Overloads)
    symbol = _by_declared(await _plan(_doc(GUIDE)))["src/billing.py#charge"]
    assert (symbol["path"], symbol["start_line"], symbol["end_line"]) == ("src/billing.py", 3, 20)


async def test_a_file_anchor_tracks_the_cited_names_no_anchor_of_its_section_takes(
    world: _World,
) -> None:
    # billing.py defines `charge` twice, so no automatic anchor takes it there; b.py once,
    # so the Twin section's automatic anchor takes it from b.py's file anchor
    world.defs += [
        Definition("src/billing.py", "Invoice.charge", "charge", start_line=30, end_line=31),
        Definition("src/b.py", "charge", "charge", start_line=1, end_line=2),
    ]
    text = (
        "# Guide\n\n<!-- loom:covers src/billing.py -->\n\nSee `charge` and `refund`.\n"
        "## Twin\n\n<!-- loom:covers src/b.py -->\n\nSee `charge` and `total`.\n"
    )
    rows = _by_declared(await _plan(_doc(text)))
    assert (rows["src/billing.py"]["cited_names"], rows["src/billing.py"]["tracks"]) == (
        ["charge"],
        1,
    )
    assert (rows["src/b.py"]["cited_names"], rows["src/b.py"]["tracks"]) == ([], 0)
    assert (rows["charge"]["channel"], rows["charge"]["path"]) == ("automatic", "src/b.py")


async def test_a_container_symbol_follows_the_names_its_section_cites(world: _World) -> None:
    text = "# Guide\n\n<!-- loom:covers #Invoice -->\n\nSee `total` and `refund`.\n"
    row = _by_declared(await _plan(_doc(text)))["#Invoice"]
    assert (row["qualified_name"], row["def_kind"]) == ("Invoice", "container")
    assert row["cited_names"] == ["refund", "total"]


async def test_a_document_of_many_sections_plans_in_linear_time(world: _World) -> None:
    """Each marker's section, each warning's address and the document's cited names are
    found once: 20,000 sections of one title plan within seconds, where a scan of every
    section per marker or per address takes minutes."""
    sections = "# Step\n<!-- loom:cover src/a.py -->\nSee `total`.\n" * 20_000
    started = time.perf_counter()
    plan = await _plan(_doc(f"---\npaths: ['#Invoice']\n---\n{sections}"))
    assert time.perf_counter() - started < 15
    warnings = plan.outcome.warnings
    assert len(warnings) == WARNINGS_MAX
    assert [(w.detail, w.section) for w in warnings[:2]] == [
        ("unknown_marker", "Step"),
        ("unknown_marker", "Step [2]"),
    ]
    assert _by_declared(plan)["#Invoice"]["cited_names"] == ["total"]


async def test_symbol_unresolved_names_why_and_the_commit_checked(world: _World) -> None:
    text = "# Guide\n\n## Billing\n\n<!-- loom:covers #nowhere_found #dup -->\n"
    plan = await _plan(_doc(text))
    rows = _by_declared(plan)
    assert (rows["#nowhere_found"]["state"], rows["#nowhere_found"]["reason"]) == (
        "unresolved",
        "not_found",
    )
    assert rows["#dup"]["reason"] == "ambiguous"
    assert rows["#dup"]["qualified_name"] == "*"
    assert plan.outcome.warnings == [
        AnchorWarning(
            "symbol_unresolved", "#nowhere_found", "inline", "Billing", f"not_found@{HEAD}"
        ),
        AnchorWarning("symbol_unresolved", "#dup", "inline", "Billing", f"ambiguous@{HEAD}"),
    ]


async def test_a_file_or_glob_that_matches_nothing_warns(world: _World) -> None:
    text = "---\npaths: [src/gone.py]\nglobs: 'lib/**'\n---\n# Guide\n"
    plan = await _plan(_doc(text))
    rows = _by_declared(plan)
    assert rows["src/gone.py"]["state"] == "missing"
    assert rows["lib/**"]["state"] == "missing"
    assert plan.outcome.warnings == [
        AnchorWarning("glob_matches_nothing", "src/gone.py", "frontmatter", "", HEAD),
        AnchorWarning("glob_matches_nothing", "lib/**", "frontmatter", "", HEAD),
    ]


async def test_a_repository_not_yet_indexed_leaves_rows_unresolved(world: _World) -> None:
    world.heads[BILLING.repo_id] = ""
    plan = await _plan(_doc(GUIDE))
    assert {r["reason"] for r in plan.anchors} == {"not_indexed"}
    assert {r["repo_id"] for r in plan.anchors} == {BILLING.repo_id}
    assert not plan.read_index
    assert plan.outcome.warnings == []


async def test_anchors_with_no_repository_scope_are_stored_unresolved(world: _World) -> None:
    plan = await _plan(_doc(GUIDE, namespace="docs"))
    assert {(r["reason"], r["repo_id"], r["resolvable"]) for r in plan.anchors} == {
        ("no_repository_scope", "", 1)
    }
    assert plan.outcome.warnings == [AnchorWarning("no_repository_scope")]


async def test_a_document_with_no_repository_scope_looks_up_no_anchor_target(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    def unread(org: str) -> dict[str, Repository]:
        raise AssertionError("a repository is looked up for a document with no scope")

    monkeypatch.setattr(anchoring, "anchor_targets", repo_scope.anchor_targets)
    monkeypatch.setattr(anchoring, "repositories_by_id", unread)
    monkeypatch.setattr(repo_scope, "repositories_by_id", unread)
    plan = await _plan(_doc(GUIDE, namespace="docs"))
    assert plan.outcome.warnings == [AnchorWarning("no_repository_scope")]


async def test_unknown_and_unreadable_loom_repo_names_answer_alike(world: _World) -> None:
    """A writer who cannot read a repository learns nothing a name the registry lacks
    would not tell them: the same warnings and the same served anchors."""

    async def answer(ref: str) -> tuple[list[AnchorWarning], list[Any], list[AnchorRow]]:
        text = f"---\nloom-repo: {ref}\npaths: [src/billing.py]\n---\n# Guide\n"
        plan = await _plan(_doc(text, namespace="docs"))
        assert plan.parse is not None
        where = SectionLookup(from_record(plan.parse["sections"]))
        served = anchor_views.served(plan.anchors, where, readable=set(), auto_seen=False)
        return plan.outcome.warnings, [a.model_dump() for a in served], plan.anchors

    world.repos.pop(PRIVATE.repo_id)
    unknown = await answer("acme/private")
    world.repos[PRIVATE.repo_id] = PRIVATE
    unreadable = await answer("acme/private")
    assert (
        unknown[0]
        == unreadable[0]
        == [AnchorWarning("repository_unknown", "acme/private", detail="frontmatter")]
    )
    assert unknown[1] == unreadable[1]
    assert unknown[1][0]["code_details"] is False
    for rows in (unknown[2], unreadable[2]):
        assert [(r["resolvable"], r["reason"], r["state"]) for r in rows] == [
            (0, "repository_unknown", "unresolved")
        ]
    assert unknown[2][0]["repo_id"] == ""


async def test_tagged_repositories_the_writer_cannot_read_warn_per_tag(world: _World) -> None:
    tags = [f"repo:{BILLING.repo_id}", f"repo:{PRIVATE.repo_id}"]
    text = "---\npaths: [src/billing.py]\n---\n# Guide\n"
    plan = await _plan(_doc(text, namespace="docs", tags=tags))
    (row,) = plan.anchors
    assert (row["state"], row["repo_id"]) == ("fresh", BILLING.repo_id)
    assert plan.outcome.warnings == [_unknown_tag(PRIVATE.repo_id)]
    nothing = await _plan(_doc(text, namespace="docs", tags=tags), reads=_reads())
    assert nothing.outcome.warnings == [
        _unknown_tag(BILLING.repo_id),
        _unknown_tag(PRIVATE.repo_id),
    ]


async def test_a_writer_who_cannot_read_the_repository_is_answered_as_for_an_unknown_one(
    world: _World,
) -> None:
    """A reader's record holds warnings that name the repository's commit. A writer who
    cannot read the repository, sending the same text (the record is current) or only a
    new title (the reader's rows are kept), is answered what a repository Loom does not
    know draws, and the record keeps what its rows say."""
    text = "---\npaths: [src/gone.py]\n---\n# Guide\n\n<!-- loom:covers #nowhere_found -->\n"
    unknown_id = "0a1b2c3d4e"
    unknown = await _plan(_doc(text, namespace="docs", tags=[f"repo:{unknown_id}"]), reads=_reads())
    first = _doc(text, namespace="docs", tags=[f"repo:{BILLING.repo_id}"])
    reader = await _plan(first)
    assert [(w.code, w.detail) for w in reader.outcome.warnings] == [
        ("glob_matches_nothing", HEAD),
        ("symbol_unresolved", f"not_found@{HEAD}"),
    ]
    world.store(reader)
    alike = [AnchorWarning("repository_unknown", f"repo:{BILLING.repo_id}", detail="tag")]
    assert unknown.outcome.warnings == [
        AnchorWarning("repository_unknown", f"repo:{unknown_id}", detail="tag")
    ]
    at = T0 + timedelta(minutes=1)
    same = await _plan(first.model_copy(update={"version": 2}), reads=_reads(), prior=first, at=at)
    assert same.parse is None and same.anchors == []
    assert same.outcome.warnings == alike
    retitled = first.model_copy(update={"version": 2, **_titled("Billing guide", text)})
    kept = await _plan(retitled, reads=_reads(), prior=first, at=at)
    assert kept.outcome.warnings == alike
    assert kept.parse is not None
    assert [w["detail"] for w in json.loads(kept.parse["anchor_warnings"])] == [
        HEAD,
        f"not_found@{HEAD}",
    ]
    # a reader sending the same text is answered the record's warnings
    again = await _plan(first.model_copy(update={"version": 2}), prior=first, at=at)
    assert again.outcome == reader.outcome


async def test_a_writer_who_reads_some_scope_repositories_is_answered_only_their_rows(
    world: _World,
) -> None:
    """Rows a reader of both repositories resolved in one the writer cannot read draw no
    warning for the writer; those of the one they read still do, and the tag of the one
    they cannot read draws what an unknown one would."""
    text = "---\npaths: [src/gone.py]\n---\n# Guide\n\n<!-- loom:covers #nowhere_found -->\n"
    first = _doc(
        text, namespace="docs", tags=[f"repo:{BILLING.repo_id}", f"repo:{PRIVATE.repo_id}"]
    )
    both = _reads(BILLING.code_namespace, PRIVATE.code_namespace)
    reader = await _plan(first, reads=both)
    world.store(reader)
    rows = _by_declared(reader)
    assert {r["code_namespace"] for r in rows.values()} == {BILLING.code_namespace}
    assert [w.code for w in reader.outcome.warnings] == [
        "glob_matches_nothing",
        "symbol_unresolved",
    ]
    later = first.model_copy(update={"version": 2})
    at = T0 + timedelta(minutes=1)
    billing = await _plan(later, reads=_reads(BILLING.code_namespace), prior=first, at=at)
    assert billing.outcome.warnings == [
        *reader.outcome.warnings,
        _unknown_tag(PRIVATE.repo_id),
    ]
    private = await _plan(later, reads=_reads(PRIVATE.code_namespace), prior=first, at=at)
    assert private.outcome.warnings == [_unknown_tag(BILLING.repo_id)]


@pytest.mark.parametrize("unknown_tag", [False, True])
async def test_an_anchor_found_in_several_repositories_warns_for_every_kind(
    world: _World, unknown_tag: bool
) -> None:
    """A symbol, a file and a glob that two readable scope repositories both hold track
    nothing, and each says so, also beside a tag no repository answers, which says so
    too. A writer who reads only one of them is never told of the other through the
    reader's rows, only that its tag names no repository they read."""
    world.indexed.add(PRIVATE.code_namespace)
    tags = [f"repo:{BILLING.repo_id}", f"repo:{PRIVATE.repo_id}"]
    unknown = [_unknown_tag("0a1b2c3d4e")] if unknown_tag else []
    if unknown_tag:
        tags.append("repo:0a1b2c3d4e")
    text = "---\npaths: [src/billing.py, src/**]\n---\n# Guide\n\n<!-- loom:covers #charge -->\n"
    first = _doc(text, namespace="docs", tags=tags)
    plan = await _plan(first, reads=_reads(BILLING.code_namespace, PRIVATE.code_namespace))
    rows = _by_declared(plan)
    assert {(r["state"], r["reason"], r["repo_id"]) for r in rows.values()} == {
        ("unresolved", "ambiguous", "")
    }
    assert [(w.code, w.declared, w.detail) for w in plan.outcome.warnings] == [
        ("glob_matches_nothing", "src/billing.py", "ambiguous_repositories"),
        ("glob_matches_nothing", "src/**", "ambiguous_repositories"),
        ("symbol_unresolved", "#charge", "ambiguous_repositories"),
        *[(w.code, w.declared, w.detail) for w in unknown],
    ]
    world.store(plan)
    retitled = first.model_copy(update={"version": 2, **_titled("Billing guide", text)})
    at = T0 + timedelta(minutes=1)
    one = await _plan(retitled, reads=_reads(BILLING.code_namespace), prior=first, at=at)
    assert one.outcome.warnings == [*unknown, _unknown_tag(PRIVATE.repo_id)]  # by repo id


async def test_a_writer_who_reads_some_scope_repositories_keeps_the_rows_of_the_others(
    world: _World,
) -> None:
    """Rows a reader of both repositories resolved in the one the writer cannot read stay
    as they are when the writer changes their section, never re-anchored at the other
    repository's commit nor moved into it. A declaration found in no repository the
    writer reads is refused, as it may be in the other, and the writer is answered what
    a repository Loom does not know draws: a mistyped tag beside a good one says so."""
    world.indexed.add(PRIVATE.code_namespace)
    world.heads[PRIVATE.repo_id] = PRIVATE_HEAD
    world.defs.append(Definition("src/vault.py", "seal", "seal", start_line=1, end_line=4))
    world.files.add("src/vault.py")
    world.only["src/vault.py"] = PRIVATE.code_namespace
    tags = [f"repo:{BILLING.repo_id}", f"repo:{PRIVATE.repo_id}"]
    text = "# Guide\n\n## Vault\n\n<!-- loom:covers src/vault.py#seal src/vault.py -->\n\nSeal.\n"
    first = _doc(text, namespace="docs", tags=tags)
    reader = await _plan(first, reads=_reads(BILLING.code_namespace, PRIVATE.code_namespace))
    world.store(reader)
    resolved = {(r["state"], r["code_namespace"], r["checked_commit"]) for r in reader.anchors}
    assert resolved == {("fresh", PRIVATE.code_namespace, PRIVATE_HEAD)}
    edited = text.replace("Seal.", "Seal twice.") + "<!-- loom:covers #nowhere_found -->\n"
    later = _doc(edited, namespace="docs", tags=tags, version=2)
    at = T0 + timedelta(minutes=1)
    plan = await _plan(later, reads=_reads(BILLING.code_namespace), prior=first, at=at)
    assert [r for r in plan.anchors if r["tombstoned_at"] is not None] == []
    rows = _by_declared(plan)
    for declared in ("src/vault.py#seal", "src/vault.py"):
        kept, theirs = rows[declared], _by_declared(reader)[declared]
        assert {k: v for k, v in kept.items() if k not in ("section_sha256", "version")} == {
            k: v for k, v in theirs.items() if k not in ("section_sha256", "version")
        }
    refused = rows["#nowhere_found"]
    assert (refused["resolvable"], refused["reason"]) == (0, "repository_unknown")
    assert (refused["repo_id"], refused["code_namespace"]) == (
        PRIVATE.repo_id,
        PRIVATE.code_namespace,
    )
    assert plan.outcome.warnings == [_unknown_tag(PRIVATE.repo_id)]
    world.records.clear()
    world.rows.clear()
    unknown_tags = [f"repo:{BILLING.repo_id}", "repo:0a1b2c3d4e"]
    unknown = _doc(edited, namespace="docs", tags=unknown_tags)
    mistyped = await _plan(unknown, reads=_reads(BILLING.code_namespace))
    assert mistyped.outcome.warnings == [_unknown_tag("0a1b2c3d4e")]


@pytest.mark.parametrize(
    ("now_in", "state", "changed_since"),
    [("neither", "missing", PRIVATE_NEXT), ("both", "unresolved", "")],
)
async def test_a_followed_symbol_gone_from_its_repository_takes_that_repositorys_commit(
    world: _World, now_in: str, state: str, changed_since: str
) -> None:
    """A symbol followed in the second scope repository, whose section changes while no
    repository holds it or both do, keeps its place there and that repository's head,
    never the first repository's nor none."""
    world.indexed.add(PRIVATE.code_namespace)
    world.heads[PRIVATE.repo_id] = PRIVATE_HEAD
    seal = Definition("src/vault.py", "seal", "seal", start_line=1, end_line=4)
    world.defs.append(seal)
    world.files.add("src/vault.py")
    world.only["src/vault.py"] = PRIVATE.code_namespace
    both = _reads(BILLING.code_namespace, PRIVATE.code_namespace)
    tags = [f"repo:{BILLING.repo_id}", f"repo:{PRIVATE.repo_id}"]
    text = "# Guide\n\n## Vault\n\n<!-- loom:covers src/vault.py#seal -->\n\nSeal.\n"
    first = _doc(text, namespace="docs", tags=tags)
    world.store(await _plan(first, reads=both))
    if now_in == "neither":
        world.defs.remove(seal)
    else:
        del world.only["src/vault.py"]
    world.heads[PRIVATE.repo_id] = PRIVATE_NEXT
    later = _doc(text.replace("Seal.", "Seal twice."), namespace="docs", tags=tags, version=2)
    plan = await _plan(later, reads=both, prior=first, at=T0 + timedelta(minutes=1))
    (row,) = plan.anchors
    assert (row["repo_id"], row["code_namespace"], row["qualified_name"]) == (
        PRIVATE.repo_id,
        PRIVATE.code_namespace,
        "seal",
    )
    assert (row["state"], row["changed_since"]) == (state, changed_since)
    assert (row["checked_commit"], row["anchored_commit"]) == (PRIVATE_NEXT, PRIVATE_HEAD)


async def test_every_row_a_write_plans_carries_the_writers_actor(world: _World) -> None:
    """A write that keeps the document's author (a metadata edit, a restore) records its
    anchors and its parse in the name of whoever wrote."""
    plan = await _plan(_doc(GUIDE, actor="bob"))
    assert plan.parse is not None
    assert {r["actor"] for r in plan.anchors} | {plan.parse["actor"]} == {"ada"}


def test_only_a_repository_document_names_the_commit_its_close_records() -> None:
    """The mirror writes the commit that last changed the file into its metadata; a
    person who writes the same keys names no commit and no author."""
    from server.knowledge.domain.sources import REPO_DOCUMENTS_ACTOR

    meta = json.dumps({"repo_commit_changed": "c" * 40, "repo_commit_author": "eve"})
    person = _doc("# Guide\n").model_copy(update={"metadata": meta})
    mirrored = person.model_copy(update={"actor": REPO_DOCUMENTS_ACTOR})
    closes = [anchoring.close_of(row, row.actor, T0, channel="http") for row in (person, mirrored)]
    assert [(c.commit, c.commit_author) for c in closes] == [("", ""), ("c" * 40, "eve")]


async def test_a_document_without_anchors_reads_no_stored_rows(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Outside every repository scope, its record says it holds none and its text
    declares none, and neither a write of its text or of its tags alone nor its delete
    reads its rows; once the text declares one, the stored rows are read, since a
    tombstone may hold the key. A document in a repository scope may hold automatic
    anchors, so its delete reads them. Each plan reads the open marks once, with the
    record: a page built from sources holds its source mark without any anchor."""
    reads: list[Sequence[str]] = []
    for_documents = document_anchors.for_documents

    async def counted(org: str, ns: str, uris: Sequence[str], **kw: Any) -> Any:
        reads.append(uris)
        return await for_documents(org, ns, uris, **kw)

    monkeypatch.setattr(document_anchors, "for_documents", counted)
    mark_reads = _counted_mark_reads(monkeypatch)
    first = _doc("# Guide\n\nPlain.\n", namespace="docs")
    world.store(await _plan(first))
    plain = _doc("# Guide\n\nStill plain.\n", namespace="docs", version=2)
    plan = await _plan(plain, prior=first, at=T0 + timedelta(minutes=1))
    assert plan.parse is not None and plan.anchors == []
    world.store(plan)
    at = T0 + timedelta(minutes=2)
    tagged = plain.model_copy(update={"version": 3, "tags": ["team:billing"]})
    assert (await _plan(tagged, prior=plain, at=at)).parse is None
    gone = await anchoring.delete_plan(
        ORG, plain.namespace, plain.source_uri, writer="ada", identity=_ANON, at=at, channel="http"
    )
    assert gone.anchors == [] and gone.parse is not None
    assert reads == [] and mark_reads == [[("docs", "doc://guide.md")]] * 4
    anchored = _doc("# Guide\n\n<!-- loom:covers src/billing.py -->\n", namespace="docs", version=4)
    plan = await _plan(anchored, prior=tagged, at=at)
    assert len(reads) == 1 and len(plan.anchors) == 1 and len(mark_reads) == 5
    scoped = _doc("# Guide\n\nPlain.\n", source_uri="doc://scoped.md")
    world.store(await _plan(scoped))
    await anchoring.delete_plan(
        ORG,
        scoped.namespace,
        scoped.source_uri,
        writer="ada",
        identity=_ANON,
        at=at,
        channel="http",
    )
    assert len(reads) == 2 and len(mark_reads) == 7


async def test_only_a_large_frontmatter_is_read_off_the_event_loop(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The YAML loader is pure Python: past a couple of KiB a frontmatter holds the loop
    longer than the largest parse kept on it."""
    threaded: list[str] = []
    to_thread = asyncio.to_thread

    async def recorded(fn: Callable[..., Any], /, *args: Any) -> Any:
        threaded.append(fn.__name__)
        return await to_thread(fn, *args)

    monkeypatch.setattr(asyncio, "to_thread", recorded)
    await _plan(_doc("---\ntitle: Guide\n---\n# Guide\n"))
    assert threaded == []
    keys = "\n".join(f"k{i}: {'v' * 40}" for i in range(60))
    plan = await _plan(_doc(f"---\n{keys}\n---\n# Guide\n", version=2))
    assert threaded == ["read_frontmatter"]
    assert plan.parse is not None and plan.parse["properties"]["k0"] == "v" * 40


async def test_warnings_are_bounded(world: _World) -> None:
    many = ", ".join(f"'!x{i}'" for i in range(WARNINGS_MAX + 20))
    plan = await _plan(_doc(f"---\npaths: [{many}]\n---\n# Guide\n"))
    warnings = plan.outcome.warnings
    assert len(warnings) == WARNINGS_MAX
    assert warnings[-1] == AnchorWarning("limit_exceeded", detail="warnings:21")


async def test_a_metadata_write_in_an_unchanged_scope_plans_nothing(world: _World) -> None:
    first = _doc(GUIDE)
    plan = await _plan(first)
    world.store(plan)
    retitled_tags = first.model_copy(update={"version": 2, "tags": ["team:billing"]})
    again = await _plan(retitled_tags, prior=first, at=T0 + timedelta(minutes=1))
    assert again.parse is None and again.anchors == []
    assert again.outcome == plan.outcome
    assert not again.read_index


async def test_the_record_of_the_title_and_text_written_is_current_whatever_came_before(
    world: _World,
) -> None:
    """The record's `content_sha256` covers the title: writing back the title and text it
    was parsed from plans nothing, also over a retitled version whose parse never ran."""
    first = _doc(GUIDE)
    world.store(await _plan(first))
    retitled = first.model_copy(update={"version": 2, **_titled("Billing guide", GUIDE)})
    back = first.model_copy(update={"version": 3})
    again = await _plan(back, prior=retitled, at=T0 + timedelta(minutes=1))
    assert again.parse is None and again.anchors == []


@pytest.mark.parametrize(
    "change",
    ["title", "repo_tag", "indexed_now", "parse_version"],
)
async def test_the_fast_path_parses_again_when_an_input_changed(
    world: _World, change: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    text = "---\npaths: [src/billing.py]\n---\n# Guide\n"
    if change == "indexed_now":
        world.heads[BILLING.repo_id] = ""
    first = _doc(text)
    world.store(await _plan(first))
    update: dict[str, Any] = {"version": 2}
    if change == "title":
        update |= _titled("Billing guide", text)
    if change == "repo_tag":
        update["tags"] = [f"repo:{PRIVATE.repo_id}"]
    if change == "indexed_now":
        world.heads[BILLING.repo_id] = HEAD
    if change == "parse_version":
        monkeypatch.setattr(anchoring.grammar, "PARSE_VERSION", anchoring.grammar.PARSE_VERSION + 1)
    again = await _plan(first.model_copy(update=update), prior=first, at=T0 + timedelta(minutes=1))
    assert again.parse is not None


async def test_a_same_text_write_after_the_first_index_resolves_what_waited(
    world: _World,
) -> None:
    """A scope repository's first index changes the rules, so the next write, of the same
    text too, resolves the anchors stored `not_indexed` at its head; the one after is on
    the fast path again."""
    world.heads[BILLING.repo_id] = ""
    first = _doc("---\npaths: [src/billing.py]\n---\n# Guide\n")
    waiting = await _plan(first)
    (row,) = waiting.anchors
    assert (row["reason"], row["anchored_commit"]) == ("not_indexed", "")
    world.store(waiting)
    world.heads[BILLING.repo_id] = HEAD
    second = first.model_copy(update={"version": 2})
    again = await _plan(second, prior=first, at=T0 + timedelta(minutes=1))
    (row,) = again.anchors
    assert (row["state"], row["reason"], row["anchored_commit"]) == ("fresh", "", HEAD)
    world.store(again)
    third = first.model_copy(update={"version": 3})
    assert (await _plan(third, prior=second, at=T0 + timedelta(minutes=2))).parse is None


async def test_a_re_parse_at_a_raised_parse_version_writes_the_record_alone(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a parse version raised for new record facts writes an anchor row or
    opens or closes a mark for unchanged text."""
    first = _doc(GUIDE)
    world.store(await _plan(first))
    monkeypatch.setattr(anchoring.grammar, "PARSE_VERSION", anchoring.grammar.PARSE_VERSION + 1)
    again = await _plan(first.model_copy(update={"version": 2}), prior=first, at=T0)
    assert again.parse is not None
    assert again.parse["parse_version"] == anchoring.grammar.PARSE_VERSION
    assert again.anchors == [] and again.marks.transitions == []


async def test_the_record_holds_the_links_the_document_check_follows(world: _World) -> None:
    """Fails when a parse stores an external link, or a page's link without its section,
    line or both addresses it may hold at."""
    text = "# Guide\n\n## Setup\n\nSee [setup](setup.md), [site](https://example.com).\n"
    plan = await _plan(_doc(text, namespace="docs", source_uri="guide/intro.md"))
    assert plan.parse is not None
    sections = from_record(plan.parse["sections"])
    setup = next(s.key for s in sections if s.path == ("Guide", "Setup"))
    assert plan.parse["md_links"] == [(setup, 5, "setup.md", "", "guide/setup.md", "setup.md")]
    assert plan.parse["md_links_cut"] == 0


async def test_a_text_with_more_links_than_the_record_keeps_says_so(world: _World) -> None:
    text = "# Guide\n\n" + "".join(f"[l{i}](p{i}.md)\n" for i in range(LINKS_MAX + 1))
    plan = await _plan(_doc(text, namespace="docs", source_uri="guide/intro.md"))
    assert plan.parse is not None
    assert (len(plan.parse["md_links"]), plan.parse["md_links_cut"]) == (LINKS_MAX, 1)


async def test_the_record_leaves_out_a_link_in_a_passage_the_original_hid(
    world: _World,
) -> None:
    """Fails when a link in a hidden passage is stored for the document check: an agent is
    never shown it, so the check must not name it either."""
    r = hidden_text.join_parts(
        [Part("# Guide"), Part("[gone](gone.md)", "vanish"), Part("[setup](setup.md)")]
    )
    row = _doc(r.content, namespace="docs", source_uri="guide/intro.md")
    hidden_json = hidden_text.spans_json(r.spans, checked=True)
    plan = await _plan(row.model_copy(update={"hidden_json": hidden_json}))
    assert plan.parse is not None
    assert [link[2] for link in plan.parse["md_links"]] == ["setup.md"]


async def test_a_kept_record_is_written_again_only_when_its_link_warnings_changed(
    world: _World,
) -> None:
    """A same-text save keeps the record, but the writer's grant can link an entry the
    record lists as not linked: the record is then written again with the new warnings."""
    entry = "knowledge:team/kb/old.md"
    first = _doc(f"---\nreplaces: {entry}\n---\n# Guide\n", namespace="docs")
    unverified = LinkWarning("replaces_unknown", "replaces", entry, UNVERIFIED)
    stored = (await _plan(first)).with_link_warnings([unverified]).parse
    assert stored is not None
    world.records[first.source_uri] = stored
    later = T0 + timedelta(minutes=1)
    again = await _plan(first.model_copy(update={"version": 2}), prior=first, at=later)
    assert again.parse is None and again.with_link_warnings([unverified]).parse is None
    rewritten = again.with_link_warnings([]).parse
    assert rewritten is not None and rewritten["link_warnings"] == "[]"
    assert rewritten["version"] > stored["version"]
    kept = {k: v for k, v in rewritten.items() if k not in ("link_warnings", "version")}
    assert kept == {k: v for k, v in stored.items() if k not in ("link_warnings", "version")}


async def test_a_text_over_an_older_parse_versions_record_says_so(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An older build kept no frontmatter edge in step with the text its record holds."""
    first = _doc("# Guide\n")
    world.store(await _plan(first))
    edited = _doc("# Guide\n\nMore.\n", version=2)
    later = T0 + timedelta(minutes=1)
    assert not (await _plan(edited, prior=first, at=later)).older_record
    monkeypatch.setattr(anchoring.grammar, "PARSE_VERSION", anchoring.grammar.PARSE_VERSION + 1)
    assert (await _plan(edited, prior=first, at=later)).older_record


async def test_a_refused_repository_the_writer_reads_now_parses_again(world: _World) -> None:
    text = "---\nloom-repo: acme/billing\npaths: [src/billing.py]\n---\n# Guide\n"
    first = _doc(text, namespace="docs")
    refused = await _plan(first, reads=_reads())
    assert [w.code for w in refused.outcome.warnings] == ["repository_unknown"]
    world.store(refused)
    later = first.model_copy(update={"version": 2})
    again = await _plan(later, prior=first, at=T0 + timedelta(minutes=1))
    assert again.parse is not None
    (row,) = [r for r in again.anchors if r["tombstoned_at"] is None]
    assert (row["state"], row["resolvable"], row["repo_id"]) == ("fresh", 1, BILLING.repo_id)


async def test_a_re_parse_of_the_same_text_keeps_its_revision(world: _World) -> None:
    first = _doc("# Guide\n")
    world.store(await _plan(first))
    tagged = first.model_copy(
        update={"version": 5, "revision": 5, "tags": [f"repo:{PRIVATE.repo_id}"]}
    )
    again = await _plan(tagged, prior=first, at=T0 + timedelta(minutes=1))
    assert again.parse is not None
    assert (again.parse["revision"], again.parse["doc_version"]) == (1, 5)


async def test_the_same_text_written_after_a_delete_takes_its_new_revision(
    world: _World,
) -> None:
    first = _doc("# Guide\n")
    world.store(await _plan(first))
    at = T0 + timedelta(minutes=1)
    world.store(
        await anchoring.delete_plan(
            ORG,
            first.namespace,
            first.source_uri,
            writer="ada",
            identity=_ANON,
            at=at,
            channel="http",
        )
    )
    back = first.model_copy(update={"version": 3, "revision": 3})
    again = await _plan(back, prior=first, at=at + timedelta(minutes=1))
    assert again.parse is not None
    assert (again.parse["revision"], again.parse["tombstoned_at"]) == (3, None)


async def test_a_write_without_a_principal_reads_its_trunk_and_a_sync_copy_its_tags(
    world: _World,
) -> None:
    trunk_row = _doc("# G\n")
    reads = anchoring.worker_reads(
        ORG, BILLING.code_namespace, trunk_row, anchoring.RepoScope((), "trunk")
    )
    assert await reads(BILLING.code_namespace)
    assert not await reads(PRIVATE.code_namespace)
    synced = _doc("# G\n", namespace="docs", actor=SYNC_WORKER_ACTOR)
    tag_scope = anchoring.RepoScope((PRIVATE.repo_id,), "tag")
    assert await anchoring.worker_reads(ORG, "docs", synced, tag_scope)(PRIVATE.code_namespace)
    by_person = _doc("# G\n", namespace="docs")
    assert not await anchoring.worker_reads(ORG, "docs", by_person, tag_scope)(
        PRIVATE.code_namespace
    )


async def test_a_waves_plans_read_records_once_a_namespace_and_targets_once_a_scope(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a plan of a wave reads its own parse record, or reads the anchor targets
    of a repository scope another plan of the wave read (concurrently or before)."""
    record_reads: list[tuple[str, list[str]]] = []
    target_reads: list[tuple[str, ...]] = []
    records, targets = document_parses.records, anchoring.anchor_targets

    async def read_records(org: str, ns: str, uris: Sequence[str]) -> dict[str, ParseRow]:
        record_reads.append((ns, sorted(uris)))
        return await records(org, ns, uris)

    async def read_targets(org: str, ids: Sequence[str]) -> dict[str, AnchorTarget]:
        target_reads.append(tuple(ids))
        await asyncio.sleep(0)  # the wave's other plans ask meanwhile
        return await targets(org, ids)

    monkeypatch.setattr(document_parses, "records", read_records)
    monkeypatch.setattr(anchoring, "anchor_targets", read_targets)
    billing = [_doc(GUIDE).model_copy(update={"source_uri": f"doc://g{i}.md"}) for i in range(5)]
    docs = [*billing, _doc(GUIDE, namespace="docs")]
    wave = await anchoring.WaveReads.read((d.org, d.namespace, d.source_uri) for d in docs)
    plans = await asyncio.gather(
        *(
            anchoring.plan_revision(
                d,
                writer="ada",
                writer_reads=_reads(BILLING.code_namespace),
                at=T0,
                close=anchoring.close_of(d, "ada", T0, channel="http"),
                wave=wave,
            )
            for d in docs
        )
    )
    assert sorted(record_reads) == [
        (BILLING.code_namespace, sorted(d.source_uri for d in billing)),
        ("docs", ["doc://guide.md"]),
    ]
    assert sorted(target_reads) == [(), (BILLING.repo_id,)]
    assert {r["repo_id"] for p in plans[:5] for r in p.anchors} == {BILLING.repo_id}


async def test_a_delete_tombstones_the_live_rows_and_the_record_as_the_deleter(
    world: _World,
) -> None:
    world.store(await _plan(_doc(GUIDE)))
    at = T0 + timedelta(minutes=1)
    uri = "doc://guide.md"
    plan = await anchoring.delete_plan(
        ORG, BILLING.code_namespace, uri, writer="bob", identity=_ANON, at=at, channel="http"
    )
    live = [r for r in world.rows if r["tombstoned_at"] is None]
    assert len(plan.anchors) == len(live) == 4  # three declarations and `refund`
    assert {(r["tombstoned_at"], r["actor"]) for r in plan.anchors} == {(at, "bob")}
    assert plan.parse is not None
    assert (plan.parse["tombstoned_at"], plan.parse["actor"]) == (at, "bob")
    world.store(plan)
    again = await anchoring.delete_plan(
        ORG, BILLING.code_namespace, uri, writer="bob", identity=_ANON, at=at, channel="http"
    )
    assert again.anchors == [] and again.parse is None


def _automatic_rows(plan: anchoring.RevisionPlan) -> list[AnchorRow]:
    return [r for r in plan.anchors if r["channel"] == "automatic" and r["tombstoned_at"] is None]


async def test_a_section_keeps_the_first_sixteen_names_that_resolve(world: _World) -> None:
    """The bound draws a warning, which the record keeps while another section changes."""
    names = [f"fn{i:02}" for i in range(20)]
    world.defs += [
        Definition("src/many.py", n, n, start_line=i, end_line=i) for i, n in enumerate(names)
    ]
    text = "# Guide\n\n" + " ".join(f"`{n}`" for n in names) + "\n\n## Other\n\nIntro.\n"
    first = _doc(text)
    plan = await _plan(first)
    rows = _automatic_rows(plan)
    assert sorted(r["declared"] for r in rows) == names[:16]
    assert all(r["state"] == "fresh" and r["path"] == "src/many.py" for r in rows)
    bound = AnchorWarning("limit_exceeded", "", "automatic", "Guide", "automatic:16/20")
    assert plan.outcome.warnings == [bound]
    world.store(plan)
    edited = _doc(text.replace("Intro.", "Intro, edited."), version=2)
    again = await _plan(edited, prior=first, at=T0 + timedelta(minutes=1))
    assert _automatic_rows(again) == []
    assert again.outcome.warnings == [bound]
    assert again.parse is not None
    assert anchoring.decode_warnings(again.parse["anchor_warnings"]) == [bound]


async def test_past_the_row_bound_the_record_and_the_answer_say_so(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The record keeps the bound while a section is not found again: the rows it left
    out stay out until their section is."""
    from server.knowledge.domain import anchor_grammar, anchor_plan

    monkeypatch.setattr(anchor_plan, "ANCHOR_ROWS_MAX", 1)
    monkeypatch.setattr(anchor_grammar, "ANCHOR_ROWS_MAX", 1)
    text = "# Guide\n\nCall `charge` and `refund`.\n\n## Other\n\nIntro.\n"
    first = _doc(text)
    plan = await _plan(first)
    assert [r["declared"] for r in _automatic_rows(plan)] == ["charge"]
    bound = AnchorWarning("limit_exceeded", detail="anchor_rows:1")
    assert plan.outcome.warnings == [bound]
    assert plan.parse is not None
    assert anchoring.decode_warnings(plan.parse["anchor_warnings"]) == [bound]
    world.store(plan)
    other = _doc(text.replace("Intro.", "Intro, edited."), version=2)
    again = await _plan(other, prior=first, at=T0 + timedelta(minutes=1))
    assert _automatic_rows(again) == []
    assert again.outcome.warnings == [bound]
    assert again.parse is not None
    assert anchoring.decode_warnings(again.parse["anchor_warnings"]) == [bound]
    world.store(again)
    both = _doc(text.replace(" and `refund`", "").replace("Intro.", "Intro, again."), version=3)
    fits = await _plan(both, prior=other, at=T0 + timedelta(minutes=2))
    assert fits.outcome.warnings == []


async def test_a_marker_added_alone_turns_its_section_off_and_removed_turns_it_on(
    world: _World,
) -> None:
    """The marker line is outside the section's hash; the write that adds or removes it
    still finds the section again, reading the previous markers from the text it
    replaced."""
    text = "# Guide\n\n## Pay\n\nCall `refund`.\n"
    first = _doc(text)
    world.store(await _plan(first))
    marked = _doc(text.replace("## Pay\n", "## Pay\n\n<!-- loom:auto-anchors off -->\n"), version=2)
    off = await _plan(marked, prior=first, at=T0 + timedelta(minutes=1))
    assert _automatic_rows(off) == []
    assert [r["declared"] for r in off.anchors if r["tombstoned_at"]] == ["refund"]
    world.store(off)
    unmarked = _doc(text, version=3)
    on = await _plan(unmarked, prior=marked, at=T0 + timedelta(minutes=2))
    assert [r["declared"] for r in _automatic_rows(on)] == ["refund"]


async def test_a_marker_in_a_hidden_passage_never_turned_its_section_off(
    world: _World,
) -> None:
    """Fails when the sections a marker turned off at the live record are read from the
    replaced row's stored text: the parse never read a marker in a passage the original
    hid, so a write that changes only another section finds nothing again."""

    def written(intro: str, version: int) -> DocumentRow:
        r = hidden_text.join_parts(
            [
                Part("# Guide"),
                Part(intro),
                Part("## Pay"),
                Part("<!-- loom:auto-anchors off -->", "vanish"),
                Part("Call `refund`."),
            ]
        )
        hidden_json = hidden_text.spans_json(r.spans, checked=True)
        return _doc(r.content, version=version).model_copy(update={"hidden_json": hidden_json})

    first = written("Intro.", 1)
    plan = await _plan(first)
    assert [r["declared"] for r in _automatic_rows(plan)] == ["refund"]
    world.store(plan)
    again = await _plan(written("Intro, again.", 2), prior=first, at=T0 + timedelta(minutes=1))
    assert again.parse is not None and not again.read_index


async def test_a_followed_automatic_anchor_whose_definition_went_is_judged_in_its_repository(
    world: _World,
) -> None:
    """A followed name the changed section still names, with no one definition left, is
    judged in the repository it was followed in, at that repository's commit: `missing`
    when nothing there defines it, `unresolved` when several definitions do. A writer who
    cannot read that repository keeps its row as it is."""
    world.heads[PRIVATE.repo_id] = "e" * 40
    world.private_defs = [Definition("lib/settle.py", "settle", "settle", start_line=1, end_line=4)]
    text = "# Guide\n\n## Pay\n\nCall `settle`.\n"
    tags = [f"repo:{BILLING.repo_id}", f"repo:{PRIVATE.repo_id}"]
    first = _doc(text, namespace="docs", tags=tags)
    both = _reads(BILLING.code_namespace, PRIVATE.code_namespace)
    written = await _plan(first, reads=both)
    (followed,) = _automatic_rows(written)
    assert (followed["code_namespace"], followed["state"]) == (PRIVATE.code_namespace, "fresh")
    world.store(written)
    edited = _doc(
        text.replace("`settle`.", "`settle` twice."), namespace="docs", tags=tags, version=2
    )
    at = T0 + timedelta(minutes=1)

    async def edit(reads: anchoring.WriterReads) -> tuple[list[AnchorRow], anchoring.RevisionPlan]:
        plan = await _plan(edited, reads=reads, prior=first, at=at)
        return [r for r in plan.anchors if r["declared"] == "settle"], plan

    partial, plan = await edit(_reads(BILLING.code_namespace))
    assert [(r["code_namespace"], r["state"], r["tombstoned_at"]) for r in partial] == [
        (PRIVATE.code_namespace, "fresh", None)
    ]
    assert plan.marks.transitions == []
    world.private_defs = []
    (gone,), plan = await edit(both)
    assert (gone["code_namespace"], gone["path"], gone["tombstoned_at"]) == (
        PRIVATE.code_namespace,
        "lib/settle.py",
        None,
    )
    assert (gone["state"], gone["reason"]) == ("missing", "not_found")
    assert (gone["checked_commit"], gone["changed_since"]) == ("e" * 40, "e" * 40)
    ((part,),) = [t.after.parts for t in plan.marks.transitions]
    assert (part["key"], part["state"]) == (gone["anchor_key"], "missing")
    world.private_defs = [
        Definition("lib/a.py", "settle", "settle", start_line=1, end_line=2),
        Definition("lib/b.py", "settle", "settle", start_line=1, end_line=2),
    ]
    (ambiguous,), _ = await edit(both)
    assert (ambiguous["state"], ambiguous["reason"], ambiguous["changed_since"]) == (
        "unresolved",
        "ambiguous",
        "",
    )


async def test_a_writer_who_cannot_read_a_repository_keeps_its_automatic_anchors(
    world: _World,
) -> None:
    """A writer who reads one scope repository changes a section that names a name followed
    in the other: the row stays while the section names it, so it is there when a reader
    then sends the same text (the record says it all), and goes once the section no longer
    names it."""
    world.private_defs = [Definition("lib/settle.py", "settle", "settle", start_line=1, end_line=4)]
    text = "# Guide\n\n## Pay\n\nCall `settle`.\n"
    tags = [f"repo:{BILLING.repo_id}", f"repo:{PRIVATE.repo_id}"]
    both, billing = (
        _reads(BILLING.code_namespace, PRIVATE.code_namespace),
        _reads(BILLING.code_namespace),
    )
    first = _doc(text, namespace="docs", tags=tags)
    world.store(await _plan(first, reads=both))
    edited = _doc(
        text.replace("`settle`.", "`settle` twice."), namespace="docs", tags=tags, version=2
    )
    world.store(await _plan(edited, reads=billing, prior=first, at=T0 + timedelta(minutes=1)))
    live = [r for r in world.rows if r["tombstoned_at"] is None]
    assert [(r["declared"], r["code_namespace"], r["state"]) for r in live] == [
        ("settle", PRIVATE.code_namespace, "fresh")
    ]
    same = edited.model_copy(update={"version": 3})
    again = await _plan(same, reads=both, prior=edited, at=T0 + timedelta(minutes=2))
    assert again.anchors == [] and again.parse is None
    dropped = _doc(text.replace("`settle`", "it"), namespace="docs", tags=tags, version=3)
    gone = await _plan(dropped, reads=billing, prior=edited, at=T0 + timedelta(minutes=2))
    assert [(r["declared"], r["tombstoned_at"] is not None) for r in gone.anchors] == [
        ("settle", True)
    ]


async def test_a_name_waits_while_the_index_trails_the_fetched_tip(world: _World) -> None:
    """A name two definitions in the repository match is ambiguous, not waiting."""
    text = "# Guide\n\nCall `settle` and `dup`.\n"
    assert _automatic_rows(await _plan(_doc(text))) == []
    world.tips[BILLING.repo_id] = "f" * 40
    (row,) = _automatic_rows(await _plan(_doc(text)))
    assert (row["declared"], row["state"], row["qualified_name"], row["pending_since"]) == (
        "settle",
        "pending",
        "*",
        T0,
    )


async def test_an_excluded_document_keeps_its_explicit_anchors_and_follows_no_names(
    world: _World,
) -> None:
    world.options[BILLING.repo_id] = repo_documents.Options(auto_anchor_exclude=("**/adr/**",))
    text = "# Decision\n\n<!-- loom:covers src/billing.py -->\n\nWe call `charge` and `refund`.\n"
    uri = f"repo-doc:{BILLING.repo_id}:docs/adr/0001.md"
    plan = await _plan(_doc(text, tags=[repo_documents.KIND_TAG], source_uri=uri))
    assert _automatic_rows(plan) == []
    file = _by_declared(plan)["src/billing.py"]
    assert (file["state"], file["tracks"], file["cited_names"]) == ("fresh", 0, [])
    assert plan.parse is not None and plan.parse["auto_anchors"] == 0


async def test_the_namespace_switch_removes_automatic_anchors_in_its_setters_name(
    world: _World,
) -> None:
    text = "# Guide\n\nCall `refund`.\n"
    first = await _plan(_doc(text))
    (row,) = _automatic_rows(first)
    world.store(first)
    world.namespace_rules = NamespaceAnchorRules(auto_anchors=False, set_by="human:bea")
    again = await _plan(_doc(text, version=2), prior=_doc(text), at=T0 + timedelta(minutes=1))
    assert _automatic_rows(again) == []
    assert [r["anchor_key"] for r in again.anchors if r["tombstoned_at"]] == [row["anchor_key"]]
    close = anchoring.close_of(_doc(text), "ada", T0, channel="http")
    policy = AutoPolicy(False, "namespace")
    auto = anchoring._auto_close(policy, world.namespace_rules, {}, close, switched=True)
    assert (auto.how, auto.by, auto.by_kind) == ("auto_anchors_off", "human:bea", "person")


async def test_unknown_and_unreadable_default_repositories_answer_alike(world: _World) -> None:
    """A namespace's default repository the writer cannot read answers as one the
    registry lacks: the same warnings and no automatic anchor in it."""
    text = "# Guide\n\n<!-- loom:covers src/billing.py -->\n\nCall `charge`.\n"

    async def answer() -> tuple[list[AnchorWarning], list[AnchorRow]]:
        plan = await _plan(_doc(text, namespace="docs"), reads=_reads())
        return plan.outcome.warnings, _automatic_rows(plan)

    world.namespace_rules = NamespaceAnchorRules(
        document_repo=PRIVATE.repo_id, document_repo_ref="acme/private"
    )
    unreadable = await answer()
    world.repos.pop(PRIVATE.repo_id)
    unknown = await answer()
    assert unknown == unreadable
    assert unknown[0] == [AnchorWarning("repository_unknown", "acme/private", detail="default")]


def _open_mark_on(row: AnchorRow) -> Mark:
    """A mark whose one open part is `row`'s, raised by a body change."""
    from server.knowledge.domain import marks

    change = marks.PartChange(
        key=row["anchor_key"],
        kind=row["kind"],
        channel=row["channel"],
        declared=row["declared"],
        state="changed",
        change_kind="body",
        commit="d" * 40,
        author="bea",
        place=None,
        was=None,
        repo_id=row["repo_id"],
        code_namespace=row["code_namespace"],
        row_version=row["version"],
    )
    mark = marks.raise_parts(
        None,
        [change],
        namespace=row["namespace"],
        source_uri=row["source_uri"],
        cause="code",
        section_key=row["section_key"],
        section_path=tuple(row["section_path"]),
        section_sha256=row["section_sha256"],
        at=T0,
        mark_id="m1",
    )
    assert mark is not None
    return mark


async def test_a_switch_keeps_the_file_anchors_of_a_repository_the_worker_cannot_read(
    world: _World,
) -> None:
    """The reconcile leg plans as a worker, which reads no repository a `loom-repo:` key
    names: a switch then refuses none of the document's file anchors. Turned off, they
    stop tracking where they were checked; turned on again, they stay as they are."""
    world.defs.append(
        Definition("src/billing.py", "Invoice.charge", "charge", start_line=30, end_line=31)
    )
    text = (
        "---\nloom-repo: acme/billing\n---\n# Guide\n\n"
        "<!-- loom:covers src/billing.py -->\n\nSee `charge`.\n"
    )
    doc = _doc(text, namespace="docs")
    first = await _plan(doc)
    world.store(first)
    tracked = _by_declared(first)["src/billing.py"]
    assert (tracked["cited_names"], tracked["tracks"]) == (["charge"], 1)

    async def reconcile(at: datetime) -> anchoring.RevisionPlan:
        plan = await _reconciled(doc, at)
        world.store(plan)
        return plan

    world.namespace_rules = NamespaceAnchorRules(auto_anchors=False, set_by="human:bea")
    off = await reconcile(T0 + timedelta(minutes=1))
    file = _by_declared(off)["src/billing.py"]
    assert (file["resolvable"], file["reason"], file["state"]) == (1, "", "fresh")
    assert (file["tracks"], file["cited_names"], file["anchored_commit"]) == (0, [], HEAD)
    assert off.parse is not None and json.loads(off.parse["anchor_warnings"]) == []
    world.namespace_rules = NamespaceAnchorRules()
    on = await reconcile(T0 + timedelta(minutes=2))
    assert on.anchors == []
    assert [r for r in world.rows if r["resolvable"] == 0] == []


async def test_a_record_parsed_before_automatic_anchors_is_parsed_again_quietly(
    world: _World,
) -> None:
    """D-07: the reparse after the bump adds the automatic anchors and narrows the names
    a file anchor tracks without closing its open part or raising a mark."""
    text = "# Guide\n\n<!-- loom:covers src/billing.py -->\n\nCall `charge`.\n"
    doc = _doc(text)
    now = await _plan(doc)
    file = _by_declared(now)["src/billing.py"]
    # what parse version 1 stored: no automatic anchor, the file tracking `charge`
    v1_file: AnchorRow = {**file, "cited_names": ["charge"], "tracks": 1, "mark_id": "m1"}  # type: ignore[typeddict-item]
    assert now.parse is not None
    world.records[doc.source_uri] = {**now.parse, "parse_version": 1, "auto_anchors": 0}  # type: ignore[typeddict-item]
    world.rows = [v1_file]
    world.marks = [_open_mark_on(v1_file)]
    again = await _reconciled(doc, T0 + timedelta(minutes=1))
    assert [r["declared"] for r in _automatic_rows(again)] == ["charge"]
    narrowed = _by_declared(again)["src/billing.py"]
    assert (narrowed["cited_names"], narrowed["tracks"], narrowed["mark_id"]) == ([], 0, "m1")
    assert again.marks.transitions == []
    assert again.parse is not None and again.parse["parse_version"] == PARSE_VERSION


async def test_a_waiting_name_is_kept_in_the_index_that_trails_its_tip(world: _World) -> None:
    """A qualified name no definition names waits in the first scope repository; while a
    repository's index trails its fetched tip, a name waits there, where catching up may
    define it. A bare name nothing defines stores nothing."""
    text = "# Guide\n\nCall `settle` and `billing.payout`.\n"
    tags = [f"repo:{BILLING.repo_id}", f"repo:{PRIVATE.repo_id}"]
    doc = _doc(text, namespace="docs", tags=tags)
    reads = _reads(BILLING.code_namespace, PRIVATE.code_namespace)

    async def waiting() -> dict[str, tuple[str, str]]:
        rows = _automatic_rows(await _plan(doc, reads=reads))
        return {r["declared"]: (r["state"], r["code_namespace"]) for r in rows}

    assert await waiting() == {"billing.payout": ("pending", BILLING.code_namespace)}
    world.tips[PRIVATE.repo_id] = "f" * 40
    assert await waiting() == {
        "settle": ("pending", PRIVATE.code_namespace),
        "billing.payout": ("pending", PRIVATE.code_namespace),
    }


async def test_a_file_anchor_added_alone_in_frontmatter_gets_a_row_in_each_citing_section(
    world: _World,
) -> None:
    """Frontmatter is outside every section's hash, so a write that only adds `paths:`
    finds no section again; the new document-level file anchor still gets a row in each
    section that cites a name its file defines."""
    # billing.py defines `charge` twice, so no automatic anchor takes it from the file
    world.defs.append(
        Definition("src/billing.py", "Invoice.charge", "charge", start_line=30, end_line=31)
    )
    body = "# Guide\n\n## Pay\n\nCall `charge`.\n\n## Refunds\n\nCall `refund`.\n"
    first = _doc(body)
    world.store(await _plan(first))
    added = _doc(f"---\npaths: [src/billing.py]\n---\n{body}", version=2)
    plan = await _plan(added, prior=first, at=T0 + timedelta(minutes=1))
    rows = [
        r for r in plan.anchors if r["tombstoned_at"] is None and r["declared"] == "src/billing.py"
    ]
    assert {tuple(r["section_path"]): (r["cited_names"], r["tracks"]) for r in rows} == {
        (): ([], 0),
        ("Guide", "Pay"): (["charge"], 1),
    }


async def test_a_repositorys_first_index_finds_the_automatic_anchors_that_waited(
    world: _World,
) -> None:
    """Before its first index a repository holds no automatic anchor of the documents it
    scopes. The reconcile after the index finds every section again; where the worker
    reads no scope repository (a `loom-repo:` key), the next write of a reader does."""
    world.heads[BILLING.repo_id] = ""
    world.namespace_rules = NamespaceAnchorRules(
        document_repo=BILLING.repo_id, document_repo_ref="acme/billing"
    )
    text = "# Guide\n\n## Pay\n\nCall `refund`.\n\n## Other\n\nIntro.\n"
    default = _doc(text, namespace="docs")
    named = _doc(f"---\nloom-repo: acme/billing\n---\n{text}", namespace="docs", source_uri="r")
    for doc in (default, named):
        written = await _plan(doc)
        assert _automatic_rows(written) == []
        world.store(written)
    world.heads[BILLING.repo_id] = HEAD

    async def reconcile(doc: DocumentRow) -> anchoring.RevisionPlan:
        plan = await _reconciled(doc, T0 + timedelta(minutes=1))
        world.store(plan)
        return plan

    assert [r["declared"] for r in _automatic_rows(await reconcile(default))] == ["refund"]
    assert _automatic_rows(await reconcile(named)) == []
    edited = named.content.replace("Intro.", "Intro, edited.")
    later = _doc(edited, namespace="docs", source_uri="r", version=2)
    plan = await _plan(later, prior=named, at=T0 + timedelta(minutes=2))
    assert [r["declared"] for r in _automatic_rows(plan)] == ["refund"]


@pytest.mark.parametrize("level", ["namespace", "repository"])
async def test_turning_automatic_anchors_off_closes_their_parts_in_the_setters_name(
    world: _World, level: str
) -> None:
    """The re-parse after a namespace's or a repository's switch closes the open part on
    an automatic anchor `auto_anchors_off`, by whom and through what the switch was
    stored, not the document's last writer."""
    doc = _doc("# Guide\n\nCall `refund`.\n")
    first = await _plan(doc)
    world.store(first)
    (row,) = _automatic_rows(first)
    world.marks = [_open_mark_on(row)]
    if level == "namespace":
        world.namespace_rules = NamespaceAnchorRules(
            auto_anchors=False, set_by="human:bea", channel="dashboard"
        )
    else:
        world.options[BILLING.repo_id] = repo_documents.Options(
            auto_anchors=False, auto_anchors_set_by="human:bea", auto_anchors_channel="dashboard"
        )
    off = await _reconciled(doc, T0 + timedelta(minutes=1))
    assert _automatic_rows(off) == []
    (closed,) = off.marks.transitions
    after = closed.after
    assert (after.open, after.closed_how, after.closed_by, after.closed_channel) == (
        False,
        "auto_anchors_off",
        "human:bea",
        "dashboard",
    )


async def test_a_move_into_a_repository_whose_switch_is_off_closes_in_the_writers_name(
    world: _World,
) -> None:
    """A write that moves the document into a repository whose switch is off turns its
    automatic anchors off by the writer's own act: the open part closes in the writer's
    name, not in the name of who set that switch."""
    world.namespace_rules = NamespaceAnchorRules(
        document_repo=BILLING.repo_id, document_repo_ref="acme/billing"
    )
    text = "# Guide\n\nCall `refund`.\n"
    doc = _doc(text, namespace="docs")
    first = await _plan(doc)
    world.store(first)
    (row,) = _automatic_rows(first)
    world.marks = [_open_mark_on(row)]
    world.options[PRIVATE.repo_id] = repo_documents.Options(
        auto_anchors=False, auto_anchors_set_by="human:bea", auto_anchors_channel="dashboard"
    )
    moved = _doc(f"---\nloom-repo: acme/private\n---\n{text}", namespace="docs", version=2)
    plan = await _plan(
        moved,
        reads=_reads(BILLING.code_namespace, PRIVATE.code_namespace),
        prior=doc,
        at=T0 + timedelta(minutes=1),
    )
    assert plan.parse is not None and plan.parse["repo_ids"] == [PRIVATE.repo_id]
    assert [r["anchor_key"] for r in plan.anchors if r["tombstoned_at"]] == [row["anchor_key"]]
    (closed,) = plan.marks.transitions
    assert (closed.after.open, closed.after.closed_how, closed.after.closed_by) == (
        False,
        "auto_anchors_off",
        "ada",
    )


async def test_a_write_answers_the_marks_it_cleared_and_those_left_open(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """FR-28: a metadata write reads the open marks once and lists the one it left; a
    write that changes the marked section's text names the mark and the anchor it closed,
    and leaves none open."""
    first = _doc(GUIDE)
    plan = await _plan(first)
    world.store(plan)
    world.marks = [_open_mark_on(_by_declared(plan)["src/billing.py#charge"])]
    mark_reads = _counted_mark_reads(monkeypatch)
    tagged = first.model_copy(update={"version": 2, "tags": ["team:billing"]})
    kept = await _plan(tagged, prior=first, at=T0 + timedelta(minutes=1))
    assert kept.parse is None and kept.outcome.marks_cleared == []
    assert mark_reads == [[(BILLING.code_namespace, "doc://guide.md")]]
    assert [(m.mark_id, m.section, m.cause, m.parts) for m in kept.outcome.marks_open] == [
        ("m1", "Billing", "code", ["src/billing.py#charge"])
    ]
    edited = _doc(GUIDE.replace("Call `charge`", "Charge with `charge`"), version=3)
    fixed = await _plan(edited, prior=tagged, at=T0 + timedelta(minutes=2))
    assert [(m.mark_id, m.section, m.parts) for m in fixed.outcome.marks_cleared] == [
        ("m1", "Billing", ["src/billing.py#charge"])
    ]
    assert fixed.outcome.marks_open == []


def _source_mark(doc: DocumentRow) -> Mark:
    """`doc`'s source mark, one open part for the source behind its edge `e1`."""
    from server.knowledge.domain import marks

    change = marks.PartChange(
        key="e1",
        kind="derived_from",
        channel="",
        declared="",
        state="revised",
        change_kind="",
        commit="",
        author="",
        place=None,
        was=None,
        revision_used=3,
        revision_now=4,
    )
    mark = marks.raise_parts(
        None,
        [change],
        namespace=doc.namespace,
        source_uri=doc.source_uri,
        cause="source",
        section_key="",
        section_path=(),
        section_sha256="",
        at=T0,
        mark_id="m-source",
    )
    assert mark is not None
    return mark


async def test_a_write_of_a_page_without_anchors_answers_its_open_source_mark(
    world: _World,
) -> None:
    """A page built from sources holds its source mark without any anchor: a write that
    sends no derived_from (its text, then its tags alone) lists it open and leaves it as
    it is, which only the links plan changes."""
    first = _doc("# Guide\n\nPlain.\n", namespace="docs")
    world.store(await _plan(first))
    world.marks = [_source_mark(first)]
    edited = _doc("# Guide\n\nStill plain.\n", namespace="docs", version=2)
    plan = await _plan(edited, prior=first, at=T0 + timedelta(minutes=1))
    assert plan.parse is not None and plan.parse["explicit_anchors"] == 0
    world.store(plan)
    tagged = edited.model_copy(update={"version": 3, "tags": ["team:billing"]})
    kept = await _plan(tagged, prior=edited, at=T0 + timedelta(minutes=2))
    assert kept.parse is None
    for p in (plan, kept):
        assert p.marks.transitions == [] and p.outcome.marks_cleared == []
        assert [(m.mark_id, m.section, m.cause, m.parts) for m in p.outcome.marks_open] == [
            ("m-source", "", "source", ["e1"])
        ]


async def test_a_delete_closes_the_source_mark_of_a_page_without_anchors(world: _World) -> None:
    """The delete closes a page's source mark `document_deleted` though its record holds
    no anchor, so no open mark is left on the deleted page."""
    page = _doc("# Guide\n\nPlain.\n", namespace="docs")
    world.store(await _plan(page))
    world.marks = [_source_mark(page)]
    gone = await anchoring.delete_plan(
        ORG, page.namespace, page.source_uri, writer="ada", identity=_ANON, at=T0, channel="http"
    )
    assert gone.anchors == [] and gone.parse is not None
    assert [(m.mark_id, m.cause, m.parts) for m in gone.outcome.marks_cleared] == [
        ("m-source", "source", ["e1"])
    ]
    (t,) = gone.marks.transitions
    assert t.after.mark_id == "m-source" and not t.after.open
    assert [(p["key"], p["how"], p["by"]) for p in t.after.parts] == [
        ("e1", "document_deleted", "ada")
    ]


async def test_a_delete_answers_every_mark_it_closed(world: _World) -> None:
    """The delete closes the marks `document_deleted` in the deleter's name, not the
    author's, through the delete's channel."""
    plan = await _plan(_doc(GUIDE))
    world.store(plan)
    world.marks = [_open_mark_on(_by_declared(plan)["src/billing.py#charge"])]
    gone = await anchoring.delete_plan(
        ORG,
        BILLING.code_namespace,
        "doc://guide.md",
        writer="agent:bot",
        identity=_ANON,
        at=T0,
        channel="worker",
    )
    assert [(m.mark_id, m.section) for m in gone.outcome.marks_cleared] == [("m1", "Billing")]
    (t,) = gone.marks.transitions
    assert {(p["how"], p["by"], p["by_kind"], p["by_channel"]) for p in t.after.parts} == {
        ("document_deleted", "agent:bot", "agent", "worker")
    }


@pytest.mark.parametrize("replaced", [False, True])
async def test_a_write_opens_no_mark_on_a_document_another_one_replaces(
    world: _World, monkeypatch: pytest.MonkeyPatch, replaced: bool
) -> None:
    """A text change that still cites a definition the code lost opens a part, unless a
    live document replaces the document: then its rows are planned and no mark opens."""
    reads: list[Any] = []

    async def replacing(org: str, docs: Sequence[tuple[str, str]]) -> set[tuple[str, str]]:
        reads.append(list(docs))
        return set(docs) if replaced else set()

    monkeypatch.setattr(document_links, "replaced", replacing)
    first = _doc(GUIDE)
    world.store(await _plan(first))
    world.defs = [d for d in world.defs if d.name != "charge"]
    edited = _doc(GUIDE.replace("Call `charge`", "Charge with `charge`"), version=2)
    plan = await _plan(edited, prior=first, at=T0 + timedelta(minutes=1))
    assert _by_declared(plan)["src/billing.py#charge"]["state"] == "missing"
    opened = [t.after for t in plan.marks.transitions if t.before is None]
    assert [m.cause for m in opened] == ([] if replaced else ["code"])
    assert reads == [[(BILLING.code_namespace, "doc://guide.md")]]


DECISION_ADDRESS = "team-arch/decision:" + "a" * 16


def _decision_mark(doc: DocumentRow) -> Mark:
    """`doc`'s decision mark, as a later build opens it: one open part per decision."""
    from server.knowledge.domain import marks

    change = marks.PartChange(
        key=DECISION_ADDRESS,
        kind="decision",
        channel="frontmatter",
        declared="",
        state="revised",
        change_kind="revised",
        commit="",
        author="",
        place=None,
        was=None,
        revision_used=3,
        revision_now=4,
    )
    mark = marks.raise_parts(
        None,
        [change],
        namespace=doc.namespace,
        source_uri=doc.source_uri,
        cause="decision",
        section_key="",
        section_path=(),
        section_sha256="",
        at=T0,
        mark_id="m-decision",
    )
    assert mark is not None
    return mark


async def test_drops_decisions_only_when_the_previous_record_named_them(world: _World) -> None:
    """Fails when a revision that removed the `decisions` key leaves a later build's edges
    live, or when a document that never named decisions stops taking the quick path."""
    first = _doc("---\ndecisions:\n  - decision:" + "a" * 16 + "\n---\n# Guide\n", namespace="docs")
    named = await _plan(first)
    assert named.parse is not None
    as_skipped = named.parse  # this build stores a list as a skipped property
    plain = (await _plan(_doc("# Guide\n", namespace="docs"))).parse
    assert plain is not None
    with_pairs = {
        **plain,
        "parse_version": PARSE_VERSION + 1,
        "fm_links": [("decisions", DECISION_ADDRESS)],
    }
    without = _doc("# Guide\n\nEdited.\n", namespace="docs").model_copy(update={"version": 2})
    fm_without = read_frontmatter(without.content)
    fm_with = read_frontmatter(first.content)
    got = [
        anchoring.drops_decisions(fm_without, rec)  # type: ignore[arg-type]
        for rec in (with_pairs, as_skipped, plain)
    ]
    assert got == [True, True, False]
    assert not anchoring.drops_decisions(fm_with, with_pairs)  # type: ignore[arg-type]
    world.records[first.source_uri] = as_skipped
    plan = await _plan(without, prior=first, at=T0 + timedelta(minutes=1))
    assert plan.drops_decisions


async def test_links_skip_decisions_pairs(world: _World) -> None:
    """Fails when a later build's `decisions` pairs reach the links planner as `replaces`
    entries, which would plan each as a link to a document."""
    first = _doc("# Guide\n", namespace="docs")
    rec = (await _plan(first)).parse
    assert rec is not None
    a = "knowledge:docs/kb/old.md"
    rec = {**rec, "fm_links": [("replaces", a), ("decisions", DECISION_ADDRESS)]}
    assert anchoring._links(rec) == (("replaces", a),)  # type: ignore[arg-type]
    assert anchoring._decision_pairs(rec) == [DECISION_ADDRESS]  # type: ignore[arg-type]
    world.records[first.source_uri] = rec  # type: ignore[assignment]
    edited = _doc("# Guide\n\nEdited.\n", namespace="docs", version=2)
    plan = await _plan(edited, prior=first, at=T0 + timedelta(minutes=1))
    assert plan.previous_fm_links == (("replaces", a),)


async def test_a_decision_mark_passes_the_mark_plan_unchanged(world: _World) -> None:
    """Fails when the code mark planner raises, closes or rekeys a decision mark's parts
    on a revision that names no decision change."""
    first = _doc("# Guide\n\nPlain.\n", namespace="docs")
    world.store(await _plan(first))
    world.marks = [_decision_mark(first)]
    edited = _doc("# Guide\n\nStill plain.\n", namespace="docs", version=2)
    plan = await _plan(edited, prior=first, at=T0 + timedelta(minutes=1))
    assert plan.marks.transitions == [] and plan.outcome.marks_cleared == []
    assert [(m.mark_id, m.cause, m.parts) for m in plan.outcome.marks_open] == [
        ("m-decision", "decision", [DECISION_ADDRESS])
    ]
