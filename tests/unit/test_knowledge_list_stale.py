"""knowledge.list with `stale`, `repo`, `mine` and order `stale_since`: which statement
each selects with, the stale_since order and its cursor, a `repo` cursor across a change
of its namespaces, the refusals, the steward columns, and `checked`, which is answered
with no rows, words every state and names a repository the caller cannot read only when
a row's marks name it. A page reads marks only for the rows it can serve, and a source's
copy at the address it is stored at."""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock

import pytest

from server.code.app.repo_scope import Repository
from server.code.domain.index import repo_documents
from server.core.errors import CursorOrderChangedError, ValidationError
from server.knowledge.api.models_knowledge import KnowledgeListInput
from server.knowledge.app import (
    code_readers,
    copy_freshness,
    document_reads,
    document_rules,
    list_living,
    marks_read,
    source_access,
    source_listing,
)
from server.knowledge.app.copy_freshness import Withheld
from server.knowledge.app.marks_read import DocumentMarks, PageMarks, SectionIndex
from server.knowledge.app.source_list_proofs import ListProofs
from server.knowledge.domain import document_links as document_links_rules
from server.knowledge.domain import mark_notes
from server.knowledge.domain.document_review import ProtectedPrefix, ReviewRules
from server.knowledge.domain.drafts import OpenRow
from server.knowledge.store import document_marks, document_parses
from server.knowledge.store import documents as documents_repo
from server.knowledge.store.document_marks import StaleKey
from server.memory.api.models_stewardship import StewardshipItem
from server.memory.app import stewardship
from server.observability import degradations
from server.transport.mcp_descriptions import (
    ASSISTANT_TOOL_DESCRIPTIONS,
    STALE_LIST,
    TOOL_DESCRIPTIONS,
)
from tests.unit.test_marks_read import CHECKED, NS, URI, _change, _check, _mark, _read

AT = datetime(2026, 3, 1, 9, 0)
WIDGETS = Repository("r1", "acme/widgets", "widgets")
NAMES = {"r1": "widgets", "r2": "secret"}


def _row(uri: str, namespace: str = NS) -> dict[str, Any]:
    return {
        "namespace": namespace,
        "source_uri": uri,
        "title": uri,
        "description": "",
        "tags": [],
        "ingested_at": AT,
        "dated_at": AT,
        "superseded_at": None,
        "blob_path": "",
        "blob_size": 0,
        "blob_content_type": "",
        "original_filename": "",
        "content_preview": "",
        "source_link": "",
        "source_modified_at": "",
        "actor": "user:ada",
        "format": "",
        "ingestion_id": "",
        "source_name": "",
        "repo_path": "",
        "protected_by": "",
        "protected_at": None,
        "chunk_count": 1,
        "version": 1,
        "content_sha256": "",
    }


class World:
    """The reads a list makes, as a test sets them, and what each was asked."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self.rows: list[dict[str, Any]] = []
        self.keys: list[StaleKey] = []
        self.marked: dict[tuple[str, str], Any] = {}  # key -> its open marks
        self.indexes: dict[tuple[str, str], SectionIndex] = {}  # key -> its parse record
        self.checks = {"r1": _check()}
        self.reads = {"widgets": True}
        self.scopes = ["r1"]
        self.items: list[StewardshipItem] = []
        self.spellings = frozenset({"ann"})
        self.asked: dict[str, list[Any]] = {}
        # The agents' drafts waiting on the documents, and the namespaces the caller writes.
        self.drafts: list[OpenRow] = []
        self.writes: set[str] = {NS, "team", "other"}
        patch = monkeypatch.setattr
        patch(document_reads, "readable_namespaces", self._named)
        patch(copy_freshness, "withheld", self._withheld)
        patch(source_access, "prepare", self._prepare)
        patch(documents_repo, "list_with_chunk_counts", self._listed)
        patch(documents_repo, "list_rows_at", self._rows_at)
        patch(document_marks, "stale_page", self._stale_page)
        patch(document_parses, "repos_of_namespaces", self._scopes)
        patch(marks_read, "marks_for", self._marks_for)
        patch(stewardship, "attention", self._attention)
        patch(stewardship, "listed_attention", self._attention)
        patch(stewardship, "caller_spellings", self._spellings)
        patch(list_living.drafts, "open_rows_for", self._open_rows)
        patch(list_living.authz, "row_reach", self._reach)

    def _ask(self, name: str, value: Any) -> None:
        self.asked.setdefault(name, []).append(value)

    async def _named(self, org: str, namespace: str, names: list[str]) -> list[str]:
        return [namespace, *names]

    async def _withheld(self, org: str, namespaces: Any, **_: Any) -> Withheld:
        return Withheld()

    async def _prepare(self, org: str, namespaces: list[str]) -> source_access.ReadPlan:
        self._ask("prepare", namespaces)
        return source_access.ReadPlan(org)

    async def _listed(self, org: str, namespaces: list[str], **kw: Any) -> list[dict[str, Any]]:
        params: dict[str, Any] = {}
        self._ask("list", (kw, kw["exclude"](params), params))
        return self.rows[: kw["limit"]]

    async def _rows_at(self, org: str, addresses: Any, **_: Any) -> list[dict[str, Any]]:
        self._ask("rows_at", list(addresses))
        return [r for r in reversed(self.rows) if (r["namespace"], r["source_uri"]) in addresses]

    async def _stale_page(self, org: str, namespaces: Any, **kw: Any) -> list[StaleKey]:
        self._ask("stale_page", kw)
        after = kw["after"]
        later = [k for k in self.keys if (k.sorts_last, k.since, k.namespace, k.source_uri) > after]
        return later[: kw["limit"]]

    async def _scopes(self, org: str, namespaces: Any, **_: Any) -> list[str]:
        return list(self.scopes)

    async def _marks_for(self, org: str, docs: Any, *, repos: Any = ()) -> PageMarks:
        self._ask("marks_for", (sorted(docs), sorted(repos)))
        return PageMarks(
            org=org,
            docs={
                k: DocumentMarks(
                    k, self.indexes.get(k), tuple(_read(m) for m in self.marked.get(k, ())), ()
                )
                for k in docs
            },
            code_reads=self.reads,
            checks=self.checks,
            names=NAMES,
            owners={"r1": "acme/widgets"},
        )

    async def _attention(self, org: str, namespace: str, now: Any) -> stewardship.Attention:
        return stewardship.Attention(items=tuple(self.items))

    async def _spellings(self, org: str) -> frozenset[str]:
        return self.spellings

    async def _open_rows(self, org: str, docs: Any, *, writer_namespaces: Any) -> list[OpenRow]:
        self._ask("open_drafts", (sorted(docs), sorted(writer_namespaces)))
        return [
            d
            for d in self.drafts
            if (d.namespace, d.source_uri) in docs and d.namespace in writer_namespaces
        ]

    async def _reach(self, org: str, namespace: str, role: Any) -> bool:
        return namespace in self.writes


@pytest.fixture
def world(monkeypatch: pytest.MonkeyPatch) -> World:
    return World(monkeypatch)


def _input(**kw: Any) -> KnowledgeListInput:
    return KnowledgeListInput(org="acme", namespace=NS, **kw)


def _key(uri: str, days: int, *, last: bool = False) -> StaleKey:
    return StaleKey(NS, uri, AT + timedelta(days=days), last, not last, 1)


def _item(uri: str, responsible: str, kind: str = "document") -> StewardshipItem:
    return StewardshipItem(
        target_kind=kind,
        target_key=uri,
        agent="-",
        steward=responsible,
        responsible=responsible,
        review_every_days=30,
        assigned_by="admin",
        assigned_at=AT,
    )


async def test_stale_ingested_adds_open_marks_term(world: World) -> None:
    """Fails when a stale list by time reads documents with no open mark, or reads the
    mirrored leg."""
    world.rows = [_row("doc://a.md")]
    out = await document_reads.handle_knowledge_list(_input(stale=True, repo=""))
    assert [r.source_uri for r in out.rows] == ["doc://a.md"]
    ((kw, term, params),) = world.asked["list"]
    assert "loom.document_open_marks FINAL" in term and params["om_ns"] == [NS]
    assert "has(repo_ids" not in term and kw["order"] == "ingested"
    plain = await document_reads.handle_knowledge_list(_input())
    assert plain.rows and world.asked["list"][1][1] == ""


@pytest.mark.parametrize(
    "filters", [{"stale": True}, {"stale": True, "order": "stale_since"}, {"mine": True}]
)
async def test_stale_or_mine_list_prepares_no_mirror_plan(
    world: World, filters: dict[str, Any]
) -> None:
    """Fails when a stale or `mine` list, which never reads the mirrored leg, pays for the
    mirror plan's reads (an authorization per namespace, the sources, the reader)."""
    world.items = [_item("doc://a.md", "ann")]
    await document_reads.handle_knowledge_list(_input(namespaces=["team"], **filters))
    assert "prepare" not in world.asked
    await document_reads.handle_knowledge_list(_input(namespaces=["team"]))
    assert world.asked["prepare"] == [[NS, "team"]]


async def test_stale_since_order_and_cursor_round_trip(world: World) -> None:
    """Fails when the rows leave Q-M2's order, or the cursor does not continue after the
    last key read."""
    world.keys = [_key("doc://a.md", 1), _key("doc://b.md", 2), _key("doc://c.md", 3)]
    world.rows = [_row("doc://a.md"), _row("doc://b.md"), _row("doc://c.md")]
    first = await document_reads.handle_knowledge_list(
        _input(stale=True, order="stale_since", limit=2)
    )
    assert [r.source_uri for r in first.rows] == ["doc://a.md", "doc://b.md"]
    assert first.next_cursor
    rest = await document_reads.handle_knowledge_list(
        _input(stale=True, order="stale_since", limit=2, cursor=first.next_cursor)
    )
    assert [r.source_uri for r in rest.rows] == ["doc://c.md"] and rest.next_cursor is None
    assert world.asked["stale_page"][1]["after"] == (
        False,
        AT + timedelta(days=2),
        NS,
        "doc://b.md",
    )
    assert "list" not in world.asked  # no read by time


async def test_stale_since_keeps_the_property_filter(world: World) -> None:
    """Fails when a stale_since list reads past `property_equals`, which the list by time
    applies, and so lists every stale document whatever its properties."""
    world.keys = [_key("doc://a.md", 1)]
    world.rows = [_row("doc://a.md")]
    await document_reads.handle_knowledge_list(
        _input(stale=True, order="stale_since", property_equals={"status": "accepted"})
    )
    params: dict[str, Any] = {}
    sql = world.asked["stale_page"][0]["documents_term"](params)
    assert "mapContains(properties, {pk0:String})" in sql
    assert (params["pk0"], params["pv0"]) == ("status", "accepted")
    assert (params["parsed_org"], params["parsed_ns"]) == ("acme", [NS])


async def test_stale_since_keeps_the_replaced_filter(world: World) -> None:
    """Fails when a stale_since list reads past `exclude_replaced`, which the list by time
    applies, and so lists a stale document a live replaces edge names."""
    world.keys = [_key("doc://a.md", 1)]
    world.rows = [_row("doc://a.md")]
    await document_reads.handle_knowledge_list(
        _input(stale=True, order="stale_since", exclude_replaced=True)
    )
    params: dict[str, Any] = {}
    sql = world.asked["stale_page"][0]["documents_term"](params)
    assert "(namespace, source_uri) NOT IN (" in sql and "loom.document_link_targets" in sql
    assert (params["replaced_org"], params["replaced_ns"]) == ("acme", [NS])


async def test_stale_lists_keep_the_protected_filter(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a stale list, by time or by stale_since, reads past `protected` and so
    lists every stale document, protected or not."""
    prefix = ReviewRules((ProtectedPrefix("doc://rfc/", "human:ada", AT),))
    monkeypatch.setattr(document_rules, "rules_for_many", AsyncMock(return_value={NS: prefix}))
    world.keys = [_key("doc://a.md", 1)]
    world.rows = [_row("doc://a.md")]
    await document_reads.handle_knowledge_list(_input(stale=True, protected=True))
    ((_kw, term, params),) = world.asked["list"]
    assert "protected_by != ''" in term and params["protected_prefixes"] == [(NS, "doc://rfc/")]
    await document_reads.handle_knowledge_list(
        _input(stale=True, order="stale_since", protected=True)
    )
    params = {}
    sql = world.asked["stale_page"][0]["documents_term"](params)
    assert "protected_by != ''" in sql and params["protected_prefixes"] == [(NS, "doc://rfc/")]


async def test_rows_that_sort_last_come_after(world: World) -> None:
    """Fails when a document whose marks all sort last is not listed after the others, or
    a marked document with no live row ends the list early."""
    world.keys = [
        _key("doc://a.md", 5),
        _key("doc://gone.md", 6),
        _key("doc://moved.md", 1, last=True),
    ]
    world.rows = [_row("doc://moved.md"), _row("doc://a.md")]
    page = await document_reads.handle_knowledge_list(
        _input(stale=True, order="stale_since", limit=2)
    )
    # The deleted document is dropped and the cursor still follows the page.
    assert [r.source_uri for r in page.rows] == ["doc://a.md"] and page.next_cursor
    rest = await document_reads.handle_knowledge_list(
        _input(stale=True, order="stale_since", limit=2, cursor=page.next_cursor)
    )
    assert [r.source_uri for r in rest.rows] == ["doc://moved.md"]


async def test_cursor_of_other_repo_is_refused(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a stale_since cursor reads back for another repository, or a cursor of
    another order is not refused as one."""

    async def readable(org: str, ref: str) -> Repository | None:
        return Repository(ref, f"acme/{ref}", f"cns-{ref}")

    async def namespaces(org: str, repo_id: str, **_: Any) -> list[str]:
        return [NS]

    monkeypatch.setattr(document_reads, "readable_repo", readable)
    monkeypatch.setattr(marks_read, "repo_namespaces", namespaces)
    world.keys = [_key("doc://a.md", 1), _key("doc://b.md", 2)]
    world.rows = [_row("doc://a.md"), _row("doc://b.md")]
    first = await document_reads.handle_knowledge_list(
        _input(stale=True, repo="r1", order="stale_since", limit=1)
    )
    assert first.next_cursor and world.asked["stale_page"][0]["repo_id"] == "r1"
    with pytest.raises(ValidationError) as other:
        await document_reads.handle_knowledge_list(
            _input(stale=True, repo="r2", order="stale_since", cursor=first.next_cursor)
        )
    assert not isinstance(other.value, CursorOrderChangedError)
    with pytest.raises(CursorOrderChangedError):
        await document_reads.handle_knowledge_list(
            _input(stale=True, repo="r1", cursor=first.next_cursor)
        )


@pytest.mark.parametrize("order", ["stale_since", "ingested"])
async def test_repo_cursor_holds_while_its_namespaces_change(
    world: World, monkeypatch: pytest.MonkeyPatch, order: str
) -> None:
    """Fails when the next page of a `repo` list is refused because a namespace gained its
    first open mark in the repository, or lost its last, between two pages: the
    namespaces are derived again on every call, and the cursor holds for the repository."""
    held = [NS]

    async def readable(org: str, ref: str) -> Repository:
        return WIDGETS

    async def namespaces(org: str, repo_id: str, **_: Any) -> list[str]:
        return list(held)

    monkeypatch.setattr(document_reads, "readable_repo", readable)
    monkeypatch.setattr(marks_read, "repo_namespaces", namespaces)
    world.keys = [_key("doc://a.md", 1), _key("doc://b.md", 2)]
    world.rows = [_row("doc://a.md"), _row("doc://b.md")]
    asked = _input(stale=True, repo="widgets", order=order, limit=1)
    cursor = (await document_reads.handle_knowledge_list(asked)).next_cursor
    assert cursor
    for now in ([NS, "team"], ["team"]):
        held[:] = now
        request = await document_reads.resolve_list(asked.model_copy(update={"cursor": cursor}))
        position = request.stale_after or request.cursor
        assert position is not None and position[-2:] == (NS, "doc://a.md")


@pytest.mark.parametrize(
    ("fields", "reason"),
    [
        ({"repo": "widgets"}, "repo_needs_stale"),
        ({"order": "stale_since"}, "stale_since_needs_stale"),
        ({"cause": "decision"}, "cause_needs_stale"),
    ],
)
async def test_unpaired_stale_fields_are_422(
    world: World, fields: dict[str, Any], reason: str
) -> None:
    """Fails when `repo` or order stale_since without `stale` is read instead of
    refused."""
    with pytest.raises(ValidationError) as refused:
        await document_reads.handle_knowledge_list(_input(**fields))
    assert refused.value.extra == {"reason": reason}
    assert refused.value.message == mark_notes.REFUSALS[reason]
    assert world.asked == {}


DECISION = "decision:" + "a" * 16


async def test_cause_narrows_the_open_marks_term_and_the_stale_page(world: World) -> None:
    """Fails when `cause` lists documents marked by another cause."""
    world.rows = [_row("doc://a.md")]
    await document_reads.handle_knowledge_list(_input(stale=True, cause="decision"))
    ((_, term, params),) = world.asked["list"]
    assert "toString(cause) = {om_cause:String}" in term and params["om_cause"] == "decision"
    await document_reads.handle_knowledge_list(
        _input(stale=True, cause="code", order="stale_since")
    )
    assert world.asked["stale_page"][0]["cause"] == "code"


@pytest.mark.parametrize(
    ("rests_on", "namespaces", "address"),
    [
        (DECISION, [], (NS, DECISION)),
        (f"team/{DECISION}", ["other"], ("team", DECISION)),
        (f"memory:team/{DECISION}", [], ("team", DECISION)),
        (f"{DECISION}  # retry policy", [], (NS, DECISION)),
    ],
)
async def test_rests_on_forms(
    world: World, rests_on: str, namespaces: list[str], address: tuple[str, str]
) -> None:
    """Fails when a form of a decision address lists the documents resting on another
    decision, or reads the mirrored leg (a copy links no decision)."""
    world.rows = [_row("doc://a.md")]
    await document_reads.handle_knowledge_list(_input(rests_on=rests_on, namespaces=namespaces))
    ((_, term, params),) = world.asked["list"]
    assert "loom.document_link_targets FINAL" in term and "kind = 'rests_on'" in term
    assert (params["ro_ns"], params["ro_key"]) == (
        address[0],
        document_links_rules.target_key("acme", *address),
    )
    assert "prepare" not in world.asked


@pytest.mark.parametrize(
    ("rests_on", "namespaces", "reason"),
    [
        ("decision:ABC", [], "rests_on_invalid"),
        ("team/kb/a.md", [], "rests_on_invalid"),
        (DECISION, ["team"], "rests_on_needs_namespace"),
    ],
)
async def test_rests_on_refusals(
    world: World, rests_on: str, namespaces: list[str], reason: str
) -> None:
    with pytest.raises(ValidationError) as refused:
        await document_reads.handle_knowledge_list(_input(rests_on=rests_on, namespaces=namespaces))
    assert refused.value.extra == {"reason": reason}
    assert "list" not in world.asked


def test_repo_term_keeps_a_repository_documents_decision_mark() -> None:
    """Fails when a repository's stale list leaves out its documents' decision marks,
    whose parts name no repository."""
    params: dict[str, Any] = {}
    term = document_marks.open_documents_term("acme", [NS], "r1")(params)
    assert "has(repo_ids, {om_repo:String})" in term
    assert "cause = 'decision' AND startsWith(source_uri, {om_repo_doc:String})" in term
    assert params["om_repo_doc"] == repo_documents.address_prefix("r1")


async def test_mine_keeps_responsible_documents(world: World) -> None:
    """Fails when `mine` keeps a document someone else should act on, a memory item, or
    leaves the rows' steward columns empty."""
    world.items = [
        _item("doc://a.md", "ann"),
        _item("doc://b.md", "bob"),
        _item("policy/refunds", "ann", kind="memory"),
    ]
    world.rows = [_row("doc://a.md")]
    out = await document_reads.handle_knowledge_list(_input(mine=True))
    ((_kw, term, params),) = world.asked["list"]
    assert "mine0" in term and params["mine0"] == [(NS, "doc://a.md")]
    (row,) = out.rows
    assert (row.steward, row.responsible) == ("ann", "ann") and out.mine_note == ""


async def test_stale_list_reads_the_stewards_of_its_page_namespaces(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a stale list derives the items under stewardship of a namespace no row
    of the page is in, or a namespace too large to derive leaves its rows' steward columns
    null without a note."""
    asked: list[str] = []

    async def attention(org: str, namespace: str, now: Any) -> stewardship.Attention:
        asked.append(namespace)
        if namespace == "team":
            return stewardship.Attention(too_large=True)
        return stewardship.Attention(items=(_item("doc://a.md", "ann"),))

    monkeypatch.setattr(stewardship, "attention", attention)
    world.rows = [_row("doc://a.md"), _row("doc://t.md", namespace="team")]
    with degradations.scoped():
        out = await document_reads.handle_knowledge_list(
            _input(stale=True, namespaces=["team", "other"])
        )
        noted = degradations.current()
    assert sorted(asked) == [NS, "team"]
    ours, theirs = out.rows
    assert (ours.steward, ours.responsible) == ("ann", "ann")
    assert (theirs.steward, theirs.responsible) == (None, None)
    assert noted == ["knowledge.list: stewards_unread (team: too large)"]


async def test_mine_derives_a_few_namespaces_at_a_time(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a `mine` list derives the stewardship of more than
    `ATTENTION_CONCURRENCY` namespaces at once: each holds statements on the process's
    ClickHouse slots, and a list may name 101 namespaces, or 200 through `repo`."""
    named = [f"team{i:02d}" for i in range(3 * list_living.ATTENTION_CONCURRENCY)]
    running = peak = 0

    async def attention(org: str, namespace: str, now: Any) -> stewardship.Attention:
        nonlocal running, peak
        running += 1
        peak = max(peak, running)
        await asyncio.sleep(0)
        running -= 1
        return stewardship.Attention(items=(_item(f"doc://{namespace}.md", "ann"),))

    monkeypatch.setattr(stewardship, "listed_attention", attention)
    await document_reads.handle_knowledge_list(_input(mine=True, namespaces=named))
    ((_kw, _term, params),) = world.asked["list"]
    assert len(params["mine0"]) == len(named) + 1
    assert peak == list_living.ATTENTION_CONCURRENCY


async def test_mine_with_none_answers_note(world: World) -> None:
    """Fails when an empty `mine` list reads the documents, or answers no reason."""
    world.items = [_item("doc://a.md", "bob")]
    out = await document_reads.handle_knowledge_list(_input(mine=True, namespaces=["team"]))
    assert out.rows == [] and "list" not in world.asked
    assert out.mine_note == (
        "Nothing listed is yours to act on: no document of docs, team names you as its "
        "steward or fallback steward."
    )


async def test_mine_in_a_repo_with_no_readable_namespace_blames_no_one(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a `repo` list with `mine` and no namespace the caller reads holding an
    open mark answers a `mine` note over no namespace, or reads any document."""

    async def readable(org: str, ref: str) -> Repository:
        return WIDGETS

    async def namespaces(org: str, repo_id: str, **_: Any) -> list[str]:
        return []

    monkeypatch.setattr(document_reads, "readable_repo", readable)
    monkeypatch.setattr(marks_read, "repo_namespaces", namespaces)
    out = await document_reads.handle_knowledge_list(_input(stale=True, repo="r1", mine=True))
    assert (out.rows, out.mine_note) == ([], "")
    assert "list" not in world.asked and "stale_page" not in world.asked
    assert [c.repo for c in out.checked] == ["r1"]


async def test_checked_answered_with_no_rows(world: World) -> None:
    """Fails when a stale list with no row answers no check state: on a server with no
    mirror the answer must say not checked, never read as nothing stale."""
    world.checks = {"r1": _check(state="not_checked", reason="no_mirror", checked_commit="")}
    out = await document_reads.handle_knowledge_list(_input(stale=True))
    assert out.rows == []
    (checked,) = out.checked
    assert (checked.repo, checked.state, checked.reason) == ("r1", "not_checked", "no_mirror")
    assert (checked.name, checked.code_namespace) == ("acme/widgets", "widgets")
    assert checked.reason_text == "no git mirror on this server"
    assert checked.note == "widgets: not checked: no git mirror on this server"


async def test_failing_repository_reads_failing_and_its_error_only_to_a_reader(
    world: World,
) -> None:
    """AC 12: fails when a repository whose checks fail is not answered `failing` with its
    reason in words, or a caller who cannot read it, told of it by a row's open mark, is
    served its error."""
    error = "git fetch failed: 403"
    world.checks = {
        "r1": _check(state="failing", error=error),
        "r2": _check("r2", "secret", state="failing", error=error),
    }
    world.reads = {"widgets": True, "secret": False}
    world.rows = [_row(URI)]
    world.marked = {(NS, URI): [_mark("s", ("Guide", "Auth"), _change(repo="r2", cns="secret"))]}
    out = await document_reads.handle_knowledge_list(_input(stale=True))
    reader, other = sorted(out.checked, key=lambda c: c.repo)
    assert (reader.repo, reader.state, reader.error) == ("r1", "failing", error)
    assert reader.reason_text == other.reason_text == "the last checks failed"
    assert reader.note == f"widgets: anchor checks fail: {error}"
    assert (other.repo, other.state, other.error) == ("r2", "failing", "")
    assert other.note == "a repository you cannot read: anchor checks fail"


@pytest.mark.parametrize(
    ("anchored", "note"),
    [
        (True, f"Loom has checked widgets up to {CHECKED[:12]}; widgets: repository documents"),
        (False, "widgets: repository documents"),
    ],
)
async def test_documents_off_reported_beside_state(world: World, anchored: bool, note: str) -> None:
    """FR-11: fails when a repository whose own Markdown files are off does not say so on
    the list, or its line drops the state while its trunk holds anchors."""
    world.checks = {"r1": _check(documents_off=True, anchored=anchored)}
    out = await document_reads.handle_knowledge_list(_input(stale=True))
    (checked,) = out.checked
    assert (checked.state, checked.documents_off) == ("checked", True)
    assert checked.note == (
        f"{note} are off, so its Markdown files are not checked (loom docs enable --repo widgets)"
    )


async def test_checked_keeps_only_readable_scope_repositories(world: World) -> None:
    """Fails when a repository known only from a scope enters `checked` for a caller who
    cannot read it (an unreadable one and an unknown one alike), or when one a row's
    open mark names is left out."""
    world.scopes = ["r1", "r2", "r9"]
    world.checks = {
        "r1": _check(),
        "r2": _check("r2", "secret"),
        "r9": _check("r9", "", state="not_checked", reason="unknown", checked_commit=""),
    }
    world.reads = {"widgets": True, "secret": False}
    out = await document_reads.handle_knowledge_list(_input(stale=True))
    assert [c.repo for c in out.checked] == ["r1"]
    assert world.asked["marks_for"] == [([], ["r1", "r2", "r9"])]
    # A row's open mark in r2 adds r2, with its state and reason only.
    world.rows = [_row(URI)]
    world.marked = {(NS, URI): [_mark("s", ("Guide", "Auth"), _change(repo="r2", cns="secret"))]}
    out = await document_reads.handle_knowledge_list(_input(stale=True))
    secret = next(c for c in out.checked if c.repo == "r2")
    assert (secret.state, secret.checked_commit, secret.name, secret.code_namespace) == (
        "checked",
        "",
        "",
        "",
    )
    assert "secret" not in secret.note


async def test_unknown_repo_answers_unknown(world: World, monkeypatch: pytest.MonkeyPatch) -> None:
    """Fails when an unknown or unreadable `repo` reads anything, answers a cursor, or
    words its check state differently from the catalogue."""

    async def unknown(org: str, ref: str) -> None:
        return None

    monkeypatch.setattr(document_reads, "readable_repo", unknown)
    out = await document_reads.handle_knowledge_list(_input(stale=True, repo="acme/nothing"))
    assert (out.rows, out.next_cursor) == ([], None)
    (checked,) = out.checked
    assert checked.model_dump() == {
        "repo": "acme/nothing",
        "state": "not_checked",
        "reason": "unknown",
        "reason_text": "unknown to this server, or you cannot read it",
        "name": "",
        "code_namespace": "",
        "checked_commit": "",
        "indexed_head": "",
        "lag_s": 0,
        "error": "",
        "documents_off": False,
        "note": "acme/nothing: not checked: unknown to this server, or you cannot read it",
    }
    assert "list" not in world.asked and "stale_page" not in world.asked


async def test_check_lists_answer_alike_for_unknown_and_unreadable_repositories(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a caller can tell a repository they cannot read from one this server
    does not know, by `repo` or by a scope a namespace's documents name."""
    private = Repository("r2", "acme/private", "secret")
    registry: dict[str, Repository] = {}

    class Readers:
        def __init__(self, org: str) -> None:
            pass

        async def reads(self, code_namespace: str) -> bool:
            return code_namespace == "widgets"

    monkeypatch.setattr(code_readers, "resolve_repository", lambda org, ref: registry.get(ref))
    monkeypatch.setattr(code_readers, "CodeReaders", Readers)

    async def answers() -> list[dict[str, Any]]:
        by_repo = await document_reads.handle_knowledge_list(
            _input(stale=True, repo="acme/private")
        )
        by_scope = await document_reads.handle_knowledge_list(_input(stale=True))
        return [out.model_dump(mode="json") for out in (by_repo, by_scope)]

    world.scopes = ["r1", "r2"]
    world.reads = {"widgets": True, "secret": False}
    unknown = await answers()
    registry["acme/private"] = private
    world.checks = {"r1": _check(), "r2": _check("r2", "secret")}
    assert await answers() == unknown
    assert [c["repo"] for c in unknown[1]["checked"]] == ["r1"]


async def test_a_failed_marks_read_builds_the_display_names_once(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a page whose marks read failed fails the list, notes nothing, or builds
    the registry's display names again for every row's text owner."""
    built: list[str] = []

    def names(org: str) -> dict[str, str]:
        built.append(org)
        return NAMES

    async def broken(*_: Any, **__: Any) -> PageMarks:
        raise RuntimeError("the marks table is away")

    monkeypatch.setattr(marks_read, "marks_for", broken)
    monkeypatch.setattr(list_living, "repo_display_names", names)
    world.rows = [_row("doc://a.md"), _row("doc://b.md")]
    with degradations.scoped():
        out = await document_reads.handle_knowledge_list(_input())
        noted = degradations.current()
    assert [(r.text_owner and r.text_owner.kind, r.marks) for r in out.rows] == [("loom", [])] * 2
    assert built == ["acme"] and out.checked == []
    assert noted == ["knowledge.list: marks_unread (RuntimeError)"]


async def test_new_row_fields_ride_without_fields_naming_them(world: World) -> None:
    """Fails when a row's marks, owner or tracked repositories need `fields` to name them
    (a reader naming them would get a 422 from N-1), or an empty one rides."""
    world.rows = [_row(URI), _row("doc://plain.md")]
    world.marked = {(NS, URI): [_mark()]}
    out = await document_reads.handle_knowledge_list(_input(fields=["title"]))
    marked, plain = (r.model_dump(mode="json") for r in out.rows)
    assert set(marked) == {"namespace", "source_uri", "title", "text_owner", "marks"}
    assert set(plain) == {"namespace", "source_uri", "title", "text_owner"}
    assert marked["marks"][0]["state"] == "changed" and marked["text_owner"]["kind"] == "loom"
    assert [c.repo for c in out.checked] == ["r1"]


@pytest.mark.parametrize(
    ("actor", "fix"),
    [("process:ci-bot", "protected: tell the user what should change"), ("human:ada", "upsert")],
)
async def test_mark_notes_on_a_protected_row_are_worded_for_the_callers_verdict(
    world: World, monkeypatch: pytest.MonkeyPatch, actor: str, fix: str
) -> None:
    """Fails when a row's mark notes tell an agent to fix a protected document, or one
    under a protected prefix, with knowledge.upsert, which refuses it, or tell a person,
    whose write passes, that it is protected."""
    locked = "doc://locked/b.md"
    world.rows = [_row(URI) | {"protected_by": "human:ada"}, _row(locked)]
    world.marked = {(NS, URI): [_mark()], (NS, locked): [_mark()]}
    prefix = ReviewRules((ProtectedPrefix("doc://locked/", "human:ada", AT),))

    async def rules(org: str, namespaces: Any, **_: Any) -> dict[str, ReviewRules]:
        return {ns: prefix for ns in namespaces}

    monkeypatch.setattr(document_rules, "rules_for_reader", rules)
    monkeypatch.setattr(document_rules, "review_actor", lambda: actor)
    out = await document_reads.handle_knowledge_list(_input())
    assert [r.protected for r in out.rows] == [True, True]
    assert all(r.marks and r.marks[0].note.endswith(fix) for r in out.rows)


async def test_a_copy_reads_its_marks_at_the_address_it_is_stored_at(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a source's copy on a plain list reads its marks at the address it is
    served at: they are kept at the one it is stored at, so its row would answer no open
    mark and `checked` would leave the mark's repository out."""
    stored = ("acl-" + "1" * 24, f"{URI}#11111111-1111-4111-8111-111111111111")
    world.marked = {stored: [_mark()]}
    plan = source_access.ReadPlan("acme")
    copies = source_listing.Listing(
        [_row(URI) | {"stored_at": stored}], ListProofs(plan, False, ())
    )
    marked = SimpleNamespace(org="acme", marked=True)
    monkeypatch.setattr(source_access, "prepare", AsyncMock(return_value=marked))
    monkeypatch.setattr(source_listing, "collect", AsyncMock(return_value=copies))
    out = await document_reads.handle_knowledge_list(_input())
    (row,) = out.rows
    assert (row.namespace, row.source_uri) == (NS, URI)
    assert row.marks is not None and [m.state for m in row.marks] == ["changed"]
    assert [c.repo for c in out.checked] == ["r1"]
    assert world.asked["marks_for"] == [([stored], [])]


async def test_a_page_reads_nothing_living_of_the_row_past_its_limit(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a page reads the marks of the row read past `limit` to find the next
    page, or derives the stewards of a namespace only that row is in."""
    asked: list[str] = []

    async def attention(org: str, namespace: str, now: Any) -> stewardship.Attention:
        asked.append(namespace)
        return stewardship.Attention()

    monkeypatch.setattr(stewardship, "attention", attention)
    world.rows = [_row("doc://a.md"), _row("doc://t.md", namespace="team")]
    out = await document_reads.handle_knowledge_list(
        _input(stale=True, namespaces=["team"], limit=1)
    )
    assert [r.source_uri for r in out.rows] == ["doc://a.md"] and out.next_cursor
    assert asked == [NS]
    assert world.asked["marks_for"] == [([(NS, "doc://a.md")], ["r1"])]


def test_every_knowledge_list_description_names_the_stale_list() -> None:
    """Fails when an agent on MCP is never told the stale list exists, or what to do with
    one of its rows."""
    for texts in (TOOL_DESCRIPTIONS, ASSISTANT_TOOL_DESCRIPTIONS):
        assert texts["knowledge.list"].endswith(STALE_LIST)
    assert "stale_since" in STALE_LIST and "fix or confirm" in STALE_LIST
