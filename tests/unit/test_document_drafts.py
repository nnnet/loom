"""Agent drafts: a draft's effective state from the live head, which draft an author's
write builds on, the limits, the publish guard, the marks a publish closes, the verdict an
agent's act gets under `document_review: agent_drafts`, and what a batch of drafts reads
and writes (`DraftBatch`)."""

from __future__ import annotations

import dataclasses
import json
from datetime import datetime, timedelta
from typing import Any

import pytest

from server.knowledge.domain import document_review as dr
from server.knowledge.domain import drafts
from server.knowledge.domain.drafts import DraftRow, Live
from server.knowledge.domain.write_outcome import draft_guard

AGENT, PERSON = "process:ci-bot", "human:dana"
STAMP = {"actor": AGENT, "session_id": "s1"}
AT = datetime(2026, 3, 4, 5, 6, 7)
DRAFTS_ON = dr.ReviewRules(document_review="agent_drafts")


def _row(**over: Any) -> DraftRow:
    base: dict[str, Any] = {
        "org": "o",
        "namespace": "ns",
        "source_uri": "a.md",
        "draft_id": "00000000-0000-4000-8000-000000000001",
        "agent": "ci-bot",
        "user_id": "-",
        "session_id": "s1",
        "actor": AGENT,
        "token_creator": "",
        "title": "A",
        "description": "",
        "content": "# A\n",
        "tags": (),
        "metadata": "{}",
        "source_class": "direct",
        "content_sha256": "a" * 64,
        "change_note": "",
        "base_revision": 3,
        "replaces": (),
        "derived_from": "",
        "state": "open",
        "state_note": "",
        "decided_by": "",
        "decided_channel": "",
        "decided_at": None,
        "published_revision": 0,
        "clears": (),
        "keeps_open": (),
        "anchor_commits": (),
        "created_at": AT,
        "updated_at": AT,
        "version": 1,
        "bytes": 4,
    }
    return DraftRow(**(base | over))


@pytest.mark.parametrize(
    ("row", "live", "state"),
    [
        (_row(), Live(True, 3), "open"),
        (_row(), Live(True, 4), "outdated"),
        (_row(), Live(False, 3), "outdated"),
        # a new document replacing others: open while nothing is live at its address
        (_row(base_revision=0, replaces=("old.md",)), Live(False, 0), "open"),
        (_row(base_revision=0, replaces=("old.md",)), Live(False, 4), "open"),
        (_row(base_revision=0, replaces=("old.md",)), Live(True, 0), "outdated"),
        (_row(base_revision=0, replaces=("old.md",)), Live(True, 1), "outdated"),
        # a document no write numbered: open while it is live at revision 0
        (_row(base_revision=0), Live(True, 0), "open"),
        (_row(base_revision=0), Live(False, 0), "outdated"),
        (_row(base_revision=0), Live(True, 1), "outdated"),
        (_row(state="rejected"), Live(True, 3), "rejected"),
        (_row(state="published"), Live(True, 4), "published"),
    ],
)
def test_effective_state_cases(row: DraftRow, live: Live, state: str) -> None:
    """A draft's state comes from the live head; a base-0 draft that replaces others (a new
    address) and one that does not (a document no write numbered) hold apart."""
    assert drafts.effective_state(row, live) == state


def test_the_outdated_note_names_what_overtook_the_draft() -> None:
    assert drafts.outdated_note(Live(True, 7)) == "revision 7 was published"
    assert drafts.outdated_note(Live(False, 7)) == "the document was deleted"


def test_an_author_builds_on_the_open_draft_it_names_else_its_sessions() -> None:
    """A write replaces the author's open draft its hash names, whatever the session
    (knowledge.get serves the newest of them), else its session's own, the newest when a
    race left two."""
    older = _row(draft_id="d1", updated_at=AT)
    newer = _row(draft_id="d2", updated_at=AT + timedelta(seconds=1))
    theirs = _row(draft_id="d3", actor="process:docs-bot", updated_at=AT + timedelta(seconds=3))
    elsewhere = _row(
        draft_id="d4",
        session_id="s2",
        content_sha256="b" * 64,
        updated_at=AT + timedelta(seconds=2),
    )
    rows = [older, newer, theirs, elsewhere]
    mine = drafts.open_of(rows, actor=AGENT, live=Live(True, 3))
    assert mine == [elsewhere, newer, older]
    assert drafts.builds_on(mine, session_id="s1", expected=None) == newer
    assert drafts.builds_on(mine, session_id="s1", expected="b" * 64) == elsewhere
    assert drafts.builds_on(mine, session_id="s3", expected="c" * 64) is None
    assert drafts.open_of(rows, actor=AGENT, live=Live(True, 4)) == []
    assert drafts.stale_open(rows, Live(True, 4)) == rows


@pytest.mark.parametrize(
    ("named", "held", "may_store"),
    [
        (None, None, True),
        (None, "a" * 64, False),
        ("a" * 64, "a" * 64, True),
        ("b" * 64, "a" * 64, False),
        ("a" * 64, None, False),
    ],
)
def test_a_write_stores_its_draft_only_on_the_draft_it_names(
    named: str | None, held: str | None, may_store: bool
) -> None:
    assert draft_guard(named, held) is may_store


def test_the_last_decision_is_the_authors_newest_ended_draft_within_the_keep() -> None:
    now = AT + timedelta(days=40)
    old = _row(draft_id="old", state="rejected", decided_at=AT)
    recent = _row(draft_id="new", state="published", decided_at=now - timedelta(days=1))
    open_ = _row(draft_id="open", base_revision=5)
    theirs = _row(draft_id="theirs", actor="process:docs-bot", state="rejected", decided_at=now)
    rows = [old, recent, open_, theirs]
    assert drafts.last_decision(rows, actor=AGENT, live=Live(True, 5), now=now) == recent
    assert drafts.last_decision([old], actor=AGENT, live=Live(True, 5), now=now) is None


def test_a_retry_of_the_same_proposal_is_recognised() -> None:
    row = _row(tags=("x",), change_note="why", replaces=("old.md",), derived_from="[]")
    same = {
        "content_sha256": "a" * 64,
        "title": "A",
        "description": "",
        "tags": ["x"],
        "metadata": "{}",
        "change_note": "why",
        "replaces": ["old.md"],
        "derived_from": "[]",
    }
    assert drafts.same_proposal(row, **same)
    assert not drafts.same_proposal(row, **(same | {"change_note": "other"}))
    assert not drafts.same_proposal(row, **(same | {"content_sha256": "b" * 64}))
    assert not drafts.same_proposal(row, **(same | {"replaces": []}))
    assert not drafts.same_proposal(row, **(same | {"derived_from": ""}))


@pytest.mark.parametrize(
    ("sent", "live", "declares", "holds"),
    [
        (None, Live(True, 3), True, True),
        (["old.md"], Live(True, 3), True, True),
        (["old.md"], Live(False, 0), False, True),
        ([], Live(True, 3), True, False),
        ([], Live(True, 3), False, True),
        ([], Live(False, 0), False, True),
        (["old.md"], Live(True, 0), False, False),
    ],
)
def test_a_draft_holds_the_replaces_its_row_can_tell_apart(
    sent: list[str] | None, live: Live, declares: bool, holds: bool
) -> None:
    """A stored list cannot tell `[]` (end the field's links) from none sent: it is held
    only where the document's field declares no link to end. An entry on a draft of a
    document no write numbered would read as a new address's."""
    assert drafts.holds_replaces(sent, live, declares=declares) is holds


async def test_an_empty_replaces_drops_a_drafts_only_where_the_field_declares_none(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """`[]` is held when nothing is live at the address or the document's `replaces` field
    declares no live link, which only then is read, in one read for every write, whether
    or not the write builds on a draft; a document whose field links others refuses it.
    Fails when an agent cannot drop what its draft replaces, when `[]` would silently keep
    the field's links, or when a batch reads the links once per write."""
    from unittest.mock import AsyncMock

    from server.knowledge.app import drafts as app
    from server.knowledge.app import link_targets

    reads = AsyncMock(return_value=[])
    monkeypatch.setattr(link_targets.document_links, "of_documents", reads)
    head, other = _head("a.md"), _head("b.md")
    assert await app.holds_replaces("o", [(["x.md"], head), ([], None)]) == [True, True]
    reads.assert_not_awaited()
    assert await app.holds_replaces("o", [([], head), ([], other)]) == [True, True]
    assert reads.await_args is not None
    assert reads.await_args.args == ("o", [("ns", "a.md"), ("ns", "b.md")])
    reads.return_value = [{"namespace": "ns", "source_uri": "a.md", "declared_by": "field"}]
    assert await app.holds_replaces("o", [([], head), ([], other)]) == [False, True]
    assert reads.await_count == 2


def test_a_draft_stores_what_it_replaces_and_its_publish_sends_it_again() -> None:
    """A draft stores the `replaces` sent and, at a new address, the frontmatter's too, so
    that it reads as a new document replacing others; its publish sends the field's
    entries, leaving the frontmatter's to the parse."""
    new, live = Live(False, 0), Live(True, 3)
    assert drafts.stored_replaces(["a.md"], ["b.md", "a.md"], new) == ("a.md", "b.md")
    assert drafts.stored_replaces(None, ["b.md"], new) == ("b.md",)
    assert drafts.stored_replaces(["a.md"], ["b.md"], live) == ("a.md",)
    assert drafts.stored_replaces(None, ["b.md"], live) == ()
    created = _row(base_revision=0, replaces=("a.md", "b.md"))
    assert drafts.publish_replaces(created, {"b.md"}) == ["a.md"]
    assert drafts.publish_replaces(created, {"a.md", "b.md"}) is None
    assert drafts.publish_replaces(_row(replaces=("b.md",)), {"b.md"}) == ["b.md"]
    assert drafts.publish_replaces(_row(), set()) is None


def test_a_new_documents_publish_lands_at_any_revision() -> None:
    """A deleted document at the new address numbered it: its publish lands past 1."""
    assert drafts.lands_at(_row(), 4) and not drafts.lands_at(_row(), 5)
    assert drafts.lands_at(_row(base_revision=0, replaces=("old.md",)), 7)
    assert not drafts.lands_at(_row(base_revision=0), 7)


def test_a_new_documents_draft_creates_it_and_a_links_publish_writes_no_revision() -> None:
    """A base-0 draft with what it replaces creates its document; a draft of a document no
    write numbered does not. A publish that applied a draft's links alone records the
    revision it linked, its base, and wrote none."""
    assert drafts.creates(_row(base_revision=0, replaces=("old.md",)))
    assert not drafts.creates(_row(base_revision=0))
    assert not drafts.creates(_row(replaces=("old.md",)))
    assert drafts.wrote_revision(_row(state="published", published_revision=4))
    assert not drafts.wrote_revision(_row(state="published", published_revision=3))
    assert not drafts.wrote_revision(_row())


def test_the_limits_count_the_authors_and_the_namespaces_waiting_drafts() -> None:
    assert drafts.limit_refusal(19, 99) == ""
    assert drafts.limit_refusal(20, 0) == "author_drafts_max"
    assert drafts.limit_refusal(0, 100) == "namespace_drafts_max"
    assert drafts.limit_count("author_drafts_max") == drafts.AUTHOR_DRAFTS_MAX
    assert drafts.limit_count("namespace_drafts_max") == drafts.NAMESPACE_DRAFTS_MAX


def test_a_publish_writes_under_the_drafts_base() -> None:
    assert drafts.publish_guard(_row()) == 3
    assert drafts.publish_guard(_row(base_revision=0, replaces=("old.md",))) == 0
    assert drafts.publish_guard(_row(base_revision=0)) is None
    row = _row(clears=(("m1", "k1"),), anchor_commits=(("code", "c0ffee"),))
    assert drafts.publish_inputs(row) == ({"code": "c0ffee"}, frozenset({("m1", "k1")}))


def test_the_review_path_opens_the_draft_in_the_library() -> None:
    path = drafts.review_path("ns", "a b.md", "d1", collection=False)
    assert path == "/library?namespace=ns&doc=a+b.md&draft=d1"
    assert drafts.review_path("c", "a.md", "d1", collection=True).startswith(
        "/library?collection=c"
    )


@pytest.mark.parametrize(
    ("route", "exists", "decision"),
    [
        ("knowledge.upsert", True, "draft"),
        ("knowledge.add", True, "draft"),
        ("knowledge.bulk_add", True, "draft"),
        ("knowledge.upsert", False, "publish"),
        ("knowledge.delete", True, "review_required"),
        ("knowledge.ingest", True, "review_required"),
        ("knowledge.ingest", False, "publish"),
        ("learnings.review", True, "review_required"),
        ("learnings.review", False, "publish"),
    ],
)
def test_under_agent_drafts_an_agents_act_is_held_or_needs_a_person(
    route: str, exists: bool, decision: str
) -> None:
    """D-42: an agent's ingest over a published document needs a person; only text
    edits are held as drafts. A promotion over one needs a person too: held as a draft,
    `learnings.review` would answer it promoted with nothing published."""
    verdict = dr.decide(
        route,
        actor=AGENT,
        owner_kind="",
        uri="a.md",
        exists=exists,
        rules=DRAFTS_ON,
    )
    assert verdict.decision == decision


@pytest.mark.parametrize(("policy", "decision"), [("agent_drafts", "draft"), ("off", "publish")])
def test_a_new_document_replacing_a_live_one_is_judged_a_draft_under_agent_drafts(
    policy: str, decision: str
) -> None:
    """FR-51: replacing a live document hides it from readers, so an agent's new document
    whose `replaces` names one is judged a draft like an edit of it, which the write
    route holds at the new address with base revision 0."""
    rules = dataclasses.replace(DRAFTS_ON, document_review=policy)
    verdict = dr.decide(
        "knowledge.upsert",
        actor=AGENT,
        owner_kind="",
        uri="new.md",
        exists=False,
        rules=rules,
        replaces_existing=True,
    )
    assert verdict.decision == decision


@pytest.mark.parametrize(
    ("sent", "live_revision", "answer"),
    [
        ({}, None, "draft"),
        ({"derived_from": []}, None, "draft"),
        ({"replaces": ["old.md"]}, None, "draft"),
        ({"replaces": ["old.md"]}, 4, "draft"),
        ({"original_bytes_b64": "aGk="}, None, "review_required"),
        ({"replaces": []}, None, "draft"),
        ({"replaces": []}, 4, "review_required"),
        ({"replaces": ["old.md"]}, 0, "review_required"),
    ],
)
async def test_a_write_held_as_a_draft_keeps_its_links(
    monkeypatch: pytest.MonkeyPatch,
    sent: dict[str, Any],
    live_revision: int | None,
    answer: str,
) -> None:
    """A draft row stores the `derived_from` and `replaces` a write sends. An agent's
    write judged a draft that sends an original, `replaces: []` over a document whose
    field links others (which a stored list cannot tell from none sent) or a `replaces`
    over a document no write numbered (which would read as a new address's) is refused
    403 `review_required` rather than held without it."""
    from unittest.mock import AsyncMock

    from server.core.errors import AuthInsufficientError
    from server.knowledge.api.models_knowledge import KnowledgeAddInput
    from server.knowledge.app import document_rules, link_targets, writes
    from server.knowledge.app.link_targets import LinkPlan

    async def judged(*_a: Any, **_k: Any) -> dr.Verdict:
        return dr.Verdict("draft")

    monkeypatch.setattr(document_rules, "judge", judged)
    monkeypatch.setattr(
        link_targets, "declaring_replaces", AsyncMock(return_value={("ns", "a.md")})
    )
    body = KnowledgeAddInput(org="acme", namespace="docs", source_uri="a.md", content="x", **sent)
    links = LinkPlan(replaces=()) if "replaces" in sent or "derived_from" in sent else None
    head = None
    if live_revision is not None:
        head = _head("a.md").model_copy(update={"revision": live_revision})
    stamp = {"actor": AGENT}
    if answer == "draft":
        assert await writes._verdict("knowledge.add", body, stamp, head, None, links) == "draft"
        return
    with pytest.raises(AuthInsufficientError) as refused:
        await writes._verdict("knowledge.add", body, stamp, head, None, links)
    assert refused.value.extra["reason"] == "review_required"


async def test_a_batch_holds_each_entry_with_its_links(monkeypatch: pytest.MonkeyPatch) -> None:
    """Under Agent drafts an agent's bulk_add judges each entry over its head, with the
    documents its frontmatter replaces: a new document whose `replaces` (or frontmatter
    `supersedes`) names a live one is held at its new address with base revision 0, an
    edit that sends `derived_from` keeps it on its draft, an unchanged entry that would
    rebuild its links is held with the live text, one that sends only `replaces: []`,
    which no draft carries, is `unchanged` and neither stored nor rebuilt, and an entry
    that sends `replaces: []` over a document whose field links others is refused 403
    `review_required` alone. Nothing is embedded or published."""
    from unittest.mock import AsyncMock

    from server.knowledge.api.models_knowledge import KnowledgeBulkAddInput
    from server.knowledge.app import document_rules, link_targets, writes
    from server.knowledge.app import drafts as app
    from server.knowledge.app.link_targets import LinkPlan, ResolvedSource, ResolvedTarget
    from server.knowledge.domain.document_links import TargetHead
    from server.knowledge.store import document_drafts as store
    from tests.unit.test_bulk_add_replace import _Store

    world = _Store(monkeypatch)
    uris = ("a.md", "built.md", "kept.md", "ended.md", "same.md", "old.md", "old2.md", "src.md")
    world.documents = {uri: _head(uri) for uri in uris}
    # holds what kept.md sends: `derived_from` stores the text as `derived`
    world.documents["kept.md"] = _head("kept.md").model_copy(update={"source_class": "derived"})
    live = TargetHead(4, "f" * 64, "-", False)
    sources = (ResolvedSource(0, "ns", "src.md", 2, 4, live),)
    plans = {
        "new.md": LinkPlan(replaces=(ResolvedTarget(0, "ns", "old.md", 1, live, "old.md"),)),
        "built.md": LinkPlan(derived_from=sources),
        "kept.md": LinkPlan(derived_from=sources),
        "ended.md": LinkPlan(replaces=()),
        "same.md": LinkPlan(replaces=()),
    }
    resolved = AsyncMock(side_effect=lambda _o, _n, sent: [plans.get(e.source_uri) for e in sent])
    monkeypatch.setattr(link_targets, "resolve_many", resolved)

    async def usable(_org: str, found: dict[Any, Any]) -> dict[Any, Any]:
        named = {key: entries for key, entries in found.items() if entries}
        assert named == {("ns", "fm.md"): [("supersedes", "old2.md", ("ns", "old2.md"))]}
        return {("ns", "fm.md"): [ResolvedTarget(0, "ns", "old2.md", 3, live, "old2.md")]}

    monkeypatch.setattr(link_targets, "_usable_targets", usable)
    declares = AsyncMock(side_effect=lambda _org, keys: {("ns", "ended.md")} & set(keys))
    monkeypatch.setattr(link_targets, "declaring_replaces", declares)
    monkeypatch.setattr(document_rules, "review_actor", lambda: AGENT)
    read = AsyncMock(side_effect=lambda _o, namespaces: dict.fromkeys(namespaces, DRAFTS_ON))
    monkeypatch.setattr(document_rules, "rules_for_many", read)
    monkeypatch.setattr(document_rules, "_protections", AsyncMock(return_value={}))
    insert = AsyncMock()
    monkeypatch.setattr(store, "of_documents", AsyncMock(return_value=[]))
    monkeypatch.setattr(
        store, "open_counts", AsyncMock(return_value={"ns": drafts.OpenCounts(0, 0, AT)})
    )
    monkeypatch.setattr(store, "insert", insert)
    monkeypatch.setattr(app, "_dry_run", AsyncMock(return_value=app._DryRun()))
    monkeypatch.setattr(app, "_token_creator", AsyncMock(return_value=""))
    effects = AsyncMock(return_value=[])
    monkeypatch.setattr(writes.document_effects, "after_publish_many", effects)
    built = [{"source_uri": "src.md", "revision": 4}]
    entries = [
        {"source_uri": "new.md", "content": "# New\n", "title": "New", "replaces": ["old.md"]},
        {"source_uri": "fm.md", "content": "---\nsupersedes: old2.md\n---\n# Fm\n"},
        {"source_uri": "built.md", "content": "# A\n\nEdited.\n", "derived_from": built},
        {"source_uri": "kept.md", "content": "# A\n", "title": "A", "derived_from": built},
        {"source_uri": "ended.md", "content": "# A\n\nEdited.\n", "replaces": []},
        {"source_uri": "same.md", "content": "# A\n", "title": "A", "replaces": []},
        {"source_uri": "a.md", "content": "# A\n\nEdited.\n", "title": "A"},
    ]
    body = KnowledgeBulkAddInput(org="o", namespace="ns", entries=entries)
    out = await writes.handle_knowledge_bulk_add(body)
    answers = {
        o.source_uri: (o.outcome, o.refused.reason if o.refused else "") for o in out.outcomes
    }
    assert answers == {
        "new.md": ("draft", ""),
        "fm.md": ("draft", ""),
        "built.md": ("draft", ""),
        "kept.md": ("draft", ""),
        "ended.md": ("refused", "review_required"),
        "same.md": ("unchanged", ""),
        "a.md": ("draft", ""),
    }
    assert (world.embedder.texts, world.document_inserts) == ([], 0)
    effects.assert_awaited_once_with([])  # neither kept.md's links nor same.md's rebuilt
    ((written,), _) = insert.await_args
    stored = {r.source_uri: (r.base_revision, r.replaces, r.derived_from) for r in written}
    sent = '[{"namespace": null, "revision": 4, "source_uri": "src.md"}]'
    assert stored == {
        "new.md": (0, ("old.md",), ""),
        "fm.md": (0, ("old2.md",), ""),
        "built.md": (4, (), sent),
        "kept.md": (4, (), sent),
        "a.md": (4, (), ""),
    }


async def test_an_unchanged_write_judged_a_draft_that_sends_only_an_empty_replaces_stores_nothing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An agent's write of the live text with `replaces: []`, over a document whose field
    links nothing, rebuilds under the claim as a draft, which cannot carry `[]`: it
    answers `unchanged` and stores no draft. Fails when it stores a draft of the live text
    with no links, which no publish can apply."""
    from unittest.mock import AsyncMock

    from server.knowledge.api.models_knowledge import KnowledgeAddInput
    from server.knowledge.app import document_rules, link_targets, writes
    from server.knowledge.app.link_targets import LinkPlan
    from server.knowledge.domain.write_outcome import Settled
    from server.knowledge.store import document_drafts as store

    async def judged(*_a: Any, **_k: Any) -> dr.Verdict:
        return dr.Verdict("draft")

    monkeypatch.setattr(document_rules, "judge", judged)
    monkeypatch.setattr(link_targets, "declaring_replaces", AsyncMock(return_value=set()))
    monkeypatch.setattr(writes.documents_repo, "get_one", AsyncMock(return_value=_head("a.md")))
    reads, insert = AsyncMock(return_value=[]), AsyncMock()
    monkeypatch.setattr(store, "of_documents", reads)
    monkeypatch.setattr(store, "insert", insert)
    body = KnowledgeAddInput(
        org="o", namespace="ns", source_uri="a.md", title="A", content="# A\n", replaces=[]
    )
    stamp = {**STAMP, "agent": "ci-bot", "user_id": "-", "source_class": "direct"}
    links = LinkPlan(replaces=())
    out = await writes._rebuild(
        body, links, route="knowledge.add", review_route="knowledge.add", stamp=stamp
    )
    assert isinstance(out, Settled) and (out.outcome, out.live.revision) == ("unchanged", 4)
    reads.assert_not_awaited()
    assert [r for call in insert.await_args_list for r in call.args[0]] == []


def test_a_person_and_a_namespace_without_the_policy_publish() -> None:
    mine = dr.decide("knowledge.upsert", actor=PERSON, owner_kind="", exists=True, rules=DRAFTS_ON)
    assert mine.decision == "publish"
    for rules in (dr.NO_RULES, dataclasses.replace(DRAFTS_ON, document_review="off")):
        verdict = dr.decide(
            "knowledge.upsert", actor=AGENT, owner_kind="", exists=True, rules=rules
        )
        assert verdict.decision == "publish"
    person = dr.decide(
        "knowledge.delete", actor=PERSON, owner_kind="", exists=True, rules=DRAFTS_ON
    )
    assert person.decision == "publish"


def test_an_unknown_policy_word_holds_the_policy() -> None:
    rules = dataclasses.replace(DRAFTS_ON, document_review="something_new")
    assert dr.policy_on(rules)
    verdict = dr.decide("knowledge.upsert", actor=AGENT, owner_kind="", exists=True, rules=rules)
    assert verdict.decision == "draft"


def _head(uri: str) -> Any:
    from server.knowledge.store.documents import DocumentRow

    return DocumentRow(
        org="o",
        namespace="ns",
        source_uri=uri,
        doc_id="22222222-2222-4222-8222-222222222222",
        content="# A\n",
        title="A",
        version=10,
        revision=4,
        content_sha256="f" * 64,
        ingested_at=AT,
    )


async def test_a_batch_reads_its_drafts_once_and_writes_them_in_one_insert(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """One statement reads every document's drafts; past the author's limit an entry reads
    nothing more; a hash of a decided draft and one no draft has are conflicts apart; one
    insert writes the new draft and the `outdated` version of the stale one it read,
    sequentially."""
    from unittest.mock import AsyncMock

    from server.core.ch import sequential_reads_active
    from server.core.errors import DraftLimitError
    from server.knowledge.app import drafts as app
    from server.knowledge.store import document_drafts as store

    stale = _row(source_uri="a.md")  # on revision 3, overtaken by 4
    rejected = _row(source_uri="d.md", draft_id="d4", state="rejected", content_sha256="d" * 64)
    reads = AsyncMock(return_value=[stale, rejected])
    counts = AsyncMock(return_value={"ns": drafts.OpenCounts(0, 0, AT)})
    full = AsyncMock(side_effect=lambda *_a: [stale] if sequential_reads_active() else [])
    insert = AsyncMock()
    for name, fake in (
        ("of_documents", reads),
        ("open_counts", counts),
        ("full_rows", full),
        ("insert", insert),
    ):
        monkeypatch.setattr(store, name, fake)
    monkeypatch.setattr(app, "_dry_run", AsyncMock(return_value=app._DryRun()))
    monkeypatch.setattr(app, "_token_creator", AsyncMock(return_value="dana"))
    monkeypatch.setattr(drafts, "AUTHOR_DRAFTS_MAX", 1)
    uris = ["a.md", "b.md", "c.md", "d.md"]
    stamp = {
        "agent": "ci-bot",
        "user_id": "-",
        "session_id": "s9",
        "actor": AGENT,
        "source_class": "direct",
    }
    batch = app.DraftBatch("o", "ns", uris, stamp=stamp, at=AT)

    def edit(expected: str | None = None) -> app.Proposal:
        return app.Proposal("A", "", "# A\n\nEdited.\n", (), "{}", "", expected)

    new = await batch.store("a.md", _head("a.md"), edit())
    with pytest.raises(DraftLimitError):
        await batch.store("b.md", _head("b.md"), edit())
    unknown = await batch.store("c.md", _head("c.md"), edit("0" * 64))
    decided = await batch.store("d.md", _head("d.md"), edit("d" * 64))
    await batch.flush()
    assert isinstance(new, app.DraftStored) and new.outcome == "draft"
    assert isinstance(unknown, app.DraftStored) and isinstance(decided, app.DraftStored)
    assert (unknown.conflict_reason, unknown.draft) == ("draft_unknown", None)
    assert (decided.conflict_reason, decided.draft) == ("draft_decided", rejected)
    assert "send it without expected_draft_sha256" in app.stored_note("c.md", unknown)
    reads.assert_awaited_once()
    assert reads.await_args.args == ("o", "ns", uris)
    counts.assert_awaited_once()
    full.assert_awaited_once_with("o", [("ns", "a.md", stale.draft_id)])
    ((written,), _) = insert.await_args
    assert [(r.source_uri, r.state, r.token_creator) for r in written] == [
        ("a.md", "outdated", ""),
        ("a.md", "open", "dana"),
    ]
    assert written[0].state_note == "revision 4 was published"


async def test_outdating_writes_over_the_newest_version_of_each_draft_still_overtaken(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A write's outdating lists the open drafts with a plain read, then reads their text
    sequentially and judges them again: a lagging replica's older version, stored past
    its clock, would outrank the author's newest text or a person's decision."""
    from unittest.mock import AsyncMock

    from server.core.ch import sequential_reads_active
    from server.knowledge.app import drafts as app
    from server.knowledge.store import document_drafts as store

    built_on, decided = (f"00000000-0000-4000-8000-00000000000{i}" for i in (1, 2))
    listed = [_row(draft_id=built_on), _row(draft_id=decided)]
    newest = [
        _row(draft_id=built_on, content="# A\n\nNewest.\n", version=5),
        _row(draft_id=decided, state="rejected", version=5),
    ]
    full = AsyncMock(side_effect=lambda *_a: newest if sequential_reads_active() else listed)
    insert = AsyncMock()
    monkeypatch.setattr(store, "open_of_documents", AsyncMock(return_value=listed))
    monkeypatch.setattr(store, "full_rows", full)
    monkeypatch.setattr(store, "insert", insert)
    await app.outdate_after([app.Written("o", "ns", "a.md", Live(True, 4))], at=AT)
    full.assert_awaited_once_with("o", [("ns", "a.md", built_on), ("ns", "a.md", decided)])
    ((written,), _) = insert.await_args
    assert [(r.draft_id, r.state, r.content) for r in written] == [
        (built_on, "outdated", "# A\n\nNewest.\n")
    ]


async def test_the_authors_own_draft_text_is_read_with_its_drafts_sequentially(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """`draft: "mine"` reads the text of the author's drafts stored open beside the
    document's drafts, sequentially: a plain read right after the draft's write on
    another replica would serve no text, or an older version's under the newest hash.
    Another author's open draft and the author's decided one have no text read."""
    from unittest.mock import AsyncMock

    from server.core.ch import sequential_reads_active
    from server.knowledge.app import drafts as app
    from server.knowledge.store import document_drafts as store

    own, decided, theirs = (f"00000000-0000-4000-8000-00000000000{i}" for i in (1, 2, 3))
    listed = [
        _row(draft_id=own, content=""),
        _row(draft_id=decided, state="rejected", content=""),
        _row(draft_id=theirs, actor=PERSON, content=""),
    ]
    whole = _row(draft_id=own, content="# A\n\nNewest.\n")
    full = AsyncMock(
        side_effect=lambda _o, keys: [whole] if keys and sequential_reads_active() else []
    )
    monkeypatch.setattr(store, "of_document", AsyncMock(return_value=listed))
    monkeypatch.setattr(store, "full_rows", full)
    monkeypatch.setattr(app.authz, "row_reach", AsyncMock(return_value=False))
    monkeypatch.setattr(app.document_rules, "review_actor", lambda: AGENT)
    reads = await app.get_reads("o", "ns", "a.md", mine=True, draft_id=None)
    head = _head("a.md").model_copy(update={"revision": 3})
    served = await reads.served("o", head)
    full.assert_awaited_once_with("o", [("ns", "a.md", own)])
    assert served.draft is not None and served.draft.content == "# A\n\nNewest.\n"
    assert served.your_draft is not None and served.your_draft.draft_id == own
    assert served.drafts is None
    unasked = await app.get_reads("o", "ns", "a.md", mine=False, draft_id=None)
    assert (await unasked.served("o", head)).draft is None


@pytest.mark.parametrize(
    ("verdict", "author", "marked"),
    [
        (None, PERSON, True),  # the unread check alone withholds another author's draft
        (None, AGENT, False),  # the caller's own draft is served whatever the check says
        (False, PERSON, False),  # a refusal the server verified is the caller's
        (True, PERSON, False),
    ],
)
async def test_a_get_is_the_servers_when_an_unread_writer_check_alone_withholds_the_named_draft(
    monkeypatch: pytest.MonkeyPatch, verdict: bool | None, author: str, marked: bool
) -> None:
    """`draft_id` names a draft a writer of the namespace or its author reads. A writer
    check that could not be read answers another author's draft as an unknown id, and that
    request is counted as the server's; a defect this fails on is a read that hides the
    draft on an unread grant and leaves the request counted as answered."""
    from unittest.mock import AsyncMock

    from server.auth import fail_closed
    from server.core import request_work
    from server.knowledge.app import drafts as app
    from server.knowledge.store import document_drafts as store

    named = _row(actor=author, content="# A\n\nHeld.\n")
    monkeypatch.setattr(store, "of_document", AsyncMock(return_value=[named]))
    monkeypatch.setattr(store, "get", AsyncMock(return_value=named))
    monkeypatch.setattr(store, "full_rows", AsyncMock(return_value=[]))
    monkeypatch.setattr(app.authz, "row_reach", AsyncMock(return_value=verdict))
    monkeypatch.setattr(app.document_rules, "review_actor", lambda: AGENT)
    # what publishing the named draft does, which a writer is served beside it
    monkeypatch.setattr(app.document_marks, "open_of_documents", AsyncMock(return_value={}))
    monkeypatch.setattr(store, "open_rows", AsyncMock(return_value=[]))
    monkeypatch.setattr(app.document_parses, "sections_of_many", AsyncMock(return_value={}))
    monkeypatch.setattr(app.links_read.document_links, "of_documents", AsyncMock(return_value=[]))
    request_work.begin()
    reads = await app.get_reads("o", "ns", "a.md", mine=False, draft_id=named.draft_id)
    served = await reads.served("o", _head("a.md").model_copy(update={"revision": 3}))
    assert (served.draft is not None) is (bool(verdict) or author == AGENT)
    assert fail_closed.answered_unverified() is marked


async def test_a_get_that_names_no_draft_is_not_the_servers_on_an_unread_writer_check(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The document is served either way: an unread writer check leaves the document's
    other drafts unlisted, and an id no draft holds answers null whoever asks. Fails when
    either marks the request, which would count every such read as an outage."""
    from unittest.mock import AsyncMock

    from server.auth import fail_closed
    from server.core import request_work
    from server.knowledge.app import drafts as app
    from server.knowledge.store import document_drafts as store

    theirs = _row(actor=PERSON, content="")
    monkeypatch.setattr(store, "of_document", AsyncMock(return_value=[theirs]))
    monkeypatch.setattr(store, "get", AsyncMock(return_value=None))
    monkeypatch.setattr(store, "full_rows", AsyncMock(return_value=[]))
    monkeypatch.setattr(app.authz, "row_reach", AsyncMock(return_value=None))
    monkeypatch.setattr(app.document_rules, "review_actor", lambda: AGENT)
    request_work.begin()
    unknown = "00000000-0000-4000-8000-000000000009"
    head = _head("a.md").model_copy(update={"revision": 3})
    for draft_id in (None, unknown):
        reads = await app.get_reads("o", "ns", "a.md", mine=False, draft_id=draft_id)
        served = await reads.served("o", head)
        assert (served.draft, served.drafts) == (None, None)
    assert fail_closed.answered_unverified() is False


@pytest.mark.parametrize(("verdict", "marked"), [(None, True), (False, False)])
async def test_a_list_is_the_servers_when_a_listed_namespaces_writer_check_is_unread(
    monkeypatch: pytest.MonkeyPatch, verdict: bool | None, marked: bool
) -> None:
    """`has_open_draft` keeps the documents of the listed namespaces the caller writes. A
    namespace whose writer check could not be read is left out like one the caller does not
    write, and that request is counted as the server's; `my_drafts` asks no writer check.
    Fails when a list made shorter by an unread grant is counted as answered."""
    from server.auth import authz, fail_closed
    from server.core import request_work
    from server.knowledge.app import drafts as app

    async def reach(_org: str, namespace: str, _role: Any) -> bool | None:
        return True if namespace == "written" else verdict

    monkeypatch.setattr(authz, "row_reach", reach)
    monkeypatch.setattr(app.document_rules, "review_actor", lambda: AGENT)
    request_work.begin()
    own = await app.list_selection("o", ["written", "other"], has_open_draft=False, my_drafts=True)
    assert own is not None and (own.writer_namespaces, own.mine) == (None, ("written", "other"))
    assert fail_closed.answered_unverified() is False
    selection = await app.list_selection(
        "o", ["written", "other"], has_open_draft=True, my_drafts=False
    )
    assert selection is not None and selection.writer_namespaces == ("written",)
    assert fail_closed.answered_unverified() is marked


async def test_a_write_that_builds_on_a_draft_keeps_the_links_it_leaves_out(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A write naming its author's open draft by hash takes each link field it leaves out
    from that draft, read sequentially: an edit's `derived_from` and `replaces`, and a new
    document's `replaces` without those its text's frontmatter declares, whose text one
    more read fetches. A field the write sends, `[]` included, is its own; a hash of no
    open draft of the author keeps nothing."""
    from unittest.mock import AsyncMock

    from server.core.ch import sequential_reads_active
    from server.knowledge.api.models_knowledge import KnowledgeUpsertInput, _KnowledgeBulkEntry
    from server.knowledge.app import writes
    from server.knowledge.store import document_drafts as store

    sources = '[{"namespace": null, "revision": 2, "source_uri": "src.md"}]'
    edit = _row(source_uri="e.md", replaces=("x.md",), derived_from=sources)
    new = _row(
        source_uri="n.md",
        base_revision=0,
        replaces=("old.md", "fm.md"),
        content_sha256="b" * 64,
    )
    text = dataclasses.replace(new, content="---\nreplaces: fm.md\n---\n# N\n")
    others = _row(source_uri="o.md", actor="process:other", content_sha256="c" * 64)

    async def of_documents(_org: str, _ns: str, uris: list[str], **_k: Any) -> list[DraftRow]:
        assert sequential_reads_active()
        return [r for r in (edit, new, others) if r.source_uri in uris]

    full = AsyncMock(side_effect=lambda *_a: [text] if sequential_reads_active() else [])
    monkeypatch.setattr(store, "of_documents", of_documents)
    monkeypatch.setattr(store, "full_rows", full)

    def entry(uri: str, sha: str, **sent: Any) -> _KnowledgeBulkEntry:
        return _KnowledgeBulkEntry(
            source_uri=uri, content="# X\n", expected_draft_sha256=sha, **sent
        )

    bodies = [
        entry("e.md", "a" * 64),
        entry("n.md", "b" * 64, derived_from=[]),
        entry("o.md", "c" * 64),
        entry("x.md", "d" * 64),
    ]
    kept = await writes._draft_links("o", "ns", STAMP, bodies)
    assert set(kept) == {"e.md", "n.md"}
    assert kept["e.md"]["replaces"] == ["x.md"]
    assert [s.model_dump() for s in kept["e.md"]["derived_from"]] == [
        {"namespace": None, "revision": 2, "source_uri": "src.md"}
    ]
    assert kept["n.md"] == {"replaces": ["old.md"]}
    full.assert_awaited_once_with("o", [("ns", "n.md", new.draft_id)])
    body = KnowledgeUpsertInput(
        org="o",
        namespace="ns",
        source_uri="e.md",
        content="# X\n",
        replaces=["y.md"],
        expected_draft_sha256="a" * 64,
    )
    built = await writes._building_on_draft(body, STAMP)
    assert isinstance(built, KnowledgeUpsertInput)
    assert built.replaces == ["y.md"] and built.derived_from is not None


async def test_a_retry_of_a_write_that_took_its_drafts_links_is_the_same_draft(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A write that left out `derived_from` took its draft's and stored the next version,
    whose hash is new. Its retry still names the first hash: it takes the links again
    from the draft `drafts.builds_on` picks, its session's, so it proposes what that draft
    holds and stores nothing, as a text-only retry does, rather than answering a
    conflict."""
    from unittest.mock import AsyncMock

    from server.core.hashing import sha256_document_text
    from server.knowledge.api.models_knowledge import KnowledgeAddInput
    from server.knowledge.app import drafts as app
    from server.knowledge.app import writes
    from server.knowledge.store import document_drafts as store

    sources = '[{"namespace": null, "revision": 2, "source_uri": "src.md"}]'
    content = "# A\n\nSecond.\n"
    second = _row(
        content=content,
        content_sha256=sha256_document_text(f"A\n{content}"),
        derived_from=sources,
        version=2,
    )
    monkeypatch.setattr(store, "of_documents", AsyncMock(return_value=[second]))
    retry = KnowledgeAddInput(
        org="o",
        namespace="ns",
        source_uri="a.md",
        title="A",
        content=content,
        expected_draft_sha256="a" * 64,
    )
    built = await writes._building_on_draft(retry, STAMP)
    assert [s.model_dump() for s in built.derived_from or []] == json.loads(sources)
    batch = app.DraftBatch("o", "ns", ["a.md"], stamp=STAMP, at=AT)
    head = _head("a.md").model_copy(update={"revision": 3})
    stored = await batch.store("a.md", head, writes.proposal_of(built))
    assert isinstance(stored, app.DraftStored)
    assert stored.outcome == "draft" and stored.draft == second


def test_a_new_documents_draft_note_says_nothing_is_live_there() -> None:
    """A draft at a new address answers that readers find no document there, not a
    revision 0, and what publishing creates and marks replaced."""
    from server.knowledge.app import drafts as app
    from server.knowledge.domain.write_outcome import Live as Head

    row = _row(source_uri="new.md", base_revision=0, replaces=("old.md",))
    nothing = Head(False, 0, "", "", None, "")
    note = app.stored_note("new.md", app.DraftStored("draft", row, nothing, None))
    assert note.startswith("Held as a draft for review; readers find no document at new.md yet.")
    assert note.endswith(" Publishing creates new.md and marks old.md replaced.")
    live = Head(True, 3, "f" * 64, AGENT, None, "d")
    edited = app.stored_note("a.md", app.DraftStored("draft", _row(), live, None))
    assert edited.startswith("Held as a draft for review; readers still get revision 3.")


@pytest.mark.parametrize(
    ("over", "head_class", "writes"),
    [
        # links on the live text: its publish applies them alone
        ({"derived_from": '[{"namespace": null, "revision": 1, "source_uri": "s.md"}]'}, "", False),
        ({"replaces": ("old.md",)}, "", False),
        # other text, no links, or sources that make the text `derived`: a revision
        ({"content": "# B\n", "replaces": ("old.md",)}, "", True),
        ({}, "", True),
        (
            {
                "derived_from": '[{"namespace": null, "revision": 1, "source_uri": "s.md"}]',
                "source_class": "asserted",
            },
            "asserted",
            True,
        ),
        # a new document's draft creates it
        ({"base_revision": 0, "replaces": ("old.md",)}, "", True),
    ],
)
async def test_only_a_draft_that_changes_the_text_or_its_class_writes_a_revision(
    over: dict[str, Any], head_class: str, writes: bool
) -> None:
    """The review lists the open drafts a publish outdates only when it writes a revision:
    a draft of the live text that carries links publishes them alone, as the write path
    settles it. Fails when a links-only draft's review says it outdates the others."""
    from server.knowledge.app import drafts as app

    row = _row(**over)
    head = _head("a.md").model_copy(
        update={"revision": 3, "source_class": head_class or row.source_class}
    )
    assert await app._writes_revision(row, head) is writes
