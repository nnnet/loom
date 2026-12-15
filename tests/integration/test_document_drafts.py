"""Agent drafts, in process against ClickHouse: under `document_review: agent_drafts` an
agent's text write to a published document is held as a draft that readers never see; the
author builds on it by its hash; a person publishes it (written as its author, recorded as
published by the person) or rejects it with a note; a newer revision outdates it; an
agent's other changes need a person; and the drafts are listed, expired and erased whole.
A draft keeps the write's `derived_from` and `replaces`, and an agent's new document that
replaces a live one is a draft at its new address; their publish applies the links.

Departure from FR-51 (D-42): an agent's ingest over a published document answers 403
`review_required` instead of a draft; `test_an_agents_other_changes_need_a_person` holds
the delete half of that rule, and the ingest half is a unit case."""

from __future__ import annotations

import dataclasses
import json
import sys
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import timedelta
from pathlib import Path
from typing import Any

import pytest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))

from tests.integration._resources import unique_org  # noqa: E402

pytestmark = pytest.mark.asyncio

ORG = unique_org("kdrafts")
PERSON, AGENT, OTHER = "it@example.com", "ci-bot", "docs-bot"
# an end user an issuer signed in: a person (`human:user:ada`), erased as user `ada`
END_USER = "user:ada"
URI = "runbooks/deploy.md"
TEXT = "# Deploy\n\nRun the migration, then roll the replicas.\n"


@contextmanager
def acting(
    subject: str,
    namespace: str,
    *,
    http: bool = True,
    creator: str = "",
    viewer: bool = False,
    also: tuple[str, ...] = (),
) -> Iterator[None]:
    """In-process calls in this block act as `subject`'s writer token on `namespace` and
    `also` (a viewer's with `viewer`): a person's, or a service account's for an agent
    (`creator`: the person a delegated one was created by); over HTTP unless `http` is
    off."""
    from server.auth.context import current_auth, set_current_auth
    from server.auth.jwt import AuthInfo
    from server.observability import invocation
    from server.operations.base import Role

    before = current_auth()
    set_current_auth(
        AuthInfo(
            subject=subject,
            org=ORG,
            namespaces=(namespace, *also),
            roles=(Role.VIEWER if viewer else Role.WRITER,),
            is_service_account=subject not in (PERSON, END_USER),
            creator=creator,
        )
    )
    try:
        if http:
            with invocation.http_call({}, "knowledge.draft_decide"):
                yield
        else:
            yield
    finally:
        set_current_auth(before)


@pytest.fixture
async def ns(ch_client: Any, monkeypatch: pytest.MonkeyPatch) -> str:
    """A fresh namespace with Agent drafts on and one published document, on a server
    that requires sign-in, whose fleet runs this build."""
    from server.core.ch import get_client
    from server.knowledge.app import document_rules
    from server.settings import settings

    await get_client().connect()
    monkeypatch.setattr(type(settings), "auth_actually_required", lambda _s: True)

    async def fleet_at(_ch: Any, _migration: int) -> bool:
        return True

    monkeypatch.setattr(document_rules, "fleet_at", fleet_at)
    namespace = f"drafts-{uuid.uuid4().hex[:8]}"
    with acting(PERSON, namespace):
        await _write(namespace, URI, TEXT)
        change = await document_rules.rules_change(
            ORG,
            document_repo=None,
            document_auto_anchors=None,
            protected_prefixes=None,
            document_review="agent_drafts",
        )
        assert change is not None
        rules = await document_rules.set_namespace_rules(
            ORG, namespace, change, actor=f"human:{PERSON}", channel="http"
        )
    assert (rules.document_review, rules.review_set_by) == ("agent_drafts", f"human:{PERSON}")
    return namespace


async def _write(
    ns: str,
    uri: str,
    text: str,
    *,
    revision: int | None = None,
    note: str = "",
    draft: str | None = None,
    session: str = "",
    **links: Any,
) -> Any:
    from server.knowledge.api.models_knowledge import KnowledgeUpsertInput
    from server.knowledge.app.writes import handle_knowledge_upsert

    return await handle_knowledge_upsert(
        KnowledgeUpsertInput(
            org=ORG,
            namespace=ns,
            source_uri=uri,
            content=text,
            title="Deploy",
            expected_revision=revision,
            change_note=note,
            expected_draft_sha256=draft,
            session_id=session,
            **links,
        )
    )


async def _get(ns: str, uri: str = URI, **fields: Any) -> Any:
    from server.knowledge.api.models_knowledge import KnowledgeGetInput
    from server.knowledge.app.document_reads import handle_knowledge_get

    return await handle_knowledge_get(
        KnowledgeGetInput(org=ORG, namespace=ns, source_uri=uri, **fields)
    )


async def _decide(ns: str, draft_id: str, decision: str, uri: str = URI, **fields: Any) -> Any:
    from server.knowledge.api.models_drafts import KnowledgeDraftDecideInput
    from server.knowledge.app.drafts import handle_knowledge_draft_decide

    return await handle_knowledge_draft_decide(
        KnowledgeDraftDecideInput(
            org=ORG, namespace=ns, source_uri=uri, draft_id=draft_id, decision=decision, **fields
        )
    )


async def _agent_draft(
    ns: str, text: str, agent: str = AGENT, revision: int = 1, **fields: Any
) -> Any:
    with acting(agent, ns, http=False):
        out = await _write(ns, URI, text, revision=revision, **fields)
    assert out.outcome == "draft", out.note
    return out


async def test_an_agents_edit_is_held_and_readers_keep_the_live_revision(ns: str) -> None:
    """AC 38: the agent's upsert stores a draft, publishes nothing, and says so; the
    readers' answer is the live revision; the author reads its draft and a writer every
    draft; the author's next write builds on the draft by its hash."""
    held = await _agent_draft(ns, TEXT + "\nWait for green.\n", note="adds the wait")
    assert (held.written, held.revision, len(held.content_sha256)) == (False, 1, 64)
    assert "Held as a draft for review; readers still get revision 1" in held.note
    assert f"draft={held.draft_id}" in held.note
    with acting(PERSON, ns):
        live = await _get(ns)
        whole = await _get(ns, draft_id=held.draft_id)
    assert (live.revision, live.content) == (1, TEXT)
    assert [d.draft_id for d in live.drafts] == [held.draft_id]
    assert live.drafts[0].state == "open" and live.drafts[0].change_note == "adds the wait"
    assert whole.draft.content.endswith("Wait for green.\n")
    with acting(AGENT, ns, http=False):
        mine = await _get(ns, draft="mine")
        again = await _write(ns, URI, TEXT + "\nWait.\n", revision=1)
        built = await _write(
            ns, URI, TEXT + "\nWait for CI.\n", revision=1, draft=held.content_sha256
        )
    assert mine.your_draft.draft_id == held.draft_id
    assert mine.draft.content.endswith("Wait for green.\n")
    assert (again.outcome, again.draft_id) == ("conflict", held.draft_id)
    assert "your draft of runbooks/deploy.md waits for review" in again.note
    assert (built.outcome, built.draft_id) == ("draft", held.draft_id)
    assert built.content_sha256 != held.content_sha256


async def test_a_stored_draft_reads_back_every_field(ns: str) -> None:
    """The draft's row holds every field the agent's write sent and every stamp it took,
    and knowledge.get serves each of them to a writer as the row holds it."""
    from server.core.hashing import sha256_document_text
    from server.knowledge.api.models_knowledge import KnowledgeUpsertInput
    from server.knowledge.app.writes import handle_knowledge_upsert
    from server.knowledge.store import document_drafts

    text = TEXT + "\nWait for green.\n"
    with acting(AGENT, ns, http=False):
        held = await handle_knowledge_upsert(
            KnowledgeUpsertInput(
                org=ORG,
                namespace=ns,
                source_uri=URI,
                content=text,
                title="Deploy v2",
                description="How a release reaches production",
                tags=["ops", "deploy"],
                metadata={"team": "infra"},
                expected_revision=1,
                change_note="adds the wait",
                session_id="s7",
            )
        )
    assert held.outcome == "draft", held.note
    row = await document_drafts.get(ORG, ns, URI, held.draft_id)
    assert row is not None
    assert (row.org, row.namespace, row.source_uri, row.draft_id) == (ORG, ns, URI, held.draft_id)
    assert (row.agent, row.user_id, row.session_id) == ("-", "-", "s7")
    assert (row.actor, row.token_creator, row.source_class) == (f"process:{AGENT}", "", "asserted")
    assert (row.title, row.description, row.content) == (
        "Deploy v2",
        "How a release reaches production",
        text,
    )
    assert (row.tags, row.metadata) == (("ops", "deploy"), '{"team": "infra"}')
    assert row.content_sha256 == held.content_sha256 == sha256_document_text(f"Deploy v2\n{text}")
    assert (row.change_note, row.base_revision, row.replaces, row.derived_from) == (
        "adds the wait",
        1,
        (),
        "",
    )
    assert (row.state, row.state_note, row.decided_by, row.decided_channel) == ("open", "", "", "")
    assert (row.decided_at, row.published_revision) == (None, 0)
    assert (row.clears, row.keeps_open, row.anchor_commits) == ((), (), ())
    assert row.created_at == row.updated_at and row.version > 0
    assert row.bytes == len(text.encode())
    with acting(PERSON, ns):
        served = (await _get(ns, draft_id=held.draft_id)).draft
    assert served is not None
    dumped = served.model_dump()
    # A writer naming the draft also reads what publishing it does.
    review = dumped.pop("review")
    assert (review["clears_marks"], review["after_draft_marks"], review["outdates"]) == ([], [], [])
    assert review["replaces"] == []
    assert (review["synced_from"], review["live_revision"]) == ("", 1)
    assert dumped == {
        "draft_id": row.draft_id,
        "namespace": ns,
        "source_uri": URI,
        "title": row.title,
        "author": row.actor,
        "author_kind": "agent",
        "session_id": row.session_id,
        "base_revision": row.base_revision,
        "content_sha256": row.content_sha256,
        "change_note": row.change_note,
        "state": "open",
        "note": "",
        "decided_by": "",
        "decided_channel": "",
        "decided_at": None,
        "published_revision": 0,
        "replaces": [],
        "bytes": row.bytes,
        "created_at": row.created_at,
        "updated_at": row.updated_at,
        "content": text,
    }


async def test_drafts_are_inert(ns: str) -> None:
    """FR-54: a draft's text reaches no read but the draft reads. The search, Loom search,
    context.pack, grep, the chunks a synthesis reads and a viewer's knowledge.get all
    serve the live revision, while a writer still reads the draft by its id."""
    from server.knowledge.api.models_grep import KnowledgeGrepInput
    from server.knowledge.api.models_knowledge import KnowledgeSearchInput
    from server.knowledge.app.document_reads import document_chunks
    from server.knowledge.app.grep import handle_knowledge_grep
    from server.knowledge.app.knowledge_search import handle_knowledge_search
    from server.memory.api.models_context import ContextPackInput
    from server.memory.api.models_loom_search import SearchInput
    from server.memory.app.context_pack import handle_context_pack
    from server.memory.app.loom_search.handler import handle_search

    token = f"zq{uuid.uuid4().hex[:12]}"
    held = await _agent_draft(ns, TEXT + f"\nRoll the replicas behind the {token} canary.\n")
    query = "roll the replicas canary"
    with acting(PERSON, ns):
        served = {
            "knowledge.search": await handle_knowledge_search(
                KnowledgeSearchInput(org=ORG, namespace=ns, query=query)
            ),
            "search.query": await handle_search(SearchInput(org=ORG, namespace=ns, query=query)),
            "context.pack": await handle_context_pack(
                ContextPackInput(org=ORG, namespace=ns, agent="it", mode="task", query=query)
            ),
            "knowledge.grep": await handle_knowledge_grep(
                KnowledgeGrepInput(org=ORG, namespace=ns, pattern=token)
            ),
        }
        chunks = await document_chunks(ORG, ns, URI)
        whole = await _get(ns, draft_id=held.draft_id)
    with acting(OTHER, ns, viewer=True):
        viewed = await _get(ns, draft_id=held.draft_id)
    assert served["knowledge.grep"].lines == []
    for op, out in served.items():
        assert token not in out.model_dump_json(), op
    assert chunks and all(token not in c.text for c in chunks)
    assert (viewed.content, viewed.draft, viewed.drafts) == (TEXT, None, None)
    assert whole.draft is not None and token in (whole.draft.content or "")


NEW = "runbooks/deploy-v2.md"


async def test_replaces_draft_at_a_new_address(ns: str) -> None:
    """AC 43, FR-51: an agent's new document whose `replaces` names a live one is held as
    a draft at the new address with base revision 0: readers find nothing there and the
    old document still unreplaced, the review names what publishing marks replaced, and
    the publish creates the document and its link."""
    with acting(AGENT, ns, http=False):
        held = await _write(ns, NEW, "# Deploy v2\n", replaces=[URI])
    assert held.outcome == "draft", held.note
    assert held.note.startswith(f"Held as a draft for review; readers find no document at {NEW}")
    assert held.note.endswith(f"Publishing creates {NEW} and marks {URI} replaced.")
    with acting(PERSON, ns):
        waiting = await _get(ns, NEW, draft_id=held.draft_id)
        old = await _get(ns)
    draft = waiting.draft
    assert waiting.found is False and draft is not None and draft.review is not None
    assert (draft.base_revision, draft.replaces, draft.state) == (0, [URI], "open")
    assert [(r.readable, r.source_uri, r.title) for r in draft.review.replaces] == [
        (True, URI, "Deploy")
    ]
    assert old.replaced_by is None
    with acting(PERSON, ns):
        out = await _decide(
            ns, held.draft_id, "publish", uri=NEW, approved_sha256=held.content_sha256
        )
        new = await _get(ns, NEW)
        old = await _get(ns)
    assert (out.outcome, out.revision, out.draft.published_revision) == ("published", 1, 1)
    assert (new.found, new.revision, new.published_by) == (True, 1, f"human:{PERSON}")
    assert old.replaced_by is not None and old.replaced_by.source_uri == NEW


async def test_a_frontmatter_supersedes_naming_a_live_document_is_held(ns: str) -> None:
    """A declaration in the text cannot bypass review: an agent's new document whose
    frontmatter `supersedes` names a live one is held at its new address, storing what it
    replaces, and its publish links it as the frontmatter declares."""
    text = f"---\nsupersedes: {URI}\n---\n# Deploy v2\n"
    with acting(AGENT, ns, http=False):
        held = await _write(ns, NEW, text)
    assert held.outcome == "draft", held.note
    with acting(PERSON, ns):
        waiting = await _get(ns, NEW, draft_id=held.draft_id)
        assert waiting.draft is not None and waiting.draft.replaces == [URI]
        await _decide(ns, held.draft_id, "publish", uri=NEW, approved_sha256=held.content_sha256)
        new = await _get(ns, NEW)
        old = await _get(ns)
    assert new.replaces is not None
    assert [(r.source_uri, r.declared_by) for r in new.replaces] == [(URI, "frontmatter")]
    assert old.replaced_by is not None and old.replaced_by.source_uri == NEW


async def test_an_agents_edit_with_derived_from_is_held_and_its_publish_applies_the_links(
    ns: str,
) -> None:
    """FR-51: an agent's edit that sends `derived_from` keeps it on its draft, and the
    document names no source until a person publishes it, which links it."""
    from server.knowledge.store import document_drafts

    with acting(PERSON, ns):
        await _write(ns, "sources/spec.md", "# Spec\n")
    built = [{"source_uri": "sources/spec.md", "revision": 1}]
    held = await _agent_draft(ns, TEXT + "\nFrom the spec.\n", derived_from=built)
    row = await document_drafts.get(ORG, ns, URI, held.draft_id)
    assert row is not None and json.loads(row.derived_from) == [
        {"namespace": None, "revision": 1, "source_uri": "sources/spec.md"}
    ]
    with acting(PERSON, ns):
        before = await _get(ns)
        out = await _decide(ns, held.draft_id, "publish", approved_sha256=held.content_sha256)
        after = await _get(ns)
    assert before.derived_from == []
    assert (out.revision, after.revision) == (2, 2)
    assert [d.source_uri for d in after.derived_from or ()] == ["sources/spec.md"]


async def test_a_write_that_builds_on_a_draft_keeps_the_links_it_leaves_out(ns: str) -> None:
    """An omitted link field keeps the draft's, as one over a document keeps the
    document's: the author's next edit of a draft that carries `derived_from` stores it
    again, and its publish links the source."""
    from server.knowledge.store import document_drafts

    with acting(PERSON, ns):
        await _write(ns, "sources/spec.md", "# Spec\n")
    built = [{"source_uri": "sources/spec.md", "revision": 1}]
    held = await _agent_draft(ns, TEXT + "\nFrom the spec.\n", derived_from=built)
    with acting(AGENT, ns, http=False):
        again = await _write(
            ns, URI, TEXT + "\nFrom the spec, v2.\n", revision=1, draft=held.content_sha256
        )
    assert (again.outcome, again.draft_id) == ("draft", held.draft_id), again.note
    row = await document_drafts.get(ORG, ns, URI, again.draft_id)
    assert row is not None and row.content_sha256 == again.content_sha256
    assert json.loads(row.derived_from) == [
        {"namespace": None, "revision": 1, "source_uri": "sources/spec.md"}
    ]
    with acting(PERSON, ns):
        await _decide(ns, again.draft_id, "publish", approved_sha256=again.content_sha256)
        after = await _get(ns)
    assert [d.source_uri for d in after.derived_from or ()] == ["sources/spec.md"]


async def test_a_next_write_of_a_new_documents_draft_stays_a_draft(ns: str) -> None:
    """The author's next write of a new document's draft that leaves out `replaces` still
    replaces the live document, so it is held again at the new address rather than
    published unreviewed, and its publish links the document."""
    with acting(AGENT, ns, http=False):
        held = await _write(ns, NEW, "# Deploy v2\n", replaces=[URI])
        again = await _write(
            ns, NEW, "# Deploy v2\n\nRoll back on red.\n", draft=held.content_sha256
        )
    assert (again.outcome, again.draft_id, again.revision) == ("draft", held.draft_id, 0)
    assert again.note.endswith(f"Publishing creates {NEW} and marks {URI} replaced.")
    with acting(PERSON, ns):
        waiting = await _get(ns, NEW, draft_id=again.draft_id)
        assert waiting.found is False and waiting.draft is not None
        assert (waiting.draft.base_revision, waiting.draft.replaces) == (0, [URI])
        await _decide(ns, again.draft_id, "publish", uri=NEW, approved_sha256=again.content_sha256)
        old = await _get(ns)
    assert old.replaced_by is not None and old.replaced_by.source_uri == NEW


async def test_an_agent_drops_what_its_draft_replaces_with_an_empty_list(ns: str) -> None:
    """`replaces: []` on a write that builds on a draft drops the draft's while the
    document's field links nothing, so the agent can take back what it proposed to
    replace; over a document whose field links another, it would end that link, which a
    draft cannot hold, and is refused."""
    from server.core.errors import AuthInsufficientError
    from server.knowledge.store import document_drafts

    with acting(PERSON, ns):
        await _write(ns, "old.md", "# Old\n")
        await _write(ns, "older.md", "# Older\n")
    held = await _agent_draft(ns, TEXT + "\nWait.\n", replaces=["old.md"])
    with acting(AGENT, ns, http=False):
        dropped = await _write(
            ns, URI, TEXT + "\nWait.\n", revision=1, draft=held.content_sha256, replaces=[]
        )
    assert (dropped.outcome, dropped.draft_id) == ("draft", held.draft_id), dropped.note
    row = await document_drafts.get(ORG, ns, URI, dropped.draft_id)
    assert row is not None and row.replaces == ()
    checked = TEXT + "\nChecked.\n"
    with acting(PERSON, ns):
        await _decide(ns, held.draft_id, "reject", note="not this way")
        await _write(ns, URI, checked, revision=1, replaces=["older.md"])
    linked = await _agent_draft(ns, checked + "Wait.\n", revision=2, replaces=["old.md"])
    with acting(AGENT, ns, http=False), pytest.raises(AuthInsufficientError) as refused:
        await _write(
            ns, URI, checked + "Wait.\n", revision=2, draft=linked.content_sha256, replaces=[]
        )
    assert refused.value.extra["reason"] == "review_required"


async def test_an_unchanged_write_that_would_rebuild_its_links_is_held(ns: str) -> None:
    """An agent's write of the text the document holds that names other sources would only
    rebuild its links: it is held as a draft of the live text with them, whose review names
    those sources and outdates no other draft, and its publish applies them with no new
    revision."""
    with acting(PERSON, ns):
        for uri in ("sources/a.md", "sources/b.md"):
            await _write(ns, uri, f"# {uri}\n")
        first = [{"source_uri": "sources/a.md", "revision": 1}]
        await _write(ns, URI, TEXT, revision=1, derived_from=first)
    both = [*first, {"source_uri": "sources/b.md", "revision": 1}]
    with acting(AGENT, ns, http=False):
        held = await _write(ns, URI, TEXT, revision=2, derived_from=both)
    assert held.outcome == "draft", held.note
    other = await _agent_draft(ns, TEXT + "\nWait.\n", agent=OTHER, revision=2)
    with acting(PERSON, ns):
        review = (await _get(ns, draft_id=held.draft_id)).draft.review
        text_review = (await _get(ns, draft_id=other.draft_id)).draft.review
    assert [(d.readable, d.state, d.source_uri, d.revision) for d in review.derived_from] == [
        (True, "live", "sources/a.md", 1),
        (True, "live", "sources/b.md", 1),
    ]
    assert review.outdates == []
    assert [d.draft_id for d in text_review.outdates] == [held.draft_id]
    with acting(PERSON, ns):
        out = await _decide(ns, held.draft_id, "publish", approved_sha256=held.content_sha256)
        live = await _get(ns)
    assert (out.outcome, out.revision, out.draft.published_revision) == ("published", 2, 2)
    assert live.revision == 2
    assert sorted(d.source_uri for d in live.derived_from or ()) == [
        "sources/a.md",
        "sources/b.md",
    ]


async def test_a_drafts_review_names_the_links_its_publish_ends(ns: str) -> None:
    """A draft whose `replaces` and `derived_from` leave out links the document holds ends
    them on publish, so its review names each: the document it stops replacing, which
    readers find again, and the source it stops recording."""
    with acting(PERSON, ns):
        for uri in ("old.md", "older.md", "sources/a.md", "sources/b.md"):
            await _write(ns, uri, f"# {uri}\n")
        sources = [{"source_uri": f"sources/{n}.md", "revision": 1} for n in ("a", "b")]
        await _write(
            ns, URI, TEXT, revision=1, replaces=["old.md", "older.md"], derived_from=sources
        )
    with acting(AGENT, ns, http=False):
        held = await _write(
            ns, URI, TEXT, revision=2, replaces=["old.md"], derived_from=sources[:1]
        )
    assert held.outcome == "draft", held.note
    with acting(PERSON, ns):
        review = (await _get(ns, draft_id=held.draft_id)).draft.review
    assert review.replaces == [] and review.writes_revision is False
    assert [(r.readable, r.source_uri, r.live) for r in review.ends_replaces] == [
        (True, "older.md", True)
    ]
    assert [(d.readable, d.source_uri, d.revision) for d in review.ends_derived_from] == [
        (True, "sources/b.md", 1)
    ]
    with acting(PERSON, ns):
        await _decide(ns, held.draft_id, "publish", approved_sha256=held.content_sha256)
        older, live = await _get(ns, "older.md"), await _get(ns)
    assert older.replaced_by is None
    assert [d.source_uri for d in live.derived_from or ()] == ["sources/a.md"]


async def test_a_links_publish_leaves_the_revision_history_notes_alone(ns: str) -> None:
    """A draft of the live text that carries links writes no revision: once a later draft
    publishes the next revision, the history names that draft's note on it and none on
    the revision the links draft linked, which a person wrote."""
    from server.knowledge.store import document_drafts

    with acting(PERSON, ns):
        for uri in ("sources/a.md", "sources/b.md"):
            await _write(ns, uri, f"# {uri}\n")
        first = [{"source_uri": "sources/a.md", "revision": 1}]
        await _write(ns, URI, TEXT, revision=1, derived_from=first)
    both = [*first, {"source_uri": "sources/b.md", "revision": 1}]
    with acting(AGENT, ns, http=False):
        links = await _write(ns, URI, TEXT, revision=2, derived_from=both, note="links b")
    with acting(OTHER, ns, http=False):
        text = await _write(ns, URI, TEXT + "\nWait.\n", revision=2, note="adds the wait")
    assert (links.outcome, text.outcome) == ("draft", "draft")
    with acting(PERSON, ns):
        out = await _decide(ns, links.draft_id, "publish", approved_sha256=links.content_sha256)
        await _decide(ns, text.draft_id, "publish", approved_sha256=text.content_sha256)
    assert (out.revision, out.draft.published_revision) == (2, 2)
    notes = await document_drafts.published_notes(ORG, ns, [URI])
    assert notes == {(URI, 3): ("adds the wait", f"human:{PERSON}")}


async def test_a_draft_whose_replaced_document_was_deleted_stays_open(ns: str) -> None:
    """The publish resolves the draft's `replaces` again under the person's request: a
    document of another namespace it replaces, deleted since, answers 422
    `replaces_unknown`, nothing is published and the draft stays open."""
    from server.core.errors import ValidationError
    from server.knowledge.api.models_knowledge import KnowledgeDeleteInput
    from server.knowledge.app.writes import handle_knowledge_delete

    other = f"{ns}-old"
    with acting(PERSON, other):
        await _write(other, "old.md", "# Old\n")
    with acting(AGENT, ns, http=False, also=(other,)):
        held = await _write(ns, NEW, "# Deploy v2\n", replaces=[f"knowledge:{other}/old.md"])
    assert held.outcome == "draft", held.note
    with acting(PERSON, ns):
        unreachable = await _get(ns, NEW, draft_id=held.draft_id)
    with acting(PERSON, ns, also=(other,)):
        await handle_knowledge_delete(
            KnowledgeDeleteInput(org=ORG, namespace=other, source_uri="old.md")
        )
        with pytest.raises(ValidationError) as unknown:
            await _decide(
                ns, held.draft_id, "publish", uri=NEW, approved_sha256=held.content_sha256
            )
        waiting = await _get(ns, NEW, draft_id=held.draft_id)
    assert unknown.value.extra["reason"] == "replaces_unknown"
    assert waiting.found is False and waiting.draft is not None
    assert waiting.draft.state == "open"
    # The review says publishing names a document the person cannot replace, as the
    # draft's `replaces` names it: one in a namespace they cannot write, and one deleted
    # since.
    for read in (unreachable, waiting):
        assert read.draft is not None and read.draft.review is not None
        assert [r.model_dump() for r in read.draft.review.replaces] == [
            {"readable": False, "namespace": other, "source_uri": "old.md", "title": ""}
        ]


async def test_a_draft_whose_replaced_document_a_rename_deleted_still_links_it(
    ns: str,
) -> None:
    """A document of the draft's namespace that no user holds stays usable once deleted
    (a rename that deleted it first): the publish creates the new document and links the
    deleted one."""
    from server.knowledge.api.models_knowledge import KnowledgeDeleteInput
    from server.knowledge.app.writes import handle_knowledge_delete

    with acting(AGENT, ns, http=False):
        held = await _write(ns, NEW, "# Deploy v2\n", replaces=[URI])
    assert held.outcome == "draft", held.note
    with acting(PERSON, ns):
        await handle_knowledge_delete(KnowledgeDeleteInput(org=ORG, namespace=ns, source_uri=URI))
        out = await _decide(
            ns, held.draft_id, "publish", uri=NEW, approved_sha256=held.content_sha256
        )
        new = await _get(ns, NEW)
    assert (out.outcome, new.found) == ("published", True)
    assert [(r.source_uri, r.live) for r in new.replaces or ()] == [(URI, False)]


async def test_a_batch_holds_each_entry_with_its_links(ns: str) -> None:
    """The bulk path holds what a single write holds: a new document whose `replaces` or
    frontmatter names a live one at its new address, an edit with its `derived_from`, and
    an unchanged entry that would rebuild its links; their publishes apply the links."""
    from server.knowledge.app.writes import handle_knowledge_bulk_add
    from server.knowledge.store import document_drafts

    with acting(PERSON, ns):
        for uri in ("runbooks/old.md", "sources/spec.md"):
            await _write(ns, uri, f"# {uri}\n")
    built = [{"source_uri": "sources/spec.md", "revision": 1}]
    entries = [
        {"source_uri": NEW, "content": "# Deploy v2\n", "title": "v2", "replaces": [URI]},
        {
            "source_uri": "runbooks/fm.md",
            "content": "---\nsupersedes: runbooks/old.md\n---\n# Fm\n",
            "title": "Fm",
        },
        {
            "source_uri": URI,
            "content": TEXT + "\nFrom the spec.\n",
            "title": "Deploy",
            "derived_from": built,
        },
    ]
    with acting(AGENT, ns, http=False):
        out = await handle_knowledge_bulk_add(_bulk(ns, entries))
    by_uri = {o.source_uri: o for o in out.outcomes}
    assert {u: o.outcome for u, o in by_uri.items()} == dict.fromkeys(
        (NEW, "runbooks/fm.md", URI), "draft"
    )
    rows = {u: await document_drafts.get(ORG, ns, u, o.draft_id) for u, o in by_uri.items()}
    stored = {u: (r.base_revision, r.replaces, bool(r.derived_from)) for u, r in rows.items() if r}
    assert stored == {
        NEW: (0, (URI,), False),
        "runbooks/fm.md": (0, ("runbooks/old.md",), False),
        URI: (1, (), True),
    }
    with acting(PERSON, ns):
        for uri, o in by_uri.items():
            await _decide(ns, o.draft_id, "publish", uri=uri, approved_sha256=o.content_sha256)
        old, fm_old, edited = await _get(ns), await _get(ns, "runbooks/old.md"), await _get(ns, URI)
    assert old.replaced_by is not None and old.replaced_by.source_uri == NEW
    assert fm_old.replaced_by is not None and fm_old.replaced_by.source_uri == "runbooks/fm.md"
    assert [d.source_uri for d in edited.derived_from or ()] == ["sources/spec.md"]


async def test_another_session_of_the_author_builds_on_the_draft_it_reads(ns: str) -> None:
    """FR-55: the draft knowledge.get serves the author, from whichever session wrote it,
    is the one its next write names; a write naming none of the author's open drafts is
    the own-draft conflict, whose `draft: "mine"` read serves that draft."""
    held = await _agent_draft(ns, TEXT + "\nWait.\n", session="s1")
    edit = TEXT + "\nWait for CI.\n"
    with acting(AGENT, ns, http=False):
        yours = await _get(ns, draft="mine")
        stale = await _write(ns, URI, edit, revision=1, session="s2", draft="0" * 64)
        built = await _write(
            ns, URI, edit, revision=1, session="s2", draft=yours.your_draft.content_sha256
        )
        again = await _write(
            ns, URI, edit, revision=1, session="s2", draft=yours.your_draft.content_sha256
        )
    with acting(PERSON, ns):
        live = await _get(ns)
    assert (yours.your_draft.draft_id, yours.draft.draft_id) == (held.draft_id, held.draft_id)
    assert (stale.outcome, stale.draft_id) == ("conflict", held.draft_id)
    assert "your draft of runbooks/deploy.md waits for review" in stale.note
    assert (built.outcome, built.draft_id) == ("draft", held.draft_id)
    assert (again.outcome, again.content_sha256) == ("draft", built.content_sha256)
    assert [(d.draft_id, d.session_id, d.state) for d in live.drafts] == [
        (held.draft_id, "s2", "open")
    ]


async def test_a_person_publishes_the_draft_as_its_authors_revision(ns: str) -> None:
    """AC 41: the publish writes the draft text over its base, recorded as published by
    the person with the author's change note; a repeat answers it again; the
    document's other draft is outdated."""
    held = await _agent_draft(ns, TEXT + "\nWait for green.\n", note="adds the wait")
    other = await _agent_draft(ns, TEXT + "\nPage the on-call.\n", agent=OTHER)
    with acting(PERSON, ns):
        out = await _decide(ns, held.draft_id, "publish", approved_sha256=held.content_sha256)
        again = await _decide(ns, held.draft_id, "publish", approved_sha256=held.content_sha256)
        live = await _get(ns)
    assert (out.outcome, out.revision, out.draft.state) == ("published", 2, "published")
    assert out.draft.published_revision == 2 and out.draft.decided_by == f"human:{PERSON}"
    assert out.outdated_drafts == [other.draft_id]
    assert {d.draft_id: d.state for d in live.drafts}[other.draft_id] == "outdated"
    assert (again.outcome, again.revision) == ("published", 2)
    assert live.revision == 2 and live.content.endswith("Wait for green.\n")
    assert (live.published_by, live.change_note) == (f"human:{PERSON}", "adds the wait")
    with acting(AGENT, ns, http=False):
        out = await _write(ns, URI, live.content + "\nThen smoke test.\n", revision=2)
    assert out.last_decision is not None and out.last_decision.state == "published"


async def test_the_newest_published_revisions_keep_their_notes(
    ns: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when the change notes of a document's published drafts past the read's bound
    are any of its revisions rather than its newest."""
    from server.knowledge.store import document_drafts

    for revision, note in ((1, "adds the wait"), (2, "adds the page")):
        with acting(AGENT, ns, http=False):
            held = await _write(ns, URI, f"{TEXT}\n{note}\n", revision=revision, note=note)
        with acting(PERSON, ns):
            await _decide(ns, held.draft_id, "publish", approved_sha256=held.content_sha256)
    monkeypatch.setattr(document_drafts, "_ROWS_MAX", 1)
    notes = await document_drafts.published_notes(ORG, ns, [URI])
    assert notes == {(URI, 3): ("adds the page", f"human:{PERSON}")}


async def test_a_rejected_draft_is_a_conflict_to_build_on(ns: str) -> None:
    """AC 42 and D-44: a reject needs a note and stores it; the author's write naming
    the rejected draft's hash stores nothing and says why; publishing it is refused."""
    from server.core.errors import PreconditionFailedError, ValidationError

    held = await _agent_draft(ns, TEXT + "\nSkip staging.\n")
    with acting(PERSON, ns):
        with pytest.raises(ValidationError) as no_note:
            await _decide(ns, held.draft_id, "reject")
        out = await _decide(ns, held.draft_id, "reject", note="staging is required")
        with pytest.raises(PreconditionFailedError) as decided:
            await _decide(ns, held.draft_id, "publish", approved_sha256=held.content_sha256)
    assert no_note.value.extra["reason"] == "note_required"
    assert (out.outcome, out.draft.note) == ("rejected", "staging is required")
    assert decided.value.extra["reason"] == "draft_decided"
    with acting(AGENT, ns, http=False):
        late = await _write(ns, URI, TEXT + "\nSkip QA.\n", revision=1, draft=held.content_sha256)
    assert (late.outcome, late.written) == ("conflict", False)
    assert "the draft you built on was rejected: staging is required" in late.note
    assert late.note.endswith("send it without expected_draft_sha256.")
    assert late.last_decision.state == "rejected"


async def test_a_hash_no_draft_of_the_author_has_is_a_conflict_to_drop(ns: str) -> None:
    """A write naming a hash none of the author's drafts has, while it holds no open
    draft, stores nothing and says to send the edit without the field, which then holds
    the draft."""
    edit = TEXT + "\nWait.\n"
    with acting(AGENT, ns, http=False):
        wrong = await _write(ns, URI, edit, revision=1, draft="0" * 64)
        held = await _write(ns, URI, edit, revision=1)
    assert (wrong.outcome, wrong.written, wrong.draft_id, wrong.content_sha256) == (
        "conflict",
        False,
        "",
        "",
    )
    assert wrong.note == (
        f"Not written: you hold no draft of {URI} with that expected_draft_sha256. Read {URI} "
        "(knowledge.get), redo your edit on revision 1 and send it without "
        "expected_draft_sha256."
    )
    assert held.outcome == "draft"


async def test_a_newer_revision_outdates_the_draft(ns: str) -> None:
    """AC 43: a person's write publishes over the draft's base; the draft reads outdated,
    its publish answers 409 DRAFT_OUTDATED, and a changed draft text is refused."""
    from server.core.errors import DraftOutdatedError

    held = await _agent_draft(ns, TEXT + "\nWait for green.\n")
    with acting(PERSON, ns):
        await _write(ns, URI, TEXT + "\nRoll back on red.\n", revision=1)
        got = await _get(ns)
        with pytest.raises(DraftOutdatedError) as outdated:
            await _decide(ns, held.draft_id, "publish", approved_sha256=held.content_sha256)
    assert got.drafts[0].state == "outdated" and got.drafts[0].note == "revision 2 was published"
    assert "Revision 2 was published after this draft was made" in outdated.value.message


async def test_an_agents_other_changes_need_a_person(ns: str) -> None:
    """AC 44 and 45: an agent's delete answers 403 review_required; the agent cannot
    decide a draft nor turn the policy off, and a person's token over MCP cannot
    decide one either."""
    from server.core.errors import AuthInsufficientError
    from server.knowledge.api.models_knowledge import KnowledgeDeleteInput
    from server.knowledge.app import document_rules
    from server.knowledge.app.writes import handle_knowledge_delete

    held = await _agent_draft(ns, TEXT + "\nWait.\n")
    with acting(AGENT, ns, http=False), pytest.raises(AuthInsufficientError) as delete:
        await handle_knowledge_delete(KnowledgeDeleteInput(org=ORG, namespace=ns, source_uri=URI))
    assert delete.value.extra["reason"] == "review_required"
    assert "need a person's review" in delete.value.message
    with acting(AGENT, ns), pytest.raises(AuthInsufficientError) as agent:
        await _decide(ns, held.draft_id, "reject", note="no")
    with acting(PERSON, ns, http=False), pytest.raises(AuthInsufficientError) as mcp:
        await _decide(ns, held.draft_id, "reject", note="no")
    with acting(AGENT, ns), pytest.raises(AuthInsufficientError) as policy:
        change = await document_rules.rules_change(
            ORG,
            document_repo=None,
            document_auto_anchors=None,
            protected_prefixes=None,
            document_review="off",
        )
        assert change is not None
        await document_rules.set_namespace_rules(
            ORG, ns, change, actor=f"process:{AGENT}", channel="http"
        )
    assert agent.value.extra["reason"] == mcp.value.extra["reason"] == "person_only"
    assert policy.value.extra["reason"] == "person_only"
    with acting(PERSON, ns):
        assert (await _get(ns)).found


async def _policy(ns: str, word: str) -> Any:
    from server.knowledge.app import document_rules

    change = await document_rules.rules_change(
        ORG,
        document_repo=None,
        document_auto_anchors=None,
        protected_prefixes=None,
        document_review=word,
    )
    assert change is not None
    return await document_rules.set_namespace_rules(
        ORG, ns, change, actor=f"human:{PERSON}", channel="http"
    )


async def test_policy_needs_a_person_and_the_fleet(
    ns: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """FR-50: turning Agent drafts on waits for every live replica to run the drafts
    migration: until then a person's call answers 503 `rollout_incomplete` and stores
    nothing, while turning it off waits for nothing. An agent is refused in
    `test_an_agents_other_changes_need_a_person`."""
    from server.core.errors import OverloadedError
    from server.knowledge.app import document_rules
    from server.knowledge.domain import document_review

    async def behind(_ch: Any, migration: int) -> bool:
        return migration < document_review.POLICY_MIGRATION

    monkeypatch.setattr(document_rules, "fleet_at", behind)
    with acting(PERSON, ns):
        off = await _policy(ns, "off")
        with pytest.raises(OverloadedError) as rolling:
            await _policy(ns, "agent_drafts")
        stored = await document_rules.served_of(ORG, ns)
    assert off.document_review == stored.document_review == "off"
    assert rolling.value.extra == {"retry_after_s": 30, "reason": "rollout_incomplete"}


async def test_policy_off_keeps_open_drafts_decidable(ns: str) -> None:
    """AC 44: with Agent drafts turned off, the drafts held while it was on stay open and
    a person still rejects or publishes them; the agent's next write publishes."""
    held = await _agent_draft(ns, TEXT + "\nWait for green.\n")
    other = await _agent_draft(ns, TEXT + "\nPage the on-call.\n", agent=OTHER)
    with acting(PERSON, ns):
        await _policy(ns, "off")
        listed = await _get(ns)
        rejected = await _decide(ns, other.draft_id, "reject", note="not needed")
        published = await _decide(ns, held.draft_id, "publish", approved_sha256=held.content_sha256)
    assert {d.draft_id: d.state for d in listed.drafts} == {
        held.draft_id: "open",
        other.draft_id: "open",
    }
    assert (rejected.outcome, published.outcome, published.revision) == (
        "rejected",
        "published",
        2,
    )
    with acting(AGENT, ns, http=False):
        direct = await _write(ns, URI, TEXT + "\nThen smoke test.\n", revision=2)
    assert (direct.outcome, direct.revision) == ("published", 3)


async def test_an_author_holds_at_most_the_limit(ns: str, monkeypatch: pytest.MonkeyPatch) -> None:
    """A new draft past the author's limit answers 409 DRAFT_LIMIT and stores nothing."""
    from server.core.errors import DraftLimitError
    from server.knowledge.domain import drafts

    monkeypatch.setattr(drafts, "AUTHOR_DRAFTS_MAX", 1)
    with acting(PERSON, ns):
        await _write(ns, "runbooks/other.md", "# Other\n")
    await _agent_draft(ns, TEXT + "\nOne.\n")
    with acting(AGENT, ns, http=False), pytest.raises(DraftLimitError) as refused:
        await _write(ns, "runbooks/other.md", "# Other\n\nTwo.\n", revision=1)
    assert refused.value.extra["reason"] == "author_drafts_max"
    assert "You hold 1 drafts waiting for review" in refused.value.message


async def test_the_list_selects_by_drafts(ns: str) -> None:
    """`has_open_draft` keeps the documents with an open draft for a writer, `my_drafts`
    the author's, each answering the drafts."""
    from server.knowledge.api.models_knowledge import KnowledgeListInput
    from server.knowledge.app.document_reads import handle_knowledge_list

    with acting(PERSON, ns):
        await _write(ns, "runbooks/other.md", "# Other\n")
    held = await _agent_draft(ns, TEXT + "\nWait.\n")
    with acting(PERSON, ns):
        open_list = await handle_knowledge_list(
            KnowledgeListInput(org=ORG, namespace=ns, has_open_draft=True)
        )
        mine = await handle_knowledge_list(
            KnowledgeListInput(org=ORG, namespace=ns, my_drafts=True)
        )
    assert [r.source_uri for r in open_list.rows] == [URI]
    assert [d.draft_id for d in open_list.drafts] == [held.draft_id]
    assert (mine.rows, mine.drafts) == ([], [])


async def test_a_writer_sees_the_open_drafts_on_the_row_the_worklist_and_the_review(
    ns: str,
) -> None:
    """FR-17 and the review: a writer's list row carries each open draft with its author,
    note, base and size change; the worklist's `document_draft` kind lists them by id and
    no text; a draft's review names who published the live revision and the other open
    draft publishing outdates; once one is published, nothing waits."""
    from server.identity.api.models_worklist import NamespaceWorklistInput
    from server.identity.app.namespace_worklist import handle_namespace_worklist
    from server.knowledge.api.models_knowledge import KnowledgeListInput
    from server.knowledge.app.document_reads import handle_knowledge_list

    held = await _agent_draft(ns, TEXT + "\nWait for green.\n", note="adds the wait")
    other = await _agent_draft(ns, TEXT + "\nPage.\n", agent=OTHER)
    asked = NamespaceWorklistInput(org=ORG, namespace=ns, kinds=["document_draft"])
    with acting(PERSON, ns):
        listed = await handle_knowledge_list(KnowledgeListInput(org=ORG, namespace=ns))
        waiting = await handle_namespace_worklist(asked)
        review = (await _get(ns, draft_id=held.draft_id)).draft.review
    (row,) = listed.rows
    assert [(d.draft_id, d.author, d.change_note, d.base_revision) for d in row.open_drafts] == [
        (held.draft_id, f"process:{AGENT}", "adds the wait", 1),
        (other.draft_id, f"process:{OTHER}", "", 1),
    ]
    assert row.open_drafts[0].bytes_delta == len("\nWait for green.\n")
    (kind,) = [k for k in waiting.kinds if k.kind == "document_draft"]
    assert (kind.kind, kind.total, kind.settle_op) == (
        "document_draft",
        2,
        "knowledge.draft_decide",
    )
    assert [(e.ref, e.target_key, e.revision, e.state) for e in waiting.entries] == [
        (held.draft_id, URI, 1, "open"),
        (other.draft_id, URI, 1, "open"),
    ]
    assert "adds the wait" not in waiting.model_dump_json()
    assert (review.live_revision, review.published_author, review.published_author_kind) == (
        1,
        f"human:{PERSON}",
        "person",
    )
    assert [d.draft_id for d in review.outdates] == [other.draft_id]
    assert (review.clears_marks, review.after_draft_marks) == ([], [])

    with acting(PERSON, ns):
        await _decide(ns, held.draft_id, "publish", approved_sha256=held.content_sha256)
        after = await handle_namespace_worklist(asked)
        relisted = await handle_knowledge_list(KnowledgeListInput(org=ORG, namespace=ns))
    assert [k.total for k in after.kinds if k.kind == "document_draft"] == [0]
    assert after.entries == []
    assert relisted.rows[0].open_drafts == []


async def test_a_publish_that_landed_without_its_draft_row_is_repaired(
    ns: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Rule R: a crash after the revision and before the draft's `published` version;
    the next decision stores that version and writes no second revision."""
    from server.knowledge.app import drafts as drafts_app
    from server.knowledge.store import document_drafts

    held = await _agent_draft(ns, TEXT + "\nWait.\n")
    real = document_drafts.insert

    async def crash(rows: Any, **kw: Any) -> None:
        if any(r.state == "published" for r in rows):
            raise ConnectionError("cut off")
        await real(rows, **kw)

    monkeypatch.setattr(drafts_app.store, "insert", crash)
    with acting(PERSON, ns), pytest.raises(ConnectionError):
        await _decide(ns, held.draft_id, "publish", approved_sha256=held.content_sha256)
    monkeypatch.setattr(drafts_app.store, "insert", real)
    with acting(PERSON, ns):
        out = await _decide(ns, held.draft_id, "publish", approved_sha256=held.content_sha256)
        live = await _get(ns)
    assert (out.outcome, out.draft.published_revision, live.revision) == ("published", 2, 2)


async def test_a_landed_publish_whose_links_failed_applies_them_on_its_repair(
    ns: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Rule R with links: the effects of a publish that sends `derived_from` fail after
    its revision is stored, which fails the call; the repair links the source, which no
    text holds."""
    from server.knowledge.app import anchoring

    with acting(PERSON, ns):
        await _write(ns, "sources/spec.md", "# Spec\n")
    built = [{"source_uri": "sources/spec.md", "revision": 1}]
    held = await _agent_draft(ns, TEXT + "\nFrom the spec.\n", derived_from=built)

    async def cut(*_a: Any, **_k: Any) -> None:
        raise ConnectionError("cut off")

    with monkeypatch.context() as m, acting(PERSON, ns), pytest.raises(ConnectionError):
        m.setattr(anchoring, "write_plans", cut)
        await _decide(ns, held.draft_id, "publish", approved_sha256=held.content_sha256)
    with acting(PERSON, ns):
        landed = await _get(ns)
        out = await _decide(ns, held.draft_id, "publish", approved_sha256=held.content_sha256)
        after = await _get(ns)
    assert (landed.revision, landed.derived_from) == (2, [])
    assert (out.outcome, out.draft.published_revision, after.revision) == ("published", 2, 2)
    assert [d.source_uri for d in after.derived_from or ()] == ["sources/spec.md"]


async def test_a_landed_publish_whose_source_was_deleted_since_is_repaired_without_it(
    ns: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Rule R when a link no longer resolves: the source of a publish whose effects failed
    is deleted before the repair, and no live edge carries it; the repair stores the
    `published` version without the link, so the draft is decided."""
    from server.knowledge.api.models_knowledge import KnowledgeDeleteInput
    from server.knowledge.app import anchoring
    from server.knowledge.app.writes import handle_knowledge_delete

    with acting(PERSON, ns):
        await _write(ns, "sources/spec.md", "# Spec\n")
    built = [{"source_uri": "sources/spec.md", "revision": 1}]
    held = await _agent_draft(ns, TEXT + "\nFrom the spec.\n", derived_from=built)

    async def cut(*_a: Any, **_k: Any) -> None:
        raise ConnectionError("cut off")

    with monkeypatch.context() as m, acting(PERSON, ns), pytest.raises(ConnectionError):
        m.setattr(anchoring, "write_plans", cut)
        await _decide(ns, held.draft_id, "publish", approved_sha256=held.content_sha256)
    with acting(PERSON, ns):
        await handle_knowledge_delete(
            KnowledgeDeleteInput(org=ORG, namespace=ns, source_uri="sources/spec.md")
        )
        out = await _decide(ns, held.draft_id, "publish", approved_sha256=held.content_sha256)
        after = await _get(ns)
    assert (out.outcome, out.draft.published_revision, after.revision) == ("published", 2, 2)
    assert after.derived_from == []


async def test_a_draft_the_same_as_a_published_one_is_not_repaired(
    ns: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Rule R ties the repair to the draft: when another author's draft with the same
    fields was published and the outdating missed this one, its publish is outdated and
    its reject stores the reject, neither recorded as publishing that revision."""
    from server.core.errors import DraftOutdatedError
    from server.knowledge.app import drafts as drafts_app

    text = TEXT + "\nWait.\n"
    mine = await _agent_draft(ns, text)
    theirs = await _agent_draft(ns, text, agent=OTHER)

    async def missed(*_a: Any, **_k: Any) -> None:
        return None

    monkeypatch.setattr(drafts_app, "outdate_after", missed)
    with acting(PERSON, ns):
        await _decide(ns, mine.draft_id, "publish", approved_sha256=mine.content_sha256)
        with pytest.raises(DraftOutdatedError):
            await _decide(ns, theirs.draft_id, "publish", approved_sha256=theirs.content_sha256)
        rejected = await _decide(ns, theirs.draft_id, "reject", note="already published")
    assert (rejected.outcome, rejected.revision) == ("rejected", 2)
    assert rejected.draft.published_revision == 0


async def test_a_publish_writes_the_draft_version_it_reads_under_the_claim(
    ns: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The author stores a new version of its draft with the same text while the publish
    embeds the one it read before the claim: the revision holds the newer version's
    change note."""
    from server.knowledge.app import drafts as drafts_app

    text = TEXT + "\nWait.\n"
    held = await _agent_draft(ns, text, note="first")
    prepared = drafts_app._prepared

    async def replaced_meanwhile(draft: Any, publish: Any) -> Any:
        out = await prepared(draft, publish)
        if draft.change_note == "first":
            with acting(AGENT, ns, http=False):
                await _write(ns, URI, text, revision=1, note="second", draft=held.content_sha256)
        return out

    monkeypatch.setattr(drafts_app, "_prepared", replaced_meanwhile)
    with acting(PERSON, ns):
        out = await _decide(ns, held.draft_id, "publish", approved_sha256=held.content_sha256)
        live = await _get(ns)
    assert (out.outcome, live.revision, live.change_note) == ("published", 2, "second")


async def test_drafts_expire_and_are_erased_whole(ns: str, ch_client: Any) -> None:
    """A draft decided more than 30 days ago is deleted with every version by the expiry
    leg; a user erasure deletes every version of the drafts the user wrote."""
    from server.core.datetimes import naive_utc_now_ms
    from server.erasure.store import steps_living_documents
    from server.knowledge.app import drafts as drafts_app

    held = await _agent_draft(ns, TEXT + "\nWait.\n")
    with acting(PERSON, ns):
        await _decide(ns, held.draft_id, "reject", note="not now")
    later = naive_utc_now_ms() + timedelta(days=31)
    assert await drafts_app.expire(ORG, now=later) >= 1
    assert _versions(ch_client, held.draft_id) == 0
    again = await _agent_draft(ns, TEXT + "\nAgain.\n")
    assert _versions(ch_client, again.draft_id) == 1
    deleted = await steps_living_documents.delete_drafts_by_user(ORG, [AGENT])
    assert deleted >= 1 and _versions(ch_client, again.draft_id) == 0


def _links_held(ch_client: Any, ns: str) -> int:
    """The namespace's draft versions that store a write's links."""
    return int(
        ch_client.query(
            "SELECT count() FROM loom.document_drafts WHERE org = {org:String}"
            " AND namespace = {ns:String} AND (notEmpty(replaces) OR derived_from != '')",
            parameters={"org": ORG, "ns": ns},
        ).result_rows[0][0]
    )


async def test_erasure_deletes_the_stored_links_with_the_draft_rows(
    ns: str, ch_client: Any
) -> None:
    """`document_drafts.delete`: the links a draft stores go with its rows, by a user
    erasure of its author and by the erasure of its namespace."""
    from server.erasure.store import steps_living_documents

    with acting(PERSON, ns):
        await _write(ns, "sources/spec.md", "# Spec\n")
    built = [{"source_uri": "sources/spec.md", "revision": 1}]
    edit = await _agent_draft(ns, TEXT + "\nFrom the spec.\n", derived_from=built)
    with acting(OTHER, ns, http=False):
        new = await _write(ns, NEW, "# Deploy v2\n", replaces=[URI])
    assert (new.outcome, _links_held(ch_client, ns)) == ("draft", 2)
    assert await steps_living_documents.delete_drafts_by_user(ORG, [AGENT]) >= 1
    assert (_versions(ch_client, edit.draft_id), _links_held(ch_client, ns)) == (0, 1)
    assert await steps_living_documents.delete_drafts_by_namespace(ORG, ns) >= 1
    assert (_versions(ch_client, new.draft_id), _links_held(ch_client, ns)) == (0, 0)


async def test_an_overtaken_open_draft_expires_30_days_after_the_revision(
    ns: str, ch_client: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A draft still stored open that a person's revision overtook, its outdating missed,
    ages from that revision, as an outdated one does: last changed 40 days ago, it is
    kept until 30 days after the revision, then deleted with every version."""
    from server.core.datetimes import naive_utc_now_ms
    from server.knowledge.app import drafts as drafts_app
    from server.knowledge.store import document_drafts

    held = await _agent_draft(ns, TEXT + "\nWait.\n")
    (row,) = await document_drafts.full_rows(ORG, [(ns, URI, held.draft_id)])
    now = naive_utc_now_ms()
    old = dataclasses.replace(row, updated_at=now - timedelta(days=40), version=row.version + 1)
    await document_drafts.insert([old])

    async def missed(*_a: Any, **_k: Any) -> None:
        return None

    monkeypatch.setattr(drafts_app, "outdate_after", missed)
    with acting(PERSON, ns):
        await _write(ns, URI, TEXT + "\nRoll back on red.\n", revision=1)
        got = await _get(ns)
    assert {d.draft_id: d.state for d in got.drafts} == {held.draft_id: "outdated"}
    await drafts_app.expire(ORG, now=now)
    assert _versions(ch_client, held.draft_id) > 0
    await drafts_app.expire(ORG, now=now + timedelta(days=31))
    assert _versions(ch_client, held.draft_id) == 0


def _versions(ch_client: Any, draft_id: str) -> int:
    return int(
        ch_client.query(
            "SELECT count() FROM loom.document_drafts WHERE org = {org:String}"
            " AND draft_id = {id:UUID}",
            parameters={"org": ORG, "id": draft_id},
        ).result_rows[0][0]
    )


class _Audit:
    """The strict audit rows `knowledge.draft_decide` writes, recorded in place of the
    sink; `fail` makes the sink refuse them."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        from server.knowledge.app import drafts as drafts_app

        self.rows: list[dict[str, Any]] = []
        self.fail = False
        monkeypatch.setattr(drafts_app.audit, "emit_strict", self.emit_strict)

    async def emit_strict(self, event: str, **row: Any) -> None:
        if self.fail:
            raise ConnectionError("the audit sink is down")
        self.rows.append({"event": event, **row})


def _flip_policy_off_after_first_read(monkeypatch: pytest.MonkeyPatch) -> None:
    """Every read of the review rules after the first finds Agent drafts off, as a person
    turning it off between a write's two judgements."""
    from server.knowledge.app import document_rules

    real, reads = document_rules.document_rules.read, []

    async def read(org: str, namespaces: Any, **kw: Any) -> dict[str, Any]:
        rows = await real(org, namespaces, **kw)
        reads.append(org)
        if len(reads) == 1:
            return rows
        return {ns: {**row, "document_review": "off"} for ns, row in rows.items()}

    monkeypatch.setattr(document_rules.document_rules, "read", read)


async def test_a_draft_is_not_embedded_and_a_write_the_document_holds_stores_none(
    ns: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A write judged a draft is neither chunked nor embedded; an agent's write the live
    revision already holds, sent unguarded with only a change note, answers `unchanged`
    and stores no draft a person could never publish."""
    from server.knowledge.app import writes

    async def no_embedding(*_a: Any, **_k: Any) -> Any:
        raise AssertionError("a draft is not embedded")

    monkeypatch.setattr(writes, "_embedded", no_embedding)
    await _agent_draft(ns, TEXT + "\nWait for green.\n")
    with acting(OTHER, ns, http=False):
        same = await _write(ns, URI, TEXT, note="tidied nothing")
    assert (same.outcome, same.written, same.revision, same.draft_id) == (
        "unchanged",
        False,
        1,
        "",
    )
    with acting(PERSON, ns):
        live = await _get(ns)
    assert [d.author for d in live.drafts] == [f"process:{AGENT}"]


async def test_a_write_judged_a_draft_that_would_publish_under_its_claim_is_refused(
    ns: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Agent drafts turned off between the write's judgement before it embeds and the one
    under its claim: it has no embedding to publish, so it answers 503 `rules_changed`
    and stores nothing."""
    from server.core.errors import OverloadedError

    _flip_policy_off_after_first_read(monkeypatch)
    with acting(AGENT, ns, http=False), pytest.raises(OverloadedError) as refused:
        await _write(ns, URI, TEXT + "\nWait.\n", revision=1)
    assert refused.value.extra["reason"] == "rules_changed"
    with acting(PERSON, ns):
        live = await _get(ns)
    assert (live.revision, live.content, live.drafts) == (1, TEXT, [])


def _bulk(ns: str, entries: list[dict[str, Any]]) -> Any:
    from server.knowledge.api.models_knowledge import KnowledgeBulkAddInput

    return KnowledgeBulkAddInput(org=ORG, namespace=ns, entries=entries)


async def test_a_batch_holds_its_agents_edits_within_the_limits(
    ns: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A bulk_add by an agent: its edits of published documents are held as drafts and
    not embedded, the author's limit counted across the batch (the entry past it refused
    DRAFT_LIMIT alone), and its new document published."""
    from server.knowledge.app import writes
    from server.knowledge.app.writes import handle_knowledge_bulk_add
    from server.knowledge.domain import drafts

    monkeypatch.setattr(drafts, "AUTHOR_DRAFTS_MAX", 2)
    with acting(PERSON, ns):
        for uri in ("runbooks/a.md", "runbooks/b.md"):
            await _write(ns, uri, f"# {uri}\n")
    real, embedded = writes._embed_entries, []

    async def recorded(entries: Any, embedder: Any, priors: Any) -> Any:
        embedded.extend(e.source_uri for e in entries)
        return await real(entries, embedder, priors)

    monkeypatch.setattr(writes, "_embed_entries", recorded)
    entries = [
        {"source_uri": uri, "content": f"# {uri}\n\nEdited.\n", "title": uri}
        for uri in (URI, "runbooks/a.md", "runbooks/b.md", "runbooks/new.md")
    ]
    with acting(AGENT, ns, http=False):
        out = await handle_knowledge_bulk_add(_bulk(ns, entries))
    by_uri = {o.source_uri: o for o in out.outcomes}
    assert [by_uri[u].outcome for u in (URI, "runbooks/a.md")] == ["draft", "draft"]
    assert all(len(by_uri[u].content_sha256) == 64 for u in (URI, "runbooks/a.md"))
    limited = by_uri["runbooks/b.md"]
    assert (limited.outcome, limited.revision) == ("refused", 1)
    assert limited.refused is not None
    assert (limited.refused.code, limited.refused.reason) == ("DRAFT_LIMIT", "author_drafts_max")
    assert (by_uri["runbooks/new.md"].outcome, embedded) == ("published", ["runbooks/new.md"])
    with acting(PERSON, ns):
        live = await _get(ns)
    assert (live.revision, live.content) == (1, TEXT)


async def test_a_batch_entry_held_before_its_claim_that_would_publish_is_refused(
    ns: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Agent drafts turned off between a batch's judgement and its claims: the entry held
    as a draft before them, which was not embedded, is refused OVERLOADED `rules_changed`
    alone and nothing of it is stored."""
    from server.knowledge.app.writes import handle_knowledge_bulk_add

    _flip_policy_off_after_first_read(monkeypatch)
    entry = {"source_uri": URI, "content": TEXT + "\nWait.\n", "title": "Deploy"}
    with acting(AGENT, ns, http=False):
        out = await handle_knowledge_bulk_add(_bulk(ns, [entry]))
    (held,) = out.outcomes
    assert held.outcome == "refused" and held.refused is not None
    assert (held.refused.code, held.refused.reason) == ("OVERLOADED", "rules_changed")
    with acting(PERSON, ns):
        live = await _get(ns)
    assert (live.revision, live.content, live.drafts) == (1, TEXT, [])


async def test_a_publish_is_recorded_before_it_is_stored(
    ns: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """AC 43: the decision's strict audit row names the publisher, the author and the
    creator of the author's token, and is written before the revision; a sink that
    refuses it publishes nothing and leaves the draft open."""
    audit = _Audit(monkeypatch)
    with acting(AGENT, ns, http=False, creator="ops@example.com"):
        held = await _write(ns, URI, TEXT + "\nWait.\n", revision=1, note="adds the wait")
    audit.fail = True
    with acting(PERSON, ns), pytest.raises(ConnectionError):
        await _decide(ns, held.draft_id, "publish", approved_sha256=held.content_sha256)
    with acting(PERSON, ns):
        live = await _get(ns)
    assert (live.revision, live.drafts[0].state, audit.rows) == (1, "open", [])
    audit.fail = False
    with acting(PERSON, ns):
        out = await _decide(ns, held.draft_id, "publish", approved_sha256=held.content_sha256)
    assert out.revision == 2
    (row,) = audit.rows
    assert (row["event"], row["actor"], row["namespace"]) == (
        "knowledge.draft_decide",
        f"human:{PERSON}",
        ns,
    )
    assert {k: row["subject"][k] for k in ("decision", "author", "token_creator", "channel")} == {
        "decision": "publish",
        "author": f"process:{AGENT}",
        "token_creator": "ops@example.com",
        "channel": "http",
    }


async def test_a_publish_a_suite_holds_leaves_the_draft_open_and_unrecorded(
    ns: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """409 CHECKS_REQUIRED for a draft text a required suite holds comes before the audit
    row: nothing is recorded or published, and the draft stays open."""
    from server.core.errors import ChecksRequiredError
    from server.knowledge.app import document_gate
    from server.knowledge.domain.document_gate import HeldDocument

    audit = _Audit(monkeypatch)
    held = await _agent_draft(ns, TEXT + "\nWait.\n")

    async def suite_holds(org: str, namespace: str, uri: str, sha: str) -> Any:
        raise ChecksRequiredError([HeldDocument(uri, "deploys", 1, "failing", 0, 1, 0, sha)])

    monkeypatch.setattr(document_gate, "require", suite_holds)
    with acting(PERSON, ns), pytest.raises(ChecksRequiredError):
        await _decide(ns, held.draft_id, "publish", approved_sha256=held.content_sha256)
    with acting(PERSON, ns):
        live = await _get(ns)
    assert (live.revision, live.drafts[0].state, audit.rows) == (1, "open", [])


async def test_a_draft_the_live_revision_already_holds_is_not_published(ns: str) -> None:
    """A draft that only retitles the document, after a person gave it that title: the
    publish answers 409 PRECONDITION_FAILED `draft_live`, not that a newer revision was
    published, and writes nothing."""
    from server.core.errors import PreconditionFailedError
    from server.knowledge.api.models_knowledge import (
        KnowledgeUpdateMetadataInput,
        KnowledgeUpsertInput,
    )
    from server.knowledge.app.writes import (
        handle_knowledge_update_metadata,
        handle_knowledge_upsert,
    )

    body = {"org": ORG, "namespace": ns, "source_uri": URI}
    with acting(AGENT, ns, http=False):
        held = await handle_knowledge_upsert(
            KnowledgeUpsertInput(**body, content=TEXT, title="Deploying", expected_revision=1)
        )
    assert held.outcome == "draft", held.note
    with acting(PERSON, ns):
        await handle_knowledge_update_metadata(
            KnowledgeUpdateMetadataInput(**body, title="Deploying")
        )
        with pytest.raises(PreconditionFailedError) as live:
            await _decide(ns, held.draft_id, "publish", approved_sha256=held.content_sha256)
        got = await _get(ns)
    assert live.value.extra["reason"] == "draft_live"
    assert "Revision 1 already holds what this draft proposes" in live.value.message
    assert (got.revision, got.title, got.drafts[0].state) == (1, "Deploying", "open")


async def test_the_single_user_reads_the_drafts_their_agent_holds(
    ns: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """On a single-user server only this machine reaches, a write over MCP with no token
    is the user's agent (`process:you`) and is held as a draft; the same caller then
    reads it with `draft: "mine"` and lists it with `my_drafts`."""
    from server.knowledge.api.models_knowledge import KnowledgeListInput
    from server.knowledge.app.document_reads import handle_knowledge_list
    from server.settings import settings
    from tests.unit.single_user import serve

    serve(monkeypatch)
    monkeypatch.setattr(type(settings), "auth_actually_required", lambda _s: False)
    held = await _write(ns, URI, TEXT + "\nWait.\n", revision=1)
    assert held.outcome == "draft", held.note
    mine = await _get(ns, draft="mine")
    listed = await handle_knowledge_list(KnowledgeListInput(org=ORG, namespace=ns, my_drafts=True))
    assert mine.your_draft.author == "process:you"
    assert mine.draft.draft_id == held.draft_id
    assert [d.draft_id for d in listed.drafts] == [held.draft_id]
    assert [r.source_uri for r in listed.rows] == [URI]


@pytest.mark.parametrize(("subject", "user_id"), [(PERSON, PERSON), (END_USER, "ada")])
async def test_a_user_erasure_leaves_another_writers_document_naming_no_one(
    ns: str, ch_client: Any, subject: str, user_id: str
) -> None:
    """A user erasure's documents step puts `<erased>` in place of the person, or the end
    user, who published a revision from a draft and protected the document, on every
    version: the document stays protected, still reads as published from a draft, and the
    census counts nothing of them."""
    from server.core.datetimes import naive_utc_now
    from server.core.errors import DocumentLockedError
    from server.erasure.app import saga_steps
    from server.erasure.store import census
    from server.erasure.store import steps_living_documents as living_steps
    from server.knowledge.api.models_knowledge import KnowledgeUpdateMetadataInput
    from server.knowledge.app.writes import handle_knowledge_update_metadata

    held = await _agent_draft(ns, TEXT + "\nWait.\n")
    with acting(subject, ns):
        await _decide(ns, held.draft_id, "publish", approved_sha256=held.content_sha256)
        await handle_knowledge_update_metadata(
            KnowledgeUpdateMetadataInput(org=ORG, namespace=ns, source_uri=URI, protected=True)
        )
    later, earlier = naive_utc_now() + timedelta(minutes=1), naive_utc_now() - timedelta(days=1)
    assert await living_steps.count_document_people_before(ORG, [user_id], verified_at=later) > 0
    # A re-verification's repair rewrites only what was published or protected before its cut.
    assert await living_steps.scrub_document_people(ORG, [user_id], before=earlier) == 0
    await saga_steps._step_delete_documents_by_user(ORG, user_id)
    assert await living_steps.count_document_people_before(ORG, [user_id], verified_at=later) == 0
    with acting(PERSON, ns):
        got = await _get(ns)
    assert (got.found, got.revision, got.protected) == (True, 2, True)
    assert (got.published_by, got.protected_by) == ("<erased>", "<erased>")
    names = ch_client.query(
        "SELECT DISTINCT published_by, protected_by FROM loom.documents"
        " WHERE org = {org:String} AND namespace = {ns:String}",
        parameters={"org": ORG, "ns": ns},
    ).result_rows
    assert all(f"human:{subject}" not in row for row in names), names
    residue = await census.table_residue(ORG, "user", user_id, spellings=[user_id])
    assert residue["loom.documents"] == 0
    # the draft they decided goes whole
    assert await living_steps.delete_drafts_by_user(ORG, [user_id]) > 0
    drafts_left = living_steps.count_drafts_before(
        ORG, "user", user_id, spellings=[user_id], verified_at=later
    )
    assert await drafts_left == 0
    with acting(AGENT, ns, http=False), pytest.raises(DocumentLockedError):
        await _write(ns, URI, got.content + "\nAgain.\n", revision=2)


@pytest.mark.parametrize(("subject", "user_id"), [(PERSON, PERSON), (END_USER, "ada")])
async def test_a_publish_and_a_user_erasure_under_the_postgres_authority(
    ns: str, subject: str, user_id: str
) -> None:
    """Under the Postgres authority the publish commits the draft's revision as the
    document's head, published by the person (or the end user). A re-verification's
    repair bounded before the publish leaves the head as it is; one bounded after it puts
    `<erased>` in place of them, as a user erasure does in the head and on ClickHouse's
    versions, and the census of the Postgres heads then counts nothing of them."""
    from server.core import pg

    pg.enabled() or pytest.skip("this process does not run the Postgres authority")
    from server.core.datetimes import naive_utc_now
    from server.erasure.app import saga_steps
    from server.erasure.store.steps_pg import pg_residue, scrub_pg_document_people
    from server.knowledge.api.models_knowledge import KnowledgeUpdateMetadataInput
    from server.knowledge.app.writes import handle_knowledge_update_metadata

    held = await _agent_draft(ns, TEXT + "\nWait for green.\n", note="adds the wait")
    with acting(subject, ns):
        out = await _decide(ns, held.draft_id, "publish", approved_sha256=held.content_sha256)
        await handle_knowledge_update_metadata(
            KnowledgeUpdateMetadataInput(org=ORG, namespace=ns, source_uri=URI, protected=True)
        )

    async def head() -> dict[str, Any]:
        async with pg.transaction() as conn:
            row = await conn.fetchval(
                "SELECT row FROM loom.knowledge_heads"
                " WHERE org = $1 AND namespace = $2 AND source_uri = $3",
                ORG,
                ns,
                URI,
            )
        return dict(row)

    before = await head()
    assert out.revision == 2 and int(before["revision"]) == 2
    assert (before["published_by"], before["protected_by"]) == (f"human:{subject}",) * 2
    # A re-verification's repair rewrites only what was published or protected before its cut.
    earlier = naive_utc_now() - timedelta(days=1)
    assert await scrub_pg_document_people(ORG, [user_id], before=earlier) == 0
    assert await head() == before
    later = naive_utc_now() + timedelta(minutes=1)
    assert await scrub_pg_document_people(ORG, [user_id], before=later) >= 2
    assert {k: v for k, v in (await head()).items() if k.endswith("_by")} == {
        "published_by": "<erased>",
        "protected_by": "<erased>",
        "hidden_visible_by": "",  # no one reviewed its hidden passages
    }
    await saga_steps._step_delete_documents_by_user(ORG, user_id)
    after = await head()
    assert (after["published_by"], after["protected_by"]) == ("<erased>", "<erased>")
    assert {k: v for k, v in after.items() if not k.endswith("_by")} == {
        k: v for k, v in before.items() if not k.endswith("_by")
    }
    residue = await pg_residue(ORG, "user", user_id, spellings=[user_id])
    assert residue["pg:loom.knowledge_heads"] == 0
    with acting(PERSON, ns):
        got = await _get(ns)
    assert (got.revision, got.published_by, got.protected) == (2, "<erased>", True)
