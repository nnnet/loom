"""What the decision cascade does once a key has its verdict
(`server.memory.app.decision_cascade_acts`), over fakes of the edge store, the tombstone
write and the purge: a retire tombstones exactly with no content refusal and writes own
edges only; a contended edge write leaves the key, and a retire or drop that an erasure
scrub overtook leaves the stamp for the purge; a keep under a privacy cause empties
the quotes and marks the earlier edges; a judge records the version judged; a drop names
own edges only and leaves a PR's edge after another hand's delete; a PR's address reads
live; a privacy delete's first phase stamps and tombstones with no audit row,
its second purges by the record's deadline and leaves an unconfirmed key; the public
counts (the kill switch: tests/unit/test_decision_cascade_backfill.py)."""

from __future__ import annotations

from collections import Counter
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any

import pytest

from server.core.vectors.index.domain import PURGE_DUE_BY
from server.knowledge.app.document_state import HeadFacts
from server.memory.api.models_crud import MemoryRestoreOutput
from server.memory.app import decision_cascade as dc
from server.memory.app import decision_cascade_acts as acts
from server.memory.domain.lineage import EXTRACTOR_AGENT, LineageEdge, Verdict
from server.workers.status import PUBLIC_COUNTS

NS = "eng"
KEY = "decision:k1"
M2, M1 = "00000000-0000-0000-0000-0000000000b2", "00000000-0000-0000-0000-0000000000b1"
T0 = datetime(2026, 12, 1, 10, tzinfo=UTC)
NOW = T0 + timedelta(hours=1)


def _head(**over: Any) -> SimpleNamespace:
    base: dict[str, Any] = dict(
        org="acme",
        namespace=NS,
        agent=EXTRACTOR_AGENT,
        user_id="-",
        session_id="-",
        memory_key=KEY,
        memory_id=M2,
        version=9,
        status="active",
        tombstoned_at=None,
        source_trace="",
    )
    base.update(over)
    return SimpleNamespace(**base)


def _edge(uri: str, memory_id: str = M2, **over: Any) -> LineageEdge:
    base: dict[str, Any] = dict(
        org="acme",
        key=(NS, EXTRACTOR_AGENT, "-", "-", KEY),
        doc_namespace="docs",
        source_uri=uri,
        memory_id=memory_id,
        section="Intro",
        doc_revision=1,
        origin="meeting",
        item_type="",
        item_time=None,
        quotes=(),
        outcome_quote_sha256="",
        check_flags=(),
        state="live",
        cause="",
        kept_by="",
        pass_id="",
        version=3,
    )
    base.update(over)
    return LineageEdge(**base)


class _Store:
    """The edge writes and the tombstone, recorded; `short` makes the next edge write
    answer one edge fewer than it was given."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self.calls: list[tuple[str, Any]] = []
        self.short = False
        self.confirmed: int | None = None
        self.stored: dict[Any, list[LineageEdge]] = {}

        async def set_edge_state(edges: Any, **kw: Any) -> int:
            self.calls.append(("set_edge_state", ([e.source_uri for e in edges], kw)))
            if self.short:
                self.short = False
                return len(edges) - 1
            return len(edges)

        async def drop_edges(org: str, edges: Any, **kw: Any) -> None:
            self.calls.append(("drop_edges", [e.source_uri for e in edges]))

        async def tombstone(head: Any, **kw: Any) -> None:
            self.calls.append(("tombstone", kw))

        async def retire_derived(head: Any, **kw: Any) -> None:
            self.calls.append(("retire_derived", kw))

        async def announce(events: Any) -> None:
            self.calls.append(("announce", [name for name, _ in events]))

        async def purge(org: str, keys: Any, **kw: Any) -> int:
            self.calls.append(("purge_decisions", (list(keys), kw)))
            return len(keys) if self.confirmed is None else self.confirmed

        async def edges_of_decisions(org: str, keys: Any, **kw: Any) -> Any:
            return {k: self.stored.get(k, []) for k in keys}

        from server.memory.app import handlers

        monkeypatch.setattr(acts.store, "set_edge_state", set_edge_state)
        monkeypatch.setattr(acts.store, "drop_edges", drop_edges)
        monkeypatch.setattr(acts.store, "edges_of_decisions", edges_of_decisions)
        monkeypatch.setattr(handlers, "_write_tombstone_row", tombstone)
        monkeypatch.setattr(handlers, "_retire_derived", retire_derived)
        monkeypatch.setattr(acts.webhooks, "announce", announce)
        monkeypatch.setattr(acts, "memory_change", lambda head, version: {})
        monkeypatch.setattr(acts, "version_over", lambda head: int(head.version) + 1)
        monkeypatch.setattr(acts.decision_purge, "purge_decisions", purge)

    def named(self, name: str) -> list[Any]:
        return [args for call, args in self.calls if call == name]


@pytest.fixture
def fake(monkeypatch: pytest.MonkeyPatch) -> _Store:
    return _Store(monkeypatch)


def _batch(
    head: Any, edges: list[LineageEdge], *, gone: set[str], causes: dict[str, Any] | None = None
) -> acts.Batch:
    return acts.Batch(
        org="acme",
        namespace=NS,
        pass_id="p1",
        heads={KEY: head} if head is not None else {},
        edges={KEY: edges},
        live=lambda ref: ref[1] not in gone,
        causes={(KEY, "docs", uri): c for uri, c in (causes or {}).items()},
        counts=Counter(),
    )


def test_the_public_counts_are_the_workers() -> None:
    assert dc.PUBLIC == PUBLIC_COUNTS["decision_cascade"]


@pytest.mark.asyncio
async def test_a_retire_tombstones_exactly_with_no_refusal_and_writes_own_edges(
    fake: _Store,
) -> None:
    """Fails when the tombstone refuses the content (a restored document could never be
    mined again), is not exact over the head read, or when an earlier incarnation's edge
    is rewritten with the head's state."""
    edges = [_edge("a.md"), _edge("b.md"), _edge("old.md", M1, state="retired")]
    batch = _batch(_head(), edges, gone={"a.md", "b.md", "old.md"})
    assert await acts.act(batch, KEY, Verdict("retire", "deleted"))
    (tomb,) = fake.named("tombstone")
    assert tomb == {
        "version": 10,
        "trace": "decision_cascade:deleted",
        "refuse_value": False,
        "exact": True,
    }
    assert fake.named("announce") == [["memory.tombstoned"]]
    (write,) = fake.named("set_edge_state")
    assert write == (
        ["a.md", "b.md"],
        {"state": "retired", "cause": "deleted", "pass_id": "p1", "judged_version": 10},
    )
    assert batch.counts == Counter(retired=1)
    (subject,) = batch.subjects
    assert (subject["action"], subject["reason"], subject["memory_id"]) == (
        "retired",
        "source_removed:deleted",
        M2,
    )


@pytest.mark.asyncio
async def test_a_contended_edge_write_leaves_the_key_uncounted(fake: _Store) -> None:
    fake.short = True
    batch = _batch(_head(), [_edge("a.md"), _edge("b.md")], gone={"a.md", "b.md"})
    assert not await acts.act(batch, KEY, Verdict("retire", "deleted"))
    assert batch.counts == Counter() and batch.subjects == []


@pytest.mark.asyncio
async def test_a_retire_the_tombstone_already_holds_writes_only_the_edges(fake: _Store) -> None:
    head = _head(tombstoned_at=T0, source_trace="decision_cascade:deleted")
    batch = _batch(head, [_edge("a.md")], gone={"a.md"})
    assert await acts.act(batch, KEY, Verdict("retire", "deleted", memory_write=False))
    assert fake.named("tombstone") == []
    assert fake.named("set_edge_state")[0][1]["judged_version"] == 9


@pytest.mark.parametrize(
    ("cause", "scrub"), [("retention", True), ("deleted", False)], ids=["privacy", "restorable"]
)
@pytest.mark.asyncio
async def test_a_keep_empties_the_quotes_only_under_a_privacy_cause(
    fake: _Store, cause: str, scrub: bool
) -> None:
    batch = _batch(_head(), [_edge("a.md")], gone={"a.md"})
    assert await acts.act(batch, KEY, Verdict("keep", cause, kept_by="pinned"))
    (write,) = fake.named("set_edge_state")
    assert write[1]["state"] == "kept" and write[1]["kept_by"] == "pinned"
    assert write[1]["scrub_text"] is scrub and write[1]["judged_version"] == 9
    assert batch.counts == Counter(kept=1)
    assert batch.subjects[0]["action"] == "kept"


@pytest.mark.asyncio
async def test_a_keep_marks_an_earlier_edge_its_document_s_privacy_removal_gives(
    fake: _Store,
) -> None:
    """Fails when a pinned row keeps the quotes of an earlier incarnation's document
    removed for privacy."""
    edges = [_edge("a.md"), _edge("old.md", M1, state="retired", cause="deleted")]
    batch = _batch(_head(), edges, gone={"a.md", "old.md"}, causes={"old.md": ("retention", T0)})
    assert await acts.act(batch, KEY, Verdict("keep", "deleted", kept_by="pinned"))
    writes = {tuple(uris): kw for uris, kw in fake.named("set_edge_state")}
    assert writes[("old.md",)] == {
        "state": "kept",
        "cause": "retention",
        "kept_by": "pinned",
        "pass_id": "p1",
        "judged_version": 9,
        "scrub_text": True,
    }
    assert writes[("a.md",)]["scrub_text"] is False


@pytest.mark.asyncio
async def test_a_judge_records_the_version_on_each_own_edge_state_group(fake: _Store) -> None:
    edges = [
        _edge("a.md", judged_version=0),
        _edge("b.md", judged_version=0),
        _edge("c.md", state="kept", cause="deleted", kept_by="pinned", judged_version=0),
        _edge("old.md", M1, judged_version=0),
    ]
    batch = _batch(_head(), edges, gone=set())
    assert await acts.act(batch, KEY, Verdict("judge", ""))
    assert sorted(fake.named("set_edge_state")) == [
        (
            ["a.md", "b.md"],
            {"state": "live", "cause": "", "kept_by": "", "pass_id": "p1", "judged_version": 9},
        ),
        (
            ["c.md"],
            {
                "state": "kept",
                "cause": "deleted",
                "kept_by": "pinned",
                "pass_id": "p1",
                "judged_version": 9,
            },
        ),
    ]
    assert batch.counts == Counter(judged=1) and batch.subjects == []


@pytest.mark.asyncio
async def test_a_drop_names_own_edges_only(fake: _Store) -> None:
    head = _head(tombstoned_at=T0, source_trace="")
    edges = [_edge("a.md"), _edge("old.md", M1)]
    assert await acts.act(_batch(head, edges, gone=set()), KEY, Verdict("drop", ""))
    assert fake.named("drop_edges") == [["a.md"]]


def test_a_pr_address_reads_live_with_no_document() -> None:
    """A document with no head, or a deleted one, is gone; a PR's address, which no
    document backs, is live."""
    deleted = HeadFacts(2, True, T0, "-", "d1", 1, {}, ())
    facts = {("docs", "b.md"): deleted}
    assert dc._doc_live(facts, ("code", "pr:github.com/acme/shop#7"))
    assert not dc._doc_live(facts, ("docs", "a.md"))
    assert not dc._doc_live(facts, ("docs", "b.md"))


@pytest.mark.asyncio
async def test_a_drop_after_another_hands_delete_leaves_a_pr_edge(fake: _Store) -> None:
    """R4 keeps a PR's edge, by which read-back tells a person's delete; R2, with no row
    left, drops it with the rest."""
    pr = "pr:github.com/acme/shop#7"
    edges = [_edge("a.md"), _edge(pr)]
    head = _head(tombstoned_at=T0, source_trace="")
    assert await acts.act(_batch(head, edges, gone={"a.md"}), KEY, Verdict("drop", ""))
    assert await acts.act(_batch(None, edges, gone={"a.md"}), KEY, Verdict("drop", ""))
    assert fake.named("drop_edges") == [["a.md"], ["a.md", pr]]


@pytest.mark.asyncio
async def test_a_failed_act_is_noted_and_leaves_the_key(
    fake: _Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    failures: list[str] = []
    monkeypatch.setattr(acts.pass_context, "note_failure", lambda e, what: failures.append(what))

    async def down(*_: Any, **__: Any) -> int:
        raise RuntimeError("store down")

    monkeypatch.setattr(acts.store, "set_edge_state", down)
    batch = _batch(_head(), [_edge("a.md")], gone={"a.md"})
    assert not await acts.act(batch, KEY, Verdict("retire", "deleted"))
    assert failures == ["retire"]


@pytest.mark.asyncio
async def test_privacy_phase_one_stamps_every_unmarked_edge_and_tombstones_without_audit(
    fake: _Store,
) -> None:
    edges = [
        _edge("a.md"),
        _edge("old.md", M1, state="retired", cause="deleted"),
        _edge("x.md", state="kept", kept_by="pinned"),
        _edge("e.md", cause="erasure"),
    ]
    batch = _batch(_head(), edges, gone={"a.md", "old.md"})
    done = await acts.retire_for_privacy(batch, [(KEY, Verdict("delete", "retention"))])
    assert done == {KEY}
    writes = fake.named("set_edge_state")
    assert sorted(writes) == [
        (["a.md"], {"state": "live", "cause": "retention", "kept_by": "", "pass_id": "p1"}),
        (["old.md"], {"state": "retired", "cause": "retention", "kept_by": "", "pass_id": "p1"}),
    ]
    assert fake.named("tombstone")[0]["trace"] == "decision_cascade:privacy:retention"
    assert fake.named("tombstone")[0]["refuse_value"] is False
    assert batch.subjects == [] and batch.counts == Counter(privacy_retired=1)


@pytest.mark.asyncio
async def test_a_key_waiting_on_its_purge_is_done_again_without_counting_a_phase_one(
    fake: _Store,
) -> None:
    """Every edge already carries the privacy cause and the head is tombstoned: the key is
    ready for its purge, and nothing was written, so `privacy_retired` stays 0. Fails when
    each pass that waits on the mutations counts the key again."""
    head = _head(tombstoned_at=T0, source_trace="decision_cascade:privacy:retention")
    batch = _batch(head, [_edge("a.md", cause="retention")], gone={"a.md"})
    done = await acts.retire_for_privacy(batch, [(KEY, Verdict("delete", "retention"))])
    assert done == {KEY}
    assert fake.calls == [] and batch.counts == Counter()


@pytest.mark.asyncio
async def test_a_privacy_mark_that_lands_short_leaves_the_key_uncounted(fake: _Store) -> None:
    fake.short = True
    batch = _batch(_head(), [_edge("a.md")], gone={"a.md"})
    assert await acts.retire_for_privacy(batch, [(KEY, Verdict("delete", "retention"))]) == set()
    assert fake.named("tombstone") == [] and batch.counts == Counter()


def test_the_purge_is_due_by_the_record_s_deadline_else_the_tombstone_s() -> None:
    batch = _batch(_head(), [_edge("a.md")], gone={"a.md"}, causes={"a.md": ("retention", T0)})
    assert acts.due_by(batch, [KEY], NOW) == T0 + PURGE_DUE_BY
    marked = _head(
        tombstoned_at=T0 - timedelta(hours=2), source_trace=acts.cascade_privacy_trace("erasure")
    )
    batch = _batch(marked, [_edge("a.md", cause="erasure")], gone=set())
    assert acts.due_by(batch, [KEY], NOW) == T0 - timedelta(hours=2) + PURGE_DUE_BY
    batch = _batch(_head(), [_edge("a.md", cause="erasure")], gone=set())
    assert acts.due_by(batch, [KEY], NOW) == NOW + PURGE_DUE_BY


@pytest.mark.asyncio
async def test_phase_two_purges_by_cause_in_the_window_and_leaves_the_unconfirmed(
    fake: _Store,
) -> None:
    batch = _batch(_head(), [_edge("a.md")], gone={"a.md"}, causes={"a.md": ("retention", T0)})
    assert await acts.act_deletes(batch, [(KEY, Verdict("delete", "retention"))], NOW) == []
    ((keys, kw),) = fake.named("purge_decisions")
    assert keys == [(NS, EXTRACTOR_AGENT, "-", "-", KEY)]
    assert kw == {
        "cause": "retention",
        "pass_id": "p1",
        "vectors": "window",
        "due_by": T0 + PURGE_DUE_BY,
    }
    assert batch.counts == Counter(deleted=1)
    assert batch.subjects[0]["reason"] == "source_removed:retention"

    fake.confirmed = 0
    fake.stored[(NS, EXTRACTOR_AGENT, "-", "-", KEY)] = [_edge("a.md", cause="retention")]
    batch = _batch(_head(), [_edge("a.md")], gone={"a.md"}, causes={"a.md": ("retention", T0)})
    assert await acts.act_deletes(batch, [(KEY, Verdict("delete", "retention"))], NOW) == [KEY]
    assert batch.counts == Counter() and batch.subjects == []


def _frozen_head(**over: Any) -> SimpleNamespace:
    """A served head with the fields the frozen rule reads; pinned unless `over` says."""
    base: dict[str, Any] = dict(
        pinned=True,
        verified_by="",
        verified_sha256="",
        content_sha256="sha",
        value="Decided.",
        tags=["decision"],
    )
    base.update(over)
    return _head(**base)


async def _keep_by_rule(batch: acts.Batch) -> Verdict:
    """The verdict `decide` gives the batch's key (the extractor wrote its text), run."""
    verdict = acts.verdict_of(batch, KEY, {KEY: "worker:knowledge-source-sync"}, set(), NOW)
    assert verdict is not None and verdict.action == "keep", verdict
    assert await acts.act(batch, KEY, verdict)
    return verdict


@pytest.mark.asyncio
async def test_a_keep_under_an_earlier_mark_alone_writes_only_the_earlier_edge(
    fake: _Store,
) -> None:
    """A pinned m2 whose own document is live, kept (R8) because its earlier document
    was removed for privacy. Fails when the own edge is written `kept` under that cause
    with its quotes emptied: it would read "source gone" with its document live, and the
    kept arm would select the key every pass."""
    edges = [_edge("b.md", judged_version=2), _edge("a.md", M1, state="retired", cause="deleted")]
    batch = _batch(_frozen_head(), edges, gone={"a.md"}, causes={"a.md": ("retention", T0)})
    verdict = await _keep_by_rule(batch)
    assert (verdict.cause, verdict.kept_by) == ("retention", "pinned")
    assert fake.named("set_edge_state") == [
        (
            ["a.md"],
            {
                "state": "kept",
                "cause": "retention",
                "kept_by": "pinned",
                "pass_id": "p1",
                "judged_version": 9,
                "scrub_text": True,
            },
        )
    ]
    (subject,) = batch.subjects
    assert subject["action"] == "kept" and subject["address_sha256"] == acts.address_sha256("a.md")
    # As stored after the keep, the key decides to the same keep and writes nothing.
    fake.calls.clear()
    kept = replace(edges[1], state="kept", cause="retention", kept_by="pinned", judged_version=9)
    batch = _batch(
        _frozen_head(), [edges[0], kept], gone={"a.md"}, causes={"a.md": ("retention", T0)}
    )
    await _keep_by_rule(batch)
    assert fake.calls == [] and batch.subjects == []


@pytest.mark.asyncio
async def test_a_keep_releases_an_own_edge_whose_document_is_back(fake: _Store) -> None:
    """The own edge was kept while its document was gone; the document is back while an
    earlier mark still keeps the row (R8, not R11). Fails when the own edge stays `kept`
    at a live document, which the kept arm selects every pass."""
    edges = [
        _edge("b.md", state="kept", cause="deleted", kept_by="pinned"),
        _edge("a.md", M1, state="kept", cause="retention", kept_by="pinned", judged_version=9),
    ]
    batch = _batch(_frozen_head(), edges, gone={"a.md"}, causes={"a.md": ("retention", T0)})
    await _keep_by_rule(batch)
    assert fake.named("set_edge_state") == [
        (["b.md"], {"state": "live", "pass_id": "p1", "judged_version": 9})
    ]
    assert batch.subjects == []


@pytest.mark.asyncio
async def test_a_keep_by_a_restore_stamps_an_earlier_edge_removed_for_privacy(
    fake: _Store,
) -> None:
    """R8 whose frozen reason is a person's restore (an own `kept` edge, `restored`),
    every own document gone, and an earlier document removed for privacy. Fails when the
    earlier edge keeps its quotes of the removed document, which the privacy arm then
    selects every pass."""
    edges = [
        _edge("b.md", state="kept", cause="deleted", kept_by="restored", judged_version=9),
        _edge("a.md", M1, state="retired", cause="deleted"),
    ]
    batch = _batch(
        _frozen_head(pinned=False), edges, gone={"a.md", "b.md"}, causes={"a.md": ("retention", T0)}
    )
    verdict = await _keep_by_rule(batch)
    assert verdict.kept_by == "restored"
    # Both under the earlier document's privacy cause, so one write, quotes emptied.
    assert fake.named("set_edge_state") == [
        (
            ["b.md", "a.md"],
            {
                "state": "kept",
                "cause": "retention",
                "kept_by": "restored",
                "pass_id": "p1",
                "judged_version": 9,
                "scrub_text": True,
            },
        )
    ]
    assert batch.subjects[0]["action"] == "restored"


@pytest.mark.asyncio
async def test_a_restored_row_whose_document_is_back_under_an_earlier_mark_is_purged(
    fake: _Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The keep above, once the own document is restored: a person's restore froze the
    row only while that document was gone, so the earlier document's privacy removal
    purges it now (R9). Fails when the keep turns the own edge `live` and leaves the row
    served with the mark and no freeze, which no arm selects again until the row moves."""

    async def mutations_behind() -> bool:
        return False

    monkeypatch.setattr(dc.decision_purge, "mutations_behind", mutations_behind)
    edges = [
        _edge("b.md", state="kept", cause="retention", kept_by="restored", judged_version=9),
        _edge("a.md", M1, state="kept", cause="retention", kept_by="restored", judged_version=9),
    ]
    causes = {"a.md": ("retention", T0)}
    batch = _batch(_frozen_head(pinned=False), edges, gone={"a.md"}, causes=causes)
    row = dc.Candidate(memory_key=KEY, memory_id=M2, edges=(), fresh=False)
    res = dc.SweepResult()
    await dc._decide_batch(batch, [row], {KEY: "worker:knowledge-source-sync"}, set(), res)
    assert fake.named("tombstone")[0]["trace"] == "decision_cascade:privacy:retention"
    assert fake.named("set_edge_state") == []  # both edges carry the cause already
    ((keys, kw),) = fake.named("purge_decisions")
    assert keys == [(NS, EXTRACTOR_AGENT, "-", "-", KEY)] and kw["due_by"] == T0 + PURGE_DUE_BY
    assert [s["action"] for s in batch.subjects] == ["deleted"]
    assert res.left == 0


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "answer",
    [None, MemoryRestoreOutput(restored=False, memory_id=M2, version=9, redacted=True)],
    ids=["refused", "redacted"],
)
async def test_a_revive_whose_text_was_refused_since_leaves_the_row(
    fake: _Store, monkeypatch: pytest.MonkeyPatch, answer: MemoryRestoreOutput | None
) -> None:
    """A person blacklisted, deleted or redacted the decision's text after the cascade
    retired it: memory.restore refuses it, or answers that there is nothing to bring
    back. Fails when the answer leaves the key (behind every pass for 14 days), is noted
    as a failure, or the edges go `live` over a tombstone."""
    failures: list[str] = []
    monkeypatch.setattr(acts.pass_context, "note_failure", lambda e, what: failures.append(what))

    async def restore_row(org: str, ns: str, key: str) -> MemoryRestoreOutput | None:
        return answer

    monkeypatch.setattr(acts.decision_lineage, "restore_row", restore_row)
    head = _head(tombstoned_at=T0, source_trace="decision_cascade:deleted")
    batch = _batch(head, [_edge("a.md", state="retired", cause="deleted")], gone=set())
    assert await acts.act(batch, KEY, Verdict("revive", "deleted"))
    assert fake.named("set_edge_state") == [] and failures == []
    assert batch.counts == Counter() and batch.subjects == []


def test_only_a_key_r3_may_revive_is_checked_for_another_writer() -> None:
    """The other-writer read runs for the keys R3 may revive: a cascade tombstone, every
    own document live, an own edge retired within 14 days."""
    gone = {"tombstoned_at": T0, "source_trace": "decision_cascade:deleted"}
    heads = {
        "revive": _head(memory_key="revive", **gone),
        "old": _head(memory_key="old", **gone),
        "person": _head(memory_key="person", tombstoned_at=T0, source_trace=""),
        "served": _head(memory_key="served"),
        "doc_gone": _head(memory_key="doc_gone", **gone),
    }
    recent = dc.utc_now() - timedelta(days=2)
    edges = {
        "revive": [_edge("a.md", state="retired", changed_at=recent)],
        "old": [_edge("a.md", state="retired", changed_at=recent - timedelta(days=20))],
        "person": [_edge("a.md", state="retired", changed_at=recent)],
        "served": [_edge("a.md", state="retired", changed_at=recent)],
        "doc_gone": [_edge("g.md", state="retired", changed_at=recent)],
    }
    batch = acts.Batch(
        org="acme",
        namespace=NS,
        pass_id="p1",
        heads=heads,
        edges=edges,
        live=lambda ref: ref[1] != "g.md",
        causes={},
        counts=Counter(),
    )
    assert dc._revive_candidates(batch) == ["revive"]


@pytest.mark.asyncio
async def test_a_privacy_delete_tombstones_at_once_and_purges_once_the_mutations_drain(
    fake: _Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Pass 1, the mutation tables behind: phase 1 stamps the live edge and tombstones the
    row with the privacy trace, no purge and no audit row, the key left with the purge's
    wait. Pass 2, drained: R2p purges it and audits `deleted`."""
    behind = [True]

    async def mutations_behind() -> bool:
        return behind[0]

    monkeypatch.setattr(dc.decision_purge, "mutations_behind", mutations_behind)
    row = dc.Candidate(memory_key=KEY, memory_id=M2, edges=(), fresh=True)
    authors = {KEY: "worker:knowledge-source-sync"}
    causes = {"a.md": ("retention", T0)}
    batch = _batch(_frozen_head(pinned=False), [_edge("a.md")], gone={"a.md"}, causes=causes)
    res = dc.SweepResult()
    await dc._decide_batch(batch, [row], authors, set(), res)
    assert fake.named("tombstone")[0]["trace"] == "decision_cascade:privacy:retention"
    assert fake.named("set_edge_state")[0][1]["cause"] == "retention"
    assert fake.named("purge_decisions") == [] and batch.subjects == []
    assert batch.counts == Counter(privacy_retired=1, purge_deferred=1)
    assert res.left == 1 and res.purge_waiting_since is not None and not res.cut

    fake.calls.clear()
    behind[0] = False
    head = _frozen_head(
        pinned=False, tombstoned_at=T0, source_trace="decision_cascade:privacy:retention"
    )
    marked = _edge("a.md", cause="retention")
    batch = _batch(head, [marked], gone={"a.md"}, causes=causes)
    res = dc.SweepResult()
    await dc._decide_batch(batch, [row], authors, set(), res)
    assert fake.named("tombstone") == [] and fake.named("set_edge_state") == []
    ((keys, kw),) = fake.named("purge_decisions")
    assert keys == [(NS, EXTRACTOR_AGENT, "-", "-", KEY)] and kw["due_by"] == T0 + PURGE_DUE_BY
    assert [s["action"] for s in batch.subjects] == ["deleted"]
    assert res.left == 0 and res.purge_waiting_since is None


def _verdict_as_stored(head: Any, edge: LineageEdge) -> Verdict | None:
    """The next pass's verdict once an erasure scrub stamped `edge` above the read."""
    scrubbed = replace(edge, cause="erasure", quotes=(), section="", version=edge.version + 1)
    return acts.verdict_of(_batch(head, [scrubbed], gone={"a.md"}), KEY, {}, set(), NOW)


@pytest.mark.asyncio
async def test_a_stale_retire_after_a_scrub_leaves_the_key_for_the_purge(fake: _Store) -> None:
    """A scrub stamped the edge between the read and the retire: the edge write lands on
    none (the store's version rule, tests/unit/test_decision_sources_sql.py). Fails when
    the retire counts or audits the key, or the next pass does not purge it (R2p)."""
    edge = _edge("a.md", version=1)
    batch = _batch(_head(), [edge], gone={"a.md"}, causes={"a.md": ("deleted", T0)})
    fake.short = True  # answers 0 of 1
    assert not await acts.act(batch, KEY, Verdict("retire", "deleted"))
    assert fake.named("tombstone") and batch.counts == Counter() and batch.subjects == []
    head = _head(tombstoned_at=T0, source_trace="decision_cascade:deleted")
    assert _verdict_as_stored(head, edge) == Verdict("delete", "erasure")


@pytest.mark.asyncio
async def test_a_stale_drop_after_a_scrub_names_the_edge_as_read(
    fake: _Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    """R4 on an edge read at v1 that a scrub stamped at v2: the drop passes the copy as
    read, so the store deletes versions up to v1 only and the stamp stays. Fails when the
    drop names a later version, or the next pass does not purge the key (R2p)."""
    dropped: list[LineageEdge] = []

    async def drop_edges(org: str, edges: Any, **kw: Any) -> None:
        dropped.extend(edges)

    monkeypatch.setattr(acts.store, "drop_edges", drop_edges)
    edge = _edge("a.md", version=1)
    head = _head(tombstoned_at=T0, source_trace="")
    batch = _batch(head, [edge], gone=set())
    assert await acts.act(batch, KEY, Verdict("drop", ""))
    assert dropped == [edge]
    assert _verdict_as_stored(head, edge) == Verdict("delete", "erasure")
