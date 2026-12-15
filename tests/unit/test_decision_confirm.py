"""The decision half of a confirm: a document's decision parts close once their reader
names the version each decision is at now, and the confirmed edges move on to it.

A defect these fail on: a 403 that names the decision the caller cannot read; a `mark_id`
that closes a part whose decision the caller cannot read; a confirm over an older version
that closes a part; a grant that could not be read answered with a 403 or a close; a
confirmed edge that keeps the version it was linked at, so the next pass raises it again;
an edge stamped with a user its decision's owner is not."""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import Any

import pytest

from server.core.errors import (
    AuthInsufficientError,
    BackendUnavailableError,
    PreconditionFailedError,
    ValidationError,
)
from server.knowledge.api.models_anchors import SeenDecision
from server.knowledge.app import decision_confirm
from server.knowledge.app.marks_confirm import ConfirmEntry
from server.knowledge.domain import document_links as rules
from server.knowledge.domain import marks
from server.knowledge.domain.marks import Close, Mark, PartChange
from server.knowledge.domain.sections import DOCUMENT_KEY
from server.knowledge.store import document_links
from server.knowledge.store.document_links import LinkRow
from server.knowledge.store.documents import DocumentRow
from server.memory.app.decision_targets import KeyState, ReaderView

ORG, NS, URI = "acme", "docs", "kb/retries.md"
DNS = "team-arch"
D, E = "decision:" + "a" * 16, "decision:" + "b" * 16
AT = datetime(2026, 12, 1, 9, 0)
NOW = datetime(2026, 12, 2, 10, 30)
CONFIRMER = "human:ada"
CLOSE = Close(how="confirmed", by=CONFIRMER, by_kind="person", channel="http", at=NOW)


def _doc() -> DocumentRow:
    return DocumentRow(
        org=ORG,
        namespace=NS,
        source_uri=URI,
        doc_id="d1",
        content="# Retries\n",
        version=3,
        ingested_at=AT,
    )


def _part(key: str, revision_now: int = 4) -> PartChange:
    return PartChange(
        key=f"{DNS}/{key}",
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
        revision_now=revision_now,
        changed_at=marks.iso(AT),
    )


def _mark(*parts: PartChange) -> Mark:
    out = marks.raise_parts(
        None,
        list(parts) or [_part(D)],
        namespace=NS,
        source_uri=URI,
        cause="decision",
        section_key=DOCUMENT_KEY,
        section_path=(),
        section_sha256="",
        at=AT,
        mark_id="m1",
    )
    assert out is not None
    return out


def _edge(key: str) -> LinkRow:
    return document_links.link_row(
        org=ORG,
        namespace=NS,
        source_uri=URI,
        kind="rests_on",
        edge_id=f"00000000-0000-0000-0000-00000000000{1 if key == D else 2}",
        declared_by="frontmatter",
        target_namespace=DNS,
        target_uri=key,
        target_key=rules.target_key(ORG, DNS, key),
        target_user_id="-",
        target_revision=3,
        target_sha256="0" * 64,
        state="revised",
        target_revision_now=4,
    )


def _state(key: str, ordinal: int = 4, **over: Any) -> KeyState:
    fields: dict[str, Any] = {
        "key": key,
        "exists": True,
        "live": True,
        "stage": "decided",
        "ordinal": ordinal,
        "claims": "c" * 32,
        "outcome": "o" * 32,
        "success": None,
        "team_live": True,
        "last_user_id": "u1",
        "departure": None,
        "changed_at": AT,
        "successor_key": "",
        "lagging": False,
        "fingerprint": "f" * 16,
    }
    return KeyState(**(fields | over))


class _World:
    def __init__(self) -> None:
        self.unreadable: set[str] = set()
        self.grants: dict[str, bool | None] = {DNS: True}
        self.states = {D: _state(D), E: _state(E)}
        self.view_error: Exception | None = None
        self.edges = [_edge(D), _edge(E)]
        self.edge_reads = 0

    def install(self, monkeypatch: pytest.MonkeyPatch) -> None:
        async def reach(org: str, ns: str, role: Any = None) -> bool | None:
            return self.grants.get(ns, False)

        async def reader_view(org: str, refs: Any, **_k: Any) -> dict[Any, ReaderView]:
            if self.view_error is not None:
                raise self.view_error
            return {r: ReaderView(readable=r[1] not in self.unreadable) for r in refs}

        async def key_states(org: str, ns: str, keys: Any, **_k: Any) -> dict[str, KeyState]:
            return {k: self.states[k] for k in keys if k in self.states}

        async def of_documents(org: str, docs: Any, **_k: Any) -> list[LinkRow]:
            self.edge_reads += 1
            return list(self.edges)

        monkeypatch.setattr(decision_confirm, "row_reach", reach)
        monkeypatch.setattr(decision_confirm.decision_targets, "reader_view", reader_view)
        monkeypatch.setattr(decision_confirm.decision_targets, "key_states", key_states)
        monkeypatch.setattr(document_links, "of_documents", of_documents)


@pytest.fixture
def world(monkeypatch: pytest.MonkeyPatch) -> _World:
    w = _World()
    w.install(monkeypatch)
    return w


def _seen(index: int, key: str, version: int = 4, *, section: str = "") -> ConfirmEntry:
    seen = SeenDecision(namespace=DNS, key=key, version=version)
    return ConfirmEntry(index, section, "", seen_decision=seen)


def _by_mark(index: int, mark_id: str = "m1") -> ConfirmEntry:
    return ConfirmEntry(index, "", "", mark_id=mark_id)


async def _confirm(mark: Mark | None, *entries: ConfirmEntry) -> decision_confirm.DecisionConfirm:
    return await decision_confirm.plan(_doc(), entries, mark, close=CLOSE)


def _open_keys(m: Mark) -> set[str]:
    return {p["key"] for p in marks.open_parts(m)}


async def test_confirm_closes_the_part_and_moves_the_edge_to_the_version_now(
    world: _World,
) -> None:
    out = await _confirm(_mark(_part(D)), _seen(0, D))
    assert [(r.result, r.mark_id) for r in out.results] == [("cleared", "m1")]
    assert out.change is not None
    before, after = out.change
    assert not after.open
    assert {p["how"] for p in after.parts} == {"confirmed"}
    (edge,) = out.edges
    assert edge["target_uri"] == D
    assert (edge["target_revision"], edge["target_revision_now"]) == (4, 4)
    assert edge["target_sha256"] == "c" * 32 + "o" * 32
    assert (edge["state"], edge["actor"]) == ("live", CONFIRMER)
    assert edge["checked_at"] == NOW - timedelta(seconds=rules.READ_SLACK_S)
    assert edge["version"] > world.edges[0]["version"]


async def test_unreadable_decision_answers_403_without_its_key(world: _World) -> None:
    world.unreadable = {D}
    with pytest.raises(AuthInsufficientError) as e:
        await _confirm(_mark(_part(D)), _seen(0, D))
    assert e.value.extra["reason"] == "cannot_read_change"
    assert "decision:" not in str(e.value)
    assert "decision:" not in repr(e.value.extra)
    assert world.edge_reads == 0


async def test_a_seen_decision_the_caller_cannot_read_is_refused_without_a_mark(
    world: _World,
) -> None:
    """Fails when a document without an open part answers not_open for a decision the
    caller cannot read, which tells them it does not rest on it."""
    world.unreadable = {D}
    with pytest.raises(AuthInsufficientError):
        await _confirm(None, _seen(0, D))


async def test_reader_of_d_not_e_closes_d_and_e_stays_open(world: _World) -> None:
    world.unreadable = {E}
    out = await _confirm(_mark(_part(D), _part(E)), _by_mark(0))
    assert [r.result for r in out.results] == ["cleared"]
    assert out.change is not None
    _, after = out.change
    assert after.open
    assert _open_keys(after) == {f"{DNS}/{E}"}
    assert [e["target_uri"] for e in out.edges] == [D]


async def test_a_mark_id_whose_every_part_is_unreadable_answers_403(world: _World) -> None:
    world.unreadable = {D, E}
    with pytest.raises(AuthInsufficientError):
        await _confirm(_mark(_part(D), _part(E)), _by_mark(0))


async def test_changed_since_answers_409_decision_changed(world: _World) -> None:
    world.states[D] = _state(D, ordinal=5)
    for entry in (_seen(0, D, 4), _by_mark(0)):
        with pytest.raises(PreconditionFailedError) as e:
            await _confirm(_mark(_part(D, revision_now=4)), entry)
        assert e.value.extra["reason"] == "decision_changed"
        assert (e.value.extra["namespace"], e.value.extra["key"]) == (DNS, D)
        assert e.value.extra["version_now"] == 5
        assert "it is at version 5" in str(e.value)


async def test_unverifiable_grant_answers_503(world: _World) -> None:
    world.view_error = BackendUnavailableError("the decisions could not be read")
    with pytest.raises(BackendUnavailableError):
        await _confirm(_mark(_part(D)), _seen(0, D))
    world.view_error = None
    world.grants[DNS] = None
    with pytest.raises(BackendUnavailableError):
        await _confirm(_mark(_part(D)), _seen(0, D))


async def test_confirm_stamps_the_edge_user(world: _World) -> None:
    out = await _confirm(_mark(_part(D)), _seen(0, D))
    assert [e["target_user_id"] for e in out.edges] == ["-"]
    world.states[D] = _state(D, live=False, team_live=False, departure="superseded")
    out = await _confirm(_mark(_part(D)), _seen(0, D))
    assert [(e["target_user_id"], e["state"]) for e in out.edges] == [("u1", "deleted")]


async def test_an_entry_without_an_open_part_is_not_open(world: _World) -> None:
    out = await _confirm(_mark(_part(D)), _seen(0, E), _by_mark(1, "m-other"))
    assert [(r.index, r.result) for r in out.results] == [(0, "not_open"), (1, "not_open")]
    assert (out.change, out.edges) == (None, [])


async def test_a_decision_entry_with_a_section_is_refused(world: _World) -> None:
    with pytest.raises(ValidationError) as e:
        await _confirm(_mark(_part(D)), _seen(0, D, section="Retries"))
    assert (e.value.extra["reason"], e.value.extra["index"]) == ("section_not_document", 0)
