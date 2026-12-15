"""Confirm (FR-12c): a section's mark closes `confirmed` with the note, its moved or
changed anchors are anchored again where the code is now and its missing ones are muted,
in one wave; any refusal or conflict writes nothing. The stores and the grant read are
in-memory fakes.

A defect these fail on: a confirm over a newer change of the code, another entry of
that call answered as cleared, an agent's confirm without a reason, an entry of two
forms of which one is dropped, a reader of the document confirming a change they cannot
read (or one told which repository it is in), a grant that could not be read taken as a
refusal or a grant, a missing anchor re-anchored instead of muted, or a channel the
transport contradicts."""

from __future__ import annotations

from datetime import datetime
from typing import Any

import pytest

from server.core.errors import AuthInsufficientError, BackendUnavailableError, ValidationError
from server.knowledge.api.models_anchors import SeenDecision, SeenSource
from server.knowledge.app import client_channel, decision_confirm, link_confirm, marks_confirm
from server.knowledge.app.mark_writes import WavePlan
from server.knowledge.app.marks_confirm import ConfirmEntry, ConfirmPlan
from server.knowledge.domain import marks, sections
from server.knowledge.domain.anchor_rows import AnchorRow, anchor_row
from server.knowledge.domain.marks import ClientChannel, Mark, PartChange
from server.knowledge.store.documents import DocumentRow
from server.observability import invocation

ORG, NS, URI = "acme", "docs", "doc://auth.md"
AT = datetime(2026, 12, 1, 9, 0)
NOW = datetime(2026, 12, 2, 10, 30)
TEXT = "# Guide\n\n## Auth\n\nCall verify.\n\n## Billing\n\nCall charge.\n"
SECTIONS = sections.keyed(URI, TEXT, [])
_, AUTH, BILLING = (s.key for s in SECTIONS)
ANCHORED = "3f9c0a1b2c4d" + "e" * 28
LATEST = "a1b2c3d4e5f6" + "f" * 28
OLDER = "0123456789ab" + "c" * 28
PERSON, AGENT = "human:ada", "process:ci-bot"
NOTE = "verify still checks the token first"
SEEN = SeenSource(source_uri="kb/refunds.md", revision=4)
SEEN_DECISION = SeenDecision(namespace="team-arch", key="decision:" + "a" * 16, version=4)


def _doc() -> DocumentRow:
    return DocumentRow(
        org=ORG,
        namespace=NS,
        source_uri=URI,
        doc_id="d1",
        content=TEXT,
        version=3,
        revision=3,
        ingested_at=AT,
        content_sha256="sha",
    )


def _change(
    key: str, state: str = "changed", *, cns: str = "widgets", repo: str = "r1"
) -> PartChange:
    return PartChange(
        key=key,
        kind="symbol",
        channel="inline",
        declared=f"src/{key}.py#{key}",
        state=state,  # type: ignore[arg-type]
        change_kind="body" if state == "changed" else "",
        commit=LATEST,
        author="Ada Lovelace",
        place={"path": f"src/{key}.py", "name": key, "start_line": 1, "end_line": 9},
        was=None,
        anchored_commit=ANCHORED,
        repo_id=repo,
        code_namespace=cns,
    )


def _mark(*changes: PartChange, key: str = AUTH, mark_id: str = "m1") -> Mark:
    out = marks.raise_parts(
        None,
        list(changes) or [_change("verify")],
        namespace=NS,
        source_uri=URI,
        cause="code",
        section_key=key,
        section_path=("Guide", "Auth"),
        section_sha256="h",
        at=AT,
        mark_id=mark_id,
    )
    assert out is not None
    return out


def _row(key: str, state: str, *, cns: str = "widgets", **over: Any) -> AnchorRow:
    fields: dict[str, Any] = {
        "org": ORG,
        "code_namespace": cns,
        "path": f"src/{key}.py",
        "qualified_name": key,
        "namespace": NS,
        "source_uri": URI,
        "anchor_key": key,
        "section_key": AUTH,
        "declared": f"src/{key}.py#{key}",
        "state": state,
        "anchored_commit": ANCHORED,
        "anchored_path": f"src/old_{key}.py",
        "anchored_name": key,
        "anchored_hash": "h-anchored",
        "body_hash": "h-anchored",
        "sig_hash": "s-anchored",
        "checked_commit": LATEST,
        "checked_hash": "h-now",
        "checked_sig_hash": "s-now",
        "checked_doc_blind_hash": "d-now",
        "checked_own_hash": "o-now",
        "baseline_commit": ANCHORED,
        "baseline_path": f"src/old_{key}.py",
        "baseline_name": key,
        "changed_since": LATEST,
        "change_kind": "body" if state == "changed" else "",
        "mark_id": "m1",
    }
    return anchor_row(None, version=1, **(fields | over))


class _World:
    def __init__(self) -> None:
        self.marks: list[Mark] = []
        self.rows: list[AnchorRow] = []
        self.reads: dict[str, bool | None] = {"widgets": True, "payments": True}
        self.asked: list[str] = []
        self.anchor_reads = 0
        self.waves: list[WavePlan] = []


@pytest.fixture
def world(monkeypatch: pytest.MonkeyPatch) -> _World:
    w = _World()

    async def records(org: str, ns: str, uris: Any, **_k: Any) -> dict[str, Any]:
        return {}  # no parse record: the text is keyed as a parse keys it

    async def open_of(org: str, docs: Any, **_k: Any) -> dict[tuple[str, str], list[Mark]]:
        return {(NS, URI): list(w.marks)} if w.marks else {}

    async def reach(org: str, ns: str, role: Any = None) -> bool | None:
        w.asked.append(ns)
        return w.reads.get(ns, False)

    async def anchors(org: str, ns: str, uris: Any, **_k: Any) -> dict[str, list[AnchorRow]]:
        w.anchor_reads += 1
        return {URI: list(w.rows)}

    async def wave(plan: WavePlan, **_k: Any) -> None:
        w.waves.append(plan)

    monkeypatch.setattr(marks_confirm.document_parses, "records", records)
    monkeypatch.setattr(marks_confirm.document_marks, "open_of_documents", open_of)
    monkeypatch.setattr(marks_confirm, "row_reach", reach)
    monkeypatch.setattr(marks_confirm.document_anchors, "for_documents", anchors)
    monkeypatch.setattr(marks_confirm, "write_wave", wave)
    return w


async def _confirm(
    *entries: tuple[str, str],
    actor: str = PERSON,
    note: str = NOTE,
    channel: ClientChannel = "http",
) -> ConfirmPlan:
    plan = await marks_confirm.plan_confirm(
        _doc(),
        [ConfirmEntry(i, s, c) for i, (s, c) in enumerate(entries)],
        note=note,
        actor=actor,
        channel=channel,
        at=NOW,
    )
    await marks_confirm.apply(plan)
    return plan


def _closed(w: _World) -> Mark:
    (wave,) = w.waves
    (t,) = wave.marks.transitions
    return t.after


async def test_an_older_seen_commit_is_a_conflict_and_nothing_is_written(world: _World) -> None:
    world.marks = [_mark()]
    world.rows = [_row("verify", "changed")]
    plan = await _confirm(("Auth", OLDER[:7]))
    (r,) = plan.results
    assert (r.result, r.mark_id, r.latest_commit, r.state) == ("conflict", "m1", LATEST, "changed")
    assert plan.conflict and world.waves == [] and not plan.marks and plan.anchors == []
    assert plan.moved_on == (
        f"Not confirmed: Auth changed again in {LATEST[:12]}. Read that change first."
    )
    assert [(m.mark_id, m.parts) for m in plan.still_open] == [("m1", ["src/verify.py#verify"])]


async def test_one_conflicting_entry_writes_none_of_the_others(world: _World) -> None:
    """The entry that would have cleared answers `skipped`, never `cleared`: nothing of
    the call was written, so its mark stays open."""
    world.marks = [_mark(), _mark(_change("charge"), key=BILLING, mark_id="m2")]
    plan = await _confirm(("Auth", LATEST), ("Billing", OLDER), ("Guide", LATEST))
    assert [(r.result, r.mark_id) for r in plan.results] == [
        ("skipped", "m1"),
        ("conflict", "m2"),
        ("not_open", ""),
    ]
    assert plan.conflict and world.waves == [] and plan.cleared == []
    assert [m.mark_id for m in plan.still_open] == ["m1", "m2"]


async def test_an_agent_without_a_note_is_refused(world: _World) -> None:
    world.marks = [_mark()]
    with pytest.raises(ValidationError) as e:
        await _confirm(("Auth", LATEST), actor=AGENT, note="  ")
    assert e.value.extra["reason"] == "note_required"
    assert (
        str(e.value) == "Not confirmed: say in note why the section still holds after the change."
    )
    assert world.waves == []
    person = await _confirm(("Auth", LATEST), note="")  # a person may confirm without one
    assert [r.result for r in person.results] == ["cleared"]


async def test_a_reader_of_the_document_who_cannot_read_the_repository_gets_cannot_read_change(
    world: _World,
) -> None:
    world.marks = [_mark()]
    world.reads = {"widgets": False}
    with pytest.raises(AuthInsufficientError) as e:
        await _confirm(("Auth", LATEST))
    assert e.value.extra["reason"] == "cannot_read_change"
    for secret in ("widgets", "r1", "src/verify", "verify", LATEST[:7]):
        assert secret not in str(e.value), secret
    assert world.waves == []


async def test_an_unknown_repository_answers_as_an_unreadable_one(world: _World) -> None:
    world.marks = [_mark(_change("verify", cns=""))]
    with pytest.raises(AuthInsufficientError) as e:
        await _confirm(("Auth", LATEST))
    assert e.value.extra["reason"] == "cannot_read_change" and world.asked == []


async def test_a_section_in_two_repositories_needs_both_to_confirm(world: _World) -> None:
    world.marks = [_mark(_change("verify"), _change("charge", cns="payments", repo="r2"))]
    world.reads = {"widgets": True, "payments": False}
    with pytest.raises(AuthInsufficientError):
        await _confirm(("Auth", LATEST))
    assert "payments" in world.asked and world.waves == []
    world.reads["payments"] = True
    assert [r.result for r in (await _confirm(("Auth", LATEST))).results] == ["cleared"]


async def test_an_unverifiable_grant_read_is_503(world: _World) -> None:
    world.marks = [_mark()]
    world.reads = {"widgets": None}
    with pytest.raises(BackendUnavailableError):
        await _confirm(("Auth", LATEST))
    assert world.waves == []


async def test_confirming_missing_mutes_and_confirming_moved_re_anchors(world: _World) -> None:
    world.marks = [_mark(_change("moved_fn", "moved"), _change("gone_fn", "missing"))]
    world.rows = [
        _row("moved_fn", "moved", path="src/new_place.py"),
        _row("gone_fn", "missing"),
        _row("unrelated", "changed", mark_id="m9"),  # another section's anchor stays
    ]
    plan = await _confirm(("Guide > Auth", LATEST[:7]))
    (r,) = plan.results
    assert (r.result, r.mark_id, r.state) == ("cleared", "m1", "missing")
    (wave,) = world.waves
    assert wave.anchors == plan.anchors and wave.touched == {(ORG, "widgets")}
    by_key = {a["anchor_key"]: a for a in plan.anchors}
    assert set(by_key) == {"moved_fn", "gone_fn"}
    moved = by_key["moved_fn"]
    assert (moved["path"], moved["anchored_path"], moved["anchored_commit"]) == (
        "src/new_place.py",
        "src/new_place.py",
        LATEST,
    )
    assert (moved["anchored_hash"], moved["body_hash"], moved["sig_hash"]) == (
        "h-now",
        "h-now",
        "s-now",
    )
    assert (moved["state"], moved["mark_id"], moved["baseline_commit"], moved["changed_since"]) == (
        "fresh",
        "",
        "",
        "",
    )
    assert moved["version"] > 1 and moved["muted_at"] is None
    gone = by_key["gone_fn"]
    assert (gone["state"], gone["muted_at"], gone["muted_by"], gone["mark_id"]) == (
        "missing",
        NOW,
        PERSON,
        "",
    )
    closed = _closed(world)
    assert not closed.open and closed.closed_how == "confirmed" and closed.closed_by == PERSON
    assert {
        (p["how"], p["by"], p["by_kind"], p["by_channel"], p["note"]) for p in closed.parts
    } == {("confirmed", PERSON, "person", "http", NOTE)}
    assert [(m.mark_id, m.section, sorted(m.parts)) for m in plan.cleared] == [
        ("m1", "Auth", ["src/gone_fn.py#gone_fn", "src/moved_fn.py#moved_fn"])
    ]
    assert plan.still_open == []


async def test_an_entry_without_an_open_mark_is_not_open(world: _World) -> None:
    world.marks = [_mark()]
    plan = await _confirm(("Billing", LATEST))
    assert [(r.result, r.mark_id) for r in plan.results] == [("not_open", "")]
    assert not plan.conflict and world.waves == [] and plan.cleared == []
    assert world.anchor_reads == 0  # no mark closes, so no anchor is settled
    assert [m.mark_id for m in plan.still_open] == ["m1"]


async def test_an_address_no_single_section_has_is_refused_with_its_index(world: _World) -> None:
    with pytest.raises(ValidationError) as e:
        await _confirm(("Auth", LATEST), ("Setup", LATEST))
    assert (e.value.extra["reason"], e.value.extra["index"]) == ("section_unknown", 1)
    assert 'confirm[1]: no single section of doc://auth.md is addressed as "Setup"' in str(e.value)


@pytest.mark.parametrize(
    "entry",
    [
        ConfirmEntry(1, "", LATEST, SEEN),
        ConfirmEntry(1, "", "", SEEN, "m1"),
        ConfirmEntry(1, "", LATEST, mark_id="m1"),
    ],
)
async def test_an_entry_naming_two_forms_is_refused_with_its_index(
    world: _World, entry: ConfirmEntry
) -> None:
    """Fails when one form of the entry is applied and the other dropped unsaid."""
    world.marks = [_mark()]
    with pytest.raises(ValidationError) as e:
        await marks_confirm.plan_confirm(
            _doc(),
            [ConfirmEntry(0, "Auth", LATEST), entry],
            note=NOTE,
            actor=PERSON,
            channel="http",
            at=NOW,
        )
    assert (e.value.extra["reason"], e.value.extra["index"]) == ("forms_combined", 1)
    assert str(e.value).startswith(
        "confirm[1]: send one of seen_commit, seen_source, seen_decision and mark_id"
    )


@pytest.mark.parametrize(
    "entry",
    [
        ConfirmEntry(0, "", LATEST, seen_decision=SEEN_DECISION),
        ConfirmEntry(0, "", "", SEEN, seen_decision=SEEN_DECISION),
        ConfirmEntry(0, "", "", mark_id="m1", seen_decision=SEEN_DECISION),
    ],
)
async def test_seen_decision_with_another_form_is_forms_combined(
    world: _World, entry: ConfirmEntry
) -> None:
    """Fails when a decision entry's other form is applied and the decision dropped."""
    with pytest.raises(ValidationError) as e:
        await marks_confirm.plan_confirm(
            _doc(), [entry], note=NOTE, actor=PERSON, channel="http", at=NOW
        )
    assert e.value.extra["reason"] == "forms_combined"


def _held(cause: str, mark_id: str) -> Mark:
    out = marks.raise_parts(
        None,
        [_change(mark_id)],
        namespace=NS,
        source_uri=URI,
        cause=cause,  # type: ignore[arg-type]
        section_key=AUTH if cause == "code" else sections.DOCUMENT_KEY,
        section_path=("Guide", "Auth") if cause == "code" else (),
        section_sha256="h",
        at=AT,
        mark_id=mark_id,
    )
    assert out is not None
    return out


async def test_entries_route_by_form_and_by_the_held_marks_cause(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a decision entry, or a mark_id naming the decision mark, is handled as a
    source entry (or the reverse): the wrong half answers it not_open."""
    world.marks = [_held("code", "mc"), _held("source", "ms"), _held("decision", "md")]
    got: dict[str, list[int]] = {}

    async def sources(doc: Any, entries: Any, mark: Mark | None, **_k: Any) -> Any:
        got["source"] = [e.index for e in entries]
        assert mark is not None and mark.mark_id == "ms"
        return link_confirm.SourceConfirm([], {})

    async def decisions(doc: Any, entries: Any, mark: Mark | None, **_k: Any) -> Any:
        got["decision"] = [e.index for e in entries]
        assert mark is not None and mark.mark_id == "md"
        return decision_confirm.DecisionConfirm([], None, [])

    monkeypatch.setattr(link_confirm, "confirm_sources", sources)
    monkeypatch.setattr(decision_confirm, "plan", decisions)
    plan = await marks_confirm.plan_confirm(
        _doc(),
        [
            ConfirmEntry(0, "Auth", LATEST),
            ConfirmEntry(1, "", "", SEEN),
            ConfirmEntry(2, "", "", seen_decision=SEEN_DECISION),
            ConfirmEntry(3, "", "", mark_id="ms"),
            ConfirmEntry(4, "", "", mark_id="md"),
            ConfirmEntry(5, "", "", mark_id="unknown"),
        ],
        note=NOTE,
        actor=PERSON,
        channel="http",
        at=NOW,
    )
    assert got == {"source": [1, 3, 5], "decision": [2, 4]}
    assert [(r.index, r.mark_id) for r in plan.results] == [(0, "mc")]


@pytest.mark.parametrize("seen", ["", "abc12", "zzzzzzz", "a" * 41])
async def test_a_seen_commit_that_is_no_commit_is_refused(world: _World, seen: str) -> None:
    world.marks = [_mark()]
    with pytest.raises(ValidationError) as e:
        await _confirm(("Auth", seen))
    assert (e.value.extra["reason"], e.value.extra["index"]) == ("seen_commit_required", 0)
    assert world.waves == []


async def test_the_channel_is_mcp_over_mcp_whatever_was_sent(world: _World) -> None:
    world.marks = [_mark()]
    with invocation.mcp_call({}, {}, "knowledge.update_metadata"):
        channel = client_channel.resolve("dashboard", actor=AGENT)
    await _confirm(("Auth", LATEST), actor=AGENT, channel=channel)
    assert {(p["by_kind"], p["by_channel"]) for p in _closed(world).parts} == {("agent", "mcp")}
    assert _closed(world).closed_channel == "mcp"


async def test_cli_unattended_is_recorded(world: _World) -> None:
    world.marks = [_mark()]
    with invocation.http_call({}, "knowledge.update_metadata"):
        channel = client_channel.resolve("cli_unattended", actor=PERSON)
    await _confirm(("Auth", LATEST), channel=channel)
    assert {p["by_channel"] for p in _closed(world).parts} == {"cli_unattended"}
