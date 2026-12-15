"""A decision's review records on a read (`server.memory.app.decision_trust`): the
confirmation folded from them on every read, and with `include_reviews` the records
themselves, a correction's texts as memory.history serves those versions and a reason or
note only for the namespace's writers."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any

import pytest

from server.memory.api.models_trust import ReviewEntry
from server.memory.app import decision_trust
from server.memory.app.decision_trust import review_versions, trust_fields
from server.memory.domain.review_state import ReviewRecord
from server.memory.store import decision_reviews
from server.observability import degradations
from tests.unit.test_decision_trust import _HEAD_COLUMNS, ORG
from tests.unit.test_decision_trust import reads as reads  # the fixture

SHA = _HEAD_COLUMNS["content_sha256"]
BEFORE = "b" * 64
AT = datetime(2026, 3, 2, 12, tzinfo=UTC)


def _decision(**over: Any) -> dict[str, Any]:
    """A recorded decision as a page serves it, with the head columns the fold reads."""
    row: dict[str, Any] = {
        "memory_id": str(uuid.uuid4()),
        "namespace": "team",
        "agent": "claude",
        "user_id": "-",
        "session_id": "-",
        "memory_key": "beta-date",
        "memory_type": "decision",
        "source_resource_id": None,
        **_HEAD_COLUMNS,
    }
    row.update(over)
    return row


def _record(mid: str, action: str, **over: Any) -> ReviewRecord:
    base: dict[str, Any] = dict(
        review_id=str(uuid.uuid4()),
        memory_id=mid,
        action=action,
        via="decision.review",
        actor="human:ana@acme.com",
        at=AT,
        participant=True,
        sha256_before="",
        sha256_after=SHA,
        fields=(),
        reason="",
        note="",
    )
    base.update(over)
    return ReviewRecord(**base)


async def _one(row: dict[str, Any], **kw: Any) -> decision_trust.TrustFields:
    return (await trust_fields(ORG, [row], **kw))[row["memory_id"]]


@pytest.mark.asyncio
async def test_every_read_confirms_from_the_records_and_lists_them_only_when_asked(reads):
    row = _decision()
    reads.records[row["memory_id"]] = [_record(row["memory_id"], "confirm", note="checked")]
    t = await _one(row)
    assert t.confirmation is not None and t.confirmation.state == "confirmed"
    assert [b.actor for b in t.confirmation.by] == ["human:ana@acme.com"]
    assert t.reviews is None
    t = await _one(row, with_reviews=True)
    assert t.reviews is not None
    (entry,) = t.reviews
    assert (entry.action, entry.via, entry.actor, entry.note) == (
        "confirm",
        "decision.review",
        "human:ana@acme.com",
        "checked",
    )


@pytest.mark.asyncio
async def test_a_viewer_gets_no_reason_or_note(reads):
    row = _decision()
    mid = row["memory_id"]
    reads.records[mid] = [_record(mid, "reject", reason="never decided", note="see thread")]
    reads.readable = False  # no writer grant on the namespace
    t = await _one(row, with_reviews=True)
    assert t.reviews is not None
    (entry,) = t.reviews
    assert (entry.reason, entry.note) == ("", "")
    assert t.confirmation is not None and t.confirmation.marked_wrong is not None


@pytest.mark.asyncio
async def test_an_attestation_without_records_reads_confirmed_as_an_upgrade_record(reads):
    row = _decision(verified_by="human:Ana@Acme.com", verified_sha256=SHA, verified_at=AT)
    t = await _one(row, with_reviews=True)
    assert t.confirmation is not None and t.confirmation.state == "confirmed"
    assert t.reviews is not None
    (entry,) = t.reviews
    assert (entry.action, entry.via, entry.actor) == ("confirm", "upgrade", "human:ana@acme.com")


@pytest.mark.asyncio
async def test_unread_records_leave_the_decision_unconfirmed_and_say_so(reads, monkeypatch):
    row = _decision(verified_by="human:ana@acme.com", verified_sha256=SHA, verified_at=AT)

    async def records_of(org, pairs, **kw):
        raise RuntimeError("decision_reviews unreachable")

    monkeypatch.setattr(decision_trust.decision_reviews, "records_of", records_of)
    with degradations.scoped() as noted:
        t = await _one(row, with_reviews=True)
    assert t.confirmation is None or t.confirmation.state == "unconfirmed"
    assert t.reviews is None
    assert any("decision_trust: review_records_unread" in n for n in noted)


@pytest.mark.asyncio
async def test_a_decision_over_the_record_cap_alone_reads_unconfirmed(reads, monkeypatch):
    full, near = _decision(), _decision(memory_key="other")

    async def records_of(org, pairs, **kw):
        confirm = _record(near["memory_id"], "confirm")
        return decision_reviews.RecordsRead(
            {near["memory_id"]: [confirm]}, frozenset({full["memory_id"]})
        )

    monkeypatch.setattr(decision_trust.decision_reviews, "records_of", records_of)
    with degradations.scoped() as noted:
        out = await trust_fields(ORG, [full, near])
    assert out[near["memory_id"]].confirmation.state == "confirmed"  # type: ignore[union-attr]
    unread = out[full["memory_id"]].confirmation
    assert unread is None or unread.state == "unconfirmed"
    assert any("decision_trust: review_records_over_cap" in n for n in noted)


@pytest.mark.asyncio
async def test_a_row_without_head_columns_whose_head_went_unread_is_not_folded(reads, monkeypatch):
    """A served dict without the attestation columns, whose head read failed, keeps the
    unconfirmed default rather than a confirmation folded from columns it lacks, and the
    read names its records unread, as a reader of `degraded` checks."""
    row = {k: v for k, v in _decision().items() if not k.startswith("verified")}
    whole = _decision(memory_key="whole")
    reads.records[whole["memory_id"]] = [_record(whole["memory_id"], "confirm")]

    async def guidance_heads(keys):
        raise RuntimeError("heads unreachable")

    monkeypatch.setattr(decision_trust, "guidance_heads", guidance_heads)
    with degradations.scoped() as noted:
        out = await trust_fields(ORG, [row, whole], with_reviews=True)
    lacking = out[row["memory_id"]]
    assert lacking.confirmation.state == "unconfirmed" and lacking.reviews is None
    assert out[whole["memory_id"]].confirmation.state == "confirmed"
    assert any(n.startswith("decision_trust: review_records_unread") for n in noted)


# ------------------------------------------------------------------ a correction's texts


def _version(value: str, *, hidden: bool = False, sensitivity: str = "normal") -> Any:
    return SimpleNamespace(value=value, hidden=hidden, sensitivity=sensitivity)


@pytest.fixture
def versions(monkeypatch):
    """The versions memory.history would serve, by content hash; the guard hides a
    version marked hidden; `history_row` serves a version's value as stored."""
    from server.memory.app import curation, past_time
    from server.memory.store import history

    state = SimpleNamespace(found={}, error=None, asked=[])

    async def versions_by_hashes(identity, memory_key, hashes):
        state.asked.append((identity.namespace, memory_key, sorted(hashes)))
        if state.error:
            raise state.error
        return {h: v for h, v in state.found.items() if h in hashes}

    async def history_guard(org, ns, memory_key, rows, started_s):
        return SimpleNamespace(hides=lambda v: v.hidden)

    monkeypatch.setattr(history, "versions_by_hashes", versions_by_hashes)
    monkeypatch.setattr(past_time, "history_guard", history_guard)
    monkeypatch.setattr(curation, "history_row", lambda v, guard: SimpleNamespace(value=v.value))
    return state


@pytest.mark.asyncio
async def test_a_correction_serves_its_before_and_after_texts(reads, versions):
    row = _decision()
    mid = row["memory_id"]
    correct = _record(mid, "correct", sha256_before=BEFORE, fields=("outcome", "reasoning"))
    reads.records[mid] = [correct, _record(mid, "confirm", at=AT.replace(minute=5))]
    versions.found = {BEFORE: _version("Ship on Monday."), SHA: _version("Ship on Friday.")}
    t = await _one(row, with_reviews=True)
    assert t.reviews is not None
    fix, confirm = t.reviews
    assert (fix.before, fix.after, fix.fields) == (
        "Ship on Monday.",
        "Ship on Friday.",
        ["outcome", "reasoning"],
    )
    assert (confirm.before, confirm.after) == (None, None)
    assert versions.asked == [("team", "beta-date", sorted([BEFORE, SHA]))]


@pytest.mark.asyncio
async def test_a_hidden_or_gone_version_serves_no_text(versions):
    versions.found = {BEFORE: _version("redacted words", hidden=True)}
    texts = await review_versions(ORG, _decision(), [BEFORE, SHA])
    assert texts == {BEFORE: None, SHA: None}


@pytest.mark.asyncio
async def test_a_high_version_or_row_serves_no_text_at_all(versions):
    versions.found = {BEFORE: _version("Ship on Monday."), SHA: _version("x", sensitivity="high")}
    assert await review_versions(ORG, _decision(), [BEFORE, SHA]) == {BEFORE: None, SHA: None}
    versions.asked.clear()
    texts = await review_versions(ORG, _decision(sensitivity="high"), [BEFORE])
    assert texts == {BEFORE: None} and versions.asked == []


@pytest.mark.asyncio
async def test_a_failed_version_read_serves_no_text_and_says_so(versions):
    versions.error = RuntimeError("memory_versions unreachable")
    with degradations.scoped() as noted:
        texts = await review_versions(ORG, _decision(), [BEFORE, SHA])
    assert texts == {BEFORE: None, SHA: None}
    assert any("decision_trust: review_texts_unread" in n for n in noted)


def test_a_served_record_holds_no_text_outside_before_and_after() -> None:
    mid = str(uuid.uuid4())
    texts = {BEFORE: "Ship on Monday.", SHA: "Ship on Friday."}
    confirm = ReviewEntry.of(
        _record(mid, "confirm", sha256_before=BEFORE), writer=True, texts=texts
    )
    dumped = confirm.model_dump(mode="json")
    assert "Ship on" not in str(dumped)
    assert set(dumped) == {
        "review_id",
        "action",
        "via",
        "actor",
        "at",
        "participant",
        "fields",
        "before",
        "after",
        "reason",
        "note",
        "withdraws",
    }


# ------------------------------------------------------------------ the caller's review actions


@pytest.fixture
def ana(monkeypatch):
    """A person signed in as `ana`, whose verified email the directory ties to her."""
    from server.auth.context import set_current_auth
    from server.auth.jwt import AuthInfo
    from server.operations.base import Role

    async def aliases_of(org, subject, **kw):
        return [subject, "Ana@Acme.com"] if subject == "ana" else [subject]

    monkeypatch.setattr(decision_trust.auth_aliases, "aliases_of", aliases_of)
    set_current_auth(
        AuthInfo(
            subject="ana",
            org=ORG,
            namespaces=("team",),
            roles=(Role.VIEWER,),
            is_service_account=False,
        )
    )
    yield
    set_current_auth(None)


def _meeting(reads, *emails: str, doc_ns: str = "team") -> dict[str, Any]:
    """A decision mined from a meeting in `doc_ns` whose attendee list holds `emails`."""
    from dataclasses import replace

    from tests.unit.test_decision_trust import _edge, _facts, _key, _row

    row = {**_row(ns="team", cite=f"knowledge:{doc_ns}/zoom://m#Weekly"), **_HEAD_COLUMNS}
    reads.edges[_key(row)] = [_edge(row, doc_ns=doc_ns)]
    reads.facts[(doc_ns, "zoom://m")] = replace(_facts(), participant_emails=frozenset(emails))
    return row


@pytest.mark.asyncio
async def test_a_writer_is_offered_confirm_and_then_withdraw(reads, ana):
    row = _decision()
    t = await _one(row, with_actions=True)
    assert (t.review_actions, t.review_refusals, t.review_refusal_text) == (["confirm"], {}, {})
    assert (t.caller_participant, t.caller_review) == (False, "")
    reads.records[row["memory_id"]] = [_record(row["memory_id"], "confirm", actor="human:ana")]
    t = await _one(row, with_actions=True)
    assert (t.review_actions, t.caller_review) == (["withdraw"], "confirm")
    # A read without actions serves none of the fields.
    assert (await _one(row)).review_actions is None


@pytest.mark.asyncio
async def test_a_meetings_attendee_with_read_access_is_offered_confirm(reads, ana):
    reads.readable = False  # no writer grant on the namespace
    t = await _one(_meeting(reads, "ana@acme.com"), with_actions=True)
    assert (t.review_actions, t.caller_participant) == (["confirm"], True)


@pytest.mark.asyncio
async def test_a_reader_who_took_no_part_reads_why_naming_only_her_own_email(reads, ana):
    reads.readable = False
    t = await _one(_meeting(reads, "dan@acme.com"), with_actions=True)
    assert t.review_actions == [] and t.review_refusals == {"confirm": "not_participant"}
    assert t.review_refusal_text is not None
    text = t.review_refusal_text["confirm"]
    assert "as ana@acme.com." in text and "dan@" not in text
    t = await _one(_decision(), with_actions=True)
    assert t.review_refusals == {"confirm": "writer_required"}


@pytest.mark.asyncio
async def test_another_namespaces_meeting_decides_only_whether_she_took_part(reads, ana):
    """The meeting lives in a namespace the caller cannot read: its attendee emails are
    read to find her there, and nothing of it is served."""
    reads.readable = False
    t = await _one(_meeting(reads, "ana@acme.com", doc_ns="board"), with_actions=True)
    assert ("board", ["zoom://m"]) in reads.facts_calls
    assert (t.review_actions, t.caller_participant) == (["confirm"], True)
    assert t.quote is not None and (t.quote.link, t.quote.permalink) == ("", "")


@pytest.mark.asyncio
async def test_a_failed_read_offers_nothing_and_says_so(reads, ana, monkeypatch):
    reads.facts_error = RuntimeError("documents unreachable")
    with degradations.scoped() as noted:
        t = await _one(_meeting(reads, "ana@acme.com"), with_actions=True)
    assert (t.review_actions, t.review_refusals, t.caller_participant) == ([], {}, False)
    assert any("decision_trust: item_facts_unread" in n for n in noted)
    reads.facts_error = None

    async def unread(org, ns, role):
        return None  # the grant could not be read

    monkeypatch.setattr(decision_trust, "row_reach", unread)
    with degradations.scoped() as noted:
        t = await _one(_decision(), with_actions=True)
    assert (t.review_actions, t.review_refusals) == ([], {})
    assert any("decision_trust: roles_unread" in n for n in noted)


@pytest.mark.asyncio
async def test_spellings_that_could_not_be_read_offer_nothing(reads, ana, monkeypatch):
    """A directory read that fails is never read as a person with no verified email: an
    attendee matched through her linked email would be refused `not_participant`."""

    async def unreadable(org, subject, **kw):
        raise RuntimeError("directory unreachable")

    monkeypatch.setattr(decision_trust.auth_aliases, "aliases_of", unreadable)
    reads.readable = False
    with degradations.scoped() as noted:
        t = await _one(_meeting(reads, "ana@acme.com"), with_actions=True)
    assert (t.review_actions, t.review_refusals, t.review_refusal_text) == ([], {}, {})
    assert t.caller_participant is False
    assert any("decision_trust: roles_unread" in n for n in noted)
