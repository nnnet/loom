"""decision.review (`server.memory.app.decision_review.handle_decision_review`): a person
confirms a decision or withdraws their own confirmation, under the decision's review
lease, deciding on the head and records read under it; a meeting's participant confirms
with read access; a refusal or an error never names an email."""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import Any

import pydantic
import pytest

from server.auth import fail_closed
from server.auth.context import set_current_auth
from server.core import request_work
from server.core.errors import (
    AuthInsufficientError,
    NotFoundError,
    OverloadedError,
    PreconditionFailedError,
    ValidationError,
)
from server.knowledge.app.discussion_reads import ItemFacts
from server.memory.api.models_decision import DecisionReviewInput, DecisionReviewOutput
from server.memory.app import decision_review as dr
from server.memory.app import verify as mv
from server.memory.domain import event_refs, trust
from server.memory.domain.lineage import CheckFlag, LineageEdge
from server.memory.domain.review_copy import CHANGED, ERROR_COPY, REFUSAL_COPY
from server.memory.domain.review_state import upgrade_review_id
from server.memory.store import MemoryRow
from server.observability import degradations
from server.operations.base import Role
from server.operations.registry import OPERATIONS_BY_NAME
from server.transport.arg_check import ignored_block
from tests.unit.test_decision_review import MID, SHA, T0, _decision, _World
from tests.unit.test_memory_verify import _sha, _token

ANA = "human:ana@acme.com"
BEN = "human:ben@acme.com"
CARL = "human:carl@acme.com"
BOT = "process:ci-bot"
OTHER = _sha("Decided Keep the Redis session cache.")


def _edge(origin: str = "meeting", flags: int = 0) -> LineageEdge:
    flag = CheckFlag(
        category="number",
        text="12",
        field="outcome",
        quote_index=0,
        char_start=1,
        char_end=3,
        offset_ms=None,
        said_at=None,
        suggestion="",
    )
    row = _decision()
    return LineageEdge(
        org="o",
        key=(row.namespace, row.agent, row.user_id, row.session_id, row.memory_key),
        doc_namespace="ns",
        source_uri="zoom://m",
        memory_id=MID,
        section="Weekly",
        doc_revision=2,
        origin=origin,
        item_type="meeting_transcript" if origin == "meeting" else "slack_thread",
        item_time=None,
        quotes=(),
        outcome_quote_sha256="",
        check_flags=(flag,) * flags,
        state="live",
        cause="",
        kept_by="",
        pass_id="p",
    )


def _facts(*emails: str) -> ItemFacts:
    return ItemFacts(
        source_uri="zoom://m",
        revision=2,
        title="Weekly planning",
        topic="Weekly",
        item_time=None,
        source_name="zoom",
        source_link="",
        recording_link="",
        participant_emails=frozenset(emails),
        recording_files=1,
    )


class _Op:
    """decision.review's reads beyond the records and the lease (`_World`): the namespace
    holding the id, the decision's edge, its meeting's facts, the callers' spellings and
    who writes the namespace; the attestation writes land on the head."""

    def __init__(self, world: _World, monkeypatch: pytest.MonkeyPatch) -> None:
        self.world = world
        self.held: dict[str, str] = {MID: "ns"}
        self.edge: LineageEdge | None = _edge()
        self.facts: ItemFacts | None = _facts("ana@acme.com")
        self.writers: set[str] = {BEN, CARL, BOT}
        self.grant_unread = False  # the write grant read fails
        self.writes: list[dict[str, Any]] = []
        self.fail_writes: list[Exception] = []
        self.under_lease: list[MemoryRow] = []  # heads the reads under the lease answer first
        self.clock = T0 + timedelta(hours=1)
        world.heads[MID] = _decision()
        op = self

        async def namespace_for_id(org: str, mid: str, role: Any, **kw: Any) -> str | None:
            assert kw.get("strong")
            return op.held.get(mid)

        async def edges(org: str, keys: Any) -> dict[Any, list[LineageEdge]]:
            return {keys[0]: [op.edge]} if op.edge is not None else {}

        async def item_facts(org: str, ns: str, uris: Any) -> dict[str, ItemFacts]:
            return {op.facts.source_uri: op.facts} if op.facts is not None else {}

        async def caller_aliases(org: str, actor: str) -> list[str]:
            subject = trust.subject_of(actor) if actor.startswith(trust.HUMAN_PREFIX) else ""
            return [subject, subject.split("@")[0]] if subject else []

        async def row_reach(org: str, ns: str, role: Any) -> bool | None:
            if op.grant_unread:
                return None
            return trust.fold_principal(dr.deciding_actor()) in op.writers

        async def fallback_origins(org: str, cites: Any) -> dict[str, str]:
            return dict.fromkeys(cites, "document")

        async def write(row: MemoryRow, *, actor: str, verified_at: Any, sha: str) -> int:
            op.writes.append({"actor": actor, "verified_at": verified_at, "sha": sha})
            if op.fail_writes:
                raise op.fail_writes.pop(0)
            version = int(row.version) + 1
            world.heads[MID] = row.model_copy(
                update={
                    "version": version,
                    "verified_by": actor,
                    "verified_sha256": sha if actor else "",
                    "verified_at": verified_at,
                }
            )
            return version

        async def live_head(org: str, ns: str, mid: str) -> MemoryRow | None:
            if op.under_lease and world.leases and world.leases[-1].startswith("take"):
                return op.under_lease.pop(0)
            return world.heads.get(mid)

        def now() -> datetime:
            op.clock += timedelta(seconds=10)
            return op.clock

        monkeypatch.setattr(dr, "namespace_for_id", namespace_for_id)
        monkeypatch.setattr(dr.decision_sources, "edges_of_decisions", edges)
        monkeypatch.setattr(dr.discussion_reads, "item_facts", item_facts)
        monkeypatch.setattr(dr, "caller_aliases", caller_aliases)
        monkeypatch.setattr(dr, "row_reach", row_reach)
        monkeypatch.setattr(dr, "fallback_origins", fallback_origins)
        monkeypatch.setattr(mv, "write_attestation", write)
        monkeypatch.setattr(dr, "live_head_by_id", live_head)
        monkeypatch.setattr(dr, "_now", now)

    @property
    def head(self) -> MemoryRow:
        return self.world.heads[MID]


@pytest.fixture
def op(monkeypatch: pytest.MonkeyPatch) -> Any:
    set_current_auth(None)
    yield _Op(_World(monkeypatch), monkeypatch)
    set_current_auth(None)


def _as(actor: str) -> None:
    kind, subject = actor.split(":", 1)
    set_current_auth(_token(subject, sa=kind == "process"))


async def _review(
    actor: str, action: str = "confirm", *, sha: str = SHA, **kw: Any
) -> DecisionReviewOutput:
    _as(actor)
    hashed = {"if_match_sha256": sha} if action == "confirm" else {}
    return await dr.handle_decision_review(
        DecisionReviewInput(org="o", namespace="ns", memory_id=MID, action=action, **hashed, **kw)  # type: ignore[arg-type]
    )


def _verified(op: _Op) -> tuple[str, Any]:
    return op.head.verified_by, op.head.verified_at


def _second(at: datetime) -> datetime:
    return at.replace(microsecond=0, tzinfo=None)


# The gate, the declaration and the request


async def test_a_fleet_behind_answers_overloaded_before_any_read(op: _Op) -> None:
    op.world.fleet = False
    op.held.clear()  # no read reaches the store
    with pytest.raises(OverloadedError) as e:
        await _review(ANA)
    assert e.value.to_detail()["retry_after_s"] == 30
    assert op.world.records == [] and op.world.leases == []


def test_the_op_authorizes_on_the_row_and_is_hidden_from_agents() -> None:
    from server.operations.toolsets import _MCP_HIDDEN_OPS
    from server.transport.mcp_op import _INSTEAD

    decl = OPERATIONS_BY_NAME["decision.review"]
    assert decl.skip_namespace_authz and decl.row_scoped and decl.audit and decl.idempotent
    assert decl.required_role is Role.VIEWER
    assert "decision.review" in _MCP_HIDDEN_OPS and "decision.review" in _INSTEAD


def test_only_confirm_and_withdraw_are_taken_and_other_fields_are_named_ignored() -> None:
    for action in ("correct", "reject", "verify"):
        with pytest.raises(pydantic.ValidationError):
            DecisionReviewInput(org="o", namespace="ns", memory_id=MID, action=action)  # type: ignore[arg-type]
    with pytest.raises(pydantic.ValidationError):
        DecisionReviewInput(
            org="o", namespace="ns", memory_id=MID, action="confirm", note="x" * 501
        )
    args = {"memory_id": MID, "action": "confirm", "fields": ["outcome"], "reason": "wrong"}
    block = ignored_block(OPERATIONS_BY_NAME["decision.review"], args)
    assert sorted(block["ignored_args"]) == ["fields", "reason"]


async def test_an_id_the_caller_cannot_read_answers_as_a_missing_one(op: _Op) -> None:
    op.held.clear()
    with pytest.raises(NotFoundError) as foreign:
        await _review(BEN)
    with pytest.raises(NotFoundError) as missing:
        await _review(BEN)
    assert foreign.value.to_detail() == missing.value.to_detail()
    assert "ns" not in str(foreign.value) and op.world.records == []


async def test_a_memory_that_is_no_decision_is_refused(op: _Op) -> None:
    op.world.heads[MID] = _decision(memory_type="fact")
    with pytest.raises(ValidationError) as e:
        await _review(BEN)
    assert e.value.to_detail()["reason"] == "not_a_decision"
    assert str(e.value) == ERROR_COPY["not_a_decision"].format(memory_type="fact")


async def test_a_malformed_hash_and_another_contents_hash_are_refused(op: _Op) -> None:
    with pytest.raises(ValidationError) as bad:
        await _review(BEN, sha="abc")
    assert bad.value.to_detail()["reason"] == "hash"
    with pytest.raises(PreconditionFailedError) as stale:
        await _review(BEN, sha=OTHER)
    assert str(stale.value) == CHANGED and stale.value.to_detail()["current_sha256"] == SHA
    op.world.heads[MID] = _decision(sensitivity="high")
    with pytest.raises(PreconditionFailedError) as high:
        await _review(BEN, sha=OTHER)
    assert high.value.to_detail()["current_sha256"] == ""
    assert op.world.records == [] and op.writes == []


async def test_a_call_with_no_person_behind_it_is_refused(
    op: _Op, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(dr, "deciding_actor", lambda: "")
    with pytest.raises(AuthInsufficientError) as e:
        await dr.handle_decision_review(
            DecisionReviewInput(org="o", namespace="ns", memory_id=MID, action="withdraw")
        )
    assert e.value.to_detail()["reason"] == "person_required"
    assert op.world.records == []


# Who confirms


async def test_a_writer_confirms_and_the_confirmation_is_projected(op: _Op) -> None:
    out = await _review(BEN, note="checked against the runbook")
    (record,) = op.world.records
    assert (record.action, record.actor, record.via, record.participant) == (
        "confirm",
        BEN,
        "decision.review",
        False,
    )
    assert record.note == "checked against the runbook" and record.sha256_before == SHA
    assert _verified(op) == (BEN, _second(record.at))
    assert (out.changed, out.review_id, out.participant, out.sha256_before) == (
        True,
        record.review_id,
        False,
        SHA,
    )
    assert out.confirmation.state == "confirmed" and out.version == op.head.version
    assert out.actor == BEN
    ((name, kw),) = op.world.audits
    assert name == "decision.review.projection" and kw["actor"] == BEN


async def test_a_meetings_participant_confirms_with_read_access(op: _Op) -> None:
    op.writers.clear()
    op.edge = _edge(flags=2)
    out = await _review(ANA)
    (record,) = op.world.records
    assert record.participant and out.participant
    assert out.check_flags_reviewed == 2
    # A repeat checks no flag again.
    assert (await _review(ANA)).check_flags_reviewed == 0


@pytest.mark.parametrize(
    ("origin", "emails", "reason"),
    [
        ("meeting", ("dan@acme.com",), "not_participant"),
        ("chat", ("dan@acme.com",), "not_participant"),
        ("meeting", (), "no_participant_emails"),
        ("document", ("ana@acme.com",), "writer_required"),
    ],
)
async def test_a_reader_who_took_no_part_is_refused_without_naming_an_email(
    op: _Op, origin: str, emails: tuple[str, ...], reason: str
) -> None:
    op.writers.clear()
    op.edge = _edge(origin)
    op.facts = _facts(*emails)
    with pytest.raises(AuthInsufficientError) as e:
        await _review(ANA)
    assert e.value.to_detail()["reason"] == reason
    assert "@" not in str(e.value)
    assert op.world.records == [] and op.writes == []


async def test_a_recorded_decision_takes_a_writers_confirm_only(op: _Op) -> None:
    op.world.heads[MID] = _decision(agent="claude", source_resource_id="")
    op.writers.clear()
    with pytest.raises(AuthInsufficientError) as e:
        await _review(ANA)
    assert str(e.value) == REFUSAL_COPY[("confirm", "writer_required")]
    op.writers.add(ANA)
    assert (await _review(ANA)).confirmation.state == "confirmed"


@pytest.mark.parametrize(
    ("actor", "action", "refused", "marked"),
    [
        (BEN, "confirm", True, True),  # the unread grant decided the refusal
        (ANA, "confirm", False, False),  # her attendance admits her: the grant decided nothing
        (CARL, "withdraw", True, False),  # nothing to withdraw, whatever the grant
    ],
)
async def test_an_unread_write_grant_marks_only_the_confirm_it_refuses(
    op: _Op, actor: str, action: str, refused: bool, marked: bool
) -> None:
    """Fails when a confirm refused while the write grant could not be read counts as the
    caller's error, or when a review the grant did not decide counts as the server's."""
    op.grant_unread = True
    request_work.begin()
    if refused:
        with pytest.raises((AuthInsufficientError, ValidationError)):
            await _review(actor, action)
    else:
        await _review(actor, action)
    assert fail_closed.answered_unverified() is marked


async def test_a_service_account_checks_and_never_withdraws(op: _Op) -> None:
    out = await _review(BOT)
    assert op.world.actions() == [("process_checked", BOT, "decision.review")]
    assert out.changed and op.head.verified_by == BOT and out.actor == BOT
    again = await _review(BOT)
    assert not again.changed and len(op.world.records) == 1
    for status in ("active", "rejected"):
        op.world.heads[MID] = op.head.model_copy(update={"status": status})
        with pytest.raises(AuthInsufficientError) as e:
            await _review(BOT, "withdraw")
        assert e.value.to_detail()["reason"] == "person_required"
        assert "service account" in str(e.value)


async def test_a_repeat_confirm_writes_no_record_and_keeps_the_projection(op: _Op) -> None:
    first = await _review(BEN)
    head = op.head
    again = await _review(BEN)
    assert not again.changed and again.review_id == first.review_id
    assert len(op.world.records) == 1 and op.head == head


async def test_a_decision_marked_wrong_takes_no_review(op: _Op) -> None:
    await _review(ANA)
    op.world.heads[MID] = op.head.model_copy(update={"status": "rejected"})
    with pytest.raises(ValidationError) as e:
        await _review(BEN)
    assert e.value.to_detail()["reason"] == "marked_wrong"
    with pytest.raises(ValidationError) as w:
        await _review(ANA, "withdraw")
    assert str(w.value) == ERROR_COPY["marked_wrong"]
    assert len(op.world.records) == 1


async def test_nothing_to_withdraw_is_refused(op: _Op) -> None:
    with pytest.raises(ValidationError) as e:
        await _review(ANA, "withdraw")
    assert e.value.to_detail()["reason"] == "nothing_to_withdraw"
    assert op.world.records == []


# Two people's confirmations (AC-T9)


async def test_two_confirmations_project_the_first_and_the_newest_time(op: _Op) -> None:
    op.writers.add(ANA)
    a = await _review(ANA)
    a_at = op.world.records[-1].at
    assert op.head.verified_by == ANA
    await _review(BEN)
    b_at = op.world.records[-1].at
    assert _verified(op) == (ANA, _second(b_at))
    # B withdraws: A stands, at A's time again.
    out = await _review(BEN, "withdraw")
    assert op.world.records[-1].withdraws == op.world.records[1].review_id
    assert _verified(op) == (ANA, _second(a_at))
    assert out.confirmation.state == "confirmed" and a.changed
    # A withdraws: nothing stands.
    await _review(ANA, "withdraw")
    assert _verified(op) == ("", None)
    assert op.world.audits[-1][1]["actor"] == ANA


async def test_the_first_withdrawing_leaves_the_second_projected(op: _Op) -> None:
    op.writers.add(ANA)
    await _review(ANA)
    await _review(BEN)
    b_at = op.world.records[-1].at
    await _review(ANA, "withdraw")
    assert _verified(op) == (BEN, _second(b_at))
    name, kw = op.world.audits[-1]
    assert name == "decision.review.projection"
    assert (kw["actor"], kw["subject"]["projected_actor"]) == (ANA, BEN)


async def test_a_withdraw_after_a_newer_confirm_brings_back_an_out_of_date_mark(op: _Op) -> None:
    """A confirms at t1; the issue the decision names closes; B confirms at t2, which
    clears the mark; B withdraws, so A's t1 is written back and the mark shows again."""
    await _review(CARL)
    closed = op.clock + timedelta(seconds=5)
    op.clock = closed
    await _review(BEN)

    def attested() -> bool:
        head = op.head.model_dump()
        return event_refs._attested_since({**head, "content_sha256": SHA}, closed)

    assert attested()
    await _review(BEN, "withdraw")
    assert op.head.verified_by == CARL and not attested()


async def test_a_withdraw_repeated_writes_no_record(op: _Op) -> None:
    await _review(BEN)
    first = await _review(BEN, "withdraw")
    again = await _review(BEN, "withdraw")
    assert not again.changed and again.review_id == first.review_id
    assert [a for a, _actor, _via in op.world.actions()] == ["confirm", "withdraw"]


# What the records and the ledger allow


async def test_a_decision_past_the_record_limit_takes_no_review(op: _Op) -> None:
    op.world.over_cap.add(MID)
    with pytest.raises(ValidationError) as e:
        await _review(BEN)
    assert e.value.to_detail()["reason"] == "review_history_full"
    assert op.world.records == [] and op.writes == []


def _attested_before_records() -> MemoryRow:
    """A head a build without review records attested: no record explains it."""
    return _decision(verified_by="human:dan@acme.com", verified_sha256=SHA, verified_at=T0)


async def test_an_attestation_no_record_explains_is_stored_before_the_confirm(op: _Op) -> None:
    op.world.heads[MID] = _attested_before_records()
    await _review(BEN)
    upgrade, confirm = op.world.records
    assert upgrade.review_id == upgrade_review_id(MID, SHA, "human:dan@acme.com", T0)
    assert (upgrade.via, confirm.actor) == ("upgrade", BEN)
    assert op.head.verified_by == "human:dan@acme.com"


@pytest.mark.parametrize("erasure", ["namespace", "unreadable"])
async def test_a_running_namespace_erasure_or_an_unread_ledger_refuses(
    op: _Op, erasure: str
) -> None:
    op.world.heads[MID] = _attested_before_records()
    op.world.erasure = erasure
    with pytest.raises(OverloadedError) as e:
        await _review(BEN)
    assert e.value.to_detail()["retry_after_s"] == 2
    assert op.world.records == [] and op.writes == []


async def test_a_head_moved_under_the_lease_refuses_a_confirm_and_moves_a_withdraw(
    op: _Op,
) -> None:
    moved = _decision(version=101, value="Decided Keep the Redis session cache.")
    op.under_lease = [moved]
    with pytest.raises(PreconditionFailedError) as e:
        await _review(BEN)
    assert str(e.value) == CHANGED and e.value.to_detail()["current_sha256"] == OTHER
    assert op.world.records == [] and op.writes == []
    await _review(BEN)
    op.under_lease = [moved]
    out = await _review(BEN, "withdraw")
    assert out.sha256_before == OTHER and op.world.records[-1].sha256_before == OTHER


async def test_a_projection_behind_is_said_and_the_repeat_writes_it(op: _Op) -> None:
    await _review(BEN)
    op.fail_writes = [RuntimeError("store down")]
    with degradations.scoped():
        out = await _review(BEN, "withdraw")
        notes = degradations.current()
    assert out.changed and op.head.verified_by == BEN
    assert any("followup_behind" in n for n in notes)
    again = await _review(BEN, "withdraw")
    assert not again.changed and op.head.verified_by == ""


async def test_a_busy_lease_answers_overloaded(op: _Op) -> None:
    op.world.busy = True
    with pytest.raises(OverloadedError) as e:
        await _review(BEN)
    assert e.value.to_detail()["retry_after_s"] == 1 and op.world.records == []


def test_the_audit_row_names_the_review_and_never_the_note() -> None:
    out = DecisionReviewOutput(
        changed=True,
        memory_id=MID,
        namespace="ns",
        version=101,
        content_sha256=SHA,
        status="active",
        confirmation={"state": "confirmed"},
        review_id="r1",
        sha256_before=SHA,
        participant=True,
    ).model_dump(mode="json")
    inp = DecisionReviewInput(
        org="o", namespace="ns", memory_id=MID, action="confirm", if_match_sha256=SHA, note="n"
    )
    assert dr.review_audit_subject(inp, out) == {
        "memory_id": MID,
        "action": "confirm",
        "via": "decision.review",
        "participant": True,
        "sha256_before": SHA,
        "sha256_after": SHA,
        "review_id": "r1",
        "changed": True,
    }
