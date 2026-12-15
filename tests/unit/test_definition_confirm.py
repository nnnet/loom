"""conflicts.resolve with `confirm`: an administrator records that two definitions of one
name disagree as they read now.

The record is one row of loom.conflict_allowlist that holds both hashes in the confirmed
columns and no content hash. It prefers neither definition, changes no memory, exempts no
write and is listed as no exception; `memory.definitions.disputes` reads the dispute as
`confirmed` while both definitions still serve those hashes and serves the record under
`confirmations`.

The handler cases share the fake table of `test_conflicts_resolve_scope`, and the read
cases the fake namespace of `test_definition_disputes`. The statements run on
clickhouse-local against the table as schema.sql has it.
"""

from __future__ import annotations

from dataclasses import replace
from datetime import datetime
from pathlib import Path
from typing import Any

import pytest

from server.auth.context import set_current_auth
from server.auth.jwt import AuthInfo
from server.auth.machines import fleet_at as read_fleet
from server.core.errors import OverloadedError, PreconditionFailedError, ValidationError
from server.core.hashing import served_content_sha256
from server.memory.api.models_conflicts import (
    ConflictsAllowlistListInput,
    ConflictsAllowlistRemoveInput,
)
from server.memory.app import conflicts_ops, definition_allow
from server.memory.domain import definition_disputes as domain
from server.memory.store import conflicts as conflicts_repo
from server.memory.store.definition_exceptions import definition_exceptions
from tests.unit import test_definition_disputes as read_cases
from tests.unit.clickhouse_local import CLICKHOUSE, KeptCH, ddl
from tests.unit.test_conflicts_resolve_scope import (
    D_EARLY,
    D_LATE,
    D_OTHER,
    H_EARLY,
    H_LATE,
    HOME,
    NINETY,
    P_OWN,
    T_OWN,
    THIRTY,
    _allow_both,
    _flag_as_peers,
    _resolve,
    _sha,
    _Table,
)
from tests.unit.test_conflicts_resolve_scope import admin_of_a as admin_of_a  # the fixture
from tests.unit.test_conflicts_resolve_scope import owning_agent as owning_agent  # the fixture
from tests.unit.test_conflicts_resolve_scope import table as table  # the fixture
from tests.unit.test_definition_disputes import namespace as namespace  # the fixture

needs_clickhouse = pytest.mark.skipif(CLICKHOUSE is None, reason="clickhouse binary not installed")

# The two keys of the fake table's definitions of "active user", in the stored order.
KEY_A, KEY_B = "definition/active-user-finance", "definition/zz-active-user"
HASHES = ("content_sha256_a", "content_sha256_b", "confirmed_sha256_a", "confirmed_sha256_b")


@pytest.fixture
def fleet(table: _Table) -> _Table:
    """The fake table with every live replica on the migration a confirm waits for."""
    table.fleet = definition_allow.CONFIRM_MIGRATION
    return table


def _confirm(memory_id: str = D_EARLY, peer_id: str | None = D_LATE, **more: Any) -> Any:
    """A confirm of the two definitions of "active user", with the hashes of their texts."""
    hashes = {"approved_sha256": _sha(THIRTY), "peer_approved_sha256": _sha(NINETY)}
    return _resolve(memory_id, "confirm", peer_id, **{**hashes, **more})


def _hashes(row: dict[str, Any]) -> tuple[str, ...]:
    """A written row's four hashes, each '' when the row names no value for it, as the
    table's defaults read."""
    return tuple(row.get(name, "") for name in HASHES)


def _decides(row: dict[str, Any]) -> str | None:
    content_a, content_b, confirmed_a, confirmed_b = _hashes(row)
    return domain.recorded_decision((content_a, content_b), (confirmed_a, confirmed_b))


# ---- the record


async def test_an_administrator_confirms_two_differing_definitions(
    fleet: _Table, admin_of_a: None
) -> None:
    """Fails when a confirm writes no row, changes a memory, or writes a row that holds a
    content hash, which every reader would take for a decision that both apply."""
    out = await _confirm(reason="  finance and growth count different windows  ")
    assert (out.resolved, out.decision) == (True, "confirm")
    assert out.affected_memory_ids == [] and out.total is None and out.resolved_at is not None
    assert out.ignored_args == ["resolved_by"]
    assert fleet.retired == fleet.activated == []
    [row] = fleet.allowlisted
    assert (row["org"], row["namespace"], row["tombstoned_at"]) == ("acme", "a", None)
    assert (row["memory_key_a"], row["memory_key_b"]) == (KEY_A, KEY_B)
    # Each hash under its own key, whichever definition the call names first.
    assert _hashes(row) == ("", "", _sha(NINETY), _sha(THIRTY))
    assert row["reason"] == "finance and growth count different windows"
    assert row["allowed_at"] == out.resolved_at
    assert _decides(row) == "confirm"
    # Each head feeds the hash check: read past a lagging replica.
    assert [(r["strong"], r["fresh"]) for r in fleet.head_reads] == [(True, True)] * 3
    swapped = {"approved_sha256": _sha(NINETY), "peer_approved_sha256": _sha(THIRTY)}
    await _confirm(D_LATE, D_EARLY, **swapped)
    assert _hashes(fleet.allowlisted[1]) == _hashes(row)


async def test_a_confirm_without_the_current_hashes_answers_409_with_them(
    fleet: _Table, admin_of_a: None
) -> None:
    """Fails when a disagreement is confirmed on a text that was edited since it was read,
    or with no hash at all; the refusal carries both current hashes."""
    edited = {**NINETY, "body": "Signed in during the last 60 days."}
    fleet.rows[D_LATE]["head"] = fleet.rows[D_LATE]["head"].model_copy(update={"value": edited})
    for hashes in ({}, {"approved_sha256": "", "peer_approved_sha256": ""}):
        with pytest.raises(PreconditionFailedError) as refused:
            await _confirm(**hashes)
        assert refused.value.status_code == 409
        assert refused.value.extra == {
            "current_sha256": _sha(THIRTY),
            "peer_current_sha256": _sha(edited),
        }
    assert fleet.allowlisted == []
    out = await _confirm(peer_approved_sha256=_sha(edited))
    assert out.resolved is True and len(fleet.allowlisted) == 1


async def test_a_confirm_without_a_reason_is_refused(fleet: _Table, admin_of_a: None) -> None:
    """Fails when a disagreement is confirmed with no stated reason, or when the stored
    reason is longer than 512 characters."""
    for reason in ("", "   "):
        with pytest.raises(ValidationError, match="a confirm of two definitions states its reason"):
            await _confirm(reason=reason)
    assert fleet.allowlisted == []
    await _confirm(reason="x" * 600)
    assert fleet.allowlisted[0]["reason"] == "x" * 512


async def test_a_confirm_without_a_peer_is_refused(fleet: _Table, admin_of_a: None) -> None:
    """Fails when a confirm that names one definition fans out, as an allow does, or
    reads a row before it refuses."""
    assert (await _confirm()).resolved is True  # the sentinel write
    reads = len(fleet.head_reads)
    with pytest.raises(ValidationError, match="peer_id"):
        await _confirm(peer_id=None)
    with pytest.raises(ValidationError, match="peer_id"):
        await _resolve(T_OWN, "confirm")
    assert len(fleet.allowlisted) == 1 and fleet.retired == fleet.activated == []
    assert len(fleet.head_reads) == reads


@pytest.mark.parametrize("status", ["conflicted", "active"])
async def test_a_confirm_on_a_marked_conflict_is_refused(
    fleet: _Table, admin_of_a: None, status: str
) -> None:
    """Fails when a confirm is taken for a pair the target names in `conflict_with`,
    flagged now or settled earlier: such a pair is settled, not confirmed."""
    assert (await _confirm()).resolved is True  # the sentinel write
    _flag_as_peers(fleet, D_EARLY, D_LATE, status=status)
    with pytest.raises(ValidationError, match="revise, contract or allow"):
        await _confirm()
    with pytest.raises(ValidationError, match="revise, contract or allow"):
        await _resolve(T_OWN, "confirm", P_OWN)
    assert len(fleet.allowlisted) == 1 and fleet.retired == fleet.activated == []


async def test_a_confirm_of_two_alternatives_is_refused(fleet: _Table, admin_of_a: None) -> None:
    """Fails when two definitions that declare different teams, which are alternatives,
    are confirmed as a disagreement. A scope only one declares separates nothing."""
    finance = {**THIRTY, "applies_to": {"team": "Finance"}}
    growth = {**NINETY, "applies_to": {"team": "growth"}}
    for memory_id, value in ((D_EARLY, finance), (D_LATE, growth)):
        head = fleet.rows[memory_id]["head"]
        fleet.rows[memory_id]["head"] = head.model_copy(update={"value": value})
    hashes = {"approved_sha256": _sha(finance), "peer_approved_sha256": _sha(growth)}
    with pytest.raises(ValidationError, match="alternatives"):
        await _confirm(**hashes)
    assert fleet.allowlisted == []
    # An allow of the same two is not narrowed: it records that both apply.
    assert (await _allow_both(**hashes)).resolved is True
    fleet.rows[D_LATE]["head"] = fleet.rows[D_LATE]["head"].model_copy(update={"value": NINETY})
    out = await _confirm(approved_sha256=_sha(finance))
    assert out.resolved is True
    assert [_decides(r) for r in fleet.allowlisted] == ["allow", "confirm"]


async def test_a_confirm_of_two_periods_that_share_no_day_is_refused(
    fleet: _Table, admin_of_a: None
) -> None:
    """Fails when two definitions whose periods share no day, which are alternatives, are
    confirmed as a disagreement, or when two whose periods share a day are refused."""
    ended = {**THIRTY, "applies_to": {"effective_to": "2024-12-31"}}
    since = {**NINETY, "applies_to": {"effective_from": "2025-01-01"}}
    for memory_id, value in ((D_EARLY, ended), (D_LATE, since)):
        head = fleet.rows[memory_id]["head"]
        fleet.rows[memory_id]["head"] = head.model_copy(update={"value": value})
    with pytest.raises(ValidationError, match="periods that share no day"):
        await _confirm(approved_sha256=_sha(ended), peer_approved_sha256=_sha(since))
    assert fleet.allowlisted == []
    # The second starts on the day the first ends: the day is in both, and they disagree.
    same_day = {**NINETY, "applies_to": {"effective_from": "2024-12-31"}}
    head = fleet.rows[D_LATE]["head"]
    fleet.rows[D_LATE]["head"] = head.model_copy(update={"value": same_day})
    out = await _confirm(approved_sha256=_sha(ended), peer_approved_sha256=_sha(same_day))
    assert out.resolved is True
    assert [_decides(r) for r in fleet.allowlisted] == ["confirm"]


async def test_a_confirm_of_two_definitions_that_agree_or_share_no_name_is_refused(
    fleet: _Table, admin_of_a: None
) -> None:
    """Fails when two definitions of different names, or two that say the same, are
    confirmed as a disagreement."""
    with pytest.raises(ValidationError, match="share no name: there is no dispute to confirm"):
        await _confirm(peer_id=D_OTHER, peer_approved_sha256=_sha({"term": "Churn"}))
    same = {"term": "ACTIVE user", "body": "signed in  during the last 30 days."}
    fleet.rows[D_LATE]["head"] = fleet.rows[D_LATE]["head"].model_copy(update={"value": same})
    with pytest.raises(ValidationError, match="say the same: there is no dispute to confirm"):
        await _confirm(peer_approved_sha256=_sha(same))
    assert fleet.allowlisted == []


async def test_a_row_that_is_no_claim_or_is_not_live_is_not_confirmed(
    fleet: _Table, admin_of_a: None
) -> None:
    """Fails when a confirm names a row that is no namespace-wide definition and is not
    refused by name, or a row the authority deleted and answers anything but an unknown
    memory."""
    semantic = {"memory_id": P_OWN, "memory_type": "semantic", "memory_key": "deploy_day_2"}
    fleet.rows[P_OWN]["head"] = fleet.rows[D_LATE]["head"].model_copy(update=semantic)
    with pytest.raises(ValidationError, match="peer_id names no live namespace-wide definition"):
        await _confirm(peer_id=P_OWN)
    fleet.deleted.add(D_LATE)
    assert (await _confirm()).resolved is False
    fleet.deleted.add(D_EARLY)
    assert (await _confirm()).resolved is False
    assert fleet.allowlisted == []


async def test_an_owning_agent_and_a_viewer_record_nothing(
    fleet: _Table, owning_agent: AuthInfo
) -> None:
    """Fails when the agent that owns the namespace, which the transports admit to
    conflicts.resolve, or a caller below admin confirms a disagreement: each is answered
    as for an unknown memory, and no row is written."""
    out = await _confirm(H_EARLY, H_LATE, namespace=HOME)
    assert (out.resolved, out.decision, out.affected_memory_ids) == (False, "confirm", [])
    assert fleet.allowlisted == []
    viewer = AuthInfo(
        subject="sa:reader",
        org="acme",
        namespaces=["a"],
        roles=(),
        is_service_account=True,
        ns_roles=(("a", "viewer"),),
    )
    set_current_auth(viewer)
    assert (await _confirm()).resolved is False
    assert fleet.allowlisted == []
    # The same call records once the token holds the admin role itself.
    set_current_auth(replace(viewer, ns_roles=(("a", "admin"),)))
    assert (await _confirm()).resolved is True and len(fleet.allowlisted) == 1


async def test_a_confirm_is_refused_until_the_fleet_runs_the_migration(
    table: _Table, admin_of_a: None
) -> None:
    """Fails when a confirmation is recorded while a live replica predates its columns:
    that replica would exempt the two keys from the conflict check and list the pair as
    an exception. A refusal that names a cause in the request comes first, and an allow
    of the same two definitions is not held."""
    table.fleet = definition_allow.CONFIRM_MIGRATION - 1
    with pytest.raises(OverloadedError) as refused:
        await _confirm()
    assert refused.value.status_code == 503
    assert refused.value.extra == {"retry_after_s": 30} and table.allowlisted == []
    with pytest.raises(ValidationError):
        await _confirm(reason="")
    with pytest.raises(PreconditionFailedError):
        await _confirm(approved_sha256="")
    assert (await _allow_both()).resolved is True
    assert [_decides(r) for r in table.allowlisted] == ["allow"]


async def test_a_confirm_while_the_fleet_cannot_be_read_writes_nothing(
    fleet: _Table, admin_of_a: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a fleet read that raises lets a confirm through."""
    assert (await _confirm()).resolved is True  # the sentinel write

    async def unread(*_: Any, **__: Any) -> list[dict[str, Any]]:
        raise RuntimeError("ClickHouse unavailable")

    monkeypatch.setattr("server.auth.machines.fleet_at", read_fleet)
    monkeypatch.setattr("server.core.instances.read_live", unread)
    with pytest.raises(OverloadedError) as refused:
        await _confirm()
    assert refused.value.extra == {"retry_after_s": 30} and len(fleet.allowlisted) == 1


def test_the_gate_constant_names_the_migration_file() -> None:
    """A renumbered migration that leaves the constant behind would open the gate to a
    replica that reads no confirmed hash."""
    from server.core.paths import MIGRATIONS_DIR

    name = f"{definition_allow.CONFIRM_MIGRATION}_conflict_allowlist_confirmed.sql"
    assert (MIGRATIONS_DIR / name).is_file()
    assert "confirmed_sha256_a" in (MIGRATIONS_DIR / name).read_text()
    assert definition_allow.CONFIRM_MIGRATION > definition_allow.ALLOW_MIGRATION


async def test_the_actor_comes_from_the_token_and_resolved_by_is_named_unused(
    fleet: _Table, admin_of_a: None
) -> None:
    """Fails when a confirm records the body's `resolved_by` as who confirmed, or does
    not name the field as unused; a call that sent none names nothing."""
    out = await _confirm(resolved_by="somebody else")
    assert out.ignored_args == ["resolved_by"]
    assert (await _confirm(resolved_by="")).ignored_args == []
    assert {r["allowed_by"] for r in fleet.allowlisted} == {"process:sa:bot"}
    assert all("somebody else" not in r["reason"] for r in fleet.allowlisted)


# ---- the dispute read

A, B, C = "definition/a", "definition/b", "definition/c"
WEEK = read_cases.WEEK
SIXTY = {"term": "Active user", "body": "Signed in during the last 60 days."}


def _confirmed(key_a: str, value_a: Any, key_b: str, value_b: Any, **over: Any) -> dict[str, Any]:
    """The row of a confirmation made on `value_a` under `key_a` and `value_b` under
    `key_b`, as the exception read returns it."""
    row = {
        "memory_key_a": key_a,
        "memory_key_b": key_b,
        "content_sha256_a": "",
        "content_sha256_b": "",
        "confirmed_sha256_a": served_content_sha256(value_a),
        "confirmed_sha256_b": served_content_sha256(value_b),
        "allowed_at": datetime(2026, 9, 21),
        "allowed_by": "human:ana",
        "reason": "two teams count different windows",
    }
    return {**row, **over}


async def _dispute() -> Any:
    (dispute,) = (await read_cases._read()).disputes
    return dispute


async def test_a_confirmed_pair_reads_confirmed_and_an_edit_of_either_claim_returns_it_to_suspected(
    namespace: dict[str, Any],
) -> None:
    """Fails when a current confirmation leaves its dispute suspected, or when an edit of
    either definition leaves it confirmed: one case per claim, so a read that checks one
    hash fails the other."""
    read_cases._put(namespace, (A, THIRTY), (B, NINETY))
    namespace["allowlist"] = [_confirmed(A, THIRTY, B, NINETY)]
    dispute = await _dispute()
    assert dispute.state == "confirmed"
    assert [c.current for c in dispute.confirmations] == [True]

    for key, value in ((A, THIRTY), (B, NINETY)):
        read_cases._put(namespace, (A, THIRTY), (B, NINETY))
        read_cases._put(namespace, (key, {**value, "body": "Signed in during the last 60 days."}))
        dispute = await _dispute()
        assert dispute.state == "suspected", key
        # The record stays, served as not current.
        assert [c.current for c in dispute.confirmations] == [False], key


def test_three_claims_read_confirmed_only_when_every_open_pair_is_confirmed() -> None:
    """Fails when a confirmation of one pair of three differing claims reads the whole
    dispute as confirmed, when an allowed pair hides a confirmed one, or when a bound
    that ends before the last pair reads anything but suspected."""
    claims = read_cases._claims((A, THIRTY), (B, NINETY), (C, WEEK))
    ab, ac, bc = (domain.pair_of(A, B), domain.pair_of(A, C), domain.pair_of(B, C))

    def state(checks: int = 9, **pairs: Any) -> Any:
        return domain.dispute_state(claims, checks=checks, **pairs)

    assert state(confirmed={ab}) == ("suspected", 2)
    assert state(confirmed={ab, ac}) == ("suspected", 3)
    assert state(confirmed={ab, ac, bc}) == ("confirmed", 3)
    # A confirmed pair beside allowed ones: the name still holds a disagreement.
    assert state(confirmed={ab}, allowed={ac, bc}) == ("confirmed", 3)
    assert state(allowed={ab, ac, bc}) == ("allowed", 3)
    assert state(confirmed={ab, ac, bc}, checks=2) == ("suspected", 2)
    # A pair recorded as both: the allow is read, as before the confirmed set existed.
    assert domain.dispute_state(claims[:2], checks=9, allowed={ab}, confirmed={ab}) == (
        "allowed",
        1,
    )
    # A pair a scope separates needs no record, and a confirmation of it counts for none.
    scoped = read_cases._claims((A, read_cases.FINANCE), (B, read_cases.GROWTH))
    assert domain.dispute_state(scoped, checks=9, confirmed={ab}) == ("alternatives", 1)
    assert domain.CONFIRMED not in domain.BOTH_STAND, "a confirmed dispute waits for a person"


async def test_a_confirmation_is_served_under_confirmations_and_never_under_exceptions(
    namespace: dict[str, Any],
) -> None:
    """Fails when a confirmation is served as an entry of `exceptions`, which every reader
    draws as "both apply", or when a decision that both apply is served as a
    confirmation."""
    read_cases._put(namespace, (A, THIRTY), (B, NINETY), (C, WEEK))
    namespace["allowlist"] = [
        _confirmed(A, THIRTY, B, NINETY),
        read_cases._allowed(A, THIRTY, C, WEEK),
    ]
    dispute = await _dispute()
    assert dispute.state == "suspected"  # b and c differ with nothing recorded
    assert [c.model_dump() for c in dispute.confirmations] == [
        {
            "memory_key_a": A,
            "memory_key_b": B,
            "confirmed_at": datetime(2026, 9, 21),
            "confirmed_by": "human:ana",
            "reason": "two teams count different windows",
            "current": True,
        }
    ]
    assert [(e.memory_key_a, e.memory_key_b) for e in dispute.exceptions] == [(A, C)]
    namespace["allowlist"].append(_confirmed(B, NINETY, C, WEEK))
    dispute = await _dispute()
    assert (dispute.state, len(dispute.confirmations), len(dispute.exceptions)) == (
        "confirmed",
        2,
        1,
    )


async def test_a_reader_that_selects_only_the_content_hashes_reads_a_confirmation_as_suspected(
    fleet: _Table, admin_of_a: None
) -> None:
    """The read a build one release behind makes: it selects the two content hashes and
    takes a row that holds both for an allowed pair. Fails when the row a confirm writes
    holds a content hash, which that build would serve as "both apply"."""
    await _confirm()
    [row] = fleet.allowlisted
    behind = {k: row[k] for k in ("memory_key_a", "memory_key_b", "allowed_at", "allowed_by")}
    content = (row["content_sha256_a"], row["content_sha256_b"])
    assert content == ("", "")
    # That build's rule: a pair without both content hashes is no decision.
    recorded = domain.PairException(
        **behind, content_sha256_a=content[0], content_sha256_b=content[1], reason=row["reason"]
    )
    claims = read_cases._claims((KEY_A, NINETY), (KEY_B, THIRTY))
    by_key = {c.memory_key: c for c in claims}
    assert not all(content) and not domain.holds(recorded, by_key)
    assert domain.dispute_state(claims, checks=9, allowed=set()) == ("suspected", 1)


async def test_a_row_with_both_kinds_of_hash_is_no_decision(namespace: dict[str, Any]) -> None:
    """Fails when a row that holds a content hash and a confirmed hash, which no path
    writes, is read as an allow or as a confirmation."""
    one, other = served_content_sha256(THIRTY), served_content_sha256(NINETY)
    rule = domain.recorded_decision
    assert rule((one, other), ("", "")) == "allow"
    assert rule(("", ""), (one, other)) == "confirm"
    assert rule(("", ""), ("", "")) is None
    for content, confirmed in (
        ((one, other), (one, other)),
        ((one, ""), (one, other)),
        ((one, other), ("", other)),
        ((one, ""), ("", other)),
        (("", ""), (one, "")),
        ((one, ""), ("", "")),
    ):
        assert rule(content, confirmed) is None, (content, confirmed)
    read_cases._put(namespace, (A, THIRTY), (B, NINETY))
    mixed = {"content_sha256_a": one, "content_sha256_b": other}
    namespace["allowlist"] = [_confirmed(A, THIRTY, B, NINETY, **mixed)]
    dispute = await _dispute()
    assert (dispute.state, dispute.exceptions, dispute.confirmations) == ("suspected", [], [])


# ---- the statements, on the table as schema.sql has it


@pytest.fixture
def stored(tmp_path: Path, fleet: _Table, monkeypatch: pytest.MonkeyPatch) -> KeptCH:
    """loom.conflict_allowlist on clickhouse-local, written by the handlers' own inserts
    and read by the store's own statements."""
    ch = KeptCH(tmp_path / "ch", ddl("conflict_allowlist"))

    async def insert(rows: list[dict[str, Any]], **_: Any) -> None:
        await ch.insert("loom.conflict_allowlist", rows)

    # The pair's version column counts seconds: each decision of a case in its own.
    times = (datetime(2026, 9, 12, 8, 0, second) for second in range(1, 60))
    monkeypatch.setattr(conflicts_ops, "naive_utc_now", lambda: next(times))
    monkeypatch.setattr(conflicts_repo, "allowlist_insert", insert)
    monkeypatch.setattr(conflicts_repo, "_default_client", lambda: ch)
    return ch


async def _pairs(ch: KeptCH) -> list[tuple[str | None, bool]]:
    """What each live row of namespace `a` decides, and whether it is live."""
    rows = await ch.query_all(
        "SELECT content_sha256_a, content_sha256_b, confirmed_sha256_a, confirmed_sha256_b, "
        "tombstoned_at FROM loom.conflict_allowlist FINAL "
        "WHERE org = 'acme' AND namespace = 'a' ORDER BY memory_key_a, memory_key_b"
    )
    return [(_decides(r), r["tombstoned_at"] is None) for r in rows]


async def _listed() -> list[tuple[str, str]]:
    out = await conflicts_ops.handle_conflicts_allowlist_list(
        ConflictsAllowlistListInput(org="acme", namespace="a")
    )
    return [(r.memory_key_a, r.memory_key_b) for r in out.rows]


@needs_clickhouse
async def test_a_confirmation_exempts_no_write_and_is_not_listed_as_an_exception(
    stored: KeptCH, admin_of_a: None
) -> None:
    """Fails when the pair read a write makes, or the exception list, returns a
    confirmation: the first would exempt the two keys from the conflict check."""
    await _confirm()
    assert await _pairs(stored) == [("confirm", True)]
    for key in (KEY_A, KEY_B):
        assert await conflicts_repo.allowlisted_peers("acme", "a", key, ch=stored) == {}
    assert await _listed() == []
    # The dispute read does select it, with its confirmed hashes.
    [row] = await definition_exceptions("acme", "a", [KEY_A, KEY_B], ch=stored)
    assert _hashes(row) == ("", "", _sha(NINETY), _sha(THIRTY))
    # An allow of the same pair is an exception again, for the two texts it read.
    await _allow_both(reason="later")
    assert await conflicts_repo.allowlisted_peers("acme", "a", KEY_A, ch=stored) == {
        KEY_B: (_sha(NINETY), _sha(THIRTY))
    }
    assert await _listed() == [(KEY_A, KEY_B)]


@needs_clickhouse
async def test_a_confirm_replaces_an_allow_and_an_allow_replaces_a_confirm(
    stored: KeptCH, admin_of_a: None
) -> None:
    """Fails when a pair holds an allow and a confirmation at once: the later write is
    the pair's one live row, with the hashes of its own kind only."""
    await _allow_both()
    assert await _pairs(stored) == [("allow", True)]
    await _confirm()
    assert await _pairs(stored) == [("confirm", True)]
    # The allow's row is older, not gone: neither read may return it.
    assert await conflicts_repo.allowlisted_peers("acme", "a", KEY_A, ch=stored) == {}
    assert await _listed() == []
    await _allow_both(reason="both stand after all")
    assert await _pairs(stored) == [("allow", True)]


@needs_clickhouse
async def test_a_marked_allow_under_the_same_keys_replaces_a_confirmation_with_an_exception_by_key(
    stored: KeptCH, fleet: _Table, admin_of_a: None
) -> None:
    """Fails when an allow that settles a marked conflict between the rows under the two
    keys leaves the confirmation live, or writes a row that still holds its hashes."""
    await _confirm()
    _flag_as_peers(fleet, D_EARLY, D_LATE, status="conflicted")
    settled = await _allow_both()
    assert settled.resolved is True and fleet.activated == [D_EARLY, D_LATE]
    [row] = await definition_exceptions("acme", "a", [KEY_A, KEY_B], ch=stored)
    assert _hashes(row) == ("", "", "", "")
    assert await conflicts_repo.allowlisted_peers("acme", "a", KEY_A, ch=stored) == {
        KEY_B: ("", "")
    }
    assert await _listed() == [(KEY_A, KEY_B)]


@needs_clickhouse
async def test_allowlist_remove_withdraws_a_confirmation(stored: KeptCH, admin_of_a: None) -> None:
    """Fails when `conflicts.allowlist_remove` answers that a confirmed pair is no pair,
    or leaves its row live for the dispute read."""
    await _confirm()

    async def remove(key_a: str, key_b: str) -> bool:
        body = ConflictsAllowlistRemoveInput(
            org="acme", namespace="a", memory_key_a=key_a, memory_key_b=key_b, reason="rethink"
        )
        return (await conflicts_ops.handle_conflicts_allowlist_remove(body)).removed

    assert await remove(KEY_B, KEY_A) is True
    assert await _pairs(stored) == [("confirm", False)]
    assert await definition_exceptions("acme", "a", [KEY_A, KEY_B], ch=stored) == []
    assert await remove(KEY_A, KEY_B) is False
