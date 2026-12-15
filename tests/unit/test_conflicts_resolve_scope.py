"""conflicts.resolve acts only on rows of the body's namespace.

The transport admits the ADMIN of the body's `namespace`, or the agent that owns
it, and a conflict is
surfaced within one namespace, so every row the resolve reads, retires,
re-activates or pairs in the allowlist is read and written there. A target
elsewhere reads like an unknown id: resolved=False, nothing written; a peer
elsewhere is left as it is.

`peer_id` narrows a resolve to one peer. A peer_id outside the target's
conflict_with answers resolved=False rather than widening to every peer.

An allow whose `peer_id` is outside the target's conflict_with is a decision about two
definitions of one name: it changes no memory and allowlists the pair with the content
hash of each, in key order, under the token's actor. It checks the admin role itself:
the agent that owns the namespace settles its conflicts and records no such decision.

The repository is faked as one table keyed by memory_id.
"""

from __future__ import annotations

from collections.abc import Iterator
from dataclasses import dataclass, field
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any

import pytest

from server.auth.context import set_current_auth
from server.auth.jwt import AuthInfo
from server.core.ch import sequential_reads_active
from server.core.errors import OverloadedError, PreconditionFailedError, ValidationError
from server.core.hashing import served_content_sha256
from server.memory.api.models_conflicts import ConflictsResolveInput
from server.memory.app import conflicts_ops as h
from server.memory.app import definition_allow
from server.memory.store import MemoryRow

T_OWN, P_OWN, P_OWN2 = (f"1111111{i}-1111-1111-1111-111111111111" for i in range(3))
T_FOREIGN, P_FOREIGN = (f"2222222{i}-2222-2222-2222-222222222222" for i in range(2))
T_MIXED = "55555555-5555-5555-5555-555555555555"
# Two definitions of one name whose texts differ, one of another name, and one an agent
# saved under its own name. `D_LATE`'s key sorts before `D_EARLY`'s.
D_EARLY, D_LATE, D_OTHER, D_AGENT = (f"6666666{i}-6666-6666-6666-666666666666" for i in range(4))
THIRTY = {"term": "Active user", "body": "Signed in during the last 30 days."}
NINETY = {"term": "active  USER", "body": "Signed in during the last 90 days."}
CHURN = {"term": "Churn", "body": "Cancelled."}
# The own namespace of agent `a` of the workload trust `fleet`, and the same two
# definitions of "active user" in it.
HOME = "fleet-a"
H_EARLY, H_LATE = (f"7777777{i}-7777-7777-7777-777777777777" for i in range(2))


def _definition(
    memory_id: str, key: str, value: Any, *, agent: str = "-", namespace: str = "a"
) -> dict[str, Any]:
    head = MemoryRow(
        memory_id=memory_id,
        org="acme",
        namespace=namespace,
        agent=agent,
        user_id="-",
        session_id="-",
        memory_key=key,
        memory_type="definition",
        value=value,
        confidence=1.0,
        version=1,
        pinned=False,
        created_at=datetime(2026, 9, 12, tzinfo=UTC),
        expires_at=None,
    )
    return {"namespace": namespace, "key": key, "conflict_with": [], "head": head}


@dataclass
class _Table:
    rows: dict[str, dict[str, Any]] = field(default_factory=dict)
    retired: list[str] = field(default_factory=list)
    # Per write that retired rows, the row a revise superseded them behind ("" for the
    # tombstone of a contract).
    behind: list[str] = field(default_factory=list)
    activated: list[str] = field(default_factory=list)
    allowlisted: list[dict[str, Any]] = field(default_factory=list)
    count_reads_consistent: list[bool] = field(default_factory=list)
    # The authority holds no live head for these.
    deleted: set[str] = field(default_factory=set)
    # The lowest schema version a live replica runs.
    fleet: int = definition_allow.ALLOW_MIGRATION
    # How each definition's head was read.
    head_reads: list[dict[str, Any]] = field(default_factory=list)
    # The live allowed pairs with the hashes each holds, and the pairs an allow read.
    live_pairs: dict[tuple[str, str], tuple[str, str]] = field(default_factory=dict)
    pair_reads: list[list[tuple[str, str]]] = field(default_factory=list)


@pytest.fixture
def table(monkeypatch: pytest.MonkeyPatch) -> _Table:
    from server.memory.store import conflicts as repo

    t = _Table(
        rows={
            T_OWN: {"namespace": "a", "key": "deploy_day", "conflict_with": [P_OWN, P_OWN2]},
            # A peer names each target it is flagged against: T_MIXED's peers name it too.
            P_OWN: {"namespace": "a", "key": "deploy_day_2", "conflict_with": [T_OWN, T_MIXED]},
            P_OWN2: {"namespace": "a", "key": "deploy_day_3", "conflict_with": [T_OWN]},
            T_FOREIGN: {"namespace": "b", "key": "payroll", "conflict_with": [P_FOREIGN]},
            P_FOREIGN: {
                "namespace": "b",
                "key": "payroll_2",
                "conflict_with": [T_FOREIGN, T_MIXED],
            },
            # A target in the caller's namespace whose conflict set reaches into b.
            T_MIXED: {"namespace": "a", "key": "salary", "conflict_with": [P_OWN, P_FOREIGN]},
            D_EARLY: _definition(D_EARLY, "definition/zz-active-user", THIRTY),
            D_LATE: _definition(D_LATE, "definition/active-user-finance", NINETY),
            D_OTHER: _definition(D_OTHER, "definition/churn", CHURN),
            D_AGENT: _definition(D_AGENT, "definition/active-user-bot", NINETY, agent="bot"),
            H_EARLY: _definition(H_EARLY, "definition/zz-active-user", THIRTY, namespace=HOME),
            H_LATE: _definition(H_LATE, "definition/active-user-finance", NINETY, namespace=HOME),
        }
    )

    def _in(namespace: str, ids: list[str]) -> list[str]:
        return [i for i in ids if i in t.rows and t.rows[i]["namespace"] == namespace]

    async def _settle(
        org: str,
        *,
        namespace: str,
        retire: list[str],
        activate: list[str],
        superseded_by: str = "",
        **_: Any,
    ) -> list[dict[str, Any]]:
        t.retired.extend(_in(namespace, retire))
        t.activated.extend(_in(namespace, activate))
        if retire:
            t.behind.append(superseded_by)
        return [{"memory_id": i} for i in _in(namespace, retire)]

    async def _count(org: str, namespace: str, **_: Any) -> tuple[int, int]:
        t.count_reads_consistent.append(sequential_reads_active())
        decided = {*t.retired, *t.activated}
        n = sum(
            1
            for i, r in t.rows.items()
            if r["namespace"] == namespace and "head" not in r and i not in decided
        )
        return n, 0

    async def _allow(rows: list[dict[str, Any]], **_: Any) -> None:
        t.allowlisted.extend(rows)

    async def _pairs(
        org: str, namespace: str, pairs: list[tuple[str, str]]
    ) -> dict[tuple[str, str], tuple[str, str]]:
        if pairs:  # as the store: no pair, no statement
            t.pair_reads.append(list(pairs))
        return {p: t.live_pairs[p] for p in pairs if p in t.live_pairs}

    async def _get_by_id(memory_id: str, *, namespace: str | None = None, **how: Any) -> Any:
        row = t.rows.get(memory_id)
        if row is None or namespace not in (None, row["namespace"]) or memory_id in t.deleted:
            return None
        if "head" in row:
            # A definition: no conflict marks it unless a case flags its head.
            t.head_reads.append(how)
            return row["head"]
        return SimpleNamespace(
            memory_id=memory_id,
            memory_key=row["key"],
            namespace=row["namespace"],
            status="conflicted",
            conflict_with=row["conflict_with"],
            value=f"the text under {row['key']}",
            sensitivity="",
        )

    async def _fleet_at(_ch: Any, migration: int) -> bool:
        return t.fleet >= migration

    monkeypatch.setattr("server.memory.store.get_by_id", _get_by_id)
    monkeypatch.setattr("server.auth.machines.fleet_at", _fleet_at)
    monkeypatch.setattr(definition_allow, "get_client", lambda: None)
    monkeypatch.setattr(repo, "settle", _settle)
    monkeypatch.setattr(repo, "allowlist_insert", _allow)
    monkeypatch.setattr(repo, "allowlist_pairs", _pairs)
    monkeypatch.setattr(repo, "count_review", _count)

    async def backlog(org: str, namespace: str, **_: Any) -> dict[str, dict[str, int]]:
        return {}

    monkeypatch.setattr(repo, "count_conflict_backlog", backlog)
    h.reset_conflicts_count_cache()
    return t


@pytest.fixture
def admin_of_a() -> Iterator[None]:
    set_current_auth(
        AuthInfo(
            subject="sa:bot",
            org="acme",
            namespaces=["a"],
            roles=(),
            is_service_account=True,
            ns_roles=(("a", "admin"),),
        )
    )
    try:
        yield
    finally:
        set_current_auth(None)


def _resolve(
    memory_id: str, decision: str, peer_id: str | None = None, *, namespace: str = "a", **more: Any
) -> Any:
    body = {"reason": "checked", "resolved_by": "ops", **more}
    return h.handle_conflicts_resolve(
        ConflictsResolveInput(
            org="acme",
            namespace=namespace,
            memory_id=memory_id,
            decision=decision,  # type: ignore[arg-type]
            peer_id=peer_id,
            **body,
        )
    )


def _sha(value: Any) -> str:
    return served_content_sha256(value)


def _allow_both(memory_id: str = D_EARLY, peer_id: str = D_LATE, **more: Any) -> Any:
    """An allow of the two definitions of "active user", with the hashes of their texts."""
    hashes = {"approved_sha256": _sha(THIRTY), "peer_approved_sha256": _sha(NINETY)}
    return _resolve(memory_id, "allow", peer_id, **{**hashes, **more})


async def test_revise_supersedes_the_peers_behind_the_winner_and_reactivates_it(
    table: _Table, admin_of_a: None
) -> None:
    out = await _resolve(T_OWN, "revise")
    assert out.resolved is True
    assert table.retired == [P_OWN, P_OWN2] and table.activated == [T_OWN]
    assert table.behind == [T_OWN]
    assert out.affected_memory_ids == [P_OWN, P_OWN2, T_OWN]


@pytest.mark.parametrize(
    ("decision", "retired"), [("revise", [P_OWN, P_OWN2]), ("contract", [T_OWN])]
)
async def test_a_resolve_is_a_persons_decision_and_never_asks_the_rows_standing(
    table: _Table,
    admin_of_a: None,
    monkeypatch: pytest.MonkeyPatch,
    decision: str,
    retired: list[str],
) -> None:
    # Standing narrows what Loom retires on its own; a resolve names the row to keep.
    from server.memory.app import standing as row_standing
    from server.memory.domain import standing

    def asked(*a: Any, **k: Any) -> Any:
        raise AssertionError("an explicit resolve consulted standing")

    for module, name in ((standing, "outranks"), (standing, "of_row"), (row_standing, "behind")):
        monkeypatch.setattr(module, name, asked)
    out = await _resolve(T_OWN, decision)
    assert out.resolved is True and table.retired == retired


async def test_contract_tombstones_the_target_and_restores_its_peers(
    table: _Table, admin_of_a: None
) -> None:
    out = await _resolve(T_OWN, "contract")
    assert table.retired == [T_OWN] and table.activated == [P_OWN, P_OWN2]
    assert table.behind == [""]
    assert out.affected_memory_ids == [T_OWN, P_OWN, P_OWN2]


async def test_allow_reactivates_all_and_records_each_pair_in_key_order(
    table: _Table, admin_of_a: None
) -> None:
    await _resolve(T_OWN, "allow")
    assert table.retired == [] and table.activated == [T_OWN, P_OWN, P_OWN2]
    pairs = [(r["memory_key_a"], r["memory_key_b"]) for r in table.allowlisted]
    assert pairs == [("deploy_day", "deploy_day_2"), ("deploy_day", "deploy_day_3")]
    assert all(r["namespace"] == "a" for r in table.allowlisted)


async def test_a_named_peer_narrows_the_resolve_to_that_peer(
    table: _Table, admin_of_a: None
) -> None:
    await _resolve(T_OWN, "revise", peer_id=P_OWN2)
    assert table.retired == [P_OWN2] and table.activated == [T_OWN]


async def test_an_unknown_target_resolves_nothing(table: _Table, admin_of_a: None) -> None:
    out = await _resolve("33333333-3333-3333-3333-333333333333", "contract")
    assert out.resolved is False and out.affected_memory_ids == []
    assert table.retired == table.activated == []


@pytest.mark.parametrize("decision", ["revise", "contract", "allow"])
async def test_a_row_outside_the_callers_namespace_reads_like_an_unknown_id(
    table: _Table, admin_of_a: None, decision: str
) -> None:
    out = await _resolve(T_FOREIGN, decision)
    assert out.resolved is False and out.affected_memory_ids == []
    assert table.retired == table.activated == [] and table.allowlisted == []


async def test_a_peer_id_outside_the_conflict_set_resolves_nothing(
    table: _Table, admin_of_a: None
) -> None:
    out = await _resolve(T_OWN, "revise", peer_id="44444444-4444-4444-4444-444444444444")
    assert out.resolved is False and out.affected_memory_ids == []
    assert table.retired == table.activated == []


@pytest.mark.parametrize("decision", ["revise", "contract", "allow"])
async def test_a_peer_outside_the_body_namespace_is_never_written(
    table: _Table, admin_of_a: None, decision: str
) -> None:
    """A conflict is surfaced within one namespace: a peer id another namespace holds
    (a restored copy keeps the ids) is not the resolve's to write."""
    out = await _resolve(T_MIXED, decision)
    assert out.resolved is True and P_FOREIGN not in out.affected_memory_ids
    assert P_FOREIGN not in {*table.retired, *table.activated}


async def test_a_target_outside_the_body_namespace_resolves_nothing(
    table: _Table, admin_of_a: None
) -> None:
    # The body names namespace a and the row lives in b.
    out = await _resolve(T_FOREIGN, "contract")
    assert out.resolved is False and table.retired == []


async def test_a_mixed_conflict_writes_only_the_body_namespace(
    table: _Table, admin_of_a: None
) -> None:
    out = await _resolve(T_MIXED, "revise")
    assert out.resolved is True and table.retired == [P_OWN]


async def test_a_resolve_answers_the_namespaces_conflicted_count_after_its_writes(
    table: _Table, admin_of_a: None
) -> None:
    out = await _resolve(T_OWN, "revise")
    assert out.resolved is True
    # T_OWN is active and its two peers superseded: T_MIXED is the one left in a.
    assert out.total == 1


async def test_the_count_after_a_resolve_reads_its_own_writes(
    table: _Table, admin_of_a: None
) -> None:
    # A replica that has not applied the writes yet would answer a stale count that is
    # then cached for a minute.
    assert (await _resolve(T_OWN, "revise")).resolved is True
    assert table.count_reads_consistent == [True]


async def test_a_count_that_fails_after_the_writes_still_answers_the_applied_resolve(
    table: _Table, admin_of_a: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.memory.store import conflicts as repo

    async def _count_fails(*_: Any, **__: Any) -> tuple[int, int]:
        raise RuntimeError("ClickHouse unavailable")

    monkeypatch.setattr(repo, "count_review", _count_fails)
    out = await _resolve(T_OWN, "revise")
    assert out.resolved is True and out.total is None
    assert table.retired == [P_OWN, P_OWN2] and table.activated == [T_OWN]


async def test_a_target_the_authority_deleted_resolves_nothing(
    table: _Table, admin_of_a: None
) -> None:
    """The authority's head decides, whatever a copy that trails it still holds."""
    table.deleted.add(T_OWN)
    out = await _resolve(T_OWN, "revise")
    assert out.resolved is False and table.retired == [] and table.activated == []


async def test_allow_records_both_hashes_for_two_definitions_of_one_name(
    table: _Table, admin_of_a: None
) -> None:
    """Fails when the allow of two unmarked definitions writes nothing, changes a
    memory's status, or records the pair without the hash of either text."""
    out = await _allow_both(reason="  finance counts a longer window  ")
    assert out.resolved is True and out.decision == "allow"
    assert out.affected_memory_ids == [] and out.total is None and out.resolved_at is not None
    assert table.retired == table.activated == []
    [row] = table.allowlisted
    assert (row["org"], row["namespace"], row["tombstoned_at"]) == ("acme", "a", None)
    assert (row["memory_key_a"], row["memory_key_b"]) == (
        "definition/active-user-finance",
        "definition/zz-active-user",
    )
    assert {row["content_sha256_a"], row["content_sha256_b"]} == {_sha(THIRTY), _sha(NINETY)}
    assert row["reason"] == "finance counts a longer window"
    assert row["allowed_at"] == out.resolved_at
    # Each head feeds the hash check: read past a lagging replica. The handler reads the
    # target to see that it names no such peer, and the decision reads both rows itself.
    assert [(r["strong"], r["fresh"]) for r in table.head_reads] == [(True, True)] * 3


async def test_allow_refuses_two_definitions_that_share_no_name(
    table: _Table, admin_of_a: None
) -> None:
    """Fails when two definitions of different names can be allowed as one dispute."""
    with pytest.raises(ValidationError, match="share no name"):
        await _allow_both(peer_id=D_OTHER, peer_approved_sha256=_sha(CHURN))
    assert table.allowlisted == []


async def test_an_edit_before_the_decision_refuses_it(table: _Table, admin_of_a: None) -> None:
    """Fails when a decision made on a text that was edited since is recorded. The refusal
    carries both current hashes, and a call without hashes approves nothing."""
    edited = {**NINETY, "body": "Signed in during the last 60 days."}
    table.rows[D_LATE]["head"] = table.rows[D_LATE]["head"].model_copy(update={"value": edited})
    for hashes in ({}, {"approved_sha256": "", "peer_approved_sha256": ""}):
        with pytest.raises(PreconditionFailedError) as refused:
            await _allow_both(**hashes)
        assert refused.value.status_code == 409
        assert refused.value.extra == {
            "current_sha256": _sha(THIRTY),
            "peer_current_sha256": _sha(edited),
        }
    assert table.allowlisted == []
    out = await _allow_both(peer_approved_sha256=_sha(edited))
    assert out.resolved is True and len(table.allowlisted) == 1


async def test_the_actor_comes_from_the_token(table: _Table, admin_of_a: None) -> None:
    """Fails when an allow, of two definitions or of marked rows, records the body's
    `resolved_by` as who allowed it, or does not name the field as unused."""
    out = await _allow_both(resolved_by="somebody else")
    marked = await _resolve(T_OWN, "allow", resolved_by="somebody else", reason="")
    assert out.ignored_args == marked.ignored_args == ["resolved_by"]
    assert len(table.allowlisted) == 3
    assert {r["allowed_by"] for r in table.allowlisted} == {"process:sa:bot"}
    assert all("somebody else" not in r["reason"] for r in table.allowlisted)
    # A resolve that retires still records the body's name beside its reason.
    assert (await _resolve(T_MIXED, "revise")).ignored_args == []


async def test_the_hashes_follow_the_key_order(table: _Table, admin_of_a: None) -> None:
    """Fails when the hashes are stored in the order the call names the two definitions:
    the read compares `content_sha256_a` with the definition under `memory_key_a`."""
    await _allow_both()
    swapped = {"approved_sha256": _sha(NINETY), "peer_approved_sha256": _sha(THIRTY)}
    await _allow_both(D_LATE, D_EARLY, **swapped)
    assert len(table.allowlisted) == 2
    for row in table.allowlisted:
        assert (row["memory_key_a"], row["content_sha256_a"]) == (
            "definition/active-user-finance",
            _sha(NINETY),
        )
        assert (row["memory_key_b"], row["content_sha256_b"]) == (
            "definition/zz-active-user",
            _sha(THIRTY),
        )


async def test_an_empty_reason_is_refused_for_definitions(table: _Table, admin_of_a: None) -> None:
    """Fails when two definitions are allowed with no stated reason."""
    for reason in ("", "   "):
        with pytest.raises(ValidationError, match="states its reason"):
            await _allow_both(reason=reason)
    assert table.allowlisted == []


@pytest.mark.parametrize("peer_id", [D_AGENT, P_OWN])
async def test_allow_refuses_a_row_that_is_no_namespace_wide_definition(
    table: _Table, admin_of_a: None, peer_id: str
) -> None:
    """Fails when a definition an agent saved under its own name, or a row of another
    type, can be allowed against a namespace-wide definition."""
    table.rows[P_OWN]["head"] = table.rows[D_LATE]["head"].model_copy(
        update={"memory_id": P_OWN, "memory_type": "semantic", "memory_key": "deploy_day_2"}
    )
    with pytest.raises(ValidationError, match="peer_id names no live namespace-wide definition"):
        await _allow_both(peer_id=peer_id)
    assert table.allowlisted == []


async def test_allow_refuses_two_definitions_whose_texts_agree(
    table: _Table, admin_of_a: None
) -> None:
    """Fails when two definitions that say the same, which are no dispute, are allowed."""
    same = {"term": "ACTIVE user", "body": "signed in  during the last 30 days."}
    table.rows[D_LATE]["head"] = table.rows[D_LATE]["head"].model_copy(update={"value": same})
    with pytest.raises(ValidationError, match="say the same"):
        await _allow_both(peer_approved_sha256=_sha(same))
    assert table.allowlisted == []


@pytest.mark.parametrize("decision", ["revise", "contract"])
async def test_a_revise_or_a_contract_decides_nothing_on_two_unmarked_definitions(
    table: _Table, admin_of_a: None, decision: str
) -> None:
    """Fails when a revise or a contract of two unmarked definitions writes anything."""
    out = await _resolve(D_EARLY, decision, D_LATE)
    assert out.resolved is False
    assert table.retired == table.activated == [] and table.allowlisted == []


async def test_an_unknown_definition_resolves_nothing(table: _Table, admin_of_a: None) -> None:
    """Fails when an allow that names a row deleted in the authority, or one in another
    namespace, answers anything but an unknown memory."""
    table.deleted.add(D_LATE)
    assert (await _allow_both()).resolved is False
    assert (await _allow_both(peer_id=P_FOREIGN)).resolved is False
    assert table.allowlisted == []


async def test_a_caller_below_admin_of_the_namespace_reads_an_unknown_memory(
    table: _Table,
) -> None:
    """Fails when the allow of two definitions relies on the transport's role check: a
    writer of the namespace must get the answer for an unknown memory, and no row."""
    set_current_auth(
        AuthInfo(
            subject="sa:writer",
            org="acme",
            namespaces=["a"],
            roles=(),
            is_service_account=True,
            ns_roles=(("a", "writer"),),
        )
    )
    try:
        out = await _allow_both()
    finally:
        set_current_auth(None)
    # The handler read the target; the decision read no definition for this caller.
    assert out.resolved is False and table.allowlisted == [] and len(table.head_reads) == 1


@pytest.fixture
def owning_agent(monkeypatch: pytest.MonkeyPatch) -> Iterator[AuthInfo]:
    """Agent `a` of trust `fleet`, as its exchange mints it: its own namespace as a
    writer's, while the owner's admin grant there is live."""
    from server.core import grant_cache
    from server.operations.base import grant_rank

    async def grant_map(org: str, subject: str) -> grant_cache.GrantMap:
        ranks = {HOME: grant_rank("admin")} if subject == "sa:fleet:a" else {}
        return grant_cache.GrantMap(ranks=ranks)

    monkeypatch.setattr(grant_cache, "grant_map", grant_map)
    auth = AuthInfo(
        subject="sa:fleet:a",
        org="acme",
        namespaces=(HOME,),
        roles=(),
        is_service_account=True,
        ns_roles=((HOME, "writer"),),
        parent_subjects=("sa:fleet",),
    )
    set_current_auth(auth)
    try:
        yield auth
    finally:
        set_current_auth(None)


def _flag_as_peers(table: _Table, first: str, second: str, *, status: str) -> None:
    """Make the two definitions name each other in `conflict_with`, with `status`."""
    for own, peer in ((first, second), (second, first)):
        marked = {"status": status, "conflict_with": [peer]}
        table.rows[own]["head"] = table.rows[own]["head"].model_copy(update=marked)


async def test_the_owning_agent_records_no_decision_about_two_definitions(
    table: _Table, owning_agent: AuthInfo
) -> None:
    """Fails when the agent of a workload trust, which the transports admit to
    conflicts.resolve on its own namespace with a writer's token, records that two
    unmarked definitions both apply, or when the pair it allows while settling a
    conflict between the same two holds a hash a dispute would read. The pair's keys
    both start with `definition/`, so it is an exception by key whoever settles it."""
    from server.code.app.member_writes import authorize_op
    from server.operations.registry import OPERATIONS_BY_NAME

    # The transports' gate admits the call, so only the decision's own check refuses it.
    resolve = OPERATIONS_BY_NAME["conflicts.resolve"]
    await authorize_op(owning_agent, resolve, org="acme", namespace=HOME)
    out = await _allow_both(H_EARLY, H_LATE, namespace=HOME)
    assert (out.resolved, out.affected_memory_ids, out.total) == (False, [], None)
    assert table.allowlisted == [] and table.activated == []

    # Flagged against each other, the two are a conflict the agent settles. The pair
    # holds no hash, so it allows no definition dispute.
    _flag_as_peers(table, H_EARLY, H_LATE, status="conflicted")
    settled = await _allow_both(H_EARLY, H_LATE, namespace=HOME)
    assert settled.resolved is True and table.activated == [H_EARLY, H_LATE]
    [pair] = table.allowlisted
    assert (pair["content_sha256_a"], pair["content_sha256_b"]) == ("", "")
    assert table.pair_reads == [], "a pair that records no hash reads no live pair"
    assert (pair["namespace"], pair["allowed_by"]) == (HOME, "process:sa:fleet:a")
    assert settled.ignored_args == ["resolved_by", "approved_sha256", "peer_approved_sha256"]


async def test_a_peer_the_target_names_stays_on_the_conflict_path(
    table: _Table, admin_of_a: None
) -> None:
    """Fails when an allow that names a peer of the target's `conflict_with` is taken
    for a decision about two definitions: the two were a conflict, it is settled, and
    the resolve answers for the conflict and records nothing."""
    _flag_as_peers(table, D_EARLY, D_LATE, status="active")
    out = await _allow_both()
    assert out.resolved is False and out.ignored_args == []
    assert table.allowlisted == [] and table.activated == []


async def test_an_allow_waits_for_every_replica_to_read_the_hashes(
    table: _Table, admin_of_a: None
) -> None:
    """Fails when a decision is recorded while a live replica would still serve the pair
    as an open dispute. A refusal that names a cause in the request comes first."""
    table.fleet = definition_allow.ALLOW_MIGRATION - 1
    with pytest.raises(OverloadedError) as refused:
        await _allow_both()
    assert refused.value.extra == {"retry_after_s": 30} and table.allowlisted == []
    with pytest.raises(ValidationError):
        await _allow_both(reason="")
    # An allow of marked rows is not held: a replica that does not read its hashes
    # exempts the pair by key, as every pair was before.
    assert (await _resolve(T_OWN, "allow")).resolved is True
    assert all(r["content_sha256_a"] and r["content_sha256_b"] for r in table.allowlisted)


def test_the_allow_gate_names_its_migration_file() -> None:
    """A renumbered migration that leaves the constant behind would open the gate to a
    replica that reads no hash."""
    from server.core.paths import MIGRATIONS_DIR

    name = f"{definition_allow.ALLOW_MIGRATION}_conflict_allowlist_hashes.sql"
    assert (MIGRATIONS_DIR / name).is_file()
    assert "content_sha256_a" in (MIGRATIONS_DIR / name).read_text()
