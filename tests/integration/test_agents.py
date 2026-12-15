"""Agents a workload trust tells apart, against a real ClickHouse and Keeper:
two first exchanges at once make one namespace, and a name the trust did not
make is never reached."""

from __future__ import annotations

import asyncio
import uuid
from typing import Any

import pytest

from server.auth import agents, machines
from server.core.ch import get_client, own_write_reads
from server.core.ratelimit import Limit, get_limiter
from tests.integration._resources import unique_org

pytestmark = pytest.mark.asyncio


@pytest.fixture(autouse=True)
async def ch() -> Any:
    client = get_client()
    await client.connect()
    yield client
    await client.disconnect()


def _row(**changed: Any) -> Any:
    return {
        "name": f"fleet{uuid.uuid4().hex[:6]}",
        "org": unique_org("agents"),
        "ns_roles": [],
        "public_keys": "",
        "issuer": "https://issuer.example",
        "audience": "loom",
        "claims": {"tenant_id": "t1"},
        "agent_claim": "agent_id",
        "jwks_uri": "",
        "max_token_s": 3600,
        "max_agents": 1000,
        "max_access_token_s": machines.TOKEN_TTL,
        "platform_admin": False,
        **changed,
    }


async def _trust(**changed: Any) -> machines.Machine:
    """A trust, saved: `ensure_namespace` reads it again under its claim before it writes."""
    m = _row(**changed)
    await machines.save(m, by="it")
    return m


async def test_two_first_exchanges_make_one_namespace(ch: Any) -> None:
    m = await _trust()
    made = await asyncio.gather(*(agents.ensure_namespace(m, "a1") for _ in range(3)))
    assert set(made) == {f"{m['name']}-a1"}
    with own_write_reads():
        rows = await ch.query_all(
            "SELECT owner_email, tags FROM loom.namespaces FINAL "
            "WHERE org = {org:String} AND namespace = {ns:String}",
            params={"org": m["org"], "ns": made[0]},
        )
    assert [(r["owner_email"], list(r["tags"])) for r in rows] == [
        (f"sa:{m['name']}:a1", [f"machine:{m['name']}"])
    ]


async def test_a_namespace_someone_else_made_is_not_reached(ch: Any) -> None:
    from server.auth.self_signup import provision_account

    m = await _trust()
    await provision_account(
        org=m["org"], namespace=f"{m['name']}-a1", subject="lee", contact_email="lee@acme.io"
    )
    with pytest.raises(machines.Refused, match="not this trust's"):
        await agents.ensure_namespace(m, "a1")


async def test_a_lookup_over_its_budget_does_not_stop_the_agent(ch: Any) -> None:
    """A `namespace.get` of the agent's name before its first exchange, run over its
    latency budget, writes this row under the name."""
    from server.observability import events_stream

    m = await _trust()
    ns = f"{m['name']}-a1"
    reading = events_stream.to_event(
        events_stream.BUDGET_VIOLATION_KIND,
        {
            "event_type": "budget.violated",
            "org": m["org"],
            "namespace": ns,
            "actor": "control-plane",
            "operation": "namespace.get",
            "elapsed_ms": 45,
            "budget_ms": 30,
        },
    )
    await ch.insert(events_stream.TABLE, [reading], settings=dict(events_stream.COMMITTED))
    with own_write_reads():
        held = await ch.query_one(
            "SELECT count() AS n FROM loom.events WHERE org = {org:String} AND namespace = {ns:String}",
            params={"org": m["org"], "ns": ns},
        )
    assert held["n"] == 1
    assert await agents.ensure_namespace(m, "a1") == ns
    with own_write_reads():
        rows = await ch.query_all(
            "SELECT owner_email, tags FROM loom.namespaces FINAL "
            "WHERE org = {org:String} AND namespace = {ns:String}",
            params={"org": m["org"], "ns": ns},
        )
    assert [(r["owner_email"], list(r["tags"])) for r in rows] == [
        (f"sa:{m['name']}:a1", [f"machine:{m['name']}"])
    ]


@pytest.mark.parametrize(
    ("table", "row"),
    [
        (
            "loom.memory",
            {"agent": "bot", "user_id": "-", "session_id": "-", "memory_key": "k", "value": "v"},
        ),
        # A run's ledger row holds its request and response, which the namespace serves back.
        ("loom.agent_runs", {"goal": "g"}),
    ],
)
async def test_data_or_a_run_under_the_name_with_no_row_stops_the_agent(
    ch: Any, table: str, row: dict[str, Any]
) -> None:
    from server.observability import events_stream

    m = await _trust()
    ns = f"{m['name']}-a1"
    await ch.insert(
        table, [{"org": m["org"], "namespace": ns, **row}], settings=dict(events_stream.COMMITTED)
    )
    with pytest.raises(machines.Refused, match="not this trust's"):
        await agents.ensure_namespace(m, "a1")


async def test_a_released_namespace_is_dropped_from_the_bots_naming_it(ch: Any) -> None:
    org, name = unique_org("agents"), f"bot{uuid.uuid4().hex[:6]}"
    bot: machines.Machine = {
        **_row(),
        "name": name,
        "org": org,
        "ns_roles": [("team-a", "writer"), ("team-b", "viewer")],
        "agent_claim": "",
    }
    await machines.save(bot, by="it")
    assert await machines.forget_namespace(org, "team-a", "it") == [name]
    kept = await machines.get(name)
    assert kept is not None and kept["ns_roles"] == [("team-b", "viewer")]
    assert kept["issuer"] == bot["issuer"]  # every other column carried forward


async def test_an_agent_is_never_a_sign_in_and_owns_its_namespace(ch: Any) -> None:
    from server.auth.login import resolve_identity_for_email

    m = await _trust()
    ns = await agents.ensure_namespace(m, "a1")
    with own_write_reads():
        grants = await ch.query_all(
            "SELECT subject, role FROM loom.namespace_grants FINAL WHERE org = {org:String} "
            "AND namespace = {ns:String} AND revoked_at IS NULL ORDER BY subject",
            params={"org": m["org"], "ns": ns},
        )
        nobody = await resolve_identity_for_email("")
    assert [(g["subject"], g["role"]) for g in grants] == [(f"sa:{m['name']}:a1", "admin")]
    assert nobody is None  # its row names no email to sign in with


async def test_two_new_agents_at_once_stay_within_the_trusts_limit(ch: Any) -> None:
    m = await _trust(max_agents=1)
    outcomes = await asyncio.gather(
        agents.ensure_namespace(m, "a1"),
        agents.ensure_namespace(m, "a2"),
        return_exceptions=True,
    )
    made = [o for o in outcomes if isinstance(o, str)]
    refused = [o for o in outcomes if isinstance(o, machines.Refused)]
    assert len(made) == 1 and len(refused) == 1, outcomes


async def test_two_overlapping_trusts_registered_at_once_save_one(ch: Any) -> None:
    from server.identity.app import account_admin

    issuer, tenant = f"https://issuer-{uuid.uuid4().hex[:6]}.example", uuid.uuid4().hex[:6]
    org = unique_org("agents")

    def trust(name: str) -> machines.Machine:
        return account_admin.bot_from(
            name=name,
            org=org,
            namespace_roles=[],
            issuer=issuer,
            audience="loom",
            claims=[f"tenant_id={tenant}"],
            agent_claim="agent_id",
        )

    a, b = f"tra{uuid.uuid4().hex[:6]}", f"trb{uuid.uuid4().hex[:6]}"
    outcomes = await asyncio.gather(
        account_admin.create_bot(trust(a), by="it", replace=False),
        account_admin.create_bot(trust(b), by="it", replace=False),
        return_exceptions=True,
    )
    refused = [o for o in outcomes if isinstance(o, ValueError)]
    assert len(refused) == 1, outcomes
    saved = [n for n in (a, b) if await machines.get(n) is not None]
    assert len(saved) == 1


async def test_an_agent_reads_what_another_lent_it_until_it_is_taken_back(ch: Any) -> None:
    # One way: a2 reads a1's namespace once a1 shares it, a1 never reads a2's,
    # and a1's unshare ends a2's claim at once, before its token runs out.
    from server.auth.authz import check_authorized
    from server.auth.context import set_current_auth
    from server.auth.jwt import AuthInfo
    from server.identity.api.models_grants import GrantsShareAgentInput, GrantsUnshareAgentInput
    from server.identity.app import agent_shares
    from server.identity.store import grants as grants_repo
    from server.operations.base import Role

    m = await _trust()
    a1 = await agents.ensure_namespace(m, "a1")
    a2 = await agents.ensure_namespace(m, "a2")

    def token(agent: str, ns_roles: list[tuple[str, str]]) -> AuthInfo:
        return AuthInfo(
            subject=agents.subject(m["name"], agent),
            org=m["org"],
            namespaces=tuple(ns for ns, _ in ns_roles),
            roles=(),
            is_service_account=True,
            ns_roles=tuple(ns_roles),
        )

    async def roles(agent: str) -> dict[str, str]:
        own = agents.namespace(m["name"], agent)
        with own_write_reads():
            return dict(await agents.with_grants(m, agent, [(own, "writer")]))

    try:
        set_current_auth(token("a1", [(a1, "writer")]))
        await agent_shares.handle_grants_share_agent(
            GrantsShareAgentInput(org=m["org"], namespace=a1, grantee="a2")
        )
        with own_write_reads():
            row = await grants_repo.find_any_grant(m["org"], a1, agents.subject(m["name"], "a2"))
        assert row is not None
        assert (row.role, row.granted_by, row.status) == (
            "viewer",
            agents.subject(m["name"], "a1"),
            "active",
        )
        assert await roles("a2") == {a2: "writer", a1: "viewer"}
        assert await roles("a1") == {a1: "writer"}

        reader = token("a2", list((await roles("a2")).items()))
        await check_authorized(reader, Role.VIEWER, m["org"], a1)
        with pytest.raises(PermissionError):
            await check_authorized(reader, Role.WRITER, m["org"], a1)

        await agent_shares.handle_grants_unshare_agent(
            GrantsUnshareAgentInput(org=m["org"], namespace=a1, grantee="a2")
        )
        with pytest.raises(PermissionError):
            await check_authorized(reader, Role.VIEWER, m["org"], a1)
        assert await roles("a2") == {a2: "writer"}
    finally:
        set_current_auth(None)


async def test_an_agent_neither_lowers_nor_takes_back_an_admins_grant(ch: Any) -> None:
    from server.auth.context import set_current_auth
    from server.auth.jwt import AuthInfo
    from server.core.errors import PreconditionFailedError
    from server.identity.api.models_grants import (
        GrantsCreateInput,
        GrantsShareAgentInput,
        GrantsUnshareAgentInput,
    )
    from server.identity.app import agent_shares
    from server.identity.app.grants import handle_grants_create
    from server.identity.store import grants as grants_repo

    m = await _trust()
    a1 = await agents.ensure_namespace(m, "a1")
    a2 = agents.subject(m["name"], "a2")
    await handle_grants_create(
        GrantsCreateInput(org=m["org"], namespace=a1, subject=a2, role="writer")
    )
    try:
        set_current_auth(
            AuthInfo(
                subject=agents.subject(m["name"], "a1"),
                org=m["org"],
                namespaces=(a1,),
                roles=(),
                is_service_account=True,
                ns_roles=((a1, "writer"),),
            )
        )
        # Lower than the admin's: refused as the admin's, not as a downgrade
        # the agent could undo by unsharing.
        with pytest.raises(PreconditionFailedError, match="made by"):
            await agent_shares.handle_grants_share_agent(
                GrantsShareAgentInput(org=m["org"], namespace=a1, grantee="a2")
            )
        # At the same role it would make the row the agent's, to take back next.
        with pytest.raises(PreconditionFailedError):
            await agent_shares.handle_grants_share_agent(
                GrantsShareAgentInput(org=m["org"], namespace=a1, grantee="a2", role="writer")
            )
        with pytest.raises(PreconditionFailedError):
            await agent_shares.handle_grants_unshare_agent(
                GrantsUnshareAgentInput(org=m["org"], namespace=a1, grantee="a2")
            )
    finally:
        set_current_auth(None)
    with own_write_reads():
        row = await grants_repo.find_any_grant(m["org"], a1, a2)
    assert (
        row is not None
        and row.role == "writer"
        and row.granted_by != agents.subject(m["name"], "a1")
    )


async def test_a_share_never_takes_over_an_admins_lower_grant(ch: Any) -> None:
    from server.auth.context import set_current_auth
    from server.auth.jwt import AuthInfo
    from server.core.errors import PreconditionFailedError
    from server.identity.api.models_grants import GrantsCreateInput, GrantsShareAgentInput
    from server.identity.app import agent_shares
    from server.identity.app.grants import handle_grants_create
    from server.identity.store import grants as grants_repo

    m = await _trust()
    a1 = await agents.ensure_namespace(m, "a1")
    a2 = agents.subject(m["name"], "a2")
    await handle_grants_create(
        GrantsCreateInput(org=m["org"], namespace=a1, subject=a2, role="viewer")
    )
    try:
        set_current_auth(
            AuthInfo(
                subject=agents.subject(m["name"], "a1"),
                org=m["org"],
                namespaces=(a1,),
                roles=(),
                is_service_account=True,
                ns_roles=((a1, "writer"),),
            )
        )
        with pytest.raises(PreconditionFailedError):  # higher than the admin's
            await agent_shares.handle_grants_share_agent(
                GrantsShareAgentInput(org=m["org"], namespace=a1, grantee="a2", role="writer")
            )
    finally:
        set_current_auth(None)
    with own_write_reads():
        row = await grants_repo.find_any_grant(m["org"], a1, a2)
    assert (
        row is not None
        and row.role == "viewer"
        and row.granted_by != agents.subject(m["name"], "a1")
    )


async def test_an_agent_settles_conflicts_in_its_own_namespace_only(ch: Any) -> None:
    # The owner grant its first exchange wrote admits an agent to conflicts.resolve on
    # its own namespace, which the exchange's token names as a writer's. A namespace an
    # admin granted it admin on refuses, as does another admin op, and its own once the
    # owner grant is gone. Admitted, it settles a flagged pair, and a `contract` on a
    # memory that is not flagged resolves nothing.
    import time

    from server.auth import oauth, revocation
    from server.auth.context import set_current_auth
    from server.auth.jwt import verify_token
    from server.code.app.member_writes import authorize_op
    from server.identity.api.models_grants import GrantsCreateInput, GrantsRevokeInput
    from server.identity.app.grants import handle_grants_create, handle_grants_revoke
    from server.identity.domain.read_scope import WHOLE_NAMESPACE
    from server.memory import store as memory_repo
    from server.memory.api.models_conflicts import ConflictsResolveInput
    from server.memory.api.models_crud import MemorySetInput
    from server.memory.api.models_graph import MemoryLinkInput
    from server.memory.app.conflicts_ops import handle_conflicts_resolve
    from server.memory.app.ops import handle_memory_link
    from server.memory.app.write import handle_memory_set
    from server.operations.registry import OPERATIONS_BY_NAME

    m = await _trust()
    org = m["org"]
    a1 = await agents.ensure_namespace(m, "a1")
    a2 = await agents.ensure_namespace(m, "a2")
    who = agents.subject(m["name"], "a1")
    resolve = OPERATIONS_BY_NAME["conflicts.resolve"]
    await handle_grants_create(GrantsCreateInput(org=org, namespace=a2, subject=who, role="admin"))
    since = int(time.time())
    with own_write_reads():
        issued = await oauth._machine_tokens(
            m, since, since + 600, {"by": "workload", "workload_sub": "a1"}, "a1", a1
        )
    await revocation.refresh()  # what every process loads before it verifies a token
    owner = verify_token(issued["access_token"])
    assert (owner.subject, dict(owner.ns_roles)) == (who, {a1: "writer", a2: "writer"})

    try:
        set_current_auth(owner)
        await authorize_op(owner, resolve, org=org, namespace=a1)
        with pytest.raises(PermissionError):
            await authorize_op(owner, resolve, org=org, namespace=a2)
        with pytest.raises(PermissionError):
            await authorize_op(owner, OPERATIONS_BY_NAME["memory.unlock"], org=org, namespace=a1)

        async def fact(key: str, value: str) -> str:
            row = MemorySetInput(org=org, namespace=a1, agent="a1", memory_key=key, value=value)
            return str((await handle_memory_set(row)).memory_id)

        async def settle(memory_id: str, decision: Any) -> Any:
            return await handle_conflicts_resolve(
                ConflictsResolveInput(org=org, namespace=a1, memory_id=memory_id, decision=decision)
            )

        async def statuses(*memory_ids: str) -> list[str | None]:
            rows = [
                await memory_repo.get_by_id(
                    i, org=org, namespace=a1, scope=WHOLE_NAMESPACE, strong=True
                )
                for i in memory_ids
            ]
            return [None if row is None else row.status for row in rows]

        kept = await fact("deploy_day", "Deploys go out on Friday.")
        dropped = await fact("deploy_day_before", "The release day is Thursday.")
        plain = await fact("on_call", "The on-call shift starts on Monday.")
        with own_write_reads():
            # A `contradicts` edge flags the two rows it joins, as a write's check does.
            await handle_memory_link(
                MemoryLinkInput(
                    org=org,
                    namespace=a1,
                    from_key="deploy_day",
                    to_key="deploy_day_before",
                    relation="contradicts",
                )
            )
            assert await statuses(kept, dropped, plain) == ["conflicted", "conflicted", "active"]
            nothing = await settle(plain, "contract")
            assert (nothing.resolved, nothing.affected_memory_ids) == (False, [])
            # The id as a client may spell it: the row kept is the one the store holds.
            done = await settle(kept.upper(), "revise")
            assert (done.resolved, done.affected_memory_ids) == (True, [dropped, kept])
            assert await statuses(kept, dropped, plain) == ["active", "superseded", "active"]

        # A namespace keeps one admin, so another takes over before the agent's goes.
        set_current_auth(None)
        await handle_grants_create(
            GrantsCreateInput(org=org, namespace=a1, subject="curator", role="admin")
        )
        out = await handle_grants_revoke(GrantsRevokeInput(org=org, namespace=a1, subject=who))
        assert out.revoked
        with own_write_reads(), pytest.raises(PermissionError):
            await authorize_op(owner, resolve, org=org, namespace=a1)
    finally:
        set_current_auth(None)


async def test_the_owning_agent_records_no_decision_that_two_definitions_both_apply(
    ch: Any,
) -> None:
    # conflicts.resolve also records an admin's decision that two definitions of one name
    # both apply. The owner grant admits the agent to the op on its own namespace with a
    # writer's token, and that decision checks the admin role on the token itself: over
    # two definitions no conflict marks, the agent gets `resolved: false`, as for an
    # unknown memory, and no pair is recorded. Flagged by a `contradicts` edge, the same
    # two are a conflict it settles: the pair holds no hash, so the dispute stays open.
    import time

    from server.auth import oauth, revocation
    from server.auth.context import set_current_auth
    from server.auth.jwt import verify_token
    from server.code.app.member_writes import authorize_op
    from server.memory.api.models_conflicts import ConflictsResolveInput
    from server.memory.api.models_crud import MemorySetInput
    from server.memory.api.models_graph import MemoryLinkInput
    from server.memory.api.models_lifecycle import MemoryDefinitionsDisputesInput
    from server.memory.app.conflicts_ops import handle_conflicts_resolve
    from server.memory.app.definition_disputes import handle_memory_definitions_disputes
    from server.memory.app.ops import handle_memory_link
    from server.memory.app.write import handle_memory_set
    from server.memory.store import conflicts as conflicts_repo
    from server.operations.registry import OPERATIONS_BY_NAME

    m = await _trust()
    org = m["org"]
    a1 = await agents.ensure_namespace(m, "a1")
    who = agents.subject(m["name"], "a1")
    since = int(time.time())
    with own_write_reads():
        issued = await oauth._machine_tokens(
            m, since, since + 600, {"by": "workload", "workload_sub": "a1"}, "a1", a1
        )
    await revocation.refresh()  # what every process loads before it verifies a token
    owner = verify_token(issued["access_token"])
    assert (owner.subject, dict(owner.ns_roles)) == (who, {a1: "writer"})
    plain_key, finance_key = "definition/zz-active-user", "definition/active-user-finance"

    async def define(key: str, days: int) -> None:
        value = {"term": "Active user", "body": f"Signed in during the last {days} days."}
        await handle_memory_set(
            MemorySetInput(
                org=org,
                namespace=a1,
                agent="-",
                memory_key=key,
                value=value,
                memory_type="definition",
            )
        )

    async def dispute() -> Any:
        read = MemoryDefinitionsDisputesInput(org=org, namespace=a1)
        (found,) = (await handle_memory_definitions_disputes(read)).disputes
        return found

    async def allow_both(claims: dict[str, Any]) -> Any:
        plain, finance = claims[plain_key], claims[finance_key]
        return await handle_conflicts_resolve(
            ConflictsResolveInput(
                org=org,
                namespace=a1,
                memory_id=plain.memory_id,
                peer_id=finance.memory_id,
                decision="allow",
                reason="finance counts a longer window",
                approved_sha256=plain.content_sha256,
                peer_approved_sha256=finance.content_sha256,
            )
        )

    try:
        set_current_auth(owner)
        # The transports' gate admits the call: only the decision's own check refuses it.
        await authorize_op(owner, OPERATIONS_BY_NAME["conflicts.resolve"], org=org, namespace=a1)
        with own_write_reads():
            await define(plain_key, 30)
            await define(finance_key, 90)
            open_ = await dispute()
            assert (open_.state, open_.exceptions) == ("suspected", [])
            claims = {c.memory_key: c for c in open_.claims}

            refused = await allow_both(claims)
            assert (refused.resolved, refused.affected_memory_ids) == (False, [])
            assert await conflicts_repo.allowlist_list(org, a1, limit=10) == []

            # A `contradicts` edge flags the two rows it joins, as a write's check does.
            linked = await handle_memory_link(
                MemoryLinkInput(
                    org=org,
                    namespace=a1,
                    from_key=plain_key,
                    to_key=finance_key,
                    relation="contradicts",
                )
            )
            assert linked.conflict_opened
            settled = await allow_both(claims)
            assert settled.resolved is True and len(settled.affected_memory_ids) == 2
            assert settled.ignored_args == ["approved_sha256", "peer_approved_sha256"]
            (pair,) = await conflicts_repo.allowlist_list(org, a1, limit=10)
            assert (pair["memory_key_a"], pair["memory_key_b"]) == (finance_key, plain_key)
            assert pair["allowed_by"] == f"process:{who}"
            # The pair was allowed while settling a conflict: it is bound to no text.
            after = await dispute()
            assert (after.state, after.exceptions) == ("suspected", [])
    finally:
        set_current_auth(None)


# ---- A token of the owning agent narrowed to one user or one session ----

# The narrowings of tests/unit/test_agent_owner_ops.py; the second is "the pinned token".
_NARROWINGS: tuple[dict[str, str], ...] = (
    {"read_scope": "own_user"},
    {"read_scope": "own_user", "read_user_id": "u1"},
    {"read_user_id": "u1"},
    {"read_scope": "own_session"},
    {"read_scope": "own_session", "read_user_id": "u1"},
)
# Six facts by key, each under its user, with texts that share no wording, so the write's
# own check flags none of them.
_FACTS = {
    "deploy_day": ("u1", "Deploys go out on Friday."),
    "deploy_day_before": ("u1", "The release day is Thursday."),
    "pager_owner": ("u2", "The storage team carries the pager."),
    "pager_owner_before": ("u2", "Alerts page the platform group."),
    "review_rule": ("u1", "Two approvals are needed before a merge."),
    "review_rule_other": ("u2", "One reviewer signs off each change."),
}
# The three conflicts: one of each user, and one across the two.
_PAIRS = (
    ("deploy_day", "deploy_day_before"),
    ("pager_owner", "pager_owner_before"),
    ("review_rule", "review_rule_other"),
)
_OF_U1 = {key for key, (user, _) in _FACTS.items() if user == "u1"}
_DECISIONS = ("allow", "revise", "contract")


class _Flagged:
    """An agent's namespace that holds the three conflicts, the agent's whole token and
    its narrowed ones, the six ids by key, and the calls of a test over both transports."""

    def __init__(self, client: Any, org: str, namespace: str) -> None:
        self.client, self.org, self.namespace = client, org, namespace
        self.whole = ""
        self.narrowed: list[str] = []
        self.ids: dict[str, str] = {}
        # Each row's status, version and `conflict_with` once the conflicts are flagged.
        self.flagged: dict[str, tuple[str, int, list[str]]] = {}

    @property
    def pinned(self) -> str:
        return self.narrowed[1]

    async def over_mcp(self, token: str, op: str, **arguments: Any) -> dict[str, Any]:
        """The result of a `tools/call` of `loom_op` for `op` on the namespace."""
        named = {"org": self.org, "namespace": self.namespace, **arguments}
        call = {"name": "loom_op", "arguments": {"op": op, "arguments": named}}
        answered = await self.client.post(
            "/mcp",
            json={"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": call},
            headers={"Authorization": f"Bearer {token}"},
        )
        assert answered.status_code == 200, answered.text[:400]
        result: dict[str, Any] = answered.json()["result"]
        return result

    async def over_http(self, token: str, op: str, **body: Any) -> Any:
        return await self.client.post(
            f"/v1/{op}",
            json={"org": self.org, "namespace": self.namespace, **body},
            headers={"Authorization": f"Bearer {token}"},
        )

    async def listed(self, token: str) -> list[dict[str, Any]]:
        """The rows `conflicts.list` answers `token` over MCP."""
        result = await self.over_mcp(token, "conflicts.list")
        assert result.get("isError") is not True, result
        rows: list[dict[str, Any]] = result["structuredContent"]["rows"]
        return rows

    async def keys(self, token: str) -> set[str]:
        return {row["memory_key"] for row in await self.listed(token)}

    async def settle(self, token: str, key: str, decision: str) -> dict[str, Any]:
        """The result of `conflicts.resolve` over MCP on the row of `key`."""
        return await self.over_mcp(
            token, "conflicts.resolve", memory_id=self.ids[key], decision=decision
        )

    async def state(self) -> dict[str, tuple[str, int, list[str]]]:
        """Each of the six rows as the store holds it: status, version, `conflict_with`."""
        from server.identity.domain.read_scope import WHOLE_NAMESPACE
        from server.memory import store as memory_repo

        held = {}
        for key, memory_id in self.ids.items():
            row = await memory_repo.get_by_id(
                memory_id,
                org=self.org,
                namespace=self.namespace,
                scope=WHOLE_NAMESPACE,
                strong=True,
            )
            assert row is not None, key
            held[key] = (row.status, row.version, sorted(row.conflict_with))
        return held

    async def allowed(self) -> list[tuple[str, str]]:
        """The pairs of keys on the namespace's allowlist."""
        from server.memory.store import conflicts as conflicts_repo

        with own_write_reads():
            pairs = await conflicts_repo.allowlist_list(self.org, self.namespace, limit=10)
        return [(pair["memory_key_a"], pair["memory_key_b"]) for pair in pairs]

    async def control(self) -> None:
        """The whole token settles the conflict of `deploy_day`: the conflicts could be
        settled throughout, so a refusal before this was the narrowing's."""
        with own_write_reads():
            done = await self.settle(self.whole, "deploy_day", "allow")
            assert done.get("isError") is not True, done
            settled = done["structuredContent"]
            assert settled["resolved"] is True and len(settled["affected_memory_ids"]) == 2
            held = await self.state()
            assert (held["deploy_day"][0], held["deploy_day_before"][0]) == ("active", "active")
            assert await self.allowed() == [("deploy_day", "deploy_day_before")]
            assert await self.keys(self.pinned) == {"review_rule"}


def _refused_for_the_read_scope(result: dict[str, Any]) -> bool:
    """A tool result that is the read scope gate's refusal, not the role's, the rate
    limiter's or a server error."""
    return (
        result.get("isError") is True
        and result["structuredContent"]["code"] == "AUTH_INSUFFICIENT"
        and "read scope" in result["content"][0]["text"]
    )


@pytest.fixture
async def served(monkeypatch: pytest.MonkeyPatch) -> Any:
    """`conflicts.list` and `conflicts.resolve` over MCP and HTTP in this process, on the
    test's event loop: the real operations, handlers, gates and grant cache on a server
    that requires a token, over the store of the `ch` fixture."""
    import httpx
    from fastapi import FastAPI

    from server.auth.context import set_current_auth
    from server.identity.domain.read_scope import WHOLE_NAMESPACE, bind_request_read_filters
    from server.settings import settings
    from server.transport import http as http_transport
    from server.transport import mcp

    monkeypatch.setattr(settings, "auth_required", True)
    monkeypatch.setattr(settings, "identity_provider", "")
    monkeypatch.setattr(settings, "mcp_auth_mode", "required")
    app = FastAPI()
    app.include_router(http_transport.build_router())
    mcp.attach(app)
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        yield client
    set_current_auth(None)
    bind_request_read_filters(None, WHOLE_NAMESPACE)


async def _flagged(client: Any) -> _Flagged:
    """A trust and org of its own whose agent `a1` holds the six facts of two users,
    flagged as three conflicts."""
    import time

    from server.auth import oauth, revocation
    from server.auth.context import set_current_auth
    from server.auth.jwt import mint_token, verify_token
    from server.memory.api.models_crud import MemorySetInput
    from server.memory.app.conflicts import mark_peers_conflicted
    from server.memory.app.write import handle_memory_set

    m = await _trust()
    org = m["org"]
    a1 = await agents.ensure_namespace(m, "a1")
    since = int(time.time())
    with own_write_reads():
        issued = await oauth._machine_tokens(
            m, since, since + 600, {"by": "workload", "workload_sub": "a1"}, "a1", a1
        )
    await revocation.refresh()  # what every process loads before it verifies a token
    scene = _Flagged(client, org, a1)
    scene.whole = issued["access_token"]
    # The agent's token as its exchange mints it, with the claims that narrow it.
    scene.narrowed = [
        mint_token(
            subject=agents.subject(m["name"], "a1"),
            org=org,
            namespaces=[a1],
            roles=[],
            ns_roles={a1: "writer"},
            ttl_seconds=600,
            is_service_account=True,
            parent_subjects=[machines.subject(m["name"])],
            parent_iats=[since],
            issued_at=since,
            **narrowing,
        )
        for narrowing in _NARROWINGS
    ]
    try:
        set_current_auth(verify_token(scene.whole))
        with own_write_reads():
            for key, (user, text) in _FACTS.items():
                wrote = await handle_memory_set(
                    MemorySetInput(
                        org=org, namespace=a1, agent="a1", user_id=user, memory_key=key, value=text
                    )
                )
                assert wrote.status == "active", (key, wrote)
                scene.ids[key] = str(wrote.memory_id)
            # Flagged by id, as a write's check and a `contradicts` edge flag a pair: the
            # edge looks its two rows up under no user and would not find these.
            for new, peer in _PAIRS:
                flagged = await mark_peers_conflicted(
                    org=org, new_memory_id=scene.ids[new], peer_ids=[scene.ids[peer]], namespace=a1
                )
                assert flagged == "conflict", (new, peer)
    finally:
        # No principal is left bound: each transport call binds its token's own.
        set_current_auth(None)
    scene.flagged = await scene.state()
    assert {status for status, _, _ in scene.flagged.values()} == {"conflicted"}
    return scene


async def test_a_narrowed_agent_token_settles_nothing_and_lists_only_its_rows(
    ch: Any, served: Any
) -> None:
    """Fails when a token of the owning agent pinned to one user lists a row, an id or a
    count of another user's conflict, when it settles a conflict by any decision, on its
    own user's rows or another's, when the refusal is the role's and not the read
    scope's, or when a refused settlement leaves a new row version or an allowlist pair."""
    scene = await _flagged(served)
    with own_write_reads():
        assert await scene.keys(scene.whole) == set(_FACTS)
        own = await scene.listed(scene.pinned)
        assert {row["memory_key"] for row in own} == _OF_U1
        # No row outside the scope is named, not even by id: `review_rule` names no peer.
        named = {peer for row in own for peer in row.get("conflict_with") or []}
        assert named <= {scene.ids[key] for key in _OF_U1}
        assert scene.ids["review_rule_other"] not in str(own)
        counted = {}
        for name, token in (("pinned", scene.pinned), ("whole", scene.whole)):
            count = await scene.over_mcp(token, "conflicts.list", count_only=True)
            counted[name] = count["structuredContent"]["total"]
        assert counted == {"pinned": 3, "whole": 6}

    # Its own user's row by every decision, and another user's row.
    attempts = [("deploy_day", decision) for decision in _DECISIONS] + [("pager_owner", "allow")]
    for key, decision in attempts:
        refused = await scene.settle(scene.pinned, key, decision)
        assert _refused_for_the_read_scope(refused), (key, decision, refused)
    over_http = await scene.over_http(
        scene.pinned, "conflicts.resolve", memory_id=scene.ids["deploy_day"], decision="allow"
    )
    assert over_http.status_code == 403, over_http.text[:400]
    detail = over_http.json()["detail"]
    assert detail["code"] == "AUTH_INSUFFICIENT" and "read scope" in detail["message"]

    # Nothing was written: every row at the version it was flagged at, and no pair.
    assert await scene.state() == scene.flagged
    assert await scene.allowed() == []
    await scene.control()


async def test_fifty_parallel_refused_settles_write_nothing(ch: Any, served: Any) -> None:
    """Fails when one of fifty settlements sent at once under narrowed tokens is anything
    but the read scope's refusal (a settlement that ran, a rate limit, a server error),
    when a listing in flight beside them is served under another request's read scope,
    or when a row or the allowlist differs afterwards."""
    scene = await _flagged(served)
    keys = list(_FACTS)
    # A settlement the read scope refuses still draws the namespace's bucket, and seventy
    # calls at once outrun its burst of fifty: the namespace's limit is raised in this
    # process's limiter, which is the one the `served` transports draw.
    limiter = get_limiter()
    limiter.set_namespace_limit(scene.namespace, "default", Limit(capacity=2000, rate=200))
    try:
        with own_write_reads():
            settles = [
                scene.settle(scene.narrowed[i % 5], keys[i % 6], _DECISIONS[i % 3])
                for i in range(50)
            ]
            listings = [scene.keys(scene.whole if i % 2 else scene.pinned) for i in range(20)]
            answers = await asyncio.gather(*settles, *listings)
        refusals, listed = answers[:50], answers[50:]
        assert [
            i for i, result in enumerate(refusals) if not _refused_for_the_read_scope(result)
        ] == []
        assert listed[1::2] == [set(_FACTS)] * 10  # the whole token's
        assert listed[0::2] == [_OF_U1] * 10  # the pinned token's

        assert await scene.state() == scene.flagged
        with own_write_reads():
            pairs = await ch.query_one(
                "SELECT count() AS n FROM loom.conflict_allowlist "
                "WHERE org = {org:String} AND namespace = {ns:String}",
                params={"org": scene.org, "ns": scene.namespace},
            )
        assert pairs["n"] == 0
        await scene.control()
    finally:
        limiter.clear_namespace_limit(scene.namespace, "default")
