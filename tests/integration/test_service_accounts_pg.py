"""Service-account tokens and bots under the Postgres authority, on a real Postgres
(LOOM_PG_DSN) and ClickHouse (LOOM_CH_HOST), each test in a Postgres database of its own:
the upgrade's copy moves every token and bot, revoked and disabled ones too, and both tables
refuse every read before it; tokens are read, made and revoked in Postgres by their own
routes, the agent sign-up and a revocation's passes, and ClickHouse is sent no statement on
either table; a revocation's passes with no org read two indexes on a million rows; a bot
replaced into another org leaves one row and is found by its issuer; the reads split across
the stores answer as on main; and the agent-trust totals equal main's statement on the same
rows (`server/auth/service_accounts.py`, `server/auth/pg_service_accounts.py`,
`server/auth/machines.py`, `server/auth/pg_machines.py`)."""

from __future__ import annotations

import time
import uuid
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from typing import Any, cast

import jwt
import pytest

from server.auth import (
    machines,
    pg_machines,
    pg_service_accounts,
    revocation,
    scim_people,
    self_signup,
    service_accounts,
)
from server.auth.delegation import Delegated
from server.cli import cell_scim
from server.core import grant_cache, pg, pg_copy
from server.core.ch import query_tag
from server.identity.app import me_service_accounts, token_grants
from server.insights.store.mentor import ProfileReads
from server.observability import otel_probes
from server.settings import settings
from server.tasks.store import pg_service_accounts as tasks_accounts
from tests.integration._pg_database import own_database
from tests.integration._resources import ch_client_from_env, unique_org

pytestmark = pytest.mark.asyncio


@pytest.fixture
async def ch() -> AsyncIterator[Any]:
    from server.core.ch import get_client

    client = get_client()
    await client.connect()
    yield client
    await client.disconnect()


@pytest.fixture
async def admin(monkeypatch: pytest.MonkeyPatch, ch: Any) -> AsyncIterator[Any]:
    """The server's pool on a migrated database of the test's own, and a connection to it."""
    import asyncpg

    async with own_database() as dsn:
        await pg.close_pool()
        monkeypatch.setattr(settings, "storage_authority", "postgres")
        monkeypatch.setattr(settings, "pg_dsn", dsn)
        monkeypatch.setattr(pg, "_expected", None)
        monkeypatch.setattr(pg_copy, "_done", set())
        service_accounts._creators.clear()
        service_accounts._inheriting_tokens.clear()
        conn = await asyncpg.connect(dsn)
        try:
            yield conn
        finally:
            await conn.close()
            await pg.close_pool()


@pytest.fixture
async def copied(admin: Any) -> Any:
    """`admin`, with both copies done, as the boot of this build leaves them."""
    await admin.execute(
        "INSERT INTO loom.pg_copies (name, walked, done_at) VALUES ($1, true, now()), "
        "($2, true, now())",
        pg_service_accounts.COPY_NAME,
        pg_machines.COPY_NAME,
    )
    return admin


def _now(days: float = 0) -> datetime:
    """Naive UTC to the second, as ClickHouse keeps a DateTime."""
    return (datetime.now(UTC) + timedelta(days=days)).replace(tzinfo=None, microsecond=0)


def _account(org: str, name: str, **row: Any) -> dict[str, Any]:
    return {
        "org": org,
        "name": name,
        "sa_subject": f"sa:{name}-{uuid.uuid4().hex[:6]}",
        "namespaces": ["docs"],
        "roles": ["writer"],
        "ttl_days": 0,
        "created_by": "alice@x.io",
        "created_at": _now(-1),
        "expires_at": None,
        "revoked_at": None,
        "revoked_by": "",
        "kind": "service_account",
        "client": "",
        "inherit_creator_grants": True,
        "ns_roles": "{}",
        "lineage": ["alice@x.io"],
        "saves_to": "",
        **row,
    }


def _bot(org: str, name: str, **row: Any) -> dict[str, Any]:
    return {
        "name": name,
        "org": org,
        "ns_roles": [("triage", "writer")],
        "public_keys": "",
        "issuer": f"https://ci.example/{org}",
        "audience": "loom",
        "claims": {"repository": "acme/app"},
        "active": 1,
        "updated_by": "cli:test",
        "updated_at": datetime.now(UTC).replace(microsecond=0),
        "agent_claim": "",
        "jwks_uri": "",
        "max_token_s": 3600,
        "max_agents": 1000,
        "platform_admin": 0,
        "max_access_token_s": 3600,
        **row,
    }


def _machine(row: dict[str, Any]) -> machines.Machine:
    """The bot `machines.save` takes, from a row of `_bot`."""
    kept = {k: v for k, v in row.items() if k not in ("active", "updated_by", "updated_at")}
    return {**kept, "platform_admin": bool(row["platform_admin"])}  # type: ignore[return-value]


async def _logged(tag: str) -> list[str]:
    """The ClickHouse statements this process sent under `tag`."""
    client = ch_client_from_env()
    try:
        client.command("SYSTEM FLUSH LOGS query_log")
        rows = client.query(
            "SELECT query FROM system.query_log WHERE type = 'QueryFinish' "
            "AND event_date >= yesterday() AND position(log_comment, {tag:String}) > 0",
            parameters={"tag": tag},
        ).result_rows
    finally:
        client.close()
    return [str(q) for (q,) in rows]


# -- the copy at the upgrade's boot -----------------------------------------------------------


async def test_the_copy_moves_every_token_and_bot_revoked_and_disabled_too(
    admin: Any, ch: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(pg_copy, "PAGE_ROWS", 2)
    orgs = [unique_org("sa-copy"), unique_org("sa-copy")]
    tokens = [
        _account(orgs[0], "live"),
        _account(orgs[0], "revoked", revoked_at=_now(-0.5), revoked_by="scim"),
        _account(orgs[0], "expired", expires_at=_now(-0.1)),
        _account(orgs[1], "child", created_by="sa:x", lineage=["alice@x.io", "sa:x"]),
        _account(orgs[1], "agent", kind="agent", inherit_creator_grants=False, client="agent"),
    ]
    await ch.insert(
        "loom.service_accounts",
        [{**t, "version": time.time_ns()} for t in tokens],
        settings={"async_insert": 0},
    )
    prefix = uuid.uuid4().hex[:8]
    bots = [_bot(orgs[0], f"bot-{prefix}-a"), _bot(orgs[1], f"bot-{prefix}-b", active=0)]
    await ch.insert(
        "loom.machine_identities",
        [{**b, "version": time.time_ns()} for b in bots],
        settings={"async_insert": 0},
    )
    # Nothing reads either table before its copy is done: it would miss these rows.
    with pytest.raises(pg_copy.CopyPending, match="loom.service_accounts"):
        await pg_service_accounts.get(orgs[0], "live")
    with pytest.raises(pg_copy.CopyPending, match="loom.machine_identities"):
        await machines.listed()
    assert await pg_copy.copy_at_boot(ch, [service_accounts.COPY, machines.COPY]) >= 7

    for t in tokens:
        assert await pg_service_accounts.get(t["org"], t["name"]) == t
    for b in bots:
        assert await pg_machines.get(b["name"], active_only=False) == {
            **b,
            "ns_roles": [list(p) for p in b["ns_roles"]],
            "active": bool(b["active"]),
            "platform_admin": False,
        }
    assert {b["name"] for b in bots} <= {b["name"] for b in await machines.listed()}
    assert await pg_copy.copy_at_boot(ch, [service_accounts.COPY, machines.COPY]) == 0


# -- tokens in Postgres --------------------------------------------------------------------


@pytest.mark.usefixtures("copied")
async def test_tokens_are_read_made_and_revoked_in_postgres(admin: Any, ch: Any) -> None:
    org = unique_org("sa-pg")
    person = f"p-{uuid.uuid4().hex[:6]}@x.io"
    parent = _account(org, "ci", created_by=person, lineage=[person])
    # The person revoked outright: the pass below revokes both tokens.
    await revocation.revoke(person, reason="test", revoked_by="test")
    tag = f"test.sa_pg.{uuid.uuid4().hex[:8]}"
    with query_tag(tag):
        assert await ch.query_one("SELECT 1 AS one")  # the tag reaches the log
        await pg_service_accounts.upsert(parent)
        creator = await service_accounts.read_sa_creator(org, parent["sa_subject"])
        assert creator is not None and creator.subject == person and creator.inherits
        assert await service_accounts.inheriting_tokens_of(org, person.upper()) == {
            parent["sa_subject"]
        }
        child = _account(org, "deploy", created_by=parent["sa_subject"], lineage=[])
        await pg_service_accounts.upsert(child)
        # A new token takes the name `ci`: its former holder's children learn who is above.
        await service_accounts.hand_down_lineage(org, "ci")
        assert (await pg_service_accounts.get(org, "deploy"))["lineage"] == sorted(
            {parent["sa_subject"], person}
        )
        assert await me_service_accounts._name_holder(org, "ci") == person
        # The task plane's reads and the grant cascade's, while both tokens are live.
        assert [r["name"] for r in await tasks_accounts.live(org)] == ["ci", "deploy"]
        assert await tasks_accounts.creator(org, parent["sa_subject"]) == person
        made = await token_grants._unrevoked_tokens_of(org, [person.upper()], ch=ch)
        assert made == [parent["sa_subject"]]
        dead = await service_accounts.revoke_created_by([person], revoked_by="test")
    assert dead == {parent["sa_subject"], child["sa_subject"]}
    for name in ("ci", "deploy"):
        row = await pg_service_accounts.get(org, name)
        assert row is not None and row["revoked_at"] is not None and row["revoked_by"] == "test"
    assert await tasks_accounts.live(org) == []
    assert await tasks_accounts.creator(org, parent["sa_subject"]) == ""
    assert await token_grants._unrevoked_tokens_of(org, [person], ch=ch) == []
    assert await _logged(tag)
    assert not [q for q in await _logged(tag) if "service_accounts" in q]


@pytest.mark.usefixtures("copied")
async def test_a_token_is_minted_and_revoked_by_its_own_routes(
    admin: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    org = unique_org("sa-mint")
    person = f"p-{uuid.uuid4().hex[:6]}@x.io"
    delegated = Delegated(
        org=org,
        namespaces=["docs"],
        roles=["writer"],
        ns_roles={"docs": "writer"},
        write_namespaces=None,
        read_scope="",
        read_user_id="",
        ttl_seconds=86400,
        parents=[],
        parent_subjects=[],
        parent_iats=[],
        creator=person,
        is_service_account=False,
    )
    now = _now()
    subject = f"sa:ci-{uuid.uuid4().hex[:6]}"
    await me_service_accounts.save_token("ci", subject, delegated, created_by=person, now=now)
    minted = _account(
        org,
        "ci",
        sa_subject=subject,
        created_by=person,
        created_at=now,
        expires_at=now + timedelta(days=1),
        ttl_days=1,
        ns_roles='{"docs": "writer"}',
        lineage=[person],
    )
    assert await pg_service_accounts.get(org, "ci") == minted
    # Auth off: the caller is the body's subject and org.
    monkeypatch.setattr(type(settings), "auth_actually_required", lambda self: False)
    request = cast(Any, type("_Request", (), {"headers": {}})())
    payload: dict[str, object] = {"name": "ci", "subject": person, "org": org}
    answer = await me_service_accounts.me_service_accounts_revoke(request, payload)
    assert answer["revoked"]
    revoked = await pg_service_accounts.get(org, "ci")
    assert revoked is not None
    assert revoked == {**minted, "revoked_at": revoked["revoked_at"], "revoked_by": person}
    assert revoked["revoked_at"] is not None
    assert await me_service_accounts._name_holder(org, "ci") is None


@pytest.mark.usefixtures("copied")
async def test_the_agent_sign_up_writes_its_token_row_in_postgres(
    admin: Any, ch: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    org = unique_org("sa-agent")
    namespace = f"agent-scout-{uuid.uuid4().hex[:6]}"

    async def nothing(*_a: Any, **_k: Any) -> None:
        return None

    async def hashed(code: str) -> str:
        return "hash"

    class _Directory:
        async def in_use(self, *_a: Any, **_k: Any) -> bool:
            return False

    # What the sign-up does beside its token row: the account, the token and its claim.
    monkeypatch.setattr(self_signup, "provision_account", nothing)
    monkeypatch.setattr(self_signup, "mint_token", lambda **_: "token")
    monkeypatch.setattr(self_signup, "hash_claim_code_off_loop", hashed)
    monkeypatch.setattr(self_signup, "directory", _Directory)
    monkeypatch.setattr(self_signup, "_base_url", lambda request: "https://loom.test")
    monkeypatch.setattr(grant_cache, "changed", nothing)
    answer = await self_signup._provision_agent(
        self_signup.AgentSignupInput(name="scout", ttl_days=None),
        cast(Any, None),
        org,
        namespace,
    )
    row = await pg_service_accounts.get(org, f"{self_signup.AGENT_NAME_PREFIX}scout")
    assert row is not None and _now() - row["created_at"] < timedelta(minutes=1)
    assert row == _account(
        org,
        f"{self_signup.AGENT_NAME_PREFIX}scout",
        sa_subject=answer.subject,
        namespaces=[namespace],
        created_by=namespace,
        created_at=row["created_at"],
        kind="agent",
        client=self_signup.AGENT_CLIENT,
        inherit_creator_grants=False,
        ns_roles=f'{{"{namespace}": "writer"}}',
        lineage=[],
    )
    assert await service_accounts.agent_signup_tokens(org, namespace) == {answer.subject}
    creator = await service_accounts.read_sa_creator(org, answer.subject)
    assert creator is not None and creator.kind == "agent" and not creator.inherits


@pytest.mark.usefixtures("copied")
async def test_a_revocation_pass_reads_two_indexes_on_a_million_tokens(admin: Any) -> None:
    """1,000,000 tokens over 1,000 orgs, nearly all revoked or expired: a pass with no
    org, and the lineage hand-down's reads within one, read the matching rows through the
    (created_by) and GIN (lineage) indexes, not the table."""
    await admin.execute(
        "INSERT INTO loom.service_accounts (org, name, sa_subject, created_by, created_at, "
        "expires_at, revoked_at, lineage) "
        "SELECT 'org-' || (i % 1000), 't-' || i, 'sa:t-' || i, 'p-' || (i % 200000) || '@x.io', "
        "now() - interval '1 day', "
        "CASE WHEN i % 3 = 0 THEN now() - interval '1 hour' END, "
        "CASE WHEN i % 3 = 1 THEN now() END, "
        "ARRAY['p-' || (i % 200000) || '@x.io', 'sa:t-' || (i / 7)] "
        "FROM generate_series(1, 1000000) AS i"
    )
    await admin.execute("ANALYZE loom.service_accounts")
    subjects = ["p-17@x.io", "sa:t-99"]
    plans = []
    for sql, args in (
        (
            "SELECT name FROM loom.service_accounts WHERE "
            f"{pg_service_accounts._MADE_BY} AND {pg_service_accounts._UNEXPIRED}",
            [subjects],
        ),
        (
            f"SELECT name FROM loom.service_accounts WHERE {pg_service_accounts._BELOW}",
            ["org-17", "p-17@x.io", ["p-17@x.io"]],
        ),
    ):
        found = await admin.fetch("EXPLAIN (ANALYZE, BUFFERS) " + sql, *args)
        plans.append("\n".join(r[0] for r in found))
    made, below = plans
    assert "BitmapOr" in made, made
    assert "service_accounts_made_by" in made and "service_accounts_lineage" in made, made
    assert "Seq Scan" not in made and "Seq Scan" not in below, below
    assert "service_accounts_made_by" in below or "service_accounts_lineage" in below, below
    rows = await pg_service_accounts.made_by(subjects)
    assert rows and {r["org"] for r in rows} > {"org-17"}


# -- bots in Postgres ----------------------------------------------------------------------


@pytest.mark.usefixtures("copied")
async def test_a_bot_replaced_into_another_org_leaves_one_row_its_issuer_finds(
    admin: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    first, second = unique_org("bot-a"), unique_org("bot-b")
    name = f"bot-{uuid.uuid4().hex[:8]}"
    bot = _machine(_bot(first, name))
    await machines.save(bot, by="cli:test")
    await machines.save({**bot, "org": second}, by="cli:test")
    rows = await admin.fetch("SELECT org FROM loom.machine_identities WHERE name = $1", name)
    assert [r["org"] for r in rows] == [second]
    found = await machines.get(name)
    assert found is not None and found["org"] == second
    assert [m["name"] for m in await pg_machines.of_issuer(bot["issuer"])] == [name]
    assert await machines.naming(second, "triage") == [name]
    # An exchange that names no client finds it by the token's issuer (the signature is
    # not what this checks).
    at = int(time.time())
    claims = {"iss": bot["issuer"], "aud": "loom", "sub": "repo", "iat": at, "exp": at + 60}
    token = jwt.encode({**claims, "repository": "acme/app"}, "k" * 32, algorithm="HS256")

    async def signed(token: str, m: machines.Machine) -> dict[str, Any]:
        return dict(jwt.decode(token, options={"verify_signature": False}))

    monkeypatch.setattr(machines, "_signed", signed)
    trust, _ = await machines.verify_any_workload(token)
    assert (trust["name"], trust["org"]) == (name, second)
    await machines.save({**bot, "org": second}, by="cli:test", active=False)
    assert await machines.get(name) is None
    decision = scim_people._Decision(second, "p", "", scim_people._now() + 10)
    with pytest.raises(scim_people._Refused):
        await decision.ancestors(f"sa:{name}")


@pytest.mark.usefixtures("copied")
async def test_scim_ancestry_refuses_a_revoked_or_expired_token(admin: Any) -> None:
    org = unique_org("sa-scim")
    live = _account(org, "live")
    await pg_service_accounts.upsert(live)
    decision = scim_people._Decision(org, "p", "", scim_people._now() + 10)
    assert await decision.ancestors(live["sa_subject"]) == ["alice@x.io", "alice@x.io"]
    for over in ({"revoked_at": _now()}, {"expires_at": _now(-0.01)}):
        gone = _account(org, f"gone-{len(over)}-{uuid.uuid4().hex[:4]}", **over)
        await pg_service_accounts.upsert(gone)
        with pytest.raises(scim_people._Refused):
            await decision.ancestors(gone["sa_subject"])


# -- the reads split across the stores ---------------------------------------------------------


@pytest.mark.usefixtures("copied")
async def test_the_split_reads_answer_as_on_main(admin: Any, ch: Any) -> None:
    org = unique_org("sa-split")
    person = f"p-{uuid.uuid4().hex[:6]}@x.io"
    token = _account(org, "ci", created_by=person, namespaces=["docs"])
    other = _account(org, "theirs", created_by="bob@x.io", namespaces=["ops"])
    for t in (token, other):
        await pg_service_accounts.upsert(t)
    now = _now()
    await ch.insert(
        "loom.namespace_grants",
        [
            {
                "org": org,
                "namespace": "ops",
                "subject": person,
                "role": "admin",
                "granted_by": "test",
                "granted_at": now,
                "revoked_at": None,
                "version": time.time_ns(),
            },
            {
                "org": org,
                "namespace": "wiki",
                "subject": person,
                "role": "writer",
                "granted_by": "test",
                "granted_at": now,
                "revoked_at": None,
                "version": time.time_ns(),
            },
        ],
        settings={"async_insert": 0},
    )
    # The list: the caller's own token and the one naming a namespace they administer.
    listed = await me_service_accounts._listed_postgres(org, [person])
    assert {r["name"] for r in listed} == {"ci", "theirs"}
    # The name-in-use read holds a person with an unrevoked token.
    with pytest.raises(Exception, match=person):
        await self_signup.refuse_empowered(ch, org, person)
    await self_signup.refuse_empowered(ch, org, f"nobody-{uuid.uuid4().hex[:6]}@x.io")
    # The mentor's grants: a token reads through its creator's.
    reads = ProfileReads(
        org,
        "docs",
        "agent",
        3600,
        ops={"sets": (), "gets": (), "searches": (), "packs": ()},
        limits={k: 1 for k in ("ttl", "large", "huge", "advisory", "clip", "episodic_chars")},
        ch=ch,
    )
    assert await reads.granted_namespaces([token["sa_subject"]]) == {"ops", "wiki"}


@pytest.mark.usefixtures("copied")
async def test_cell_scim_and_the_export_read_postgres(admin: Any) -> None:
    org = unique_org("sa-export")
    live = _account(org, "live")
    await pg_service_accounts.upsert(live)
    await pg_service_accounts.upsert(_account(org, "revoked", revoked_at=_now()))
    bot = _bot(org, f"bot-{uuid.uuid4().hex[:8]}")
    await pg_machines.save(bot)
    exported = [r async for r in pg_service_accounts.export_rows([org])]
    assert [(r["org"], r["name"], r["sa_subject"]) for r in exported] == [
        (org, "live", live["sa_subject"])
    ]
    assert [r["name"] async for r in pg_machines.export_rows([org])] == [bot["name"]]
    page = await cell_scim._services_page((org, ""), time.monotonic() + 30)
    ours = [i for i in page["identities"] if i[0] == org]
    assert ours == [
        (
            org,
            "live",
            org,
            live["sa_subject"],
            "",
            "",
            0,
            int(live["created_at"].replace(tzinfo=UTC).timestamp()),
        )
    ]


# -- the agent-trust gauges -----------------------------------------------------------------


async def test_the_agent_trust_totals_equal_mains_statement(
    admin: Any, ch: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    org = unique_org("sa-trusts")
    prefix = uuid.uuid4().hex[:8]
    trusts = [
        _bot(org, f"fleet-{prefix}", agent_claim="agent_id", max_agents=2),
        _bot(org, f"idle-{prefix}", agent_claim="agent_id"),
    ]
    await ch.insert(
        "loom.machine_identities",
        [{**t, "version": time.time_ns()} for t in trusts],
        settings={"async_insert": 0},
    )
    await ch.insert(
        "loom.namespaces",
        [
            {
                "org": org,
                "namespace": f"fleet-{prefix}-{i}",
                "owner_email": "",
                "tags": [f"machine:fleet-{prefix}"],
                "active": True,
            }
            for i in range(3)
        ],
        settings={"async_insert": 0},
    )
    # Postgres holds every trust ClickHouse does, as the copy leaves it.
    await pg_copy.copy_at_boot(ch, [machines.COPY])
    params = {
        "surge": settings.otel_trust_surge_agents,
        "window": settings.otel_trust_surge_window_s,
    }
    main = await ch.query_one(otel_probes._AGENT_TRUSTS_SQL, params=params)
    monkeypatch.setattr(otel_probes, "_agent_trusts", None)
    monkeypatch.setattr(otel_probes, "_agent_trusts_tried", 0.0)
    await otel_probes.read_agent_trusts(ch)
    series = otel_probes._agent_trusts_read()
    assert series is not None
    assert {k: v[0][0] for k, v in series.items()} == {
        "agent_trust_agents": float(main["agents"]),
        "agent_trusts_at_cap": float(main["at_cap"]),
        "agent_trusts": float(main["trusts"]),
        "agent_trusts_surging": float(main["surging"]),
    }
