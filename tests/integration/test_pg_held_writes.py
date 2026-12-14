"""Held writes on the Postgres authority (`loom.memory_held_writes`,
docs/architecture/storage-authority.md#held-writes): what a hold stores and answers, its
replay, its bounds, and what an erasure and a redaction leave of it. The holds are made
in this process, through `pg_held.hold`; the reads go through the server under test."""

from __future__ import annotations

import asyncio
import json
import time
import uuid
from collections.abc import AsyncIterator
from dataclasses import replace
from datetime import UTC, datetime
from typing import Any

import httpx
import pytest

from server.core.hashing import sha256_value
from server.memory.store import pg_held
from server.memory.store.pg_memory import HeldKey
from tests.integration.test_pg_authority import _head_row, _set
from tests.integration.test_pg_authority import call as call
from tests.integration.test_pg_authority import org as org
from tests.integration.test_pg_authority import pg_authority as pg_authority
from tests.integration.test_pg_authority import pg_conn as pg_conn
from tests.integration.test_pg_authority import process_ch as process_ch


@pytest.fixture(autouse=True)
async def _own_pool(pg_authority: str, monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[None]:
    """This process's pool, closed after each test, so none carries a test's settings into
    the next. This build caps both bounds at 0; the test patches past the cap to the
    defaults of the build that admits held writes."""
    from server.core import pg
    from server.settings import settings

    monkeypatch.setattr(settings, "pg_held_writes_per_namespace", 1000)
    monkeypatch.setattr(settings, "pg_held_writes_per_org", 10000)
    yield
    await pg.close_pool()


def _write(
    org: str,
    ns: str,
    key: str,
    value: str,
    *,
    user_id: str = "-",
    agent: str = "a",
    operation: str = "memory.set",
) -> pg_held.HeldWrite:
    return pg_held.HeldWrite(
        key=(org, ns, agent, user_id, "-", key),
        operation=operation,
        request=_set(ns, key, value, org=org, user_id=user_id, agent=agent),
        principal={"subject": "sa:writer", "org": org},
        actor="service:writer",
        source_class="asserted",
        content_sha256=sha256_value(value),
        reason="embedder_unreachable",
    )


async def _held(write: pg_held.HeldWrite) -> str:
    held = await pg_held.hold(write, {})
    assert held is not None
    return held


async def _patient(monkeypatch: pytest.MonkeyPatch) -> None:
    """A fresh pool, opened now, whose statement and lock timeouts outlast a loaded host's
    waits: a hold parked in a test then waits past any poll below."""
    from server.core import pg
    from server.settings import settings

    await pg.close_pool()
    monkeypatch.setattr(settings, "pg_statement_timeout_ms", 30000)
    monkeypatch.setattr(settings, "pg_commit_lock_timeout_ms", 20000)
    await pg.fetchval("SELECT 1")


def _deadline() -> float:
    """When the polls of a test that parks a hold give up: well before the hold's own lock
    timeout (`_patient`) lets it go, so a poll never outlasts the wait it looks for."""
    return time.monotonic() + 15


async def _waiting(pg_conn: Any, fragment: str, blocker: int, deadline: float) -> int | None:
    """The backend waiting on a lock `blocker` holds, in a statement with `fragment`, found
    before `deadline`."""
    while time.monotonic() < deadline:
        # The activity view is read once per transaction unless its snapshot is cleared.
        await pg_conn.execute("SELECT pg_stat_clear_snapshot()")
        pid = await pg_conn.fetchval(
            "SELECT pid FROM pg_stat_activity WHERE wait_event_type = 'Lock' "
            "AND position($1 in query) > 0 AND $2 = ANY(pg_blocking_pids(pid))",
            fragment,
            blocker,
        )
        if pid is not None:
            return int(pid)
        await asyncio.sleep(0.05)
    return None


async def _held_rows(pg_conn: Any, org: str) -> list[dict[str, Any]]:
    rows = await pg_conn.fetch(
        "SELECT namespace, user_id, memory_key, verdict, detail, request, base_seq, "
        "memory_id::text AS memory_id "
        "FROM loom.memory_held_writes WHERE org = $1 ORDER BY held_at",
        org,
    )
    return [dict(r) for r in rows]


async def test_a_held_write_is_stored_beside_the_head_it_was_held_over(
    call: Any, pg_conn: Any, org: str
) -> None:
    """The held row names the key's head seq; memory.get keeps serving the head and adds
    the held version, a key with no head answers not found with one, and held_status
    answers it as held. Nothing is committed: no revision."""
    ns = f"held-{uuid.uuid4().hex[:8]}"
    first = await call("memory.set", _set(ns, "k", "the dog is Biscuit"))
    assert first.status_code == 200, first.text
    revisions = await pg_conn.fetchval(
        "SELECT count(*) FROM loom.memory_revisions WHERE org = $1", org
    )
    head = await pg_conn.fetchrow(
        "SELECT seq, memory_id::text AS memory_id FROM loom.memory_current "
        "WHERE org = $1 AND namespace = $2",
        org,
        ns,
    )
    write = replace(
        _write(org, ns, "k", "the dog is Rex"),
        principal={"subject": "sa:writer", "org": org, "signing_authority": "sealed"},
        source_class="external",
    )
    over = await _held(write)
    fresh = await _held(_write(org, ns, "new", "a new fact"))
    # Every field the hold stores reads back as the write named it.
    stored = await pg_conn.fetchrow(
        "SELECT operation, request::text AS request, principal::text AS principal, actor, "
        "source_class, content_sha256, reason FROM loom.memory_held_writes "
        "WHERE org = $1 AND held_id = $2",
        org,
        uuid.UUID(over),
    )
    assert {
        **dict(stored),
        "request": json.loads(stored["request"]),
        "principal": json.loads(stored["principal"]),
    } == {
        "operation": write.operation,
        "request": dict(write.request),
        "principal": dict(write.principal),
        "actor": write.actor,
        "source_class": write.source_class,
        "content_sha256": write.content_sha256,
        "reason": write.reason,
    }
    # And its identity, each column apart.
    placed = await _held(
        replace(_write(org, ns, "p", "placed"), key=(org, ns, "ag", "u7", "s9", "placed-key"))
    )
    where = await pg_conn.fetchrow(
        "SELECT namespace, agent, user_id, session_id, memory_key, verdict, detail, "
        "held_at IS NOT NULL AS stamped FROM loom.memory_held_writes "
        "WHERE org = $1 AND held_id = $2",
        org,
        uuid.UUID(placed),
    )
    assert dict(where) == {
        "namespace": ns,
        "agent": "ag",
        "user_id": "u7",
        "session_id": "s9",
        "memory_key": "placed-key",
        "verdict": "held",
        "detail": "",
        "stamped": True,
    }
    await pg_conn.execute(
        "DELETE FROM loom.memory_held_writes WHERE org = $1 AND held_id = $2",
        org,
        uuid.UUID(placed),
    )

    rows = await _held_rows(pg_conn, org)
    assert [(r["memory_key"], r["base_seq"], r["memory_id"], r["verdict"]) for r in rows] == [
        ("k", head["seq"], head["memory_id"], "held"),
        ("new", 0, None, "held"),
    ]
    assert (
        await pg_conn.fetchval("SELECT count(*) FROM loom.memory_revisions WHERE org = $1", org)
        == revisions
    )

    got = (await call("memory.get", {"namespace": ns, "agent": "a", "memory_key": "k"})).json()
    assert got["found"] and got["value"] == "the dog is Biscuit"
    assert got["held_version"]["held_id"] == over
    assert got["held_version"]["content_sha256"] == sha256_value("the dog is Rex")
    assert got["held_version"]["operation"] == "memory.set"
    held_at = await pg_conn.fetchval(
        "SELECT held_at FROM loom.memory_held_writes WHERE org = $1 AND held_id = $2",
        org,
        uuid.UUID(over),
    )
    assert datetime.fromisoformat(got["held_version"]["held_at"]) == held_at
    missing = (
        await call("memory.get", {"namespace": ns, "agent": "a", "memory_key": "new"})
    ).json()
    assert not missing["found"] and missing["held_version"]["held_id"] == fresh
    plain = (await call("memory.get", {"namespace": ns, "agent": "a", "memory_key": "x"})).json()
    assert "held_version" not in plain

    status = (await call("memory.held_status", {"held_id": over})).json()
    assert status["found"] and (status["status"], status["memory_key"]) == ("held", "k")
    assert status["reason"] == "embedder_unreachable"
    unknown = (await call("memory.held_status", {"held_id": str(uuid.uuid4())})).json()
    assert unknown["found"] is False


async def test_another_orgs_held_write_is_not_found(
    call: Any, control_plane_url: str, mint_test_token: Any, org: str
) -> None:
    from server.memory.api.models_crud import MemoryHeldStatusOutput

    ns = f"held-{uuid.uuid4().hex[:8]}"
    held = await _held(_write(org, ns, "k", "v"))
    other = mint_test_token(org=f"{org}-x", namespaces=["*"], roles=["writer"])
    async with httpx.AsyncClient(base_url=control_plane_url, timeout=30) as c:
        own, victim = [
            await c.post(
                "/v1/memory.held_status",
                json={"org": body_org, "held_id": held},
                headers={"Authorization": f"Bearer {other}"},
            )
            for body_org in (f"{org}-x", org)
        ]
    assert own.status_code == 200, own.text
    assert own.json() == MemoryHeldStatusOutput(found=False).model_dump(mode="json")
    # The held write's own org in the body: refused before any lookup.
    assert victim.status_code == 403, victim.text
    assert victim.json()["detail"]["code"] == "AUTH_INSUFFICIENT"


async def test_a_hold_stores_its_answer_under_the_requests_idempotency_key(
    pg_conn: Any, org: str
) -> None:
    """The claimed key holds the held answer once the hold commits, so a retry replays it;
    a claim a retry took over (another token) refuses the hold and stores nothing."""
    from server.core import idempotency
    from server.memory.store.pg_memory import IdempotencyFenced

    ns = f"held-{uuid.uuid4().hex[:8]}"
    await pg_conn.execute(
        "INSERT INTO loom.idempotency (org, key_hash, subject, operation, request_digest, "
        "state, lease_until, expires_at) VALUES ($1, 'k1', 's', 'memory.set', 'd', "
        "'running', now() + interval '1 minute', now() + interval '1 day'), "
        "($1, 'k2', 's', 'memory.set', 'd', 'running', now() + interval '1 minute', "
        "now() + interval '1 day')",
        org,
    )
    idempotency._bound.set((org, "k1", 1))
    idempotency._bound_op.set("memory.set")
    try:
        held = await pg_held.hold(_write(org, ns, "k", "v"), {"admission": "held", "version": 0})
        assert held is not None
        idempotency._bound.set((org, "k2", 7))  # a retry took this key over
        with pytest.raises(IdempotencyFenced):
            await pg_held.hold(_write(org, ns, "k2", "v2"), {"admission": "held"})
    finally:
        idempotency.unbind()
    replay = await idempotency.check_owned(
        idempotency.Scope(org=org, key="k1", subject="s"), "memory.set", "d"
    )
    assert replay.hit is not None
    assert replay.hit.body == {"admission": "held", "version": 0, "held_id": held}
    assert [r["memory_key"] for r in await _held_rows(pg_conn, org)] == ["k"]


async def test_a_held_set_s_answer_is_what_a_retry_replays(pg_conn: Any, org: str) -> None:
    """The op's hold under a claimed key, then the transport's store of the answer it
    gave: a retry with the key replays the held answer, and a hold under the settled
    claim stores nothing more."""
    from server.core import idempotency
    from server.core.errors import ProviderUnavailableError
    from server.memory.api.models_crud import MemorySetInput
    from server.memory.app import held_writes
    from server.memory.store.pg_memory import IdempotencyFenced

    ns = f"held-{uuid.uuid4().hex[:8]}"
    await pg_conn.execute(
        "INSERT INTO loom.idempotency (org, key_hash, subject, operation, request_digest, "
        "state, lease_until, expires_at) VALUES ($1, 'k1', 's', 'memory.set', 'd', "
        "'running', now() + interval '1 minute', now() + interval '1 day')",
        org,
    )
    input = MemorySetInput(org=org, namespace=ns, agent="a", memory_key="k", value="v")
    idempotency._bound.set((org, "k1", 1))
    idempotency._bound_op.set("memory.set")
    try:
        out = await held_writes.hold_set(input, ProviderUnavailableError())
        await idempotency.store(
            "k1", "d", "memory.set", 200, out.model_dump(mode="json"), org=org, subject="s"
        )
        with pytest.raises(IdempotencyFenced):
            await held_writes.hold_set(input, ProviderUnavailableError())
    finally:
        idempotency.unbind()
    replay = await idempotency.check_owned(
        idempotency.Scope(org=org, key="k1", subject="s"), "memory.set", "d"
    )
    assert replay.hit is not None
    assert replay.hit.body == out.model_dump(mode="json")
    assert (replay.hit.body["admission"], replay.hit.body["held_id"]) == ("held", out.held_id)
    assert len(await _held_rows(pg_conn, org)) == 1


async def test_a_held_update_s_answer_is_what_a_retry_replays(
    call: Any, pg_conn: Any, org: str
) -> None:
    """As for memory.set: the hold stores its answer under the update's own claim."""
    from server.core import idempotency
    from server.core.errors import ProviderUnavailableError
    from server.identity.domain.read_scope import WHOLE_NAMESPACE
    from server.memory.api.models_crud import MemoryUpdateByIdInput
    from server.memory.app import held_writes
    from server.memory.store import get_by_id

    ns = f"held-{uuid.uuid4().hex[:8]}"
    first = (await call("memory.set", _set(ns, "k", "the dog is Biscuit"))).json()
    head = await get_by_id(
        first["memory_id"], org=org, namespace=ns, fresh=True, strong=True, scope=WHOLE_NAMESPACE
    )
    assert head is not None
    await pg_conn.execute(
        "INSERT INTO loom.idempotency (org, key_hash, subject, operation, request_digest, "
        "state, lease_until, expires_at) VALUES ($1, 'k1', 's', 'memory.update_by_id', 'd', "
        "'running', now() + interval '1 minute', now() + interval '1 day')",
        org,
    )
    input = MemoryUpdateByIdInput(org=org, memory_id=first["memory_id"], value="the dog is Rex")
    idempotency._bound.set((org, "k1", 1))
    idempotency._bound_op.set("memory.update_by_id")
    try:
        out = await held_writes.hold_update_by_id(input, head, ProviderUnavailableError())
    finally:
        idempotency.unbind()
    replay = await idempotency.check_owned(
        idempotency.Scope(org=org, key="k1", subject="s"), "memory.update_by_id", "d"
    )
    assert replay.hit is not None
    assert (replay.hit.body["admission"], replay.hit.body["held_id"]) == ("held", out.held_id)


async def test_past_a_bound_a_hold_stores_nothing(
    pg_conn: Any, org: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.core.errors import ValidationError
    from server.settings import settings

    monkeypatch.setattr(settings, "pg_held_writes_per_namespace", 1)
    monkeypatch.setattr(settings, "pg_held_writes_per_org", 2)
    a, b = f"held-{uuid.uuid4().hex[:8]}", f"held-{uuid.uuid4().hex[:8]}"
    await _held(_write(org, a, "k1", "v"))
    assert await pg_held.hold(_write(org, a, "k2", "v"), {}) is None
    await _held(_write(org, b, "k1", "v"))
    assert await pg_held.hold(_write(org, f"held-{uuid.uuid4().hex[:8]}", "k1", "v"), {}) is None
    assert len(await _held_rows(pg_conn, org)) == 2
    # A decided write counts against neither bound.
    await pg_held.forget(HeldKey(org, a, "k1", "-", "-"))
    await _held(_write(org, a, "k3", "w"))
    with pytest.raises(ValidationError):  # the text a delete forgot is refused
        await pg_held.hold(_write(org, a, "k4", "v"), {})
    assert [r["verdict"] for r in await _held_rows(pg_conn, org)] == ["superseded", "held", "held"]


@pytest.mark.usefixtures("process_ch")
async def test_an_erasure_removes_the_held_writes_of_its_scope_only(pg_conn: Any, org: str) -> None:
    """A namespace erasure takes the namespace's held writes, a user erasure the user's in
    every namespace; the residue census counts them and reads zero after."""
    from server.erasure.store import steps_pg

    a, b, c = (f"held-{uuid.uuid4().hex[:8]}" for _ in range(3))
    await _held(_write(org, a, "k", "v"))
    await _held(_write(org, b, "k", "v", user_id="u1"))
    await _held(_write(org, c, "k", "v", user_id="u1"))
    await _held(_write(org, a, "k", "v", user_id="u1"))
    await _held(_write(org, b, "k", "v", user_id="u2"))
    before = await steps_pg.pg_residue(org, "namespace", [a])
    assert before["pg:loom.memory_held_writes"] == 2
    # A decided write keeps its key and hash: each erasure takes it too.
    for ns, user in ((a, "-"), (c, "u1")):
        decided = await _held(_write(org, ns, "k2", "v", user_id=user))
        await pg_conn.execute(
            # As a verdict leaves it: no request and no claims.
            "UPDATE loom.memory_held_writes SET verdict = 'superseded', request = '{}', "
            "principal = '{}' WHERE org = $1 AND held_id = $2",
            org,
            uuid.UUID(decided),
        )

    # The step counts the held rows it deletes with the revisions and heads (none here).
    assert await steps_pg.delete_pg_memory_by_namespace(org, a) == 3
    assert sorted((r["namespace"], r["user_id"]) for r in await _held_rows(pg_conn, org)) == sorted(
        [(b, "u1"), (b, "u2"), (c, "u1"), (c, "u1")]
    )
    assert await steps_pg.delete_pg_memory_by_user(org, "u1") == 3
    assert [(r["namespace"], r["user_id"]) for r in await _held_rows(pg_conn, org)] == [(b, "u2")]
    assert (await steps_pg.pg_residue(org, "namespace", [a]))["pg:loom.memory_held_writes"] == 0
    assert (await steps_pg.pg_residue(org, "user_id", "u1"))["pg:loom.memory_held_writes"] == 0
    assert await steps_pg.pg_holds_namespace(org, b)
    assert not await steps_pg.pg_holds_namespace(org, a)


async def test_a_user_erasure_removes_the_writes_held_over_its_dependents(
    call: Any, pg_conn: Any, org: str
) -> None:
    """A consolidated row built from the user's key is the user's dependent: a write held
    over it, under another user_id, goes with it and its text is refused after; one to
    another key stays."""
    from server.core.errors import ValidationError

    ns = f"held-{uuid.uuid4().hex[:8]}"
    user = f"u-{uuid.uuid4().hex[:6]}"
    tags = {"tags": ["consolidated", "src:prefs/editor"]}
    for body in (
        _set(ns, "prefs/editor", "vim", user_id=user),
        _set(ns, "profile", "uses vim", **tags),
        _set(ns, "unrelated", "the office is on floor 3"),
    ):
        assert (await call("memory.set", body)).status_code == 200, body
    # Text that shares no word with the erased rows', so only its capture refuses it.
    over = await _held(_write(org, ns, "profile", "prefers a dark terminal theme"))
    kept = await _held(_write(org, ns, "unrelated", "the office is on floor 4"))
    assert over and kept
    r = await call(
        "erasure.request", {"scope_type": "user_id", "scope_value": user, "requester": "t"}
    )
    assert r.json()["status"] == "completed", r.text
    assert [r["memory_key"] for r in await _held_rows(pg_conn, org)] == ["unrelated"]
    with pytest.raises(ValidationError):
        await pg_held.hold(_write(org, ns, "profile", "prefers a dark terminal theme"), {})


@pytest.mark.usefixtures("process_ch")
@pytest.mark.parametrize("scope", ["namespace", "user_id"])
async def test_an_erasure_in_pages_of_one_row_removes_every_held_write_of_its_scope(
    call: Any, pg_conn: Any, org: str, monkeypatch: pytest.MonkeyPatch, scope: str
) -> None:
    """Each page takes the writes held over the memories it removes, a user's over its
    dependents and built from its keys too; the last page takes those held over no head of
    the scope. Another scope's stay."""
    from server.core.errors import ValidationError
    from server.erasure.store import steps_pg
    from server.settings import settings

    ns, other = f"held-{uuid.uuid4().hex[:8]}", f"held-{uuid.uuid4().hex[:8]}"
    user = f"u-{uuid.uuid4().hex[:6]}"
    tags = {"tags": ["consolidated", "src:a"]}
    for body in (
        _set(ns, "a", "one", user_id=user),
        _set(ns, "b", "two", user_id=user),
        _set(ns, "summary", "one and two", **tags),
        _set(other, "a", "three", user_id=user if scope == "namespace" else "-"),
    ):
        assert (await call("memory.set", body)).status_code == 200, body
    for key in ("a", "b", "no-head"):
        await _held(_write(org, ns, key, f"held {key}", user_id=user))
    await _held(_write(org, ns, "summary", "held summary"))
    # Another identity's, built from the user's `b` while its key has no head: a dependent
    # once admitted, so a user erasure takes it with `b`.
    digest = _write(org, ns, "digest", "held digest")
    await _held(replace(digest, request={**digest.request, "tags": ["consolidated", "src:b"]}))
    # Another identity's, over no head and no dependent: only a namespace erasure takes it.
    await _held(_write(org, ns, "unrelated", "held unrelated"))
    # Naming `b` without being consolidated, or consolidated in another namespace, is no
    # dependent of the user's `b`: a user erasure leaves both.
    noted = _write(org, ns, "note", "held note")
    await _held(replace(noted, request={**noted.request, "tags": ["src:b"]}))
    elsewhere = _write(org, other, "digest", "held digest elsewhere")
    tagged = {**elsewhere.request, "tags": ["consolidated", "src:b"]}
    await _held(replace(elsewhere, request=tagged))
    await _held(_write(org, other, "a", "held three"))
    monkeypatch.setattr(settings, "pg_erasure_page_rows", 1)
    erase_page = steps_pg._erase_page
    pages: list[tuple[bool, set[str]]] = []

    async def page(*args: Any) -> tuple[int, list[float], bool]:
        out = await erase_page(*args)
        # The page has committed: no write is left held over a memory it removed.
        orphaned = await pg_conn.fetchval(
            "SELECT count(*) FROM loom.memory_held_writes h WHERE h.org = $1 "
            "AND h.memory_id IS NOT NULL AND NOT EXISTS (SELECT 1 FROM loom.memory_current c "
            "WHERE (c.org, c.namespace, c.memory_id) = (h.org, h.namespace, h.memory_id))",
            org,
        )
        assert orphaned == 0
        left = {r["memory_key"] for r in await _held_rows(pg_conn, org) if r["namespace"] == ns}
        pages.append((out[2], left))
        return out

    monkeypatch.setattr(steps_pg, "_erase_page", page)
    if scope == "namespace":
        await steps_pg.delete_pg_memory_by_namespace(org, ns)
    else:
        await steps_pg.delete_pg_memory_by_user(org, user)
    # A page for each of the three memories, then the last, which finds none.
    assert [last for last, _ in pages] == [False, False, False, True]
    assert all("no-head" in left for _, left in pages[:-1])
    kept = [] if scope == "namespace" else [(ns, "note"), (ns, "unrelated")]
    assert sorted((r["namespace"], r["memory_key"]) for r in await _held_rows(pg_conn, org)) == (
        sorted([*kept, (other, "a"), (other, "digest")])
    )
    with pytest.raises(ValidationError):  # its text was refused before it went
        await pg_held.hold(digest, {})


@pytest.mark.usefixtures("process_ch")
async def test_a_user_erasure_matches_a_source_tag_in_its_own_namespace_only(
    call: Any, pg_conn: Any, org: str
) -> None:
    """A page with the user's keys in two namespaces takes a consolidated write tagged with
    one of them only in that key's namespace: one in the other namespace stays."""
    from server.erasure.store import steps_pg

    ns, other = f"held-{uuid.uuid4().hex[:8]}", f"held-{uuid.uuid4().hex[:8]}"
    user = f"u-{uuid.uuid4().hex[:6]}"
    for body in (_set(ns, "b", "two", user_id=user), _set(other, "c", "four", user_id=user)):
        assert (await call("memory.set", body)).status_code == 200, body
    for space in (ns, other):
        built = _write(org, space, "digest", f"held digest in {space}")
        await _held(replace(built, request={**built.request, "tags": ["consolidated", "src:b"]}))
    await steps_pg.delete_pg_memory_by_user(org, user)
    left = [(r["namespace"], r["memory_key"]) for r in await _held_rows(pg_conn, org)]
    assert left == [(other, "digest")]


async def _erasure_page_locks(conn: Any, org: str, ns: str, scope: str) -> None:
    """The locks a page of an erasure of namespace `ns`, or of user u1, holds."""
    from server.memory.store import refusals

    if scope == "namespace":
        await refusals.lock_erasure(conn, org)
        await refusals.lock_namespaces(conn, org, [ns])
    else:
        await refusals.lock_erasure(conn, org, "u1")


@pytest.mark.parametrize("scope", ["namespace", "user_id"])
async def test_a_hold_is_refused_at_once_while_an_erasure_holds_its_scope(
    pg_conn: Any, org: str, monkeypatch: pytest.MonkeyPatch, scope: str
) -> None:
    """While an erasure holds its scope's admission lock, a hold in the scope answers the
    retryable 503 a commit answers, without queueing for the lock (lock and statement
    timeouts far longer than the answer); after it, the hold stores."""
    from server.memory.store import refusals

    await _patient(monkeypatch)
    ns = f"held-{uuid.uuid4().hex[:8]}"
    write = _write(org, ns, "k", "v", user_id="u1")
    async with pg_conn.transaction():
        await _erasure_page_locks(pg_conn, org, ns, scope)
        started = time.monotonic()
        with pytest.raises(refusals.RefusalLocked):
            await pg_held.hold(write, {})
        assert time.monotonic() - started < 10
        assert await _held_rows(pg_conn, org) == []
    await _held(write)
    assert len(await _held_rows(pg_conn, org)) == 1


@pytest.mark.parametrize("scope", ["namespace", "user_id"])
async def test_a_delete_of_a_key_with_no_head_is_refused_while_an_erasure_holds_its_scope(
    pg_conn: Any, org: str, monkeypatch: pytest.MonkeyPatch, scope: str
) -> None:
    """The delete's own transaction takes its scope's admission locks: while an erasure of
    the namespace or the user holds them, the delete answers the retryable 503 at once
    (lock and statement timeouts far longer than the answer) and supersedes nothing; after
    it, the held write is superseded."""
    from server.memory.store import refusals

    await _patient(monkeypatch)
    ns = f"held-{uuid.uuid4().hex[:8]}"
    await _held(_write(org, ns, "k", "v", user_id="u1"))
    async with pg_conn.transaction():
        await _erasure_page_locks(pg_conn, org, ns, scope)
        started = time.monotonic()
        with pytest.raises(refusals.RefusalLocked):
            await pg_held.forget(HeldKey(org, ns, "k", "u1", None))
        assert time.monotonic() - started < 10
    assert [r["verdict"] for r in await _held_rows(pg_conn, org)] == ["held"]
    await pg_held.forget(HeldKey(org, ns, "k", "u1", None))
    assert [r["verdict"] for r in await _held_rows(pg_conn, org)] == ["superseded"]


async def test_a_delete_of_a_key_with_no_head_takes_its_users_lock_alone(
    pg_conn: Any, org: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The delete takes the user's admission lock exclusively, as a forgetting commit does:
    it waits for a hold in flight under that lock, so the text it refuses is in before the
    next hold checks it. The hold in flight is this connection's shared lock."""
    from server.memory.store import refusals

    await _patient(monkeypatch)
    ns = f"held-{uuid.uuid4().hex[:8]}"
    await _held(_write(org, ns, "k", "v", user_id="u1"))
    async with pg_conn.transaction():
        scope = {"org": org, "namespace": ns, "user_id": "u1"}
        await refusals.lock_postgres(pg_conn, [scope])
        deadline = _deadline()
        forget = asyncio.create_task(pg_held.forget(HeldKey(org, ns, "k", "u1", None)))
        me = await pg_conn.fetchval("SELECT pg_backend_pid()")
        waiter = await _waiting(pg_conn, "pg_advisory_xact_lock(", me, deadline)
        assert waiter is not None, "the delete did not wait for the user's lock"
        assert not forget.done()
    await forget
    assert [r["verdict"] for r in await _held_rows(pg_conn, org)] == ["superseded"]


@pytest.mark.parametrize("scope_type", ["namespace", "user_id"])
async def test_a_hold_is_refused_while_an_unfinished_erasure_may_reach_its_namespace(
    pg_conn: Any, org: str, scope_type: str
) -> None:
    """An erasure whose saga has not completed may still reach the namespace, or the
    user: a hold there is refused as a commit would be (503), and nothing is stored."""
    from server.core.errors import BackendUnavailableError

    ns = f"held-{uuid.uuid4().hex[:8]}"
    erasure = uuid.uuid4()
    await pg_conn.execute(
        "INSERT INTO loom.erasure_ledger (org, id, scope_type, scope_value, requested_at) "
        "VALUES ($1, $2, $3, $4, now())",
        org,
        erasure,
        scope_type,
        ns if scope_type == "namespace" else "u1",
    )
    with pytest.raises(BackendUnavailableError):
        await pg_held.hold(_write(org, ns, "k", "v", user_id="u1"), {})
    assert await _held_rows(pg_conn, org) == []
    await pg_conn.execute(
        "UPDATE loom.erasure_ledger SET completed_at = now() WHERE org = $1 AND id = $2",
        org,
        erasure,
    )
    await _held(_write(org, ns, "k", "v", user_id="u1"))


async def test_a_hold_waits_for_the_namespace_s_redaction(
    call: Any, pg_conn: Any, org: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A hold shares the namespace's generation row, which a redaction and a namespace's
    first commit take alone: the hold waits for it until the lock timeout (503), and a
    hold once it is free stores."""
    from server.core import pg
    from server.settings import settings

    await pg.close_pool()  # the statement timeout is set when the pool opens
    monkeypatch.setattr(settings, "pg_statement_timeout_ms", 30000)
    monkeypatch.setattr(settings, "pg_commit_lock_timeout_ms", 300)
    await pg.fetchval("SELECT 1")  # the pool opens outside the timed waits

    async def refused_after_the_lock_timeout(ns: str) -> None:
        started = time.monotonic()
        with pytest.raises(pg.PostgresUnavailableError):
            await pg_held.hold(_write(org, ns, "k", "v"), {})
        # Far under the 30 s statement timeout, so the 300 ms lock timeout ended it.
        assert 0.29 <= time.monotonic() - started < 10

    ns = f"held-{uuid.uuid4().hex[:8]}"
    # A commit gives the namespace its generation row.
    assert (await call("memory.set", _set(ns, "first", "a first fact"))).status_code == 200
    async with pg_conn.transaction():
        # The generation row, as a redaction in the namespace locks it.
        await pg_conn.execute(
            "SELECT 1 FROM loom.scope_generations WHERE org = $1 AND scope = $2 FOR UPDATE",
            org,
            ns,
        )
        await refused_after_the_lock_timeout(ns)
    await _held(_write(org, ns, "k", "v"))
    # A namespace's first commit, in flight, makes its generation row: a hold waits for it
    # too, so the head that commit writes is the hold's base.
    fresh = f"held-{uuid.uuid4().hex[:8]}"
    async with pg_conn.transaction():
        await pg_conn.execute(
            "INSERT INTO loom.scope_generations (org, scope, generation) VALUES ($1, $2, 1)",
            org,
            fresh,
        )
        await refused_after_the_lock_timeout(fresh)
    await _held(_write(org, fresh, "k", "v"))


@pytest.mark.usefixtures("process_ch")
async def test_text_an_erasure_refused_is_not_held(call: Any, pg_conn: Any, org: str) -> None:
    """A namespace erasure refuses its text: a hold of it is refused as its commit would
    be, and nothing is stored."""
    from server.core.errors import ValidationError
    from server.erasure.store import steps_pg

    ns = f"held-{uuid.uuid4().hex[:8]}"
    stored = await call("memory.set", _set(ns, "k", "the safe code is 4711 for the vault"))
    assert stored.status_code == 200, stored.text
    await steps_pg.delete_pg_memory_by_namespace(org, ns)
    with pytest.raises(ValidationError):
        await pg_held.hold(_write(org, ns, "k", "the safe code is 4711 for the vault"), {})
    assert await _held_rows(pg_conn, org) == []
    await _held(_write(org, ns, "k", "an unrelated new fact about the garden"))


@pytest.mark.usefixtures("process_ch")
@pytest.mark.parametrize("scope", ["namespace", "user_id"])
async def test_an_erasure_refuses_the_text_of_the_held_writes_it_deletes(
    call: Any, pg_conn: Any, org: str, scope: str
) -> None:
    """A held write's text is refused once its scope is erased, as a committed one's is:
    held again or sent to memory.set, it is refused."""
    from server.core.errors import ValidationError
    from server.erasure.store import steps_pg

    ns = f"held-{uuid.uuid4().hex[:8]}"
    user = f"u-{uuid.uuid4().hex[:6]}"
    text = "the gate code is 8086 for the north entrance"
    await _held(_write(org, ns, "k", text, user_id=user))
    if scope == "namespace":
        await steps_pg.delete_pg_memory_by_namespace(org, ns)
    else:
        r = await call(
            "erasure.request", {"scope_type": "user_id", "scope_value": user, "requester": "t"}
        )
        assert r.json()["status"] == "completed", r.text
    assert await _held_rows(pg_conn, org) == []
    with pytest.raises(ValidationError):
        await pg_held.hold(_write(org, ns, "k", text, user_id=user), {})
    r = await call("memory.set", _set(ns, "k", text, user_id=user))
    assert r.status_code == 422, r.text
    await _held(_write(org, ns, "k", "an unrelated new fact about the garden", user_id=user))


async def test_a_redaction_refuses_a_held_write_of_the_redacted_text(
    call: Any, pg_conn: Any, org: str
) -> None:
    """A held write of the redacted version's text to the key is refused and its request
    and claims cleared; one of other text to the key, one of the same text to another key,
    namespace, or by another agent, user or session, stay held, and a decided one of the
    same text keeps its verdict."""
    from server.memory.store import pg_memory

    ns = f"held-{uuid.uuid4().hex[:8]}"
    first = (await call("memory.set", _set(ns, "k", "the safe code is 4711"))).json()
    second = (await call("memory.set", _set(ns, "k", "the safe code changed"))).json()
    same = await _held(_write(org, ns, "k", "the safe code is 4711"))
    other = await _held(_write(org, ns, "k", "the safe code is 9000"))
    elsewhere = [
        await _held(_write(org, ns, "k2", "the safe code is 4711")),
        await _held(_write(org, ns, "k", "the safe code is 4711", agent="b")),
        await _held(_write(org, ns, "k", "the safe code is 4711", user_id="u2")),
        await _held(
            replace(
                _write(org, ns, "k", "the safe code is 4711"), key=(org, ns, "a", "-", "s2", "k")
            )
        ),
        await _held(_write(org, f"{ns}-b", "k", "the safe code is 4711")),
    ]
    decided = await _held(_write(org, ns, "k", "the safe code is 4711"))
    await pg_conn.execute(
        "UPDATE loom.memory_held_writes SET verdict = 'superseded', detail = 'deleted', "
        "request = '{}', principal = '{}' WHERE org = $1 AND held_id = $2",
        org,
        uuid.UUID(decided),
    )
    await pg_memory.redact(
        (org, ns, "a", "-", "-", "k"),
        first["memory_id"],
        int(first["version"]),
        when=datetime.now(UTC),
        reason_blob="",
        head=(second["memory_id"], int(second["version"])),
    )
    rows = {
        r["held_id"]: dict(r)
        for r in await pg_conn.fetch(
            "SELECT held_id::text AS held_id, verdict, detail, request, principal FROM "
            "loom.memory_held_writes WHERE org = $1",
            org,
        )
    }
    assert (rows[same]["verdict"], rows[same]["detail"]) == ("refused", "redacted")
    assert (rows[same]["request"], rows[same]["principal"]) == ({}, {})
    for h in (other, *elsewhere):
        assert rows[h]["verdict"] == "held"
        assert rows[h]["principal"] != {}
    assert "9000" in str(rows[other]["request"])
    assert (rows[decided]["verdict"], rows[decided]["detail"]) == ("superseded", "deleted")
    status = (await call("memory.held_status", {"held_id": same})).json()
    assert (status["status"], status["detail"]) == ("refused", "redacted")


async def test_a_revision_is_held_only_over_the_head_it_read(
    call: Any, pg_conn: Any, org: str
) -> None:
    """A commit that lands between an update's read and its hold moves the head: the
    revision is not held over it, as its own commit would have been refused."""
    ns = f"held-{uuid.uuid4().hex[:8]}"
    first = (await call("memory.set", _set(ns, "k", "the dog is Biscuit"))).json()
    moved = await call("memory.set", _set(ns, "k", "the dog is Rex"))
    assert moved.status_code == 200, moved.text
    revision = replace(
        _write(org, ns, "k", "the dog is Max", operation="memory.update_by_id"),
        request={"org": org, "memory_id": first["memory_id"], "value": "the dog is Max"},
        over_version=int(first["version"]),
    )
    assert await pg_held.hold(revision, {}) is None
    assert await _held_rows(pg_conn, org) == []
    current = replace(revision, over_version=int(moved.json()["version"]))
    await _held(current)
    assert [r["memory_key"] for r in await _held_rows(pg_conn, org)] == ["k"]
    # A key with no head at the hold: the head it read is gone.
    assert await pg_held.hold(replace(revision, key=(org, ns, "a", "-", "-", "gone")), {}) is None


async def test_a_delete_supersedes_the_keys_held_writes_and_clears_them(
    call: Any, pg_conn: Any, org: str
) -> None:
    """A delete supersedes the held writes to what it deletes: the writes held to the key
    of the head it deletes, in its commit; for a key it deletes as such (no head, or one the
    any-agent lookup found), every agent's held under the deleter's user in any session,
    but a write held over its agent's live head. Another agent's write to a
    key whose head the delete found by its exact identity, another user's and another key's,
    and the key's in another namespace, stay held."""
    ns = f"held-{uuid.uuid4().hex[:8]}"
    for agent, key in (("a", "k"), ("c", "k"), ("d", "fallback"), ("b", "fallback")):
        body = _set(ns, key, f"{agent}'s fact about {key}", agent=agent)
        assert (await call("memory.set", body)).status_code == 200, body
    by_a = await _held(_write(org, ns, "k", "the safe code is 9000"))
    # Agent b has no head on k: had its write committed, deleting a's head leaves it.
    by_b = await _held(_write(org, ns, "k", "the safe code is 1234", agent="b"))
    by_c = await _held(_write(org, ns, "k", "the safe code is 5555", agent="c"))
    # The delete finds no head of agent a on this key and tombstones agent b's.
    over_fallback = await _held(_write(org, ns, "fallback", "agent a's pending fact"))
    over_b = await _held(_write(org, ns, "fallback", "agent b's newer fact", agent="b"))
    by_c_on_fallback = await _held(_write(org, ns, "fallback", "agent c's fact", agent="c"))
    # Agent d's older head stays: a write held over it is not the key's newest.
    over_d = await _held(_write(org, ns, "fallback", "agent d's newer fact", agent="d"))
    only_held = await _held(_write(org, ns, "new", "a key with no head yet", agent="b"))
    other_user = await _held(_write(org, ns, "new", "another user's write", user_id="u2"))
    session = replace(
        _write(org, ns, "new", "another session's write"), key=(org, ns, "a", "-", "s2", "new")
    )
    other_session = await _held(session)
    other = await _held(_write(org, ns, "other", "unrelated"))
    other_namespace = await _held(_write(org, f"{ns}-b", "new", "another namespace's write"))
    for key in ("k", "fallback", "new"):
        gone = await call("memory.delete", {"namespace": ns, "agent": "a", "memory_key": key})
        assert gone.status_code == 200, gone.text
    rows = {
        r["held_id"]: dict(r)
        for r in await pg_conn.fetch(
            "SELECT held_id::text AS held_id, verdict, detail, request FROM "
            "loom.memory_held_writes WHERE org = $1",
            org,
        )
    }
    for h in (by_a, over_fallback, over_b, by_c_on_fallback, only_held, other_session):
        assert (rows[h]["verdict"], rows[h]["detail"]) == ("superseded", "deleted")
        assert rows[h]["request"] == {}
    for h in (by_b, by_c, over_d, other_user, other, other_namespace):
        assert rows[h]["verdict"] == "held"
    status = (await call("memory.held_status", {"held_id": by_a})).json()
    assert status["status"] == "superseded"
    # Their text is refused as the committed text the delete removes is.
    for key, text, agent in (
        ("k", "the safe code is 9000", "a"),
        ("fallback", "agent a's pending fact", "a"),
        ("new", "a key with no head yet", "b"),
    ):
        r = await call("memory.set", _set(ns, key, text, agent=agent))
        assert r.status_code == 422, r.text
    assert (await call("memory.held_status", {"held_id": other})).json()["status"] == "held"
    got = (await call("memory.get", {"namespace": ns, "agent": "a", "memory_key": "new"})).json()
    assert "held_version" not in got


async def test_held_version_is_the_newest_of_the_readers_user_any_agents_and_sessions(
    call: Any, control_plane_url: str, mint_test_token: Any, org: str
) -> None:
    """In the sessions a delete of the key forgets: every one, or only the one a token that
    reads its own session names."""
    ns = f"held-{uuid.uuid4().hex[:8]}"

    def in_session(session_id: str, value: str, agent: str = "a") -> pg_held.HeldWrite:
        write = _write(org, ns, "k", value, user_id="u1", agent=agent)
        return replace(write, key=(org, ns, agent, "u1", session_id, "k"))

    await _held(in_session("s1", "older"))
    newer = await _held(in_session("s1", "newer", agent="b"))
    another = await _held(_write(org, ns, "k", "another user's", user_id="u2"))
    in_s2 = await _held(in_session("s2", "another session's"))

    async def held_id(user_id: str) -> str | None:
        body = {"namespace": ns, "agent": "a", "user_id": user_id, "memory_key": "k"}
        got = (await call("memory.get", body)).json()
        return (got.get("held_version") or {}).get("held_id")

    assert await held_id("u1") == in_s2
    assert await held_id("u2") == another
    assert await held_id("u3") is None
    token = mint_test_token(
        org=org, namespaces=[ns], roles=["viewer"], read_scope="own_session", read_user_id="u1"
    )
    async with httpx.AsyncClient(base_url=control_plane_url, timeout=30) as c:
        for session_id, expected in (("s1", newer), ("s2", in_s2)):
            body = {"org": org, "namespace": ns, "agent": "a", "memory_key": "k"}
            body |= {"user_id": "u1", "session_id": session_id}
            r = await c.post(
                "/v1/memory.get", json=body, headers={"Authorization": f"Bearer {token}"}
            )
            assert r.status_code == 200, r.text
            assert r.json()["held_version"]["held_id"] == expected, session_id


async def test_held_status_answers_outside_the_callers_namespaces_or_user_as_not_found(
    control_plane_url: str, mint_test_token: Any, org: str
) -> None:
    ns = f"held-{uuid.uuid4().hex[:8]}"
    held = await _held(_write(org, ns, "k", "v", user_id="u1"))
    tokens = {
        "namespace": (mint_test_token(org=org, namespaces=[ns], roles=["viewer"]), True),
        "another namespace": (
            mint_test_token(org=org, namespaces=[f"{ns}-x"], roles=["viewer"]),
            False,
        ),
        "its user": (
            mint_test_token(org=org, namespaces=[ns], roles=["viewer"], read_user_id="u1"),
            True,
        ),
        "another user": (
            mint_test_token(org=org, namespaces=[ns], roles=["viewer"], read_user_id="u2"),
            False,
        ),
    }
    async with httpx.AsyncClient(base_url=control_plane_url, timeout=30) as c:
        for name, (token, found) in tokens.items():
            r = await c.post(
                "/v1/memory.held_status",
                json={"org": org, "held_id": held},
                headers={"Authorization": f"Bearer {token}"},
            )
            assert r.status_code == 200, (name, r.text)
            assert r.json()["found"] is found, name


async def test_a_token_pinned_to_one_user_sees_that_user_s_held_version_only(
    control_plane_url: str, mint_test_token: Any, org: str
) -> None:
    ns = f"held-{uuid.uuid4().hex[:8]}"
    await _held(_write(org, ns, "k", "u1's write", user_id="u1"))
    own = await _held(_write(org, ns, "k", "u2's write", user_id="u2"))
    token = mint_test_token(org=org, namespaces=[ns], roles=["viewer"], read_user_id="u2")
    async with httpx.AsyncClient(base_url=control_plane_url, timeout=30) as c:
        seen = {}
        for user_id in ("u1", "u2"):
            r = await c.post(
                "/v1/memory.get",
                json={
                    "org": org,
                    "namespace": ns,
                    "agent": "a",
                    "user_id": user_id,
                    "memory_key": "k",
                },
                headers={"Authorization": f"Bearer {token}"},
            )
            seen[user_id] = (r.status_code, (r.json().get("held_version") or {}).get("held_id"))
    # A read naming another user is refused before anything is read.
    assert seen == {"u1": (403, None), "u2": (200, own)}


async def test_a_hold_waits_its_turn_behind_another_hold_of_the_org(
    pg_conn: Any, org: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """While another hold of the org counts its bounds, a hold waits for its turn and is
    stored once that hold ends."""
    await _patient(monkeypatch)
    ns = f"held-{uuid.uuid4().hex[:8]}"
    async with pg_conn.transaction():
        await pg_conn.execute(f"SELECT pg_advisory_xact_lock({pg_held._HOLD_LOCK})", org)
        deadline = _deadline()
        hold = asyncio.create_task(pg_held.hold(_write(org, ns, "k", "v"), {}))
        me = await pg_conn.fetchval("SELECT pg_backend_pid()")
        waiter = await _waiting(pg_conn, "loom.held/", me, deadline)
        assert waiter is not None, "the hold did not wait for its turn"
    assert await hold is not None
    assert [r["memory_key"] for r in await _held_rows(pg_conn, org)] == ["k"]


async def test_a_held_request_reads_back_as_it_was_sent(pg_conn: Any, org: str) -> None:
    """Numbers whose `jsonb` form differs (1e16 as an integer, -0.0 as 0) read back as sent,
    so the value the admission replays is the one the answer's hash names."""
    ns = f"held-{uuid.uuid4().hex[:8]}"
    value = {"n": 1e16, "z": -0.0}
    write = _write(org, ns, "k", "v")
    write = replace(write, request={**write.request, "value": value})
    held = await _held(write)
    got = await pg_conn.fetchval(
        "SELECT (request->'value')::text FROM loom.memory_held_writes "
        "WHERE org = $1 AND held_id = $2",
        org,
        uuid.UUID(held),
    )
    assert json.dumps(json.loads(got)) == json.dumps(value)


# Past the lock timeout, or the statement timeout when that ends the wait first.
@pytest.mark.parametrize("lock_timeout_ms", [200, 30000])
async def test_a_hold_whose_turn_does_not_come_stores_nothing(
    pg_conn: Any, org: str, monkeypatch: pytest.MonkeyPatch, lock_timeout_ms: int
) -> None:
    """A hold whose turn does not come answers its write's own error (None), not a
    Postgres outage, and stores nothing, once the shorter of the two timeouts ends the
    wait."""
    from server.core import pg
    from server.settings import settings

    await pg.close_pool()  # the statement timeout is set when the pool opens
    monkeypatch.setattr(settings, "pg_statement_timeout_ms", 6000)
    monkeypatch.setattr(settings, "pg_commit_lock_timeout_ms", lock_timeout_ms)
    shorter_s = min(lock_timeout_ms, 6000) / 1000
    await pg.fetchval("SELECT 1")  # the pool opens outside the timed wait
    ns = f"held-{uuid.uuid4().hex[:8]}"
    async with pg_conn.transaction():
        await pg_conn.execute(f"SELECT pg_advisory_xact_lock({pg_held._HOLD_LOCK})", org)
        started = time.monotonic()
        assert await pg_held.hold(_write(org, ns, "k", "v"), {}) is None
        waited = time.monotonic() - started
        # Well clear of the other timeout, which is 6 s or 30 s.
        assert shorter_s - 0.1 <= waited < shorter_s + 5
    assert await _held_rows(pg_conn, org) == []


async def test_a_hold_in_a_namespace_with_no_commit_makes_its_generation_row(
    pg_conn: Any, org: str
) -> None:
    """A namespace no commit has reached has no generation row; the hold makes it at 0, so
    the first commit there takes the row the hold shares and waits for it."""
    ns = f"held-{uuid.uuid4().hex[:8]}"
    assert await pg_held.hold(_write(org, ns, "k", "held before any commit"), {}) is not None
    generation = await pg_conn.fetchval(
        "SELECT generation FROM loom.scope_generations WHERE org = $1 AND scope = $2", org, ns
    )
    assert generation == 0


async def test_a_commit_of_the_namespace_waits_for_a_hold_in_flight(
    call: Any, pg_conn: Any, org: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A hold shares the namespace's generation row, which each commit takes alone: a
    commit waits until the hold ends. The hold is parked at its insert by a lock on the
    table."""
    # The parked hold waits through a whole `memory.set`, which a loaded host can stretch.
    await _patient(monkeypatch)
    ns = f"held-{uuid.uuid4().hex[:8]}"
    # The namespace's generation row exists, so the hold takes it rather than making it.
    assert (await call("memory.set", _set(ns, "k", "a first fact"))).status_code == 200

    async with pg_conn.transaction():
        await pg_conn.execute("LOCK TABLE loom.memory_held_writes IN SHARE MODE")
        deadline = _deadline()
        hold = asyncio.create_task(pg_held.hold(_write(org, ns, "k", "a held fact"), {}))
        me = await pg_conn.fetchval("SELECT pg_backend_pid()")
        holder = await _waiting(pg_conn, "INSERT INTO loom.memory_held_writes", me, deadline)
        assert holder is not None, "the hold did not park at its insert"
        commit = asyncio.create_task(call("memory.set", _set(ns, "k", "a commit after it")))
        # The commit waits on the generation row the parked hold shares. The server's own
        # commit lock timeout (2 s by default) can end that wait before a poll on a loaded
        # host sees it: then the commit's 503 for the lock is the wait.
        waiter = await _waiting(pg_conn, "scope_generations", holder, deadline)
        if waiter is None:
            r = await commit
            assert r.status_code == 503, "the commit did not wait for the hold"
            assert r.json()["detail"]["code"] == "POSTGRES_UNAVAILABLE", r.text
        # Else the commit seen blocked by the hold is the wait, whether or not its lock
        # timeout has answered since.
    held = await hold
    assert held is not None
    r = await commit
    if r.status_code == 503 and r.json()["detail"]["code"] == "POSTGRES_UNAVAILABLE":
        # The wait ended before the hold committed; sent again once it has, it lands.
        r = await call("memory.set", _set(ns, "k", "a commit after it"))
    # Committed: a 200, or a 503 whose ClickHouse rows a loaded host has not published yet.
    assert r.status_code == 200 or r.json()["detail"].get("committed") is True, r.text
    assert [row["memory_key"] for row in await _held_rows(pg_conn, org)] == ["k"]


async def test_a_delete_naming_a_session_reads_every_session_without_a_session_token(
    call: Any, pg_conn: Any, org: str
) -> None:
    """The body's session narrows neither lookup for a token that reads every session, so
    the writes held in any session are the delete's."""
    ns = f"held-{uuid.uuid4().hex[:8]}"
    hook = await _held(
        replace(
            _write(org, ns, "k", "the hook's fact", agent="hook"),
            key=(org, ns, "hook", "-", "s2", "k"),
        )
    )
    body = {"namespace": ns, "agent": "chat", "session_id": "s1", "memory_key": "k"}
    assert (await call("memory.delete", body)).json()["found"] is False
    verdicts = {r["held_id"]: r["verdict"] for r in await _verdict_rows(pg_conn, org)}
    assert verdicts == {hook: "superseded"}


async def test_a_token_reading_its_own_session_sees_that_sessions_held_writes(
    control_plane_url: str, mint_test_token: Any, org: str
) -> None:
    ns = f"held-{uuid.uuid4().hex[:8]}"
    held = {
        s: await _held(
            replace(_write(org, ns, "k", f"{s}'s", user_id="u1"), key=(org, ns, "a", "u1", s, "k"))
        )
        for s in ("s1", "s2")
    }
    token = mint_test_token(
        org=org, namespaces=[ns], roles=["viewer"], read_scope="own_session", read_user_id="u1"
    )
    body = {"org": org, "namespace": ns, "agent": "a", "user_id": "u1", "memory_key": "k"}
    async with httpx.AsyncClient(base_url=control_plane_url, timeout=30) as c:
        r = await c.post(
            "/v1/memory.get",
            json={**body, "session_id": "s1"},
            headers={"Authorization": f"Bearer {token}"},
        )
        assert r.status_code == 200, r.text
        assert r.json()["held_version"]["held_id"] == held["s1"]
        # The token names the session it reads as, and reads that session's verdicts only.
        for s, found in (("s1", True), ("s2", False)):
            r = await c.post(
                "/v1/memory.held_status",
                json={"org": org, "held_id": held[s], "user_id": "u1", "session_id": "s1"},
                headers={"Authorization": f"Bearer {token}"},
            )
            assert r.status_code == 200, r.text
            assert r.json()["found"] is found, s


@pytest.fixture
def embedder_down(monkeypatch: pytest.MonkeyPatch) -> None:
    """The deployment's embedder, whose calls fail as a provider client's do when its
    connection is refused past its retries, for the set and the update paths."""
    from server.clients._retry import unavailable_after_retries
    from server.memory.app import update as update_mod
    from server.memory.app import write as write_mod

    real = write_mod.get_embedder()

    class _Down:
        def __getattr__(self, name: str) -> Any:
            return getattr(real, name)

        async def embed(self, *_: Any) -> Any:
            with unavailable_after_retries("compatible", "down"):
                raise httpx.ConnectError("connection refused")

        embed_many = embed

    for module in (write_mod, update_mod):
        monkeypatch.setattr(module, "get_embedder", lambda *_, **__: _Down())


@pytest.mark.usefixtures("process_ch", "embedder_down")
async def test_the_set_op_holds_a_write_whose_embedder_is_unreachable(
    pg_conn: Any, org: str
) -> None:
    """The op, in this process against the authority: a refused connection to the
    embedder is held, the row keeps the validated request, and the answer names it."""
    from server.memory.api.models_crud import MemorySetInput
    from server.memory.app import write as write_mod

    ns = f"held-{uuid.uuid4().hex[:8]}"
    out = await write_mod.handle_memory_set_op(
        MemorySetInput(**_set(ns, "k", "the dog is Biscuit", org=org))
    )
    assert out.admission == "held" and out.held_id
    [row] = await _held_rows(pg_conn, org)
    assert (row["memory_key"], row["verdict"]) == ("k", "held")
    assert row["request"]["value"] == "the dog is Biscuit"


@pytest.mark.usefixtures("process_ch", "embedder_down")
async def test_a_retry_replays_the_held_answer_with_its_advisories(pg_conn: Any, org: str) -> None:
    """The hold stores the held answer, advisories included, as the claim's answer, so a
    retry replays it even when the transport stores nothing after; the transport's answer,
    stored after, is the op's."""
    from server.core import idempotency
    from server.memory.api.models_crud import MemorySetInput
    from server.memory.app import write as write_mod

    ns = f"held-{uuid.uuid4().hex[:8]}"
    await pg_conn.execute(
        "INSERT INTO loom.idempotency (org, key_hash, subject, operation, request_digest, "
        "state, lease_until, expires_at) VALUES ($1, 'k1', 's', 'memory.set', 'd', "
        "'running', now() + interval '1 minute', now() + interval '1 day')",
        org,
    )
    value = json.dumps({"dog": "Biscuit", "owner": "the household", "breed": "beagle", "age": 4})
    idempotency._bound.set((org, "k1", 1))
    idempotency._bound_op.set("memory.set")
    try:
        out = await write_mod.handle_memory_set_op(MemorySetInput(**_set(ns, "k", value, org=org)))
        held = await idempotency.check_owned(
            idempotency.Scope(org=org, key="k1", subject="s"), "memory.set", "d"
        )
        assert out.advisories != []
        assert held.hit is not None and held.hit.body == out.model_dump(mode="json")
        await idempotency.store(
            "k1", "d", "memory.set", 200, out.model_dump(mode="json"), org=org, subject="s"
        )
    finally:
        idempotency.unbind()
    assert out.admission == "held" and out.advisories
    replay = await idempotency.check_owned(
        idempotency.Scope(org=org, key="k1", subject="s"), "memory.set", "d"
    )
    assert replay.hit is not None and replay.hit.body["advisories"] == out.advisories


@pytest.mark.usefixtures("process_ch")
async def test_the_update_op_holds_a_revision_over_the_head_it_read(
    call: Any, pg_conn: Any, org: str, request: pytest.FixtureRequest
) -> None:
    """memory.update_by_id, in this process: with the embedder down the revision is held
    over the head the update read (its seq and memory_id), and answers `updated: false`."""
    from server.memory.api.models_crud import MemoryUpdateByIdInput
    from server.memory.app import update as update_mod

    ns = f"held-{uuid.uuid4().hex[:8]}"
    first = (await call("memory.set", _set(ns, "k", "the dog is Biscuit"))).json()
    head = await pg_conn.fetchrow(
        "SELECT seq, memory_id::text AS memory_id FROM loom.memory_current "
        "WHERE org = $1 AND namespace = $2",
        org,
        ns,
    )
    request.getfixturevalue("embedder_down")
    out = await update_mod.handle_memory_update_by_id_op(
        MemoryUpdateByIdInput(org=org, memory_id=first["memory_id"], value="the dog is Rex")
    )
    assert (out.admission, out.updated) == ("held", False) and out.held_id
    [row] = await _held_rows(pg_conn, org)
    assert (row["memory_key"], row["verdict"]) == ("k", "held")
    assert (row["base_seq"], row["memory_id"]) == (head["seq"], head["memory_id"])
    assert row["request"]["value"] == "the dog is Rex"


async def test_a_delete_that_finds_the_head_in_another_session_supersedes_its_own(
    call: Any, pg_conn: Any, org: str
) -> None:
    """A delete whose head is another session's (a hook's) supersedes, besides the writes
    held over that head, the writes to the key of every agent and session it reads."""
    ns = f"held-{uuid.uuid4().hex[:8]}"
    hook = {**_set(ns, "k", "the hook's fact"), "agent": "hook", "session_id": "s2"}
    assert (await call("memory.set", hook)).status_code == 200
    mine = await _held(_write(org, ns, "k", "the safe code is 1234", agent="chat"))
    over_hook = replace(
        _write(org, ns, "k", "the hook's newer fact"), key=(org, ns, "hook", "-", "s2", "k")
    )
    hooks = await _held(over_hook)
    third = replace(
        _write(org, ns, "k", "a third agent's fact"), key=(org, ns, "c", "-", "s4", "k")
    )
    thirds = await _held(third)
    gone = await call("memory.delete", {"namespace": ns, "agent": "chat", "memory_key": "k"})
    assert gone.json()["tombstoned"] is True, gone.text
    verdicts = {r["held_id"]: r["verdict"] for r in await _verdict_rows(pg_conn, org)}
    assert verdicts == {
        mine: "superseded",
        hooks: "superseded",
        thirds: "superseded",
    }


async def test_a_delete_as_any_agent_supersedes_every_agents_held_writes(
    call: Any, pg_conn: Any, org: str
) -> None:
    """A delete as agent `*` deletes the key as such: the writes held over the head it
    tombstones and every other agent's."""
    ns = f"held-{uuid.uuid4().hex[:8]}"
    assert (await call("memory.set", _set(ns, "k", "b's fact", agent="b"))).status_code == 200
    over_head = await _held(_write(org, ns, "k", "b's newer fact", agent="b"))
    no_head = await _held(_write(org, ns, "k", "c's fact", agent="c"))
    gone = await call("memory.delete", {"namespace": ns, "agent": "*", "memory_key": "k"})
    assert gone.json()["tombstoned"] is True, gone.text
    nothing = await _held(_write(org, ns, "unwritten", "d's fact", agent="d"))
    gone = await call("memory.delete", {"namespace": ns, "agent": "*", "memory_key": "unwritten"})
    assert gone.json()["found"] is False, gone.text
    # A head its agent tombstoned before the hold is not live: the write over it goes.
    assert (await call("memory.set", _set(ns, "gone", "e's fact", agent="e"))).status_code == 200
    gone = await call("memory.delete", {"namespace": ns, "agent": "e", "memory_key": "gone"})
    assert gone.json()["tombstoned"] is True, gone.text
    over_tombstone = await _held(_write(org, ns, "gone", "a later note by e", agent="e"))
    gone = await call("memory.delete", {"namespace": ns, "agent": "*", "memory_key": "gone"})
    assert gone.json()["found"] is False, gone.text
    verdicts = {r["held_id"]: r["verdict"] for r in await _verdict_rows(pg_conn, org)}
    assert verdicts == {
        over_head: "superseded",
        no_head: "superseded",
        nothing: "superseded",
        over_tombstone: "superseded",
    }


async def test_a_delete_that_finds_only_another_users_head_forgets_its_own_users(
    call: Any, pg_conn: Any, org: str
) -> None:
    """The any-agent lookup's head of another user is not the deleter's: the key has no
    head of its user, so its user's held writes are superseded and the other user's stay."""
    ns = f"held-{uuid.uuid4().hex[:8]}"
    body = _set(ns, "k", "u2's fact", agent="b", user_id="u2")
    assert (await call("memory.set", body)).status_code == 200
    mine = await _held(_write(org, ns, "k", "c's fact", agent="c"))
    theirs = await _held(_write(org, ns, "k", "u2's newer fact", agent="b", user_id="u2"))
    gone = await call("memory.delete", {"namespace": ns, "agent": "a", "memory_key": "k"})
    assert gone.json()["found"] is False, gone.text
    verdicts = {r["held_id"]: r["verdict"] for r in await _verdict_rows(pg_conn, org)}
    assert verdicts == {mine: "superseded", theirs: "held"}


async def test_a_delete_by_a_session_token_supersedes_that_sessions_held_writes(
    control_plane_url: str, mint_test_token: Any, pg_conn: Any, org: str
) -> None:
    """A token reading its own session deletes the key in that session: the writes held
    there, over the head it found through the any-agent lookup or on a key with none, and
    not another session's."""
    ns = f"held-{uuid.uuid4().hex[:8]}"
    token = mint_test_token(
        org=org, namespaces=[ns], roles=["writer"], read_scope="own_session", read_user_id="u1"
    )
    async with httpx.AsyncClient(
        base_url=control_plane_url, headers={"Authorization": f"Bearer {token}"}, timeout=30
    ) as client:

        async def call(op: str, body: dict[str, Any]) -> httpx.Response:
            return await client.post(
                f"/v1/{op}", json={"org": org, "user_id": "u1", "session_id": "s1", **body}
            )

        r = await call("memory.set", _set(ns, "k", "b's", agent="b"))
        assert r.status_code == 200, r.text
        held = {
            session: await _held(
                replace(
                    _write(org, ns, "k", f"c's in {session}", agent="c", user_id="u1"),
                    key=(org, ns, "c", "u1", session, "k"),
                )
            )
            for session in ("s1", "s2")
        }
        gone = await call("memory.delete", {"namespace": ns, "agent": "a", "memory_key": "k"})
        assert gone.json()["tombstoned"] is True, gone.text
        unwritten = {
            session: await _held(
                replace(
                    _write(org, ns, "none", f"d's in {session}", agent="d", user_id="u1"),
                    key=(org, ns, "d", "u1", session, "none"),
                )
            )
            for session in ("s1", "s2")
        }
        gone = await call("memory.delete", {"namespace": ns, "agent": "a", "memory_key": "none"})
        assert gone.json()["found"] is False, gone.text
    verdicts = {r["held_id"]: r["verdict"] for r in await _verdict_rows(pg_conn, org)}
    assert verdicts == {
        held["s1"]: "superseded",
        held["s2"]: "held",
        unwritten["s1"]: "superseded",
        unwritten["s2"]: "held",
    }


async def _verdict_rows(pg_conn: Any, org: str) -> list[Any]:
    return list(
        await pg_conn.fetch(
            "SELECT held_id::text AS held_id, verdict FROM loom.memory_held_writes WHERE org = $1",
            org,
        )
    )


async def _verdict(pg_conn: Any, org: str, held_id: str) -> str:
    return str(
        await pg_conn.fetchval(
            "SELECT verdict FROM loom.memory_held_writes WHERE org = $1 AND held_id = $2",
            org,
            uuid.UUID(held_id),
        )
    )


async def test_forgetting_a_key_spares_a_write_over_a_live_head_and_other_sessions(
    call: Any, pg_conn: Any, org: str
) -> None:
    """`pg_held.forget` supersedes in the session it names, or all, but a write held over
    its own agent's live head."""
    ns = f"held-{uuid.uuid4().hex[:8]}"
    assert (await call("memory.set", _set(ns, "k", "b's fact", agent="b"))).status_code == 200
    over_live = await _held(_write(org, ns, "k", "b's newer fact", agent="b"))
    s1 = await _held(replace(_write(org, ns, "k", "s1's"), key=(org, ns, "a", "-", "s1", "k")))
    s2 = await _held(replace(_write(org, ns, "k", "s2's"), key=(org, ns, "a", "-", "s2", "k")))
    await pg_held.forget(HeldKey(org, ns, "k", "-", "s1"))
    verdicts = {r["held_id"]: r["verdict"] for r in await _verdict_rows(pg_conn, org)}
    assert verdicts == {over_live: "held", s1: "superseded", s2: "held"}
    await pg_held.forget(HeldKey(org, ns, "k", "-", None))
    assert await _verdict(pg_conn, org, s2) == "superseded"


async def test_forgetting_a_key_supersedes_a_write_held_before_its_agent_had_a_head(
    call: Any, pg_conn: Any, org: str
) -> None:
    """A write held while its agent had no head goes with the key even after a head is
    written: only a write held over the live head is spared."""
    ns = f"held-{uuid.uuid4().hex[:8]}"
    held = await _held(_write(org, ns, "k", "b's held fact", agent="b"))
    assert (await call("memory.set", _set(ns, "k", "b's fact", agent="b"))).status_code == 200
    await pg_held.forget(HeldKey(org, ns, "k", "-", None))
    assert await _verdict(pg_conn, org, held) == "superseded"


async def test_forgetting_a_key_supersedes_a_write_held_over_a_head_restored_since(
    call: Any, pg_conn: Any, org: str
) -> None:
    """A write held over a deleted head goes with the key even when a restore brought that
    memory back since: the restored head is not the head it was held over."""
    from server.memory.store import pg_memory, rows

    ns = f"held-{uuid.uuid4().hex[:8]}"
    assert (await call("memory.set", _set(ns, "k", "b's fact", agent="b"))).status_code == 200
    head = rows._hydrate(await _head_row(pg_conn, org, ns))
    tombstone = rows.build_memory_version_row(
        head, version=rows.next_version(), tombstoned_at=datetime.now(UTC)
    )
    await pg_memory.commit_versions([tombstone], [{}], writer="human:test", rules={})
    held = await _held(_write(org, ns, "k", "b's held fact", agent="b"))
    restored = await call("memory.restore", {"namespace": ns, "agent": "b", "memory_key": "k"})
    assert restored.status_code == 200 and restored.json()["restored"] is True, restored.text
    assert str((await _head_row(pg_conn, org, ns))["memory_id"]) == str(head.memory_id)
    await pg_held.forget(HeldKey(org, ns, "k", "-", None))
    assert await _verdict(pg_conn, org, held) == "superseded"


async def test_forgetting_a_key_supersedes_a_write_held_over_a_head_unpinned_since(
    call: Any, pg_conn: Any, org: str
) -> None:
    """An unpin keeps the head's value but writes another head: this build moves no held
    write's base, so the write held over the pinned head goes with the key."""
    ns = f"held-{uuid.uuid4().hex[:8]}"
    assert (await call("memory.pin", _set(ns, "k", "b's fact", agent="b"))).status_code == 200
    held = await _held(_write(org, ns, "k", "b's newer fact", agent="b"))
    r = await call("memory.unpin", {"namespace": ns, "agent": "b", "memory_key": "k"})
    assert r.json()["unpinned"] is True, r.text
    await pg_held.forget(HeldKey(org, ns, "k", "-", None))
    assert await _verdict(pg_conn, org, held) == "superseded"


async def test_a_clear_and_a_delete_version_leave_held_writes_as_they_are(
    call: Any, pg_conn: Any, org: str
) -> None:
    """Only memory.delete supersedes held writes: a delete_version of the key's older
    version and a clear of the agent's rows leave them held, for the admission to judge."""
    ns = f"held-{uuid.uuid4().hex[:8]}"
    first = (await call("memory.set", _set(ns, "k", "the dog is Biscuit"))).json()
    assert (await call("memory.set", _set(ns, "k", "the dog is Rex"))).status_code == 200
    await _held(_write(org, ns, "k", "the dog is Max"))
    await _held(_write(org, ns, "unwritten", "a key the clear covers"))
    body = {"namespace": ns, "agent": "a", "memory_key": "k", "version": first["version"]}
    r = await call("memory.delete_version", body)
    assert r.status_code == 200, r.text
    r = await call("memory.clear", {"namespace": ns, "agent": "a", "confirm_subject": "a"})
    assert r.status_code == 200, r.text
    rows = await _held_rows(pg_conn, org)
    assert [(r["memory_key"], r["verdict"]) for r in rows] == [
        ("k", "held"),
        ("unwritten", "held"),
    ]


async def test_a_code_members_delete_supersedes_only_the_writes_it_held(
    pg_conn: Any, org: str
) -> None:
    """Under the member rule a member deletes only its own rows, so only its own held
    writes: another member's stays held, with its claims."""
    ns = f"held-{uuid.uuid4().hex[:8]}"
    mine = await _held(replace(_write(org, ns, "k", "my fact"), actor="member-a"))
    theirs = await _held(replace(_write(org, ns, "k", "their fact", agent="b"), actor="member-b"))
    await pg_held.forget(HeldKey(org, ns, "k", "-", None), actor="member-a")
    rows = {
        r["held_id"]: (r["verdict"], r["principal"] == {})
        for r in await pg_conn.fetch(
            "SELECT held_id::text AS held_id, verdict, principal FROM loom.memory_held_writes "
            "WHERE org = $1",
            org,
        )
    }
    assert rows == {mine: ("superseded", True), theirs: ("held", False)}


async def test_a_code_members_forgetting_commit_supersedes_only_its_own_held_writes(
    pg_conn: Any, org: str
) -> None:
    """The statements a member's tombstone commit runs (`HeldForget.actor`): over the
    head's key and for the key as such, only the writes that member held."""
    from server.memory.store import pg_memory

    ns = f"held-{uuid.uuid4().hex[:8]}"
    mine = await _held(replace(_write(org, ns, "k", "my fact"), actor="member-a"))
    same_key = await _held(replace(_write(org, ns, "k", "their fact"), actor="member-b"))
    other_agent = await _held(
        replace(_write(org, ns, "k", "their other fact", agent="b"), actor="member-b")
    )
    async with pg_conn.transaction():
        await pg_conn.fetch(pg_memory.SUPERSEDE_HELD, org, ns, "a", "-", "-", "k", "member-a")
        await pg_conn.fetch(pg_memory.FORGET_HELD, org, ns, "k", "-", None, "member-a")
    verdicts = {r["held_id"]: r["verdict"] for r in await _verdict_rows(pg_conn, org)}
    assert verdicts == {mine: "superseded", same_key: "held", other_agent: "held"}


async def test_a_reseal_seals_a_held_writes_signing_key_again(
    pg_conn: Any, org: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """`loom secrets reseal` seals the signing key identity an undecided write's claims
    keep again under the new root, so the previous root can be dropped; one neither root
    opens is named, and a dry run writes nothing."""
    from server.core.secrets_at_rest import seal, unseal
    from server.settings import settings

    ns = f"held-{uuid.uuid4().hex[:8]}"
    claims = {"subject": "sa:writer", "org": org}
    old = str(settings.jwt_secret)
    held = await _held(
        replace(
            _write(org, ns, "k", "v"),
            principal={
                **claims,
                "signing_authority": seal(pg_held.SIGNING_PURPOSE, '{"kid": "k1"}'),
            },
        )
    )
    monkeypatch.setattr(settings, "jwt_secret", "another-root-secret-neither-opens")
    gone = await _held(
        replace(
            _write(org, ns, "k2", "w"),
            principal={
                **claims,
                "signing_authority": seal(pg_held.SIGNING_PURPOSE, '{"kid": "k2"}'),
            },
        )
    )

    async def sealed(held_id: str) -> str:
        return await pg_conn.fetchval(
            "SELECT principal->>'signing_authority' FROM loom.memory_held_writes "
            "WHERE org = $1 AND held_id = $2",
            org,
            uuid.UUID(held_id),
        )

    before = await sealed(held)
    monkeypatch.setattr(settings, "jwt_secret", "the-new-root-secret-after-rotation")
    monkeypatch.setattr(settings, "jwt_secret_previous", old)
    try:
        _, lost = await pg_held.reseal_signing(dry_run=True)
        assert f"{org}/{gone}" in lost and f"{org}/{held}" not in lost
        assert await sealed(held) == before
        _, lost = await pg_held.reseal_signing(dry_run=False)
        assert f"{org}/{gone}" in lost and f"{org}/{held}" not in lost
        assert await sealed(held) != before
        monkeypatch.setattr(settings, "jwt_secret_previous", "")
        assert unseal(pg_held.SIGNING_PURPOSE, await sealed(held)) == '{"kid": "k1"}'
    finally:
        # The reseal reads the whole table: put the rows of others back under the root the
        # server under test runs with, and delete this test's.
        monkeypatch.setattr(settings, "jwt_secret_previous", "the-new-root-secret-after-rotation")
        monkeypatch.setattr(settings, "jwt_secret", old)
        await pg_held.reseal_signing(dry_run=False)
        await pg_conn.execute(
            "DELETE FROM loom.memory_held_writes WHERE org = $1 AND held_id = ANY($2::uuid[])",
            org,
            [uuid.UUID(held), uuid.UUID(gone)],
        )


@pytest.mark.parametrize(
    ("verdict", "principal"),
    [("superseded", None), ("held", {"signing_authority": "sealed since"})],
)
async def test_a_reseal_writes_no_row_changed_since_it_read_it(
    pg_conn: Any,
    org: str,
    monkeypatch: pytest.MonkeyPatch,
    verdict: str,
    principal: dict[str, str] | None,
) -> None:
    """A write decided, or sealed again, between the reseal's read and its write keeps
    what that left and is not counted: the write only lands on a row still held with the
    value read."""
    from server.core import pg
    from server.core.secrets_at_rest import seal
    from server.settings import settings

    ns = f"held-{uuid.uuid4().hex[:8]}"
    old = str(settings.jwt_secret)
    held = await _held(
        replace(
            _write(org, ns, "k", "v"),
            principal={
                "subject": "sa:writer",
                "org": org,
                "signing_authority": seal(pg_held.SIGNING_PURPOSE, "{}"),
            },
        )
    )
    real_execute = pg.execute
    statuses: list[str] = []

    async def decided_first(sql: str, *args: Any) -> str:
        if args and args[:2] == (org, uuid.UUID(held)):
            # A decided row keeps its claims here, unlike a real verdict's: cleared, they
            # would stop the reseal's write by the value check alone, and the test would no
            # longer show that the verdict check stops it.
            await pg_conn.execute(
                "UPDATE loom.memory_held_writes SET verdict = $3, "
                "principal = coalesce($4::jsonb, principal) WHERE org = $1 AND held_id = $2",
                org,
                uuid.UUID(held),
                verdict,
                principal,
            )
            statuses.append(await real_execute(sql, *args))
            return statuses[-1]
        return await real_execute(sql, *args)

    monkeypatch.setattr(settings, "jwt_secret", "the-new-root-secret-after-rotation")
    monkeypatch.setattr(settings, "jwt_secret_previous", old)
    monkeypatch.setattr(pg, "execute", decided_first)
    try:
        before = await pg_conn.fetchval(
            "SELECT principal::text FROM loom.memory_held_writes WHERE org = $1 AND held_id = $2",
            org,
            uuid.UUID(held),
        )
        await pg_held.reseal_signing(dry_run=False)
        row = await pg_conn.fetchrow(
            "SELECT verdict, principal::text AS principal FROM loom.memory_held_writes "
            "WHERE org = $1 AND held_id = $2",
            org,
            uuid.UUID(held),
        )
        left = principal or json.loads(before)
        assert (row["verdict"], json.loads(row["principal"])) == (verdict, left)
        assert statuses == ["UPDATE 0"]
    finally:
        monkeypatch.setattr(pg, "execute", real_execute)
        monkeypatch.setattr(settings, "jwt_secret_previous", "the-new-root-secret-after-rotation")
        monkeypatch.setattr(settings, "jwt_secret", old)
        await pg_held.reseal_signing(dry_run=False)
        await pg_conn.execute(
            "DELETE FROM loom.memory_held_writes WHERE org = $1 AND held_id = $2",
            org,
            uuid.UUID(held),
        )
