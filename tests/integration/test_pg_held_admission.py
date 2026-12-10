"""The admission of held writes on the Postgres authority
(`server.memory.app.held_admission`, docs/architecture/storage-authority.md#held-writes):
what a pass commits, supersedes, drops, refuses and leaves held, and what the erasure
sweep, the verdict retention, `memory.clear` and `erasure.export` do with held writes.
The holds and the passes run in this process; the reads go through the server under
test, whose own `held_admission` worker must be off (`LOOM_BACKGROUND_WORKERS=off`, as CI
runs it), or it admits these writes before the test's passes do. Each write is held
under a service account's claims for its namespace, which the pass checks against
storage as it would a token's."""

from __future__ import annotations

import asyncio
import contextlib
import json
import time
import uuid
from collections.abc import AsyncIterator, Iterator
from dataclasses import replace
from typing import Any

import pytest

from server.memory.store import pg_held, pg_held_admission
from tests.integration.test_pg_authority import _published, _set
from tests.integration.test_pg_authority import call as call
from tests.integration.test_pg_authority import org as org
from tests.integration.test_pg_authority import pg_authority as pg_authority
from tests.integration.test_pg_authority import pg_conn as pg_conn
from tests.integration.test_pg_authority import process_ch as process_ch
from tests.integration.test_pg_held_writes import _held
from tests.integration.test_pg_held_writes import _own_pool as _own_pool
from tests.integration.test_pg_held_writes import _write as _unclaimed
from tests.integration.test_pg_held_writes import embedder_down as embedder_down

pytestmark = pytest.mark.usefixtures("process_ch", "revocations")


@pytest.fixture
async def revocations() -> None:
    """The revocation list in this process, which the pass reads the claims against."""
    from server.auth import revocation

    await revocation.refresh()


def _claims(org: str, ns: str) -> dict[str, Any]:
    """The claims a write held under a token of this deployment's key stores, so the
    pass with auth on admits it against the same keyring."""
    from server.auth.jwt import mint_token, verify_token
    from server.memory.app.held_writes import claims_of

    token = mint_token(
        subject="sa:held-writer",
        org=org,
        namespaces=[ns],
        roles=["writer"],
        ttl_seconds=600,
        is_service_account=True,
    )
    return claims_of(verify_token(token))


def _write(org: str, ns: str, key: str, value: str, **kw: Any) -> pg_held.HeldWrite:
    """`test_pg_held_writes._write`, held under a writer's claims for `ns`."""
    return replace(_unclaimed(org, ns, key, value, **kw), principal=_claims(org, ns))


def _passes() -> Iterator[None]:
    """Passes for up to two minutes, not a count of them: a database another run reused
    can hold any number of namespaces' writes, which the passes lease first."""
    deadline = time.monotonic() + 120
    while time.monotonic() < deadline:
        yield


async def _admit_all(*decided: str) -> None:
    """Passes until none leases a write and each of `decided` has a verdict: a pass that
    leaves one held (a pool or ClickHouse error) keeps its lease, so the passes go on until
    the lease runs out and a later pass takes it again."""
    from server.core import pg
    from server.memory.app.held_admission import admit_batch

    for _ in _passes():
        if await admit_batch(100, 60, 30, []):
            continue
        held = await pg.fetchval(
            "SELECT count(*) FROM loom.memory_held_writes "
            "WHERE held_id = ANY($1::uuid[]) AND verdict = 'held'",
            [uuid.UUID(h) for h in decided],
        )
        if not held:
            return
        await asyncio.sleep(1)
    raise AssertionError("the admission kept finding writes to lease or left one held")


async def _lease(held_id: str) -> pg_held_admission.Ticket:
    """The ticket of a pass that leases `held_id`; the passes before it lease other
    namespaces' writes, this test's or another's."""
    return (await _leases(held_id))[0]


async def _leases(*held_ids: str) -> list[pg_held_admission.Ticket]:
    """The tickets of the pass that leases `held_ids`, writes of one namespace, which a
    pass leases together."""
    for _ in _passes():
        tickets = {t.held_id: t for t in await pg_held_admission.lease_batch(100, 60, refused=[])}
        if held_ids[0] in tickets:
            return [tickets[h] for h in held_ids]
        if not tickets:
            await asyncio.sleep(1)  # a write another pass leased waits out its lease
    raise AssertionError(f"no pass leased {held_ids[0]}")


async def _verdicts(pg_conn: Any, org: str) -> dict[str, tuple[str, str]]:
    rows = await pg_conn.fetch(
        "SELECT held_id::text AS held_id, verdict, detail FROM loom.memory_held_writes "
        "WHERE org = $1",
        org,
    )
    return {r["held_id"]: (r["verdict"], r["detail"]) for r in rows}


async def _kept(pg_conn: Any, org: str, held_id: str) -> tuple[Any, Any]:
    """The request and the writer's claims a held row keeps: both cleared ({}) once
    decided."""
    row = await pg_conn.fetchrow(
        "SELECT request, principal FROM loom.memory_held_writes WHERE org = $1 AND held_id = $2",
        org,
        uuid.UUID(held_id),
    )
    return row["request"], row["principal"]


async def _head(call: Any, ns: str, key: str = "k", **body: Any) -> dict[str, Any]:
    got = await call("memory.get", {"namespace": ns, "agent": "a", "memory_key": key, **body})
    return dict(got.json())


async def test_a_pass_commits_a_keys_held_writes_in_the_order_they_were_held(
    call: Any, pg_conn: Any, org: str
) -> None:
    """Each is admitted with the revision it committed, its request cleared, and the
    newer one is not superseded by the older one's commit: the head ends on the newer."""
    ns = f"held-{uuid.uuid4().hex[:8]}"
    assert (await call("memory.set", _set(ns, "k", "the dog is Biscuit"))).status_code == 200
    older = await _held(_write(org, ns, "k", "the dog is Rex"))
    newer = await _held(_write(org, ns, "k", "the dog is Max"))
    fresh = await _held(_write(org, ns, "new", "the cat is Tom"))
    await _admit_all(older, newer, fresh)
    rows = {
        r["held_id"]: dict(r)
        for r in await pg_conn.fetch(
            "SELECT held_id::text AS held_id, verdict, revision, request, principal "
            "FROM loom.memory_held_writes WHERE org = $1",
            org,
        )
    }
    assert {h: rows[h]["verdict"] for h in (older, newer, fresh)} == {
        older: "admitted",
        newer: "admitted",
        fresh: "admitted",
    }
    assert all(
        (rows[h]["request"], rows[h]["principal"]) == ({}, {}) for h in (older, newer, fresh)
    )
    head = await _head(call, ns)
    assert head["value"] == "the dog is Max"
    assert rows[newer]["revision"] == {
        "memory_id": head["memory_id"],
        "version": int(head["version"]),
    }
    assert rows[older]["revision"]["memory_id"] == head["memory_id"]
    assert 0 < rows[older]["revision"]["version"] < int(head["version"])
    assert (await _head(call, ns, "new"))["value"] == "the cat is Tom"
    status = (await call("memory.held_status", {"held_id": newer})).json()
    assert (status["status"], status["memory_id"]) == ("admitted", head["memory_id"])


async def test_writes_held_at_one_instant_commit_in_held_id_order(
    call: Any, pg_conn: Any, org: str
) -> None:
    """Two writes to one key with the same `held_at` are ordered by their held ids, as the
    lease, the judgement and the admission's carried base all order them: the later one,
    tried first, waits for the other and is admitted over it, not superseded by it."""
    from server.memory.app.held_admission import admit

    ns = f"held-{uuid.uuid4().hex[:8]}"
    assert (await call("memory.set", _set(ns, "k", "the dog is Biscuit"))).status_code == 200
    one = await _held(_write(org, ns, "k", "the dog is Rex"))
    other = await _held(_write(org, ns, "k", "the dog is Max"))
    await pg_conn.execute(
        "UPDATE loom.memory_held_writes SET held_at = (SELECT held_at FROM "
        "loom.memory_held_writes WHERE org = $1 AND held_id = $2) "
        "WHERE org = $1 AND held_id = $3",
        org,
        uuid.UUID(one),
        uuid.UUID(other),
    )
    first, later = sorted((one, other), key=uuid.UUID)
    first_ticket, later_ticket = await _leases(first, later)
    assert await admit(later_ticket) is None
    assert (await _verdicts(pg_conn, org))[later][0] == "held"
    assert await admit(first_ticket) == "admitted"
    await _admit_all(one, other)
    verdicts = await _verdicts(pg_conn, org)
    assert (verdicts[one][0], verdicts[other][0]) == ("admitted", "admitted")
    values = {one: "the dog is Rex", other: "the dog is Max"}
    assert (await _head(call, ns))["value"] == values[max(one, other, key=uuid.UUID)]


async def test_a_commit_on_the_key_since_the_hold_supersedes_it(
    call: Any, pg_conn: Any, org: str
) -> None:
    """A write, an update or a delete of this agent's head since the hold supersedes it;
    a delete_version of the head it was held over does not: the write is admitted over
    the head that delete leaves."""
    ns = f"held-{uuid.uuid4().hex[:8]}"
    assert (await call("memory.set", _set(ns, "k", "the dog is Biscuit"))).status_code == 200
    assert (await call("memory.set", _set(ns, "d", "the bird is Tweety"))).status_code == 200
    updated = (await call("memory.set", _set(ns, "u", "the fish is Nemo"))).json()
    assert (await call("memory.set", _set(ns, "v", "the cat is Tom"))).status_code == 200
    felix = (await call("memory.set", _set(ns, "v", "the cat is Felix"))).json()
    over_k = await _held(_write(org, ns, "k", "the dog is Rex"))
    over_d = await _held(_write(org, ns, "d", "the bird is Polly"))
    over_u = await _held(_write(org, ns, "u", "the fish is Dory"))
    over_v = await _held(_write(org, ns, "v", "the cat is Garfield"))
    assert (await call("memory.set", _set(ns, "k", "the dog is Max"))).status_code == 200
    r = await call("memory.delete", {"namespace": ns, "agent": "a", "memory_key": "d"})
    assert r.json()["tombstoned"] is True, r.text
    r = await call(
        "memory.update_by_id", {"memory_id": updated["memory_id"], "value": "the fish is Bubbles"}
    )
    assert r.status_code == 200, r.text
    r = await call(
        "memory.delete_version",
        {"namespace": ns, "agent": "a", "memory_key": "v", "version": felix["version"]},
    )
    assert r.json()["tombstoned"] is True, r.text
    await _admit_all(over_k, over_d, over_u, over_v)
    verdicts = await _verdicts(pg_conn, org)
    assert [verdicts[h][0] for h in (over_k, over_d, over_u)] == ["superseded"] * 3
    assert [await _kept(pg_conn, org, h) for h in (over_k, over_d, over_u)] == [({}, {})] * 3
    assert verdicts[over_v][0] == "admitted"
    assert (await _head(call, ns, "v"))["value"] == "the cat is Garfield"


@pytest.mark.parametrize("op", ["memory.set", "memory.bulk_set"])
async def test_a_write_that_restates_the_head_since_the_hold_supersedes_it(
    call: Any, pg_conn: Any, org: str, op: str
) -> None:
    """A write since the hold that keeps the head's value and commits (a set with new tags,
    a bulk entry with a new expiry; a bulk entry with nothing new commits nothing) is still
    this writer's write to the key: the write held before it is superseded, not carried
    over the head it kept."""
    ns = f"held-{uuid.uuid4().hex[:8]}"
    assert (await call("memory.set", _set(ns, "k", "the dog is Biscuit"))).status_code == 200
    held = await _held(_write(org, ns, "k", "the dog is Rex"))
    if op == "memory.set":
        r = await call("memory.set", _set(ns, "k", "the dog is Biscuit", tags=["pets"]))
    else:
        entry = {"memory_key": "k", "value": "the dog is Biscuit", "ttl_seconds": 3600}
        r = await call("memory.bulk_set", {"namespace": ns, "agent": "a", "entries": [entry]})
    assert r.status_code == 200, r.text
    await _admit_all(held)
    assert (await _verdicts(pg_conn, org))[held][0] == "superseded"
    assert (await _head(call, ns))["value"] == "the dog is Biscuit"


async def test_a_pipeline_revision_since_the_hold_carries_the_write_over_it(
    call: Any, pg_conn: Any, org: str
) -> None:
    """A revision of Loom's own, which nobody asked for (`revise_as_pipeline`), carries the
    base of the write held before it: the write is admitted over that revision, as it
    would have committed before it."""
    from server.memory.app import code_renames, update
    from server.memory.domain.provenance import pipeline_actor

    ns = f"held-{uuid.uuid4().hex[:8]}"
    head = (await call("memory.set", _set(ns, "k", "the dog is Biscuit"))).json()
    held = await _held(_write(org, ns, "k", "the dog is Rex"))
    with pipeline_actor(code_renames.ACTOR):
        out = await update.revise_as_pipeline(
            org,
            ns,
            head["memory_id"],
            "the dog is still Biscuit",
            if_match_sha256=head["content_sha256"],
            if_match_files=[],
        )
    assert out.updated
    await _admit_all(held)
    assert (await _verdicts(pg_conn, org))[held][0] == "admitted"
    assert (await _head(call, ns))["value"] == "the dog is Rex"


async def test_a_delete_version_after_a_newer_commit_keeps_the_write_superseded(
    call: Any, pg_conn: Any, org: str
) -> None:
    """A delete_version carries only the bases of writes held over the head it replaces:
    one a commit since its hold has superseded stays superseded, and the head stays the
    caller's own delete."""
    ns = f"held-{uuid.uuid4().hex[:8]}"
    assert (await call("memory.set", _set(ns, "k", "the dog is Biscuit"))).status_code == 200
    stale = await _held(_write(org, ns, "k", "the dog is Rex"))
    newer = (await call("memory.set", _set(ns, "k", "the dog is Max"))).json()
    body = {"namespace": ns, "agent": "a", "memory_key": "k", "version": newer["version"]}
    assert (await call("memory.delete_version", body)).status_code == 200
    await _admit_all(stale)
    assert (await _verdicts(pg_conn, org))[stale][0] == "superseded"
    # The head stays the caller's delete: a tombstone over "the dog is Max".
    head = await _head(call, ns)
    assert head["found"] is False and head.get("value") in (None, "")


async def test_an_update_by_id_is_admitted_over_the_head_it_was_held_over(
    call: Any, pg_conn: Any, org: str
) -> None:
    ns = f"held-{uuid.uuid4().hex[:8]}"
    head = (await call("memory.set", _set(ns, "k", "the dog is Biscuit"))).json()
    body = {"org": org, "memory_id": head["memory_id"], "value": "the dog is Rex"}
    write = replace(
        _write(org, ns, "k", "the dog is Rex", operation="memory.update_by_id"),
        request=body,
        over_version=int(head["version"]),
    )
    held = await _held(write)
    await _admit_all(held)
    assert (await _verdicts(pg_conn, org))[held][0] == "admitted"
    assert (await _head(call, ns))["value"] == "the dog is Rex"


def _update(org: str, ns: str, head: dict[str, Any], value: str) -> pg_held.HeldWrite:
    """A `memory.update_by_id` of `head` to `value`, held over it."""
    body = {"org": org, "memory_id": head["memory_id"], "value": value}
    return replace(
        _write(org, ns, "k", value, operation="memory.update_by_id"),
        request=body,
        over_version=int(head["version"]),
    )


async def test_an_update_by_id_is_admitted_superseded_or_dropped_as_its_memory_is(
    call: Any, pg_conn: Any, org: str
) -> None:
    """A held update to the value its memory holds is admitted as a revision of it; one
    whose memory was deleted since the hold is superseded; one whose memory id an erasure
    removed is dropped."""
    ns = f"held-{uuid.uuid4().hex[:8]}"
    same = (await call("memory.set", _set(ns, "k", "the dog is Biscuit"))).json()
    again = await _held(_update(org, ns, same, "the dog is Biscuit"))
    deleted = (await call("memory.set", _set(f"{ns}-d", "k", "the cat is Tom"))).json()
    superseded = await _held(_update(org, f"{ns}-d", deleted, "the cat is Felix"))
    r = await call("memory.delete", {"namespace": f"{ns}-d", "agent": "a", "memory_key": "k"})
    assert r.json()["tombstoned"] is True, r.text
    erased = (await call("memory.set", _set(f"{ns}-e", "k", "the bird is Tweety"))).json()
    dropped = await _held(_update(org, f"{ns}-e", erased, "the bird is Polly"))
    await pg_conn.execute(
        "INSERT INTO loom.erased_memories (org, namespace, memory_id) VALUES ($1, $2, $3)",
        org,
        f"{ns}-e",
        uuid.UUID(erased["memory_id"]),
    )
    await _admit_all(again, superseded, dropped)
    verdicts = await _verdicts(pg_conn, org)
    assert verdicts[again] == ("admitted", "")
    assert await _revision_memory(pg_conn, org, again) == same["memory_id"]
    assert verdicts[superseded][0] == "superseded"
    assert dropped not in verdicts


async def test_an_update_by_id_whose_memory_a_delete_version_tombstoned_is_superseded(
    call: Any, pg_conn: Any, org: str
) -> None:
    """A delete_version of the head carries the bases of the writes held over it, but a held
    update revises a live memory: with that memory tombstoned it has none to revise, as an
    update sent after the delete_version would not, and its admission supersedes it."""
    ns = f"held-{uuid.uuid4().hex[:8]}"
    assert (await call("memory.set", _set(ns, "k", "the dog is Biscuit"))).status_code == 200
    head = (await call("memory.set", _set(ns, "k", "the dog is Max"))).json()
    held = await _held(_update(org, ns, head, "the dog is Rex"))
    body = {"namespace": ns, "agent": "a", "memory_key": "k", "version": head["version"]}
    assert (await call("memory.delete_version", body)).status_code == 200
    assert (await _verdicts(pg_conn, org))[held][0] == "held"
    await _admit_all(held)
    assert (await _verdicts(pg_conn, org))[held][0] == "superseded"


async def _revision_memory(pg_conn: Any, org: str, held_id: str) -> str:
    """The memory a verdict's revision names: committed, or merged into."""
    return str(
        await pg_conn.fetchval(
            "SELECT revision->>'memory_id' FROM loom.memory_held_writes "
            "WHERE org = $1 AND held_id = $2",
            org,
            uuid.UUID(held_id),
        )
    )


async def test_a_write_another_key_already_holds_is_merged(
    call: Any, pg_conn: Any, org: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The write path merges a fact another key holds: nothing is committed to the held
    write's key, which records `merged` with the memory it merged into and then, once,
    reinforces that memory."""
    from server.memory.app import conflicts

    reinforced: list[str] = []

    async def _reinforce(_ident: Any, peer: str, **_kw: Any) -> None:
        reinforced.append(peer)

    monkeypatch.setattr(conflicts, "auto_reinforce_peer", _reinforce)
    ns = f"held-{uuid.uuid4().hex[:8]}"
    head = (await call("memory.set", _set(ns, "k", "the dog is Biscuit"))).json()
    held = await _held(_write(org, ns, "k2", "the dog is Biscuit"))
    assert await pg_held.undecided(org, ns) == 1  # what `loom instance export` refuses on
    await _admit_all(held)
    assert await pg_held.undecided(org, ns) == 0
    assert (await _verdicts(pg_conn, org))[held][0] == "merged"
    assert await _revision_memory(pg_conn, org, held) == head["memory_id"]
    assert reinforced == [head["memory_id"]]


async def test_a_commit_whose_lease_was_lost_or_whose_key_moved_commits_nothing(
    call: Any, pg_conn: Any, org: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The commit judges the held write again under its row's lock: past the check before
    the write path, a lost lease rolls the commit back and records nothing, and a head
    that moved rolls it back and supersedes the write."""
    from server.memory.app import held_admission

    async def _clear(_t: Any) -> None:
        return None

    monkeypatch.setattr(pg_held_admission, "prejudge", _clear)
    ns = f"held-{uuid.uuid4().hex[:8]}"
    assert (await call("memory.set", _set(ns, "k", "the dog is Biscuit"))).status_code == 200
    lost = await _held(_write(org, ns, "k", "the dog is Rex"))
    ticket = await _lease(lost)
    await pg_conn.execute(
        "UPDATE loom.memory_held_writes SET lease_token = lease_token + 1 "
        "WHERE org = $1 AND held_id = $2",
        org,
        uuid.UUID(lost),
    )
    assert await held_admission.admit(ticket) is None
    assert (await _verdicts(pg_conn, org))[lost] == ("held", "")
    assert (await _head(call, ns))["value"] == "the dog is Biscuit"

    moved = f"{ns}-b"
    assert (await call("memory.set", _set(moved, "k", "the cat is Tom"))).status_code == 200
    over = await _held(_write(org, moved, "k", "the cat is Felix"))
    ticket = await _lease(over)
    assert (await call("memory.set", _set(moved, "k", "the cat is Max"))).status_code == 200
    assert await held_admission.admit(ticket) == "superseded"
    assert (await _head(call, moved))["value"] == "the cat is Max"


async def test_a_write_that_keeps_failing_is_refused_after_its_attempts(
    pg_conn: Any, org: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A failure no wait clears counts an attempt per pass; past the setting the write is
    refused with its code, so it no longer holds back its key's newer writes."""
    from server.memory.app import held_admission, write
    from server.settings import settings

    async def _broken(_input: Any) -> None:
        raise RuntimeError("a bug in the write path")

    monkeypatch.setattr(write, "handle_memory_set", _broken)
    monkeypatch.setattr(settings, "pg_held_admission_max_attempts", 2)
    ns = f"held-{uuid.uuid4().hex[:8]}"
    held = await _held(_write(org, ns, "k", "the dog is Rex"))
    for expected in (None, "refused"):
        await _lease_ended(pg_conn, org, held)  # the lease a deferral keeps has ended
        assert await held_admission.admit(await _lease(held)) == expected
    assert (await _verdicts(pg_conn, org))[held] == ("refused", "ADMISSION_FAILED")


async def test_stored_claims_that_no_longer_write_the_namespace_refuse_the_write(
    pg_conn: Any, org: str
) -> None:
    ns = f"held-{uuid.uuid4().hex[:8]}"
    elsewhere = replace(_write(org, ns, "k", "the dog is Rex"), principal=_claims(org, "other"))
    held = await _held(elsewhere)
    await _admit_all(held)
    assert (await _verdicts(pg_conn, org))[held] == ("refused", "AUTH_INSUFFICIENT")


async def test_an_erasure_that_ended_after_the_hold_drops_it_and_one_running_defers_it(
    pg_conn: Any, org: str
) -> None:
    ns = f"held-{uuid.uuid4().hex[:8]}"
    dropped = await _held(_write(org, ns, "k", "v1"))
    waiting = await _held(_write(org, f"{ns}-b", "k", "v2"))
    for scope, done in ((ns, "now()"), (f"{ns}-b", "NULL")):
        await pg_conn.execute(
            "INSERT INTO loom.erasure_ledger (org, id, scope_type, scope_value, requested_at, "
            f"completed_at) VALUES ($1, $2, 'namespace', $3, now(), {done})",
            org,
            uuid.uuid4(),
            scope,
        )
    await _admit_all(dropped)
    verdicts = await _verdicts(pg_conn, org)
    assert dropped not in verdicts
    assert verdicts[waiting] == ("held", "")
    # A pass leased it and deferred it, counting no attempt.
    row = await pg_conn.fetchrow(
        "SELECT attempts, lease_token FROM loom.memory_held_writes WHERE org = $1 AND held_id = $2",
        org,
        uuid.UUID(waiting),
    )
    assert (row["attempts"], row["lease_token"] > 0) == (0, True)
    # The dropped write's text is in the erasure's refusals for its namespace, as its step
    # records it: another key and agent there are refused it too.
    from server.core.errors import ValidationError

    with pytest.raises(ValidationError):
        await pg_held.hold(_write(org, ns, "other", "v1", agent="z"), {})


async def test_a_held_request_reads_back_as_written(org: str) -> None:
    """The stored request keeps the text the hold wrote, a number in exponent form
    included, so the build that held a write reads it back as written."""
    from server.memory.app import held_admission

    ns = f"held-{uuid.uuid4().hex[:8]}"
    write = _write(org, ns, "k", "v")
    write = replace(write, request={**write.request, "confidence": 1e23, "value": 1.25e16})
    ticket = await _lease(await _held(write))
    request = held_admission._request(ticket)
    assert (request.confidence, request.value) == (1e23, 1.25e16)


async def test_a_failure_settled_under_a_running_erasure_counts_no_attempt(
    pg_conn: Any, org: str
) -> None:
    """A failed admission whose settling finds an erasure still running in the write's
    scope waits on it: it counts no attempt, so a write one attempt short of the cap is
    not refused."""
    from server.settings import settings

    ns = f"held-{uuid.uuid4().hex[:8]}"
    held = await _held(_write(org, ns, "k", "v"))
    ticket = await _lease(held)
    await pg_conn.execute(
        "UPDATE loom.memory_held_writes SET attempts = $3 WHERE org = $1 AND held_id = $2",
        org,
        uuid.UUID(held),
        settings.pg_held_admission_max_attempts - 1,
    )
    await pg_conn.execute(
        "INSERT INTO loom.erasure_ledger (org, id, scope_type, scope_value, requested_at, "
        "completed_at) VALUES ($1, $2, 'namespace', $3, now(), NULL)",
        org,
        uuid.uuid4(),
        ns,
    )
    assert await pg_held_admission.settle(ticket, "defer", failed="ADMISSION_FAILED") is None
    assert (await _verdicts(pg_conn, org))[held] == ("held", "")


async def test_a_write_two_erasures_drop_is_refused_in_each_ones_scope(
    pg_conn: Any, org: str
) -> None:
    """A write that a user erasure and a namespace erasure both drop has its text refused
    for that user everywhere and for every user in its namespace, as both steps would."""
    from server.core.errors import ValidationError

    ns = f"held-{uuid.uuid4().hex[:8]}"
    dropped = await _held(_write(org, ns, "k", "the vault code is 2468", user_id="u9"))
    for scope_type, scope_value in (("user_id", "u9"), ("namespace", ns)):
        await pg_conn.execute(
            "INSERT INTO loom.erasure_ledger (org, id, scope_type, scope_value, requested_at, "
            "completed_at) VALUES ($1, $2, $3, $4, now(), now())",
            org,
            uuid.uuid4(),
            scope_type,
            scope_value,
        )
    await _admit_all(dropped)
    assert dropped not in await _verdicts(pg_conn, org)
    for other_ns, user in ((f"{ns}-v", "u9"), (ns, "u8")):
        with pytest.raises(ValidationError):
            await pg_held.hold(
                _write(org, other_ns, "k", "the vault code is 2468", user_id=user), {}
            )


async def test_a_redaction_of_its_head_leaves_a_held_write_of_other_text_admitted(
    call: Any, pg_conn: Any, org: str
) -> None:
    """A redaction scrubs the head it redacts in place, with no new seq, so a write of other
    text held over that head keeps its base and is admitted after it."""
    from datetime import UTC, datetime

    from server.memory.store import pg_memory

    ns = f"held-{uuid.uuid4().hex[:8]}"
    head = (await call("memory.set", _set(ns, "k", "the safe code is 4711"))).json()
    held = await _held(_write(org, ns, "k", "the safe code is 9000"))
    at = (head["memory_id"], int(head["version"]))
    await pg_memory.redact(
        (org, ns, "a", "-", "-", "k"), *at, when=datetime.now(UTC), reason_blob="", head=at
    )
    await _admit_all(held)
    assert (await _verdicts(pg_conn, org))[held][0] == "admitted"


@pytest.mark.parametrize("copied", ["open", "new", None])
async def test_an_erasure_ended_by_a_replica_clock_ahead_drops_no_later_write(
    pg_conn: Any, org: str, copied: str | None
) -> None:
    """The ledger stamps an erasure's end no later than Postgres's clock, whether the saga
    ends its row or the backfill copies ClickHouse's end over an open row or into a new
    one, so a write held after the erasure ended is admitted though the replica that ran
    it is an hour ahead."""
    from datetime import UTC, datetime, timedelta

    from server.erasure.store import pg_ledger

    ns = f"held-{uuid.uuid4().hex[:8]}"
    erasure_id = uuid.uuid4()
    ahead = datetime.now(UTC) + timedelta(hours=1)
    if copied != "new":
        await pg_conn.execute(
            "INSERT INTO loom.erasure_ledger (org, id, scope_type, scope_value, requested_at) "
            "VALUES ($1, $2, 'namespace', $3, now())",
            org,
            erasure_id,
            ns,
        )
    if copied is None:
        await pg_ledger.complete(org, str(erasure_id), ahead)
    else:
        row = dict.fromkeys(pg_ledger._COLUMNS)
        row |= {"org": org, "id": erasure_id, "scope_type": "namespace", "scope_value": ns}
        row |= {"purge": False, "requested_at": datetime.now(UTC), "completed_at": ahead}
        row["mirror_marked"] = False
        assert await pg_ledger._upsert([row]) == 1
    later = await _held(_write(org, ns, "k", "written after the erasure"))
    await _admit_all(later)
    assert (await _verdicts(pg_conn, org))[later][0] == "admitted"


async def test_a_write_whose_scope_an_erasure_holds_waits_with_no_attempt(
    pg_conn: Any, org: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """While an erasure holds the write's scope, the admission and a deferral that would
    count an attempt record nothing, without queueing for the lock (a lock timeout far
    longer than the answer); after it, the write is admitted."""
    from server.memory.app.held_admission import admit
    from server.memory.store import refusals
    from server.settings import settings

    monkeypatch.setattr(settings, "pg_commit_lock_timeout_ms", 20000)
    ns = f"held-{uuid.uuid4().hex[:8]}"
    held = await _held(_write(org, ns, "k", "the dog is Rex"))
    ticket = await _lease(held)
    async with pg_conn.transaction():
        await refusals.lock_erasure(pg_conn, org)
        await refusals.lock_namespaces(pg_conn, org, [ns])
        started = time.monotonic()
        assert await admit(ticket) is None
        assert await pg_held_admission.settle(ticket, "defer", failed="ADMISSION_FAILED") is None
        assert time.monotonic() - started < 10
    attempts = await pg_conn.fetchval(
        "SELECT attempts FROM loom.memory_held_writes WHERE org = $1 AND held_id = $2",
        org,
        uuid.UUID(held),
    )
    assert ((await _verdicts(pg_conn, org))[held], attempts) == (("held", ""), 0)
    await _lease_ended(pg_conn, org, held)
    await _admit_all(held)
    assert (await _verdicts(pg_conn, org))[held][0] == "admitted"


async def test_text_the_blacklist_refuses_is_refused(call: Any, pg_conn: Any, org: str) -> None:
    ns = f"held-{uuid.uuid4().hex[:8]}"
    held = await _held(_write(org, ns, "k", "the launch code is 0000"))
    r = await call("blacklist.add", {"namespace": ns, "pattern": "launch code"})
    assert r.status_code == 200, r.text
    await _admit_all(held)
    verdict, detail = (await _verdicts(pg_conn, org))[held]
    assert (verdict, detail) == ("refused", "BLACKLISTED")
    assert await _kept(pg_conn, org, held) == ({}, {})


@pytest.mark.usefixtures("embedder_down")
async def test_a_write_whose_embedder_is_still_down_stays_held_under_its_lease(
    pg_conn: Any, org: str
) -> None:
    ns = f"held-{uuid.uuid4().hex[:8]}"
    held = await _held(_write(org, ns, "k", "the dog is Rex"))
    from server.memory.app.held_admission import admit

    assert await admit(await _lease(held)) is None
    row = await pg_conn.fetchrow(
        "SELECT verdict, lease_token, lease_until > now() AS leased, attempts "
        "FROM loom.memory_held_writes WHERE org = $1 AND held_id = $2",
        org,
        uuid.UUID(held),
    )
    # A wait on an outage counts no attempt, so no number of them refuses the write.
    assert (row["verdict"], row["lease_token"], row["leased"], row["attempts"]) == (
        "held",
        1,
        True,
        0,
    )


async def test_a_lease_another_pass_took_over_records_nothing(pg_conn: Any, org: str) -> None:
    """The lease fences a pass that lost it: its admission commits nothing and records no
    verdict."""
    from server.memory.app.held_admission import admit

    ns = f"held-{uuid.uuid4().hex[:8]}"
    held = await _held(_write(org, ns, "k", "the dog is Rex"))
    row = await pg_conn.fetchrow(
        "UPDATE loom.memory_held_writes SET lease_token = 1, "
        "lease_until = clock_timestamp() + interval '60 seconds' "
        f"WHERE org = $1 AND held_id = $2 RETURNING {pg_held_admission._COLUMNS}",
        org,
        uuid.UUID(held),
    )
    ticket = pg_held_admission._ticket(row)
    await pg_conn.execute(
        "UPDATE loom.memory_held_writes SET lease_token = 2 WHERE org = $1 AND held_id = $2",
        org,
        uuid.UUID(held),
    )
    assert await admit(ticket) is None
    assert (await _verdicts(pg_conn, org))[held] == ("held", "")
    assert (
        await pg_conn.fetchval(
            "SELECT count(*) FROM loom.memory_current WHERE org = $1 AND namespace = $2", org, ns
        )
        == 0
    )


@pytest.mark.parametrize(
    ("verdict", "detail", "failed"),
    [("refused", "BLACKLISTED", ""), ("defer", "", "EMBEDDER_UNREACHABLE")],
)
async def test_a_pass_that_lost_its_lease_after_reading_the_write_settles_nothing(
    pg_conn: Any, org: str, verdict: str, detail: str, failed: str
) -> None:
    """The lease fences the settle too: a pass whose lease another pass took over after it
    read the write records no verdict and counts no attempt."""
    ns = f"held-{uuid.uuid4().hex[:8]}"
    held = await _held(_write(org, ns, "k", "the dog is Rex"))
    row = await pg_conn.fetchrow(
        "UPDATE loom.memory_held_writes SET lease_token = 1, "
        "lease_until = clock_timestamp() + interval '60 seconds' "
        f"WHERE org = $1 AND held_id = $2 RETURNING {pg_held_admission._COLUMNS}",
        org,
        uuid.UUID(held),
    )
    ticket = pg_held_admission._ticket(row)
    await pg_conn.execute(
        "UPDATE loom.memory_held_writes SET lease_token = 2 WHERE org = $1 AND held_id = $2",
        org,
        uuid.UUID(held),
    )
    assert await pg_held_admission.settle(ticket, verdict, detail=detail, failed=failed) is None
    assert (await _verdicts(pg_conn, org))[held] == ("held", "")
    assert (
        await pg_conn.fetchval(
            "SELECT attempts FROM loom.memory_held_writes WHERE org = $1 AND held_id = $2",
            org,
            uuid.UUID(held),
        )
        == 0
    )


async def test_the_sweep_drops_what_an_ended_erasure_covers_and_old_verdicts(
    call: Any, pg_conn: Any, org: str
) -> None:
    """Without an admission: a held write an erasure that ended after it covers is gone
    and its text refused in the erasure's scope; one held after that erasure ended, and
    one under an erasure still running, stay; a verdict past its retention is gone."""
    from server.core.errors import ValidationError

    ns = f"held-{uuid.uuid4().hex[:8]}"
    covered = await _held(_write(org, ns, "k", "the gate code is 8086"))
    kept = await _held(_write(org, f"{ns}-b", "k", "the gate code is 8087"))
    await pg_conn.execute(
        "INSERT INTO loom.erasure_ledger (org, id, scope_type, scope_value, requested_at, "
        "completed_at) VALUES ($1, $2, 'namespace_list', $3, now(), now())",
        org,
        uuid.uuid4(),
        f'["{ns}"]',
    )
    late = await _held(_write(org, ns, "k2", "held after the erasure ended"))
    running = await _held(_write(org, f"{ns}-d", "k", "held under a running erasure"))
    await pg_conn.execute(
        "INSERT INTO loom.erasure_ledger (org, id, scope_type, scope_value, requested_at) "
        "VALUES ($1, $2, 'namespace', $3, now())",
        org,
        uuid.uuid4(),
        f"{ns}-d",
    )
    decided = await _held(_write(org, f"{ns}-c", "k", "v"))
    recent = await _held(_write(org, f"{ns}-c", "k2", "w"))
    for held_id, age in ((decided, "200 hours"), (recent, "100 hours")):
        await pg_conn.execute(
            "UPDATE loom.memory_held_writes SET verdict = 'superseded', "
            f"verdict_at = now() - interval '{age}' WHERE org = $1 AND held_id = $2",
            org,
            uuid.UUID(held_id),
        )
    cursor = ""
    for _ in _passes():
        erased, cursor = await pg_held_admission.sweep_erased(500, cursor)
        if not erased and not cursor:
            break
    else:
        raise AssertionError("the sweep never finished")
    assert await pg_held_admission.sweep_verdicts(168, 500) >= 1
    verdicts = await _verdicts(pg_conn, org)
    assert covered not in verdicts and decided not in verdicts
    assert [verdicts[h] for h in (kept, late, running)] == [("held", "")] * 3
    # A verdict inside the retention stays; one past it answers as unknown.
    assert verdicts[recent][0] == "superseded"
    gone = (await call("memory.held_status", {"held_id": decided})).json()
    assert gone["found"] is False
    with pytest.raises(ValidationError):
        await pg_held.hold(_write(org, ns, "other", "the gate code is 8086", agent="z"), {})


async def test_pairs_the_sweep_leaves_do_not_hold_back_a_later_write(
    pg_conn: Any, org: str
) -> None:
    """A full page of pairs the sweep leaves (their namespace's lock is taken) moves the
    cursor past them, so a covered write held after them goes in a later pass."""
    from server.memory.store import refusals

    ns = f"held-{uuid.uuid4().hex[:8]}"
    left = [await _held(_write(org, f"{ns}-a", f"k{i}", f"left {i}")) for i in range(2)]
    covered = await _held(_write(org, f"{ns}-b", "k", "the safe code is 4711"))
    for name in (f"{ns}-a", f"{ns}-b"):
        await pg_conn.execute(
            "INSERT INTO loom.erasure_ledger (org, id, scope_type, scope_value, requested_at, "
            "completed_at) VALUES ($1, $2, 'namespace', $3, now(), now())",
            org,
            uuid.uuid4(),
            name,
        )
    lock = refusals._scope("namespace", org, f"{ns}-a")
    await pg_conn.execute("SELECT pg_advisory_lock(hashtextextended($1, 0))", lock)
    try:
        cursor = ""
        for _ in _passes():
            _, cursor = await pg_held_admission.sweep_erased(2, cursor)
            if covered not in await _verdicts(pg_conn, org):
                break
        else:
            raise AssertionError("the sweep never reached the covered write")
    finally:
        await pg_conn.execute("SELECT pg_advisory_unlock(hashtextextended($1, 0))", lock)
    verdicts = await _verdicts(pg_conn, org)
    assert [verdicts[h] for h in left] == [("held", "")] * 2


async def test_a_sweep_try_that_misses_gives_back_the_lock_it_got(pg_conn: Any, org: str) -> None:
    """A try that gets a scope's namespace lock and misses its user's, which a user
    erasure's page holds, gives the namespace lock back at once: an erasure page that then
    waits for the namespace does not wait out the rest of the sweep's transaction."""
    from server.core import pg
    from server.memory.store import refusals

    ns = f"held-{uuid.uuid4().hex[:8]}"
    user = refusals._scope("user_erasure", org, "u")
    count = "SELECT count(*) FROM pg_locks WHERE pid = pg_backend_pid() AND locktype = 'advisory'"
    await pg_conn.execute("SELECT pg_advisory_lock(hashtextextended($1, 0))", user)
    try:
        async with pg.transaction() as conn:
            before = await conn.fetchval(count)
            assert not await refusals.try_lock_unerased(conn, org, ns, "u")
            after = await conn.fetchval(count)
    finally:
        await pg_conn.execute("SELECT pg_advisory_unlock(hashtextextended($1, 0))", user)
    assert after == before


async def test_the_sweep_counts_only_covered_writes_and_takes_a_user_erasures(
    pg_conn: Any, org: str
) -> None:
    """A namespace list that leaves a held write's namespace out, or a session's erasure,
    takes no slot of the sweep's limit, so a covered write held after many they leave out
    still goes; a user erasure takes that user's write, its text refused for that user."""
    from server.core.errors import ValidationError

    ns = f"held-{uuid.uuid4().hex[:8]}"
    out = [await _held(_write(org, f"{ns}-out", f"k{i}", f"left out {i}")) for i in range(3)]
    covered = await _held(_write(org, ns, "k", "the safe code is 4711"))
    users = await _held(_write(org, f"{ns}-u", "k", "the door code is 1234", user_id="u9"))
    # A name the list pads with whitespace `str.strip` trims (here a no-break space).
    padded = json.dumps(["\u00a0" + ns])
    session = json.dumps({"namespace": f"{ns}-out", "session_id": "s1"})
    for scope_type, scope_value in (
        ("namespace_list", padded),
        ("session", session),
        ("user_id", "u9"),
    ):
        await pg_conn.execute(
            "INSERT INTO loom.erasure_ledger (org, id, scope_type, scope_value, requested_at, "
            "completed_at) VALUES ($1, $2, $3, $4, now(), now())",
            org,
            uuid.uuid4(),
            scope_type,
            scope_value,
        )
    # From just before the writes the list leaves out, one pair a pass: the first is the
    # covered write's.
    first = await pg_conn.fetchval(
        "SELECT held_at FROM loom.memory_held_writes WHERE org = $1 AND held_id = $2",
        org,
        uuid.UUID(out[0]),
    )
    erased, _ = await pg_held_admission.sweep_erased(1, f"{first.isoformat()}||")
    assert erased == 1
    assert covered not in await _verdicts(pg_conn, org)
    gone: set[str] = {covered}
    cursor = ""
    for _ in _passes():
        before = set(await _verdicts(pg_conn, org))
        erased, cursor = await pg_held_admission.sweep_erased(1, cursor)
        gone |= before - set(await _verdicts(pg_conn, org))
        if not erased and not cursor:
            break
    else:
        raise AssertionError("the sweep never finished")
    assert {covered, users} <= gone
    assert len(await _verdicts(pg_conn, org)) == 3
    with pytest.raises(ValidationError):
        await pg_held.hold(
            _write(org, f"{ns}-u", "other", "the door code is 1234", user_id="u9", agent="z"), {}
        )
    # Refused for that user in every namespace, and for no other user.
    with pytest.raises(ValidationError):
        await pg_held.hold(_write(org, f"{ns}-v", "k", "the door code is 1234", user_id="u9"), {})
    await _held(_write(org, f"{ns}-u", "k", "the door code is 1234", user_id="u8"))


async def test_an_export_lists_the_held_writes_of_its_scope(call: Any, org: str) -> None:
    ns = f"held-{uuid.uuid4().hex[:8]}"
    held = await _held(_write(org, ns, "k", "the dog is Rex", user_id="u1"))
    await _held(_write(org, f"{ns}-b", "k", "another namespace's"))
    for scope_type, scope_value in (("namespace", ns), ("user_id", "u1")):
        r = await call(
            "erasure.export",
            {"scope_type": scope_type, "scope_value": scope_value, "requester": "t"},
        )
        assert r.status_code == 200, r.text
        section = r.json()["held_writes"]
        mine = [row for row in section["rows"] if row["namespace"] == ns]
        assert [(row["held_id"], row["verdict"]) for row in mine] == [(held, "held")]
        assert mine[0]["request"]["value"] == "the dog is Rex"
        assert r.json()["counts"]["held_writes"] == section["count"]


async def test_a_delete_version_leaves_held_writes_held_and_a_clear_supersedes_its_scope(
    call: Any, pg_conn: Any, org: str
) -> None:
    """A delete_version of the head a write was held over supersedes no held write; a
    clear of the agent's rows supersedes those held in its scope, a key with no head
    included, and leaves another agent's."""
    ns = f"held-{uuid.uuid4().hex[:8]}"
    assert (await call("memory.set", _set(ns, "k", "the dog is Biscuit"))).status_code == 200
    rex = (await call("memory.set", _set(ns, "k", "the dog is Rex"))).json()
    over = await _held(_write(org, ns, "k", "the dog is Max"))
    body = {"namespace": ns, "agent": "a", "memory_key": "k", "version": rex["version"]}
    r = await call("memory.delete_version", body)
    assert r.json()["tombstoned"] is True, r.text
    assert (await _verdicts(pg_conn, org))[over] == ("held", "")
    unwritten = await _held(_write(org, ns, "unwritten", "a key the clear covers"))
    other_agent = await _held(_write(org, ns, "unwritten", "another agent's", agent="b"))
    r = await call("memory.clear", {"namespace": ns, "agent": "a", "confirm_subject": "a"})
    assert r.status_code == 200, r.text
    verdicts = await _verdicts(pg_conn, org)
    assert verdicts[over] == ("superseded", "cleared")
    assert verdicts[unwritten] == ("superseded", "cleared")
    assert verdicts[other_agent] == ("held", "")
    assert [await _kept(pg_conn, org, h) for h in (over, unwritten)] == [({}, {})] * 2


async def test_a_clear_of_a_user_supersedes_that_users_held_writes_of_every_agent(
    call: Any, pg_conn: Any, org: str
) -> None:
    """Their text is refused afterwards to that user, as the clear's tombstones' is, and
    not to another user; another user's write stays held."""
    from server.core.errors import ValidationError

    ns = f"held-{uuid.uuid4().hex[:8]}"
    mine = [
        await _held(_write(org, ns, "k", "u1's fact", user_id="u1", agent=agent))
        for agent in ("a", "b")
    ]
    theirs = await _held(_write(org, ns, "k", "u2's fact", user_id="u2"))
    body = {"namespace": ns, "user_id": "u1", "agent": "*", "confirm_subject": "u1"}
    r = await call("memory.clear", body)
    assert r.status_code == 200, r.text
    verdicts = await _verdicts(pg_conn, org)
    assert [verdicts[h] for h in mine] == [("superseded", "cleared")] * 2
    assert verdicts[theirs] == ("held", "")
    with pytest.raises(ValidationError):
        await pg_held.hold(_write(org, ns, "j", "u1's fact", user_id="u1"), {})
    await _held(_write(org, ns, "j", "u1's fact", user_id="u2"))


async def test_an_export_leaves_out_hidden_namespaces_and_pages_its_held_writes(
    call: Any, org: str
) -> None:
    from server.erasure.store import exports

    ns = f"held-{uuid.uuid4().hex[:8]}"
    for key in ("k1", "k2"):
        await _held(_write(org, ns, key, f"the fact of {key}", user_id="u7"))
    await _held(_write(org, f"{ns}-hidden", "k", "a hidden fact", user_id="u7"))
    rows = await exports.export_held_writes(
        org, "user_id", "u7", limit=10, shown=exports.Shown(hidden=(f"{ns}-hidden",))
    )
    assert sorted(r["memory_key"] for r in rows) == ["k1", "k2"]
    r = await call(
        "erasure.export",
        {"scope_type": "namespace", "scope_value": ns, "requester": "t", "section_limit": 1},
    )
    assert r.status_code == 200, r.text
    section = r.json()["held_writes"]
    assert (len(section["rows"]), section["truncated"]) == (1, True)


async def test_an_export_shows_only_the_collections_its_caller_may_read(org: str) -> None:
    """Of a user's held writes in collections, only those of the collections the caller
    reads are listed; other namespaces' are, whatever the collections."""
    from server.core.principals import COLLECTION_PREFIX
    from server.erasure.store import exports

    tag = uuid.uuid4().hex[:8]
    shown, other = f"{COLLECTION_PREFIX}{tag}-a", f"{COLLECTION_PREFIX}{tag}-b"
    for ns in (shown, other, f"held-{tag}"):
        await _held(_write(org, ns, "k", f"a fact in {ns}", user_id="u8"))
    rows = await exports.export_held_writes(
        org, "user_id", "u8", limit=10, shown=exports.Shown(collections=(shown,))
    )
    assert sorted(r["namespace"] for r in rows) == sorted([shown, f"held-{tag}"])


async def test_a_pass_leases_the_namespace_whose_oldest_write_waits_longest(org: str) -> None:
    ns = f"held-{uuid.uuid4().hex[:8]}"
    older = await _held(_write(org, f"{ns}-a", "k", "held first"))
    newer = await _held(_write(org, f"{ns}-b", "k", "held second"))
    for _ in _passes():
        tickets = await pg_held_admission.lease_batch(100, 60, refused=[])
        ids = {t.held_id for t in tickets}
        if ids & {older, newer}:
            # One namespace per pass, and the older one's first.
            assert ids & {older, newer} == {older}
            assert {t.key[1] for t in tickets} == {f"{ns}-a"}
            return
        assert tickets, "no pass leased this test's writes"
    raise AssertionError("the passes leased other namespaces only")


async def test_a_newer_write_leased_first_waits_for_its_keys_older_one(
    call: Any, pg_conn: Any, org: str
) -> None:
    """An older write deferred past its key's newer one's hold is leased after it, so the
    newer one's admission alone keeps the key's writes in held order: it waits, with no
    attempt, until the older one is admitted."""
    from server.memory.app import held_admission

    ns = f"held-{uuid.uuid4().hex[:8]}"
    assert (await call("memory.set", _set(ns, "k", "the dog is Biscuit"))).status_code == 200
    older = await _held(_write(org, ns, "k", "the dog is Rex"))
    newer = await _held(_write(org, ns, "k", "the dog is Max"))
    # The older one's last lease ended just after the newer one was held.
    await pg_conn.execute(
        "UPDATE loom.memory_held_writes SET lease_until = (SELECT held_at + interval '1 ms' "
        "FROM loom.memory_held_writes WHERE held_id = $2) WHERE org = $1 AND held_id = $3",
        org,
        uuid.UUID(newer),
        uuid.UUID(older),
    )
    first, second = await _leases(newer, older)
    assert await held_admission.admit(first) is None
    # It waits with no attempt, and its lease ends, so a pass takes it again once the older
    # one is decided rather than a lease later.
    attempts, leased = await pg_conn.fetchrow(
        "SELECT attempts, lease_until > clock_timestamp() FROM loom.memory_held_writes "
        "WHERE org = $1 AND held_id = $2",
        org,
        uuid.UUID(newer),
    )
    assert (await _verdicts(pg_conn, org))[newer][0] == "held"
    assert (attempts, leased) == (0, False)
    assert await held_admission.admit(second) == "committed"
    assert await held_admission.admit(await _lease(newer)) == "committed"
    assert (await _head(call, ns))["value"] == "the dog is Max"


async def test_the_backlog_counts_only_undecided_writes_and_the_oldest_ones_wait(
    call: Any, pg_conn: Any, org: str
) -> None:
    """What a rollback's drain watches: the backlog counts each undecided write, apart for
    an org that is suspended or moving and not at all for a deleted one, and stops counting
    it once it is decided."""
    from server.memory.app import held_admission

    ns = f"held-{uuid.uuid4().hex[:8]}"
    gone = f"{org}-gone"
    await pg_conn.execute(
        "INSERT INTO loom.orgs (org, state, change_seq) VALUES ($1, 'deleted', "
        "(SELECT coalesce(max(change_seq), 0) + 1 FROM loom.orgs))",
        gone,
    )
    try:
        # `work_refused` never lists a deleted org: its write is in neither count.
        held, _, inactive = await pg_held_admission.backlog([])
        await _held(_write(gone, ns, "k", "held for an org since deleted"))
        after, _, still = await pg_held_admission.backlog([])
        assert (after, still) == (held, inactive)
    finally:
        await pg_conn.execute("DELETE FROM loom.memory_held_writes WHERE org = $1", gone)
        await pg_conn.execute("DELETE FROM loom.orgs WHERE org = $1", gone)
    before, _, inactive = await pg_held_admission.backlog([])
    first = await _held(_write(org, ns, "k1", "the dog is Rex"))
    second = await _held(_write(org, ns, "k2", "the cat is Tom"))
    await asyncio.sleep(1)
    held, oldest, _ = await pg_held_admission.backlog([])
    assert held == before + 2 and oldest >= 1
    # An org that is not active: its writes are counted apart, as no pass takes them.
    held, _, apart = await pg_held_admission.backlog([org])
    assert held <= before and apart == inactive + 2
    for ticket in await _leases(first, second):
        assert await held_admission.admit(ticket) == "committed"
    assert (await pg_held_admission.backlog([]))[0] == before


async def test_a_lease_that_ran_out_settles_nothing(pg_conn: Any, org: str) -> None:
    """A pass whose lease ended, with no other pass taking the write since, decides
    nothing: the write waits for the next lease, with no attempt."""
    from server.memory.app import held_admission

    held = await _held(_write(org, f"held-{uuid.uuid4().hex[:8]}", "k", "the dog is Rex"))
    ticket = await _lease(held)
    await pg_conn.execute(
        "UPDATE loom.memory_held_writes SET lease_until = now() - interval '1 second' "
        "WHERE org = $1 AND held_id = $2",
        org,
        uuid.UUID(held),
    )
    assert await held_admission.admit(ticket) is None
    row = await pg_conn.fetchrow(
        "SELECT verdict, attempts, lease_token FROM loom.memory_held_writes "
        "WHERE org = $1 AND held_id = $2",
        org,
        uuid.UUID(held),
    )
    assert (row["verdict"], row["attempts"], row["lease_token"]) == ("held", 0, ticket.lease_token)


async def test_a_pass_leaves_a_refused_orgs_writes_waiting(org: str) -> None:
    held = await _held(_write(org, f"held-{uuid.uuid4().hex[:8]}", "k", "a suspended org's"))
    for _ in _passes():
        tickets = await pg_held_admission.lease_batch(100, 60, refused=[org])
        assert held not in {t.held_id for t in tickets}
        if not tickets:
            break
    for _ in _passes():
        if held in {t.held_id for t in await pg_held_admission.lease_batch(100, 60, refused=[])}:
            return
    raise AssertionError("no pass leased the write once its org was active")


async def test_a_namespace_with_a_write_still_leased_is_passed_over(org: str) -> None:
    """A backlog larger than a batch: the pass after the one that leased the namespace's
    oldest writes takes another namespace, not the rest of that backlog."""
    ns = f"held-{uuid.uuid4().hex[:8]}"
    backlog = [await _held(_write(org, f"{ns}-a", f"k{i}", f"value {i}")) for i in range(3)]
    other = await _held(_write(org, f"{ns}-b", "k", "held after the backlog"))
    mine = {h for h in [*backlog, other]}
    taken: list[set[str]] = []
    for _ in _passes():
        tickets = await pg_held_admission.lease_batch(2, 60, refused=[])
        ids = {t.held_id for t in tickets} & mine
        if ids:
            taken.append(ids)
        if len(taken) == 2 or not tickets:
            break
    assert taken == [{backlog[0], backlog[1]}, {other}]


async def test_a_pass_waits_for_the_one_choosing_and_then_passes_its_namespace_over(
    monkeypatch: pytest.MonkeyPatch, org: str
) -> None:
    """Two passes at once: while one has chosen a namespace and not yet leased its writes,
    the other waits for it, then sees its leases and passes that namespace over, so no two
    passes admit one namespace's writes together."""
    from server.core import pg

    ns = f"held-{uuid.uuid4().hex[:8]}"
    mine = {await _held(_write(org, ns, f"k{i}", f"value {i}")) for i in range(2)}
    chosen, go_on = asyncio.Event(), asyncio.Event()
    transaction = pg.transaction

    class _Pausing:
        """A pass's connection, which stops the first pass that chooses `ns` there."""

        def __init__(self, conn: Any) -> None:
            self._conn = conn

        def __getattr__(self, name: str) -> Any:
            return getattr(self._conn, name)

        async def fetchrow(self, *args: Any) -> Any:
            row = await self._conn.fetchrow(*args)
            if row is not None and row.get("namespace") == ns and not chosen.is_set():
                chosen.set()
                await go_on.wait()
            return row

    @contextlib.asynccontextmanager
    async def _transaction() -> AsyncIterator[Any]:
        async with transaction() as conn:
            yield _Pausing(conn)

    monkeypatch.setattr(pg, "transaction", _transaction)
    first = asyncio.create_task(_next_lease({ns}, limit=100))
    await asyncio.wait_for(chosen.wait(), 120)
    second = asyncio.create_task(pg_held_admission.lease_batch(100, 60, refused=[]))
    # Time for the second pass to lease what it could while the first one waits.
    await asyncio.wait({second}, timeout=2)
    assert not second.done()
    go_on.set()
    assert set(await first) == mine
    assert not {t.held_id for t in await second} & mine


async def test_a_pass_kept_waiting_for_the_lock_leases_a_write_held_while_it_waited(
    monkeypatch: pytest.MonkeyPatch, org: str, pg_conn: Any
) -> None:
    """A write held after a pass began, while it waited for the lease lock, is due when the
    pass chooses: the pass counts a write as just held from its choice, not from its start."""
    from server.core import pg

    others = [
        r["org"]
        for r in await pg_conn.fetch(
            "SELECT DISTINCT org FROM loom.memory_held_writes WHERE verdict = 'held' AND org <> $1",
            org,
        )
    ]
    waiting, go_on = asyncio.Event(), asyncio.Event()
    transaction = pg.transaction

    class _Waiting:
        """A pass's connection, held at its first statement, the lease lock."""

        def __init__(self, conn: Any) -> None:
            self._conn = conn

        def __getattr__(self, name: str) -> Any:
            return getattr(self._conn, name)

        async def execute(self, *args: Any) -> Any:
            waiting.set()
            await go_on.wait()
            return await self._conn.execute(*args)

    @contextlib.asynccontextmanager
    async def _transaction() -> AsyncIterator[Any]:
        async with transaction() as conn:
            yield _Waiting(conn)

    monkeypatch.setattr(pg, "transaction", _transaction)
    leased = asyncio.create_task(pg_held_admission.lease_batch(10, 60, refused=others))
    await asyncio.wait_for(waiting.wait(), 120)
    monkeypatch.setattr(pg, "transaction", transaction)
    held_id = await _held(_write(org, f"held-{uuid.uuid4().hex[:8]}", "k", "value"))
    go_on.set()
    assert [t.held_id for t in await leased] == [held_id]


async def _lease_ended(pg_conn: Any, org: str, held_id: str) -> None:
    """End `held_id`'s lease now, as a pass that deferred it leaves it once the lease runs
    out."""
    await pg_conn.execute(
        "UPDATE loom.memory_held_writes SET lease_token = lease_token + 1, "
        "lease_until = clock_timestamp() WHERE org = $1 AND held_id = $2",
        org,
        uuid.UUID(held_id),
    )


async def _next_lease(namespaces: set[str], limit: int = 1) -> list[str]:
    """The next batch leased in one of `namespaces`, past any other test's leftovers."""
    for _ in _passes():
        tickets = await pg_held_admission.lease_batch(limit, 60, refused=[])
        if not tickets or tickets[0].key[1] in namespaces:
            return [t.held_id for t in tickets]
    raise AssertionError("no batch of these namespaces was leased")


async def test_a_pass_leases_no_write_it_took_before(pg_conn: Any, org: str) -> None:
    """A write a pass skipped is due again at once, but the pass, which names it taken,
    leases it no more: it takes the next namespace, and the skipped write's namespace only
    for its other writes. The next pass leases it."""
    ns = f"held-{uuid.uuid4().hex[:8]}"
    skipped = await _held(_write(org, f"{ns}-a", "k", "the dog is Rex"))
    other = await _held(_write(org, f"{ns}-b", "k", "the cat is Tom"))
    await _lease(skipped)
    await _lease_ended(pg_conn, org, skipped)
    await _lease_ended(pg_conn, org, other)  # due after the skipped write
    leased: list[str] = []
    for _ in _passes():
        tickets = await pg_held_admission.lease_batch(1, 60, refused=[], taken={skipped})
        leased += [t.held_id for t in tickets]
        if not tickets:
            break
    assert other in leased and skipped not in leased
    sibling = await _held(_write(org, f"{ns}-a", "k2", "the bird is Tweety"))
    for _ in _passes():
        tickets = await pg_held_admission.lease_batch(100, 60, refused=[], taken={skipped})
        if not tickets or tickets[0].key[1] == f"{ns}-a":
            break
    assert [t.held_id for t in tickets] == [sibling]
    await pg_held_admission.release(tickets)
    assert await _next_lease({f"{ns}-a"}, limit=2) == [skipped, sibling]


async def test_a_pass_leases_writes_by_when_they_could_next_be_leased(
    pg_conn: Any, org: str
) -> None:
    """A write deferred again and again waits its turn behind the writes that waited
    longer: its newer write on the same key, never leased, goes first, and once that one's
    lease ends too, the older goes before it, so neither starves the other."""
    ns = f"held-{uuid.uuid4().hex[:8]}"
    older = await _held(_write(org, ns, "k", "the dog is Rex"))
    newer = await _held(_write(org, ns, "k", "the dog is Max"))
    await _lease_ended(pg_conn, org, older)
    assert await _next_lease({ns}) == [newer]
    await _lease_ended(pg_conn, org, newer)
    assert await _next_lease({ns}) == [older]


async def test_a_batch_runs_in_lease_order_so_a_stuck_write_goes_last(
    pg_conn: Any, org: str
) -> None:
    """A write that ran out of time at the last pass comes after the namespace's other
    writes in the next batch, so it does not spend the batch's time before them."""
    ns = f"held-{uuid.uuid4().hex[:8]}"
    stuck = await _held(_write(org, ns, "k1", "the dog is Rex"))
    other = await _held(_write(org, ns, "k2", "the cat is Tom"))
    await _lease_ended(pg_conn, org, stuck)
    assert await _next_lease({ns}, limit=2) == [other, stuck]


async def test_a_released_write_is_leased_again_at_once(pg_conn: Any, org: str) -> None:
    """The writes a pass leased but did not start are released, so the next pass takes
    them without waiting out the lease."""
    ns = f"held-{uuid.uuid4().hex[:8]}"
    first = await _held(_write(org, ns, "k1", "the dog is Rex"))
    second = await _held(_write(org, ns, "k2", "the cat is Tom"))
    for _ in _passes():
        tickets = await pg_held_admission.lease_batch(2, 60, refused=[])
        if not tickets or tickets[0].key[1] == ns:
            break
    assert [t.held_id for t in tickets] == [first, second]
    assert await _next_lease({ns}, limit=2) == []
    await pg_held_admission.release(tickets)
    # Their leases end now: they are due again from the release.
    assert (
        await pg_conn.fetchval(
            "SELECT count(*) FROM loom.memory_held_writes WHERE org = $1 AND namespace = $2 "
            "AND lease_until <= now()",
            org,
            ns,
        )
        == 2
    )
    assert await _next_lease({ns}, limit=2) == [first, second]


async def test_a_write_released_untried_waits_behind_one_held_before_the_release(
    pg_conn: Any, org: str
) -> None:
    """A write a pass leased and released without trying it goes behind a write another
    namespace held after it but before the release, so a namespace whose admissions keep
    running out of time does not take every pass ahead of the writes that came due since."""
    ns = f"held-{uuid.uuid4().hex[:8]}"
    released = await _held(_write(org, f"{ns}-a", "k", "the dog is Rex"))
    tickets = await _leases(released)
    new = await _held(_write(org, f"{ns}-b", "k", "the cat is Tom"))
    await pg_held_admission.release(tickets)
    assert await _next_lease({f"{ns}-a", f"{ns}-b"}) == [new]
    assert await _next_lease({f"{ns}-a", f"{ns}-b"}) == [released]


async def test_a_release_skips_a_locked_write_and_one_whose_lease_moved_on(
    pg_conn: Any, org: str
) -> None:
    """A release ends no lease of a write another statement has locked, nor of one whose
    lease another pass took since: both keep the lease they have."""
    ns = f"held-{uuid.uuid4().hex[:8]}"
    locked = await _held(_write(org, ns, "k1", "the dog is Rex"))
    moved = await _held(_write(org, ns, "k2", "the cat is Tom"))
    tickets = await _leases(locked, moved)
    await pg_conn.execute(
        "UPDATE loom.memory_held_writes SET lease_token = lease_token + 1 "
        "WHERE org = $1 AND held_id = $2",
        org,
        uuid.UUID(moved),
    )
    lease_until = (
        "SELECT held_id::text, lease_until FROM loom.memory_held_writes "
        "WHERE org = $1 AND held_id = ANY($2::uuid[])"
    )
    ids = [uuid.UUID(locked), uuid.UUID(moved)]
    before = dict(await pg_conn.fetch(lease_until, org, ids))
    async with pg_conn.transaction():
        await pg_conn.execute(
            "SELECT 1 FROM loom.memory_held_writes WHERE org = $1 AND held_id = $2 FOR UPDATE",
            org,
            uuid.UUID(locked),
        )
        await asyncio.wait_for(pg_held_admission.release(tickets), 10)
    assert dict(await pg_conn.fetch(lease_until, org, ids)) == before


async def test_a_namespace_whose_writes_keep_deferring_waits_behind_another(
    pg_conn: Any, org: str
) -> None:
    """Across namespaces too: one whose oldest write was just deferred waits behind a
    namespace whose write has waited since before that."""
    ns = f"held-{uuid.uuid4().hex[:8]}"
    stuck = await _held(_write(org, f"{ns}-a", "k", "the dog is Rex"))
    waiting = await _held(_write(org, f"{ns}-b", "k", "the cat is Tom"))
    await _lease_ended(pg_conn, org, stuck)
    assert await _next_lease({f"{ns}-a", f"{ns}-b"}) == [waiting]


async def test_a_write_tried_before_goes_ahead_of_one_held_since(pg_conn: Any, org: str) -> None:
    """A write whose lease ended before another namespace's write was held goes first:
    writes take turns by when each came due, so a stream of new holds starves no write
    tried before them."""
    ns = f"held-{uuid.uuid4().hex[:8]}"
    tried = await _held(_write(org, f"{ns}-a", "k", "the dog is Rex"))
    await _lease_ended(pg_conn, org, tried)
    new = await _held(_write(org, f"{ns}-b", "k", "the cat is Tom"))
    assert await _next_lease({f"{ns}-a", f"{ns}-b"}) == [tried]
    assert await _next_lease({f"{ns}-a", f"{ns}-b"}) == [new]


async def test_a_commit_below_the_head_moves_no_base(call: Any, pg_conn: Any, org: str) -> None:
    """A row of the head's value written below the head's version does not become the
    head, so the write held over the head keeps its base and is admitted."""
    from server.memory.store import pg_memory, pg_publish

    ns = f"held-{uuid.uuid4().hex[:8]}"
    assert (await call("memory.set", _set(ns, "k", "the dog is Biscuit"))).status_code == 200
    held = await _held(_write(org, ns, "k", "the dog is Rex"))
    key = (org, ns, "a", "-", "-", "k")
    head = (await pg_memory.heads_by_keys([key]))[key]
    await pg_publish.commit(
        [{**head, "version": int(head["version"]) - 1}], targets=pg_memory.MEMORY_ROW
    )
    await _admit_all(held)
    assert (await _verdicts(pg_conn, org))[held][0] == "admitted"
    assert (await _head(call, ns))["value"] == "the dog is Rex"


@pytest.mark.parametrize(
    ("mode", "verdict", "value"),
    [("no_delete", "admitted", "the dog is Rex"), ("read_only", "refused", "the dog is Biscuit")],
)
async def test_a_lock_carries_a_held_write_and_a_clear_leaves_one_held_to_a_locked_head(
    call: Any, pg_conn: Any, org: str, mode: str, verdict: str, value: str
) -> None:
    """A commit that keeps the head's value (a lock) supersedes no write held over it; a
    clear leaves the writes held to a key whose head a lock of either mode holds, as it
    leaves that head, and supersedes the rest of its scope. The admission then meets the
    lock as the write would have: a read-only head refuses it."""
    ns = f"held-{uuid.uuid4().hex[:8]}"
    assert (await call("memory.set", _set(ns, "k", "the dog is Biscuit"))).status_code == 200
    assert (await call("memory.set", _set(ns, "j", "the cat is Tom"))).status_code == 200
    locked = await _held(_write(org, ns, "k", "the dog is Rex"))
    cleared = await _held(_write(org, ns, "j", "the cat is Felix"))
    body = {"namespace": ns, "agent": "a", "memory_key": "k", "mode": mode, "reason": "t"}
    r = await call("memory.lock", body)
    assert r.json()["locked"] is True, r.text
    r = await call("memory.clear", {"namespace": ns, "agent": "a", "confirm_subject": "a"})
    assert r.status_code == 200, r.text
    verdicts = await _verdicts(pg_conn, org)
    assert verdicts[locked] == ("held", "")
    assert verdicts[cleared] == ("superseded", "cleared")
    await _admit_all(locked)
    assert (await _verdicts(pg_conn, org))[locked][0] == verdict
    assert (await _head(call, ns))["value"] == value


async def test_an_update_of_the_heads_tags_alone_supersedes_a_write_held_over_it(
    call: Any, pg_conn: Any, org: str
) -> None:
    """The write path's own commit to a key is a later write, whatever it changes: the
    write held before it is superseded, as it would have been overwritten."""
    ns = f"held-{uuid.uuid4().hex[:8]}"
    head = (await call("memory.set", _set(ns, "k", "the dog is Biscuit"))).json()
    held = await _held(_write(org, ns, "k", "the dog is Rex"))
    r = await call("memory.update_by_id", {"memory_id": head["memory_id"], "tags": ["pets"]})
    assert r.status_code == 200, r.text
    await _admit_all(held)
    assert (await _verdicts(pg_conn, org))[held][0] == "superseded"
    assert (await _head(call, ns))["value"] == "the dog is Biscuit"


async def test_a_write_the_write_path_refuses_is_dropped_by_an_erasure_that_ended_meanwhile(
    pg_conn: Any, org: str, monkeypatch: pytest.MonkeyPatch, call: Any
) -> None:
    """The verdict is judged again as it is recorded: an erasure that ended while the
    write path ran drops the write, whatever the write path answered (a refusal, or a
    failure that would count an attempt), and refuses its text for the erasure's user."""
    from server.core.errors import ValidationError
    from server.memory.app import held_admission, write

    async def _clear(_t: Any) -> None:
        return None

    monkeypatch.setattr(pg_held_admission, "prejudge", _clear)
    ns = f"held-{uuid.uuid4().hex[:8]}"
    refused = await _held(_write(org, ns, "k", "the launch code is 0000", user_id="u5"))
    broken = await _held(_write(org, ns, "j", "the gate code is 1111", user_id="u5"))
    r = await call("blacklist.add", {"namespace": ns, "pattern": "launch code"})
    assert r.status_code == 200, r.text
    await pg_conn.execute(
        "INSERT INTO loom.erasure_ledger (org, id, scope_type, scope_value, requested_at, "
        "completed_at) VALUES ($1, $2, 'user_id', 'u5', now(), now())",
        org,
        uuid.uuid4(),
    )
    refused_ticket, broken_ticket = await _leases(refused, broken)
    assert await held_admission.admit(refused_ticket) == "dropped"

    async def _broken(_input: Any) -> None:
        raise RuntimeError("a bug in the write path")

    monkeypatch.setattr(write, "handle_memory_set", _broken)
    assert await held_admission.admit(broken_ticket) == "dropped"
    verdicts = await _verdicts(pg_conn, org)
    assert refused not in verdicts and broken not in verdicts
    # Refused for that user in another namespace too.
    with pytest.raises(ValidationError):
        await pg_held.hold(_write(org, f"{ns}-b", "k", "the gate code is 1111", user_id="u5"), {})


async def test_an_update_whose_memory_another_head_replaced_is_superseded(
    call: Any, pg_conn: Any, org: str
) -> None:
    """A held update names the memory it revises: when the key's live head is another
    memory (re-created after a delete, at the base the update was held over), the update
    is superseded."""
    ns = f"held-{uuid.uuid4().hex[:8]}"
    head = (await call("memory.set", _set(ns, "k", "the dog is Biscuit"))).json()
    held = await _held(_update(org, ns, head, "the dog is Rex"))
    # Another memory now holds the key, and the update's base names its head.
    await pg_conn.execute(
        "UPDATE loom.memory_current SET memory_id = gen_random_uuid() "
        "WHERE org = $1 AND namespace = $2",
        org,
        ns,
    )
    await _admit_all(held)
    assert (await _verdicts(pg_conn, org))[held][0] == "superseded"


async def test_an_export_labels_a_held_write_whose_text_reads_high_and_audits_it(
    call: Any, org: str
) -> None:
    from server.core.ch import get_client

    ns = f"held-{uuid.uuid4().hex[:8]}"
    write = _write(org, ns, "door", "the door code")
    held = await _held(replace(write, request={**write.request, "value": {"badge_pin": "4471"}}))
    r = await call(
        "erasure.export", {"scope_type": "namespace", "scope_value": ns, "requester": "t"}
    )
    assert r.status_code == 200, r.text
    [row] = r.json()["held_writes"]["rows"]
    assert (row["held_id"], row["sensitivity"]) == (held, "high")
    for _ in range(50):
        audited = await get_client().query_all(
            "SELECT subject FROM loom.audit_log WHERE event_type = 'memory.sensitive_read' "
            "AND org = {o:String} AND namespace = {ns:String}",
            params={"o": org, "ns": ns},
        )
        if audited:
            break
        await asyncio.sleep(0.2)
    assert len(audited) == 1 and held in str(audited[0]["subject"])


async def test_a_clear_supersedes_a_write_held_to_a_head_whose_lock_lapsed(
    call: Any, pg_conn: Any, org: str
) -> None:
    ns = f"held-{uuid.uuid4().hex[:8]}"
    assert (await call("memory.set", _set(ns, "k", "the dog is Biscuit"))).status_code == 200
    held = await _held(_write(org, ns, "k", "the dog is Rex"))
    body = {"namespace": ns, "agent": "a", "memory_key": "k", "mode": "no_delete", "reason": "t"}
    assert (await call("memory.lock", {**body, "ttl_seconds": 1})).json()["locked"] is True
    await asyncio.sleep(2)
    r = await call("memory.clear", {"namespace": ns, "agent": "a", "confirm_subject": "a"})
    assert r.status_code == 200, r.text
    assert (await _verdicts(pg_conn, org))[held] == ("superseded", "cleared")


async def test_an_expiry_of_the_head_keeps_a_write_held_over_it(
    call: Any, pg_conn: Any, org: str
) -> None:
    """The expiry sweep's commit is not a writer's: a write held over the head it
    tombstones keeps its turn and is admitted over the tombstone."""
    from server.memory.app import expiry

    ns = f"held-{uuid.uuid4().hex[:8]}"
    body = _set(ns, "k", "the dog is Biscuit", ttl_seconds=1, on_expire="tombstone")
    assert (await call("memory.set", body)).status_code == 200
    held = await _held(_write(org, ns, "k", "the dog is Rex"))
    # The sweep finds what expired through ClickHouse, so the head must have landed there.
    await _published(pg_conn, org)
    await asyncio.sleep(2)
    res = await expiry.run_pass(expiry.ExpiryConfig(org_filter=org, namespace_filter=ns))
    assert res.tombstoned == 1, res
    assert (await _verdicts(pg_conn, org))[held][0] == "held"
    await _admit_all(held)
    assert (await _verdicts(pg_conn, org))[held][0] == "admitted"
    assert (await _head(call, ns))["value"] == "the dog is Rex"


@pytest.mark.parametrize("change", ["value", "tombstone"])
async def test_a_commit_off_the_write_path_that_changes_the_head_supersedes(
    call: Any, pg_conn: Any, org: str, change: str
) -> None:
    """A commit that is not the write path's own carries a held write's base only while it
    keeps the head's value and liveness: one that changes the value or tombstones the head
    supersedes the write held over it."""
    from server.core.datetimes import naive_utc_now
    from server.memory.store import pg_memory, pg_publish
    from server.memory.store.rows import version_over

    ns = f"held-{uuid.uuid4().hex[:8]}"
    assert (await call("memory.set", _set(ns, "k", "the dog is Biscuit"))).status_code == 200
    held = await _held(_write(org, ns, "k", "the dog is Rex"))
    key = (org, ns, "a", "-", "-", "k")
    head = (await pg_memory.heads_by_keys([key]))[key]
    row = {**head, "version": version_over(int(head["version"]))}
    if change == "value":
        row["content_sha256"] = "0" * 64
    else:
        row["tombstoned_at"] = naive_utc_now()
    await pg_publish.commit([row], targets=pg_memory.MEMORY_ROW)
    await _admit_all(held)
    assert (await _verdicts(pg_conn, org))[held][0] == "superseded"
