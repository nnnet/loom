"""The publication lanes against Postgres, on a database of the test's own (LOOM_PG_DSN),
and this process's ClickHouse client: a lane pass publishes what a writer left, with the
vectors it staged, and raises the write stamp the evidence rule reads; the delivery's
completion drops its staged vectors and the retention sweep the ones no delivery owes; the
statements that hand back a send with no answer (fenced, isolated, counted, a silent send) or
a claim held back, and a claim that takes no more deliveries to send alone than it has room
for; suspects beside a revision that hangs land, and suspects that hang together are
isolated at their third silent send; an admission's help ends with its wait and leaves
nothing leased past it; parked deliveries are released with their attempts at 0; two
processes share the lane slots (server/memory/app/pg_lanes.py); and on replicas a lane's
send clears once every replica shows it, or with unconfirmed markers that a search confirms
up to the newest its barrier captured, the sweep deletes once every replica agrees on their
rows, and an erasure deletes with its revisions or its namespace
(server/core/unconfirmed.py)."""

from __future__ import annotations

import asyncio
import dataclasses
import os
import time
from collections.abc import AsyncIterator
from types import SimpleNamespace
from typing import Any

import numpy as np
import pytest

from bench import scale_drain as drain
from server.core import leases, pg, unconfirmed, write_stamps
from server.erasure.store import steps_pg
from server.memory.app import pg_admission, pg_delivery, pg_lanes
from server.memory.app.search import pg_validation
from server.memory.store import pg_memory, pg_publish, visibility
from server.settings import settings
from tests.integration._pg_database import own_database
from tests.integration._resources import unique_org

pytestmark = pytest.mark.asyncio

MISS_AFTER_S = pg_memory.STAGE_MISS_AFTER_S


@pytest.fixture
async def stores(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[None]:
    """A Postgres database of the test's own, and the ClickHouse client connected. The
    revisions the tests commit (`drain.stage` with `staged=False`) have no vectors staged:
    a lane sends them as stubs at once, however young."""
    from server.core.ch import get_client

    monkeypatch.setattr(pg_memory, "STAGE_MISS_AFTER_S", 0.0)

    os.environ.get("LOOM_PG_DSN") or pytest.skip("LOOM_PG_DSN not set")
    if not pg.enabled():
        pytest.skip("the pytest process is not of the Postgres authority")
    async with own_database() as dsn:
        await pg.close_pool()
        monkeypatch.setattr(settings, "pg_dsn", dsn)
        ch = get_client()
        await ch.connect()
        try:
            yield
        finally:
            await pg.close_pool()
            await ch.disconnect()


async def _stage(count: int) -> list[dict[str, Any]]:
    """`count` revisions of one namespace of a fresh org, committed with no publisher."""
    org = unique_org("lanes")
    return await drain.stage([(org, "ns0")] * count, 1, staged=False)


def _bfloat16(values: list[float]) -> bytes:
    return (np.array(values, dtype="<f4").view("<u4") >> 16).astype("<u2").tobytes()


async def _stage_vectors(row: dict[str, Any], version: int, vector: list[float]) -> None:
    from server.embedding import get_embedder

    await pg.execute(
        "INSERT INTO loom.memory_vector_stage (org, namespace, agent, user_id, session_id, "
        "memory_id, version, content_sha256, embedding_model, embedding, key_embedding) "
        "VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)",
        row["org"],
        row["namespace"],
        row["agent"],
        row["user_id"],
        row["session_id"],
        row["memory_id"],
        version,
        row["content_sha256"],
        get_embedder().model_name,
        _bfloat16(vector),
        _bfloat16(vector),
    )


async def _staged_versions(org: str) -> list[int]:
    rows = await pg.fetch(
        "SELECT version FROM loom.memory_vector_stage WHERE org = $1 ORDER BY version", org
    )
    return [int(r["version"]) for r in rows]


async def test_a_lane_pass_publishes_what_a_writer_left_with_the_vectors_it_staged(
    stores: None, monkeypatch: pytest.MonkeyPatch, ch_client: Any
) -> None:
    from server.embedding import get_embedder

    committed = await _stage(3)
    first, org = committed[0], committed[0]["org"]
    vector = [0.5] + [0.0] * (get_embedder().dim - 1)
    version = int(first["version"])
    await _stage_vectors(first, version, vector)
    await _stage_vectors(first, version + 1000, vector)  # a version no delivery owes
    seen: list[Any] = []
    documents = pg_delivery._search_documents

    def recorded(claims: list[Any], **kw: Any) -> list[dict[str, Any]]:
        seen.extend(claims)
        return documents(claims, **kw)

    monkeypatch.setattr(pg_delivery, "_search_documents", recorded)
    done = await pg_delivery.lane_pass()
    assert (done.claimed, done.published, done.failed, done.unanswered) == (3, 3, 0, 0)
    (mine,) = [c for c in seen if str(c.row["memory_id"]) == str(first["memory_id"])]
    assert mine.staged == pg_memory.Staged(get_embedder().model_name, vector, vector)
    assert [c.staged for c in seen if c is not mine] == [None, None]
    versions = {(r["org"], r["namespace"], r["memory_key"]): int(r["version"]) for r in committed}
    assert drain.verify(ch_client, org, versions) == {
        "missing": {"memory": 0, "memory_embeddings": 0}
    }
    age = await write_stamps.newest_age()
    assert age is not None and 0 <= age < 60  # the evidence a silent send is judged by
    # The completion took the delivered version's staged vectors; the sweep takes the
    # rest once no delivery owes them.
    assert await _staged_versions(org) == [version + 1000]
    monkeypatch.setattr(pg_memory, "STAGE_GRACE_S", 0.0)
    owed = (await _stage(1))[0]
    await _stage_vectors(owed, int(owed["version"]), vector)
    deleted, _ = await pg_memory.sweep_staged(100)
    assert deleted == 1 and await _staged_versions(org) == []
    assert await _staged_versions(owed["org"]) == [int(owed["version"])]  # still owed


async def test_a_young_revision_with_nothing_staged_is_held_back_not_sent_as_a_stub(
    stores: None, ch_client: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A commit too young for its staged vectors to be lost is claimed, sent nothing and
    handed back uncounted, due again shortly; once old enough it goes as a stub."""
    monkeypatch.setattr(pg_memory, "STAGE_MISS_AFTER_S", MISS_AFTER_S)
    committed = await _stage(1)
    org = committed[0]["org"]
    done = await pg_delivery.lane_pass()
    assert (done.claimed, done.published, done.failed) == (1, 0, 0)
    row = await pg.fetchrow(
        "SELECT attempts, held, settled, lease_until - now() AS due_in "
        "FROM loom.memory_deliveries WHERE org = $1",
        org,
    )
    assert (row["attempts"], row["held"], row["settled"]) == (0, False, False)
    assert 0 < row["due_in"].total_seconds() <= 0.2
    await pg.execute(
        "UPDATE loom.memory_revisions SET committed_at = now() - make_interval(secs => $2) "
        "WHERE org = $1",
        org,
        MISS_AFTER_S,
    )
    await pg.execute("UPDATE loom.memory_deliveries SET lease_until = now() WHERE org = $1", org)
    done = await pg_delivery.lane_pass()
    assert (done.claimed, done.published) == (1, 1)
    versions = {(org, "ns0", committed[0]["memory_key"]): int(committed[0]["version"])}
    assert drain.verify(ch_client, org, versions) == {
        "missing": {"memory": 0, "memory_embeddings": 0}
    }


async def _claim(org: str) -> pg_memory.Claimed:
    (claim,) = await pg_memory.claim_due(10, refused=[], scope=(org, "ns0"))
    return claim


async def _delivery(org: str, namespace: str = "ns0") -> dict[str, Any]:
    row = await pg.fetchrow(
        "SELECT held, attempts, isolate, silent_sends, last_error, fenced_until, "
        "extract(epoch FROM lease_until - now()) AS due_in "
        "FROM loom.memory_deliveries WHERE org = $1 AND namespace = $2",
        org,
        namespace,
    )
    return dict(row)


async def test_an_unanswered_send_is_handed_back_fenced_and_a_held_back_claim_unfenced(
    stores: None,
) -> None:
    org = (await _stage(1))[0]["org"]
    claim = await _claim(org)
    assert not claim.suspect and not claim.isolate
    (held,) = await pg_memory.renew([claim])
    await pg_memory.release_unanswered([held], isolate=[True], silent=[True], counted=[True])
    after = await _delivery(org)
    assert not after["held"] and after["attempts"] == 1 and after["isolate"]
    assert after["silent_sends"] == 1
    assert after["fenced_until"] is not None and after["last_error"] == pg_memory.UNANSWERED_ALONE
    assert 0 < after["due_in"] <= 0.2
    await asyncio.sleep(0.3)
    # Isolated now: a claim that takes none to send alone leaves it.
    assert await pg_memory.claim_due(10, refused=[], scope=(org, "ns0"), alone=0) == []
    again = await _claim(org)
    assert again.suspect and again.isolate and again.attempts == again.silent_sends == 1
    # Held back unsent: due in 0.2 s, nothing counted, no fence moved.
    await pg_memory.hold_back([again])
    unsent = await _delivery(org)
    assert unsent["attempts"] == 1 and unsent["fenced_until"] == after["fenced_until"]
    assert 0 < unsent["due_in"] <= 0.2


async def test_a_claim_takes_no_more_to_send_alone_than_it_has_room_for(stores: None) -> None:
    org = (await _stage(6))[0]["org"]
    claims = await pg_memory.claim_due(10, refused=[], scope=(org, "ns0"))
    none = [False] * 4
    await pg_memory.release_unanswered(claims[:4], isolate=[True] * 4, silent=none, counted=none)
    await pg_memory.hold_back(claims[4:])
    await asyncio.sleep(0.3)
    again = await pg_memory.claim_due(10, refused=[], alone=1)
    (alone,) = [c.seq for c in again if c.isolate]
    assert len(again) == 3 and alone in {c.seq for c in claims[:4]}
    await pg_memory.hold_back(again)
    await asyncio.sleep(0.3)
    left = await pg_memory.claim_due(10, refused=[], scope=(org, "ns0"), alone=0)
    assert len(left) == 2 and not any(c.isolate for c in left)


async def test_suspects_beside_a_revision_that_hangs_land(
    stores: None, monkeypatch: pytest.MonkeyPatch, ch_client: Any
) -> None:
    """Three suspects, one of which ClickHouse never answers: split with it alone, the two
    others land in the pass, and the silent one counts nothing."""
    org = unique_org("lanes")
    committed = await drain.stage([(org, f"ns{i}") for i in range(3)], 3, staged=False)
    claims = await pg_memory.claim_due(10, refused=[])
    none = [False] * 3
    await pg_memory.release_unanswered(claims, isolate=none, silent=none, counted=none)
    await asyncio.sleep(0.3)
    publish = pg_delivery._publish

    async def hangs_on_ns0(claims: list[Any], **kw: Any) -> int:
        if any(c.namespace == "ns0" for c in claims):
            raise TimeoutError
        return await publish(claims, **kw)

    monkeypatch.setattr(pg_delivery, "_publish", hangs_on_ns0)
    no_shuffle = SimpleNamespace(shuffle=lambda claims: None)
    monkeypatch.setattr(pg_delivery, "_rng", no_shuffle)  # ns0 first
    done = await pg_delivery.lane_pass()
    assert (done.claimed, done.published, done.failed, done.unanswered) == (3, 2, 0, 1)
    versions = {
        (r["org"], r["namespace"], r["memory_key"]): int(r["version"])
        for r in committed
        if r["namespace"] != "ns0"
    }
    assert drain.verify(ch_client, org, versions) == {
        "missing": {"memory": 0, "memory_embeddings": 0}
    }
    silent = await _delivery(org)
    assert silent["attempts"] == 0 and silent["fenced_until"] is not None


async def _pass_when_due() -> pg_delivery.LanePass:
    """The next lane pass that claims anything: suspects are due again 0.2 s to 5 s after
    their send."""
    for _ in range(100):
        done = await pg_delivery.lane_pass()
        if done.claimed:
            return done
        await asyncio.sleep(0.1)
    raise AssertionError("nothing came due in 10 s")


async def test_suspects_that_hang_together_are_isolated_at_their_third_silent_send(
    stores: None, monkeypatch: pytest.MonkeyPatch, ch_client: Any
) -> None:
    """Two namespaces of two suspects, one revision in each that ClickHouse never answers,
    split one in each half every pass while other inserts land: each silent send counts on
    the four suspects and the third isolates them. Sent alone, the healthy two land and the
    two that hang count an attempt each."""
    org = unique_org("lanes")
    await drain.stage([(org, "ns0"), (org, "ns0"), (org, "ns1"), (org, "ns1")], 2, staged=False)
    claims = await pg_memory.claim_due(10, refused=[])
    none = [False] * 4
    await pg_memory.release_unanswered(claims, isolate=none, silent=none, counted=none)
    hang = {min((c.seq, c.namespace) for c in claims if c.namespace == ns) for ns in ("ns0", "ns1")}
    publish = pg_delivery._publish

    async def hangs_on_two(claims: list[Any], **kw: Any) -> int:
        if not any((c.seq, c.namespace) in hang for c in claims):
            return await publish(claims, **kw)
        await asyncio.sleep(0.05)
        async with pg.transaction() as conn:  # another insert lands meanwhile
            await write_stamps.raise_stamps(conn, [(org, f"other-{time.monotonic_ns()}")])
        raise TimeoutError

    def apart(claims: list[Any]) -> None:
        claims.sort(key=lambda c: (c.namespace, c.seq))  # one that hangs in each half

    monkeypatch.setattr(pg_delivery, "_publish", hangs_on_two)
    monkeypatch.setattr(pg_delivery, "_rng", SimpleNamespace(shuffle=apart))
    for sends in (1, 2, 3):
        done = await _pass_when_due()
        assert (done.claimed, done.published, done.failed, done.unanswered) == (4, 0, 0, 4)
        rows = await pg.fetch(
            "SELECT isolate, silent_sends, attempts FROM loom.memory_deliveries WHERE org = $1",
            org,
        )
        assert [(r["isolate"], r["silent_sends"], r["attempts"]) for r in rows] == [
            (sends == 3, sends, 0)
        ] * 4
    # Isolated: each goes alone, beside the pass.
    done = await _pass_when_due()
    assert done.claimed == 4
    await pg_delivery.drain_alone(10)
    healthy = {
        (c.org, c.namespace, c.row["memory_key"]): int(c.row["version"])
        for c in claims
        if (c.seq, c.namespace) not in hang
    }
    assert drain.verify(ch_client, org, healthy) == {
        "missing": {"memory": 0, "memory_embeddings": 0}
    }
    for _, ns in hang:
        hung = await _delivery(org, ns)
        assert hung["attempts"] == 1 and hung["last_error"] == pg_memory.UNANSWERED_ALONE


async def test_a_stopped_pass_holds_back_only_the_claims_still_held(stores: None) -> None:
    """A pass that stops makes a refused claim that waits for its split due in 0.2 s, and
    leaves one whose failure was counted due at its lease's end and one parked, parked."""
    org = (await _stage(3))[0]["org"]
    claims = await pg_memory.renew(await pg_memory.claim_due(10, refused=[], scope=(org, "ns0")))
    counted, parked, waiting = claims
    assert await pg_memory.record_failure([counted], RuntimeError("refused")) == 1
    assert await pg_memory.record_failure([parked], RuntimeError("refused"), park=True) == 1
    await pg_memory.hold_back(claims, started=True)
    rows = {
        int(r["seq"]): (r["held"], r["attempts"], r["parked"], r["due_in"])
        for r in await pg.fetch(
            "SELECT seq, held, attempts, lease_until = 'infinity' AS parked, "
            "CASE WHEN lease_until < 'infinity' "
            "THEN extract(epoch FROM lease_until - now()) END AS due_in "
            "FROM loom.memory_deliveries WHERE org = $1",
            org,
        )
    }
    held, attempts, is_parked, due_in = rows[waiting.seq]
    assert not held and attempts == 0 and not is_parked and 0 < due_in <= 0.2
    held, attempts, is_parked, due_in = rows[counted.seq]
    assert not held and attempts == 1 and not is_parked
    assert 0.2 < due_in <= settings.pg_publish_lease_seconds
    assert rows[parked.seq][:3] == (False, 1, True)


async def test_an_admission_helping_is_cut_at_its_wait(
    stores: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The send cut at the admission's wait is handed back as one with no outcome: fenced
    at its lease end and due again within seconds, not a lease later."""
    from server.memory.app import pg_admission

    org = (await _stage(1))[0]["org"]

    async def hangs(claims: list[Any], **kw: Any) -> int:
        await asyncio.sleep(30)
        return 0

    monkeypatch.setattr(pg_delivery, "_publish", hangs)
    monkeypatch.setattr(settings, "pg_projection_wait_ms", 300)
    started = time.monotonic()
    with pytest.raises(pg_admission.ProjectionBehindError):
        await pg_admission.wait_searchable(org, "ns0", 2**62)
    assert time.monotonic() - started < 2
    released = await _delivery(org)
    assert not released["held"] and released["attempts"] == 0 and not released["isolate"]
    assert released["fenced_until"] is not None and 0 < released["due_in"] <= 5


@pytest.mark.parametrize("left_ms", [1, 3])
async def test_help_with_its_wait_nearly_up_leaves_nothing_leased(
    stores: None, left_ms: int
) -> None:
    """Help that starts with milliseconds left, as a later namespace of a search does,
    hands back whatever it claimed, due again within seconds."""
    org = (await _stage(20))[0]["org"]
    await pg_delivery.deliver_namespace(org, "ns0", deadline=time.monotonic() + left_ms / 1000)
    rows = await pg.fetch(
        "SELECT held, extract(epoch FROM lease_until - now()) AS due_in "
        "FROM loom.memory_deliveries WHERE org = $1",
        org,
    )
    assert not any(r["held"] for r in rows)
    assert all(r["due_in"] <= 5 for r in rows)


async def test_a_parked_delivery_is_released_with_its_attempts_at_0(stores: None) -> None:
    org = (await _stage(1))[0]["org"]
    (held,) = await pg_memory.renew([await _claim(org)])
    await pg_memory.release_unanswered([held], isolate=[True], silent=[True], counted=[False])
    await asyncio.sleep(0.3)
    claim = await _claim(org)
    assert await pg_memory.record_failure([claim], RuntimeError("refused"), park=True) == 1
    assert await pg_memory.parked_to_release(org) == 1
    assert await pg_memory.parked_to_release(org, "another") == 0
    assert await pg_memory.release_parked(org) == 1
    released = await _delivery(org)
    assert released["attempts"] == 0 and released["last_error"] == ""
    assert not released["isolate"] and released["silent_sends"] == 0
    assert released["due_in"] <= 0
    assert (await _claim(org)).attempts == 0


async def test_two_processes_share_the_lane_slots(
    stores: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def lane_pass(*, outage: bool = False) -> pg_delivery.LanePass:
        return pg_delivery.LanePass()

    monkeypatch.setattr(pg_delivery, "lane_pass", lane_pass)
    monkeypatch.setattr(settings, "pg_publish_lanes", 2)
    a, b = pg_lanes.Lanes(f"a-{time.monotonic_ns()}"), pg_lanes.Lanes(f"b-{time.monotonic_ns()}")
    try:
        await a.balance()
        await b.balance()
        assert len(a.slots) == 2 and b.slots == {}
        assert await leases.live_rows(pg_lanes.PRESENCE) == 2
        await a.balance()
        await b.balance()
        assert len(a.slots) == len(b.slots) == 1
        assert set(a.slots) | set(b.slots) == {0, 1}
    finally:
        await a.stop(timeout_s=2)
        await b.stop(timeout_s=2)
    assert await leases.live_rows(pg_lanes.PRESENCE) == 0
    assert await leases.live_rows(pg_lanes.SLOT) == 0


# Confirmed publication (server/core/unconfirmed.py)


@pytest.fixture
async def replicas(stores: None, monkeypatch: pytest.MonkeyPatch) -> unconfirmed.Listing:
    """This ClickHouse read as a replicated one: the replicas LOOM_CH_CLUSTER lists, which
    on one node are this server alone."""
    from server.core.ch import get_client

    rows = await get_client().query_all(
        "SELECT shard_num FROM system.clusters WHERE cluster = {c:String}",
        {"c": settings.ch_cluster},
    )
    if not rows or len({r["shard_num"] for r in rows}) > 1:
        pytest.skip(f"LOOM_CH_CLUSTER ({settings.ch_cluster}) lists no replicas of one shard")
    listing = unconfirmed.Listing(settings.ch_cluster, False, await pg_publish.read_partitions())
    monkeypatch.setattr(unconfirmed, "_listing", listing)
    return listing


async def _markers(org: str) -> list[tuple[str, list[str], int, bool]]:
    """The org's markers: table, witness, version and whether a revision's."""
    rows = await pg.fetch(
        "SELECT tbl, witness, version, seq IS NOT NULL AS of_revision "
        "FROM loom.memory_unconfirmed WHERE org = $1 ORDER BY tbl, witness",
        org,
    )
    return [(r["tbl"], list(r["witness"]), int(r["version"]), r["of_revision"]) for r in rows]


async def _no_sweep(lane: int) -> None:
    """A lane pass's sweep held off, so that the markers it would delete stay."""


def _witnessed(committed: list[dict[str, Any]]) -> list[tuple[str, list[str], int, bool]]:
    """The markers of a lane's clear of these revisions with no confirm: the memory row's
    key, and its search document's, private and under this embedder's model."""
    from server.embedding import get_embedder

    model = get_embedder().model_name
    marks = []
    for r in committed:
        identity = [r["agent"], r["user_id"], r["session_id"]]
        version = int(r["version"])
        marks.append(("memory", [*identity, r["memory_key"]], version, True))
        doc = [*identity, "private", model, r["memory_key"]]
        marks.append(("memory_embeddings", doc, version, True))
    return sorted(marks)


async def test_a_lane_clears_what_every_replica_shows_and_marks_past_its_budget(
    replicas: unconfirmed.Listing, monkeypatch: pytest.MonkeyPatch
) -> None:
    confirmed = await _stage(2)
    done = await pg_delivery.lane_pass()
    assert (done.published, done.failed) == (2, 0)
    assert await _markers(confirmed[0]["org"]) == []
    # Past its budget (0: none asked) each cleared delivery leaves a marker per searched
    # table, witnessed by its row's key and version; the pass's sweep is held off.
    monkeypatch.setattr(settings, "pg_publish_confirm_budget_ms", 0)
    sweep = pg_delivery._sweep
    monkeypatch.setattr(pg_delivery, "_sweep", _no_sweep)
    marked = await _stage(2)
    org = marked[0]["org"]
    assert (await pg_delivery.lane_pass()).published == 2
    assert await _markers(org) == _witnessed(marked)
    # Every replica shows the rows: the next passes' sweeps, a share each, delete them.
    monkeypatch.setattr(pg_delivery, "_sweep", sweep)
    for lane in range(settings.pg_publish_lanes):
        assert (await pg_delivery.lane_pass(lane=lane)).claimed == 0
    assert await _markers(org) == []


async def test_a_search_confirms_the_markers_it_captured_and_no_later_ones(
    replicas: unconfirmed.Listing, monkeypatch: pytest.MonkeyPatch
) -> None:
    """On self-managed replicas a search confirms the markers its barrier captured itself,
    deleting what every replica shows; a marker of a row no replica shows keeps it waiting,
    then 503. On SharedMergeTree a marker makes the read sequential instead."""
    monkeypatch.setattr(settings, "pg_publish_confirm_budget_ms", 0)
    monkeypatch.setattr(pg_delivery, "_sweep", _no_sweep)
    committed = await _stage(1)
    org = committed[0]["org"]
    assert (await pg_delivery.lane_pass()).published == 1
    assert len(await _markers(org)) == 2
    assert await pg_validation.admit(org, ["ns0"], stamps=False) is True
    assert await _markers(org) == []  # the search's own confirm deleted them
    absent = unconfirmed.Marker(org, "ns0", "memory", ("a", "-", "-", "absent"), 1)
    async with pg.transaction() as conn:
        await unconfirmed.insert(conn, [absent])
    monkeypatch.setattr(settings, "pg_projection_wait_ms", 50)
    with pytest.raises(pg_admission.ProjectionBehindError):
        await pg_validation.admit(org, ["ns0"], stamps=False)
    assert await pg_validation.admit(org, ["ns1"], stamps=False) is False
    monkeypatch.setattr(unconfirmed, "_listing", dataclasses.replace(replicas, shared=True))
    assert await pg_validation.admit(org, ["ns0"], stamps=False) is True
    # What a wait reads: the markers up to the newest the barrier saw, and those of a
    # revision through the generation it saw of a namespace behind, not a later write's.
    (newest,) = [s.id for s in await unconfirmed.captured(org, ["ns0"], 2**62, {}, 10)]
    later = unconfirmed.Marker(org, "ns0", "memory_chunks", ("s", "1", "h"), 0)
    async with pg.transaction() as conn:
        await unconfirmed.insert(conn, [later])
    await pg.execute(
        "INSERT INTO loom.memory_unconfirmed (org, namespace, tbl, witness, version, seq) "
        'VALUES ($1, \'ns0\', \'memory\', \'["a", "-", "-", "k3"]\', 1, 3), '
        '($1, \'ns0\', \'memory\', \'["a", "-", "-", "k9"]\', 1, 9)',
        org,
    )
    found = await unconfirmed.captured(org, ["ns0"], newest, {"ns0": 5}, 10)
    assert [s.marker.witness[-1] for s in found] == ["absent", "k3"]
    assert await unconfirmed.captured(org, ["ns1"], newest, {"ns0": 5}, 10) == []


async def test_the_sweep_deletes_a_marker_every_replica_agrees_on_past_the_insert_bound(
    replicas: unconfirmed.Listing,
) -> None:
    """A marker no replica shows the row of is kept while the insert may still land, then
    deleted: every replica answers the same for it."""
    org = unique_org("marked")
    absent = unconfirmed.Marker(org, "ns0", "memory", ("a", "-", "-", "absent"), 1)
    async with pg.transaction() as conn:
        await unconfirmed.insert(conn, [absent])
    lanes = settings.pg_publish_lanes
    for lane in range(lanes):
        await visibility.sweep(replicas, lane, lanes)
    assert len(await _markers(org)) == 1
    await pg.execute(
        "UPDATE loom.memory_unconfirmed SET marked_at = now() - interval '1 day' WHERE org = $1",
        org,
    )
    for lane in range(lanes):
        await visibility.sweep(replicas, lane, lanes)
    assert await _markers(org) == []


async def test_an_erasure_deletes_its_markers(
    replicas: unconfirmed.Listing, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A namespace's erasure deletes every marker of the namespace, a direct write's too;
    a user's leaves a direct write's, which other users' rows of its insert share."""

    async def no_wait(leases_left_s: list[float]) -> None:
        return None

    monkeypatch.setattr(settings, "pg_publish_confirm_budget_ms", 0)
    monkeypatch.setattr(pg_delivery, "_sweep", _no_sweep)
    monkeypatch.setattr(pg, "wait_out", no_wait)  # no publisher of these is left
    committed = await _stage(2)
    org = committed[0]["org"]
    assert (await pg_delivery.lane_pass()).published == 2
    direct = unconfirmed.Marker(org, "ns0", "memory_chunks", ("s", "1", "h"), 0)
    async with pg.transaction() as conn:
        await unconfirmed.insert(conn, [direct])
    assert len(await _markers(org)) == 5
    user = str(committed[0]["user_id"])
    await steps_pg.delete_pg_memory_by_user(org, user)
    assert await _markers(org) == [("memory_chunks", ["s", "1", "h"], 0, False)]
    assert (await steps_pg.pg_residue(org, "user_id", user))["pg:loom.memory_unconfirmed"] == 0
    await steps_pg.delete_pg_memory_by_namespace(org, "ns0")
    assert await _markers(org) == []
    residue = await steps_pg.pg_residue(org, "namespace", "ns0")
    assert residue["pg:loom.memory_unconfirmed"] == 0
