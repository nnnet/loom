"""Confirmed publication under the Postgres authority on a replicated ClickHouse
(`server.core.unconfirmed`, `server.memory.store.visibility`): a lane clears its send once
a confirm sees every row of it on every replica, else with unconfirmed markers at its
budget; a sweep or a search's wait deletes a marker once every replica shows its row, or
answers the same for it past the insert bound; the barrier captures the markers and a
search on self-managed replicas confirms them itself; boot refuses a replicated engine
with no cluster listing its replicas; the erasure census names the table."""

from __future__ import annotations

import asyncio
import time
from typing import Any

import pytest

from server.core import pg, unconfirmed
from server.memory.app import pg_admission, pg_delivery
from server.memory.app.search import pg_validation
from server.memory.store import pg_memory, pg_publish, visibility
from server.observability import pg_pipeline
from server.settings import settings

LISTING = unconfirmed.Listing("c", False, {"memory": None, "memory_embeddings": None})
IDENTITY = {"org": "o", "namespace": "n", "agent": "a", "user_id": "-", "session_id": "-"}
SEARCHED = pg_memory.SEARCHED


def _row(key: str, version: int) -> dict[str, Any]:
    """A memory row, and the fields its search document adds."""
    return {
        **IDENTITY,
        "memory_key": key,
        "version": version,
        "scope": "private",
        "embedding_model": "m",
    }


class _Replicas:
    """A cluster's replicas, each the newest version its plain read shows of a key, by
    (table, key). Answers a confirm as `clusterAllReplicas` does: a row per replica and
    table with the (index, version) of each listed key it holds, after the row of the
    replicas the cluster lists (`listed`). Each replica answers as its (host, port)."""

    def __init__(self, count: int = 2) -> None:
        self.shows: list[dict[tuple[str, tuple[str, ...]], int]] = [{} for _ in range(count)]
        self.hosts = [(f"r{r}", 9000) for r in range(count)]
        self.listed = count
        self.statements = 0
        self.fails: Exception | None = None
        self.delay = 0.0

    def land(self, replica: int, table: str, row: dict[str, Any], version: int = -1) -> None:
        m = unconfirmed.marker(table, row)
        assert m is not None
        key = (m.org, m.namespace, *m.witness)
        self.shows[replica][(table, key)] = m.version if version < 0 else version

    async def query_all(self, sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        self.statements += 1
        await asyncio.sleep(self.delay)  # the round trip, in which other searches run
        assert "clusterAllReplicas({cluster:String}" in sql and "skip_unavailable_shards" in sql
        assert "select_sequential_consistency = 0" in sql and "FINAL" not in sql
        assert "empty_result_for_aggregation_by_empty_set = 0" in sql
        if self.fails:
            raise self.fails
        out = [{"t": "", "h": "", "p": 0, "seen": [(self.listed, 0)]}]
        n = 0
        while f"t{n}" in params:
            table, keys = params[f"t{n}"], [tuple(map(str, k)) for k in params[f"w{n}"]]
            for (host, port), shows in zip(self.hosts, self.shows, strict=True):
                seen = [
                    (i, shows[(table, k)]) for i, k in enumerate(keys, 1) if (table, k) in shows
                ]
                out.append({"t": table, "h": host, "p": port, "seen": seen})
            n += 1
        return out


@pytest.fixture
def replicas(monkeypatch: pytest.MonkeyPatch) -> _Replicas:
    """Two self-managed replicas, listed."""
    found = _Replicas()
    monkeypatch.setattr(visibility, "_default_client", lambda: found)
    monkeypatch.setattr(unconfirmed, "_listing", LISTING)
    return found


# The confirm


async def test_a_row_one_replica_of_two_shows_is_not_confirmed(replicas: _Replicas) -> None:
    row = _row("k", 3)
    replicas.land(0, "memory", row)
    assert not await visibility.confirm([("memory", [row])], LISTING)
    replicas.land(1, "memory", row)
    assert await visibility.confirm([("memory", [row])], LISTING)
    assert replicas.statements == 2  # one statement a confirm


async def test_every_row_of_a_send_is_looked_for(replicas: _Replicas) -> None:
    """A row a lane sends again may already be on every replica from an earlier send,
    while the rest of the new part is on one: each row is looked for at its version or
    newer, not one row a part."""
    rows = [_row("k1", 5), _row("k2", 3)]
    for r in (0, 1):
        replicas.land(r, "memory", rows[0])
    replicas.land(0, "memory", rows[1])
    assert not await visibility.confirm([("memory", rows)], LISTING)
    replicas.land(1, "memory", rows[1], version=4)  # a newer version shows it too
    assert await visibility.confirm([("memory", rows)], LISTING)
    assert replicas.statements == 2


async def test_fewer_hosts_than_the_cluster_lists_now_confirm_nothing(
    replicas: _Replicas,
) -> None:
    """The replicas the cluster lists are read in the confirm itself, and two answers
    from one server count once; two servers on one host, on their own ports, count
    twice."""
    row = _row("k", 1)
    for r in (0, 1):
        replicas.land(r, "memory", row)
    replicas.hosts = [("r0", 9000), ("r0", 9000)]
    assert not await visibility.confirm([("memory", [row])], LISTING)
    replicas.hosts = [("r0", 9000), ("r0", 9001)]
    assert await visibility.confirm([("memory", [row])], LISTING)
    replicas.hosts, replicas.listed = [("r0", 9000), ("r1", 9000)], 3
    assert not await visibility.confirm([("memory", [row])], LISTING)
    replicas.listed = 2  # a replica dropped from the cluster is not waited for
    assert await visibility.confirm([("memory", [row])], LISTING)


async def test_a_row_without_its_whole_key_confirms_nothing(replicas: _Replicas) -> None:
    row = _row("k", 1)
    del row["session_id"]
    assert not await visibility.confirm([("memory", [row])], LISTING)
    assert await visibility.confirm([("memory", [])], LISTING)  # nothing to look for
    assert replicas.statements == 0


async def test_the_confirm_binds_typed_keys_one_block_a_table() -> None:
    markers = [
        unconfirmed.Marker("o", "n", "memory_chunks", ("s", "7", "h"), 0),
        unconfirmed.Marker("o", "n", "memory_embeddings", ("a", "-", "-", "private", "m", "k"), 2),
    ]
    sent: list[tuple[str, dict[str, Any]]] = []

    class _CH:
        async def query_all(self, sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
            sent.append((sql, params))
            return []

    assert await visibility.shown(markers, LISTING, ch=_CH()) is None
    ((sql, params),) = sent
    assert sql.count("clusterAllReplicas") == 2 and "FROM system.clusters" in sql
    assert "Array(Tuple(String, String, String, UInt32, String))" in sql
    assert "toUInt64(0)" in sql and "max(version)" in sql
    assert params["w0"] == [("o", "n", "s", 7, "h")] and params["cluster"] == "c"
    # A document is found by the table's whole key, scope and model included: the key
    # prunes the read, and its Enum scope is matched by name.
    key = "org, namespace, agent, user_id, session_id, scope, embedding_model, memory_key"
    assert f"WHERE ({key}) IN" in sql and "toString(scope)" in sql


# A lane's send


@pytest.fixture
def lane(monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    """`_publish`'s stores faked: what it clears and with what, the confirms' outcomes,
    the documents ClickHouse already holds (`held`, by key, with their model) and the
    claims whose key's head moved on (`moved`, by seq)."""
    seen: dict[str, Any] = {
        "cleared": [],
        "completed": [],
        "published": [],
        "confirms": [],
        "held": {},
        "moved": set(),
    }

    async def publish_rows(rows: Any, audits: Any, seqs: Any, **kw: Any) -> None:
        seen["published"].append(kw["held"])

    async def nothing(*a: Any, **kw: Any) -> None:
        return None

    async def held(keys: Any, **kw: Any) -> dict[Any, str]:
        return {k: m for k, m in seen["held"].items() if k in keys}

    async def heads(claims: list[Any], deadline: float) -> list[Any]:
        return [c for c in claims if c.seq not in seen["moved"]]

    def documents(claims: list[Any], *, stub: bool = False) -> list[dict[str, Any]]:
        return [dict(c.row) for c in claims]

    async def admit(rows: list[dict[str, Any]], *, ch: Any) -> list[dict[str, Any]]:
        return rows

    async def complete_each(clears: list[pg_memory.Clear]) -> None:
        seen["cleared"] += clears

    async def complete(seqs: Any, done: int, **kw: Any) -> None:
        seen["completed"].append(done)

    monkeypatch.setattr("server.core.ch.get_client", lambda: object())
    monkeypatch.setattr("server.memory.app.embed_queue.queue_written", nothing)
    monkeypatch.setattr("server.memory.store.insert_embedding_rows", admit)
    monkeypatch.setattr("server.memory.app.after_write.index_late_rows", lambda *a, **k: None)
    monkeypatch.setattr(pg_publish, "publish_rows", publish_rows)
    monkeypatch.setattr(pg_publish, "held_document_keys", held)
    monkeypatch.setattr(pg_publish, "retire_decision_records", nothing)
    monkeypatch.setattr(pg_delivery, "_still_heads", heads)
    monkeypatch.setattr(pg_delivery, "_search_documents", documents)
    monkeypatch.setattr(pg_delivery, "_retire_old_vectors", nothing)
    monkeypatch.setattr(pg_memory, "complete_each", complete_each)
    monkeypatch.setattr(pg_memory, "complete", complete)
    monkeypatch.setattr(pg_pipeline, "record_confirm", lambda o, _ms: seen["confirms"].append(o))
    monkeypatch.setattr(settings, "pg_publish_confirm_budget_ms", 60)
    return seen


def _claim(row: dict[str, Any], seq: int = 1, owed: int = 0) -> pg_memory.Claimed:
    owed = owed or pg_memory.MEMORY_ROW | pg_memory.SEARCH_DOC | pg_memory.AUDIT_ROW
    return pg_memory.Claimed(
        org="o",
        namespace="n",
        seq=seq,
        targets=owed,
        lease_token=7,
        attempts=0,
        row=row,
        audit={},
        deadline=time.monotonic() + 30,
        # Old enough that a claim with no vectors staged is sent as a stub, not held back.
        age_s=pg_memory.STAGE_MISS_AFTER_S,
    )


async def test_a_send_one_replica_of_two_shows_within_the_budget_is_marked_not_cleared(
    replicas: _Replicas, lane: dict[str, Any]
) -> None:
    row = _row("k", 3)
    replicas.land(0, "memory", row)
    replicas.land(0, "memory_embeddings", row)
    started = time.monotonic()
    assert await pg_delivery._publish([_claim(row)], confirm=True) == 1
    assert time.monotonic() - started >= 0.06  # it asked until the budget's end
    # The memory row is held back from `publish_rows` and cleared with the document, in
    # one clear of the delivery; the document's marker names its model.
    assert lane["published"] == [pg_memory.MEMORY_ROW] and lane["completed"] == []
    assert lane["cleared"] == [pg_memory.Clear(("o", "n", 1), SEARCHED, 7, 0, "m")]
    assert lane["confirms"] == ["marked"]


async def test_a_send_every_replica_shows_is_cleared_with_no_marker(
    replicas: _Replicas, lane: dict[str, Any]
) -> None:
    row = _row("k", 3)
    for r in (0, 1):
        replicas.land(r, "memory", row)
        replicas.land(r, "memory_embeddings", row)
    assert await pg_delivery._publish([_claim(row)], confirm=True) == 1
    assert lane["cleared"] == [pg_memory.Clear(("o", "n", 1), SEARCHED, 7, SEARCHED, "m")]
    assert lane["confirms"] == ["confirmed"] and replicas.statements == 1


async def test_a_send_cut_in_its_confirm_or_its_documents_clears_its_rows_with_markers(
    replicas: _Replicas, lane: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    """The memory rows `publish_rows` held back are cleared, marked, before the error is
    raised: a send cut at its claims' deadline mid-confirm, or one whose documents fail."""
    monkeypatch.setattr(settings, "pg_publish_confirm_budget_ms", 5000)
    with pytest.raises(TimeoutError):
        async with asyncio.timeout(0.05):
            await pg_delivery._publish([_claim(_row("k", 3))], confirm=True)
    assert lane["completed"] == [pg_memory.MEMORY_ROW] and lane["cleared"] == []

    async def refused(rows: list[dict[str, Any]], *, ch: Any) -> list[dict[str, Any]]:
        raise RuntimeError("documents refused")

    monkeypatch.setattr("server.memory.store.insert_embedding_rows", refused)
    with pytest.raises(RuntimeError, match="documents refused"):
        await pg_delivery._publish([_claim(_row("k", 4))], confirm=True)
    assert lane["completed"] == [pg_memory.MEMORY_ROW] * 2 and lane["cleared"] == []


async def test_a_help_or_one_server_sends_no_confirm(
    replicas: _Replicas, lane: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    """An admission's help or a reconcile (no `confirm`) clears as a flush does, leaving
    its markers (`pg_memory.complete_each`); on one server a lane does the same, and marks
    nothing."""
    assert await pg_delivery._publish([_claim(_row("k", 3))]) == 1
    monkeypatch.setattr(unconfirmed, "_listing", None)
    assert await pg_delivery._publish([_claim(_row("k", 3))], confirm=True) == 1
    assert lane["published"] == [0, 0] and lane["completed"] == []
    assert lane["cleared"] == [pg_memory.Clear(("o", "n", 1), pg_memory.SEARCH_DOC, 7, 0, "m")] * 2
    assert replicas.statements == 0 and lane["confirms"] == []


async def test_a_document_held_is_marked_by_its_model_and_one_not_built_is_not(
    replicas: _Replicas, lane: dict[str, Any]
) -> None:
    """A document ClickHouse already held was read on one replica: marked, under the model
    of the copy it holds. One whose key's head moved on was never sent: no marker. With
    nothing sent there is no confirm, and no confirm time is recorded."""
    held, moved = _row("held", 3), _row("moved", 4)
    lane["held"] = {pg_publish.document_key(held): "older-model"}
    lane["moved"] = {2}
    claims = [_claim(held, 1, pg_memory.SEARCH_DOC), _claim(moved, 2, pg_memory.SEARCH_DOC)]
    for confirm in (False, True):
        lane["cleared"].clear()
        assert await pg_delivery._publish(claims, confirm=confirm) == 2
        assert lane["cleared"] == [
            pg_memory.Clear(("o", "n", 1), pg_memory.SEARCH_DOC, 7, 0, "older-model"),
            pg_memory.Clear(("o", "n", 2), pg_memory.SEARCH_DOC, 7, pg_memory.SEARCH_DOC, ""),
        ]
    assert lane["confirms"] == [] and replicas.statements == 0


# Settling markers: a lane's sweep


def _stored(i: int, table: str, key: str, version: int, age_s: float) -> unconfirmed.Stored:
    m = unconfirmed.marker(table, _row(key, version))
    assert m is not None
    return unconfirmed.Stored(i, m, age_s)


async def test_the_sweep_deletes_what_every_replica_shows_or_agrees_on_past_the_bound(
    monkeypatch: pytest.MonkeyPatch, replicas: _Replicas
) -> None:
    markers = [
        _stored(1, "memory", "both", 3, 1.0),
        _stored(2, "memory", "one", 3, 1.0),
        _stored(3, "memory", "newer", 3, 1.0),
        _stored(4, "memory", "gone", 3, 1000.0),
        _stored(5, "memory", "young", 3, 1.0),
        _stored(6, "memory_embeddings", "old-on-one", 3, 1000.0),
        _stored(7, "memory", "older", 3, 1000.0),
        _stored(8, "memory", "older-young", 3, 1.0),
    ]
    for r in (0, 1):
        replicas.land(r, "memory", _row("both", 3))
        replicas.land(r, "memory", _row("newer", 3), version=4 + r)
        replicas.land(r, "memory", _row("older", 3), version=2)
        replicas.land(r, "memory", _row("older-young", 3), version=2)
    replicas.land(0, "memory", _row("one", 3))
    replicas.land(1, "memory_embeddings", _row("old-on-one", 3))
    deleted: list[int] = []
    readings: list[tuple[int, int, float | None]] = []

    async def oldest(limit: int, lane: int, lanes: int) -> list[unconfirmed.Stored]:
        assert (limit, lane, lanes) == (visibility.SETTLE_ROWS, 1, 2)
        return markers

    async def delete(gone: list[unconfirmed.Stored]) -> None:
        deleted.extend(s.id for s in gone)

    monkeypatch.setattr(unconfirmed, "oldest", oldest)
    monkeypatch.setattr(unconfirmed, "delete", delete)
    monkeypatch.setattr(pg, "insert_bound_s", lambda: 80.0)
    monkeypatch.setattr(pg_pipeline, "set_unconfirmed", lambda *reading: readings.append(reading))
    assert await visibility.sweep(LISTING, 1, 2) == 4
    # Shown on every replica at its version or newer; or, past the insert bound, every
    # replica answering the same, an older version (a redacted or never written row) or
    # none (an erased one). Replicas that disagree keep it, and so does a young one.
    assert deleted == [1, 3, 4, 7]
    assert readings == [(1, 8, 1.0)] and replicas.statements == 1


async def test_a_direct_writes_marker_is_swept_once_the_confirm_sees_its_rows(
    monkeypatch: pytest.MonkeyPatch, replicas: _Replicas
) -> None:
    chunk = {**IDENTITY, "chunk_index": 2, "content_sha256": "h"}
    (marker,) = unconfirmed.direct_markers("loom.memory_chunks", [chunk], LISTING)
    deleted: list[int] = []

    async def oldest(*a: Any) -> list[unconfirmed.Stored]:
        return [unconfirmed.Stored(9, marker, 1.0)]

    async def delete(gone: list[unconfirmed.Stored]) -> None:
        deleted.extend(s.id for s in gone)

    monkeypatch.setattr(unconfirmed, "oldest", oldest)
    monkeypatch.setattr(unconfirmed, "delete", delete)
    replicas.land(0, "memory_chunks", chunk)
    await visibility.sweep(LISTING)
    assert deleted == []
    replicas.land(1, "memory_chunks", chunk)
    await visibility.sweep(LISTING)
    assert deleted == [9]


async def test_a_lane_pass_sweeps_its_share_and_a_failed_sweep_is_logged(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    swept: list[tuple[unconfirmed.Listing, int, int]] = []

    async def sweep(listing: unconfirmed.Listing, lane: int, lanes: int) -> int:
        swept.append((listing, lane, lanes))
        if len(swept) == 2:
            raise ConnectionError("a replica did not answer")
        return 0

    async def none_refused() -> list[str]:
        return []

    async def no_claims(*a: Any, **kw: Any) -> list[Any]:
        return []

    monkeypatch.setattr(visibility, "sweep", sweep)
    monkeypatch.setattr("server.core.org_registry.work_refused", none_refused)
    monkeypatch.setattr(pg_memory, "claim_due", no_claims)
    monkeypatch.setattr(settings, "pg_publish_lanes", 3)
    await pg_delivery.lane_pass(lane=1)
    assert swept == []  # one server: nothing to sweep
    monkeypatch.setattr(unconfirmed, "_listing", LISTING)
    await pg_delivery.lane_pass(lane=1)
    await pg_delivery.lane_pass(lane=2)
    assert swept == [(LISTING, 1, 3), (LISTING, 2, 3)] and "not swept" in caplog.text


# The barrier, and a search's wait


@pytest.fixture
def barrier(monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    """`pg_memory.barrier` answering `seen["barrier"]`, and the markers Postgres holds
    (`seen["markers"]`), which the wait reads (`unconfirmed.captured`) and deletes."""
    seen: dict[str, Any] = {
        "barrier": pg_memory.Barrier({}, False),
        "asked": [],
        "markers": [],
        "captured": [],
    }

    async def read(org: str, namespaces: Any, owed: int, window_s: float, **kw: Any) -> Any:
        seen["asked"].append(kw["marked"])
        return seen["barrier"]

    async def captured(
        org: str, namespaces: Any, marked: int, behind: Any, limit: int
    ) -> list[unconfirmed.Stored]:
        seen["captured"].append((marked, dict(behind)))
        return list(seen["markers"])

    async def delete(gone: list[unconfirmed.Stored]) -> None:
        seen["markers"] = [s for s in seen["markers"] if s not in gone]

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg_memory, "barrier", read)
    monkeypatch.setattr(unconfirmed, "captured", captured)
    monkeypatch.setattr(unconfirmed, "delete", delete)
    monkeypatch.setattr(settings, "pg_projection_wait_ms", 30)
    return seen


async def test_a_search_on_self_managed_replicas_confirms_the_markers_it_captured(
    replicas: _Replicas, barrier: dict[str, Any]
) -> None:
    row = _row("k", 3)
    barrier["barrier"] = pg_memory.Barrier({}, False, marked=5)
    barrier["markers"] = [_stored(5, "memory", "k", 3, 1.0)]
    replicas.land(0, "memory", row)
    with pytest.raises(pg_admission.ProjectionBehindError, match="not on every replica yet"):
        await pg_validation.admit("o", ["n"], stamps=False)
    assert len(barrier["markers"]) == 1
    replicas.land(1, "memory", row)
    assert await pg_validation.admit("o", ["n"], stamps=False) is True
    # The wait asked the replicas itself and deleted the marker: no lane's sweep needed.
    assert barrier["markers"] == [] and barrier["captured"][-1] == (5, {})
    assert barrier["asked"] == [True, True]


async def test_a_search_confirms_the_markers_its_own_wait_for_what_is_owed_left(
    replicas: _Replicas, barrier: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    """The barrier saw a delivery owed and no marker; the wait's help publishes it and
    leaves its markers, which the search then confirms through the generation it saw."""
    row = _row("k", 3)
    barrier["barrier"] = pg_memory.Barrier({"n": 9}, False)

    async def helped(org: str, namespace: str, through: int, **kw: Any) -> None:
        barrier["markers"] = [_stored(6, "memory", "k", 3, 1.0)]

    monkeypatch.setattr(pg_validation, "wait_searchable", helped)
    replicas.land(0, "memory", row)
    with pytest.raises(pg_admission.ProjectionBehindError):
        await pg_validation.admit("o", ["n"], stamps=False)
    replicas.land(1, "memory", row)
    assert await pg_validation.admit("o", ["n"], stamps=False) is True
    assert barrier["markers"] == [] and barrier["captured"][-1] == (0, {"n": 9})


async def _confirms_ended() -> None:
    """Wait for the confirms the searches left running, if any."""
    running = list(pg_admission._confirms._running.values())
    if running:
        await asyncio.wait(running)


async def test_an_unanswered_confirm_waits_to_the_deadline_then_answers_behind(
    replicas: _Replicas, barrier: dict[str, Any], caplog: pytest.LogCaptureFixture
) -> None:
    """A listed replica that does not answer keeps the markers: the 503 names the confirm
    that got no answer rather than lag, and the wait warns once with its error however
    often it asked."""
    barrier["barrier"] = pg_memory.Barrier({}, False, marked=5)
    barrier["markers"] = [_stored(5, "memory", "k", 3, 1.0)]
    replicas.fails = ConnectionError("a replica did not answer")
    with pytest.raises(pg_admission.ProjectionBehindError, match="did not answer in time"):
        await pg_validation.admit("o", ["n"], stamps=False)
    await _confirms_ended()
    assert replicas.statements > 1 and len(barrier["markers"]) == 1
    assert caplog.text.count("LOOM_CH_CLUSTER lists failed") == 1
    assert "ConnectionError" in caplog.text


@pytest.mark.parametrize(("budget", "delay"), [(0.0, 0.0), (0.02, 0.05)], ids=["spent", "slow"])
async def test_a_confirm_the_deadline_cuts_is_lag_and_runs_on(
    replicas: _Replicas,
    barrier: dict[str, Any],
    caplog: pytest.LogCaptureFixture,
    budget: float,
    delay: float,
) -> None:
    """A search whose wait for what is owed spent its budget, or whose confirm is slower
    than what is left, answers lag with every replica up, and warns of none; the confirm
    runs on and deletes what every replica shows."""
    barrier["markers"] = [_stored(5, "memory", "k", 3, 1.0)]
    for r in (0, 1):
        replicas.land(r, "memory", _row("k", 3))
    replicas.delay = delay
    deadline = time.monotonic() + budget
    with pytest.raises(pg_admission.ProjectionBehindError, match="not on every replica yet"):
        await pg_admission.wait_confirmed("o", ["n"], 5, {}, LISTING, deadline=deadline)
    await _confirms_ended()
    assert barrier["markers"] == [] and replicas.statements == 1
    assert not [r for r in caplog.records if r.name == pg_admission.log.name]


async def test_a_confirm_that_fails_past_the_deadline_keeps_the_markers_and_warns_nothing(
    replicas: _Replicas, barrier: dict[str, Any], caplog: pytest.LogCaptureFixture
) -> None:
    """A replica that hangs rather than refuses: the search answers lag at its deadline,
    and the confirm it left fails with no search to tell; a lane's sweep warns of it."""
    barrier["markers"] = [_stored(5, "memory", "k", 3, 1.0)]
    replicas.delay, replicas.fails = 0.05, ConnectionError("a replica did not answer")
    deadline = time.monotonic() + 0.02
    with pytest.raises(pg_admission.ProjectionBehindError, match="not on every replica yet"):
        await pg_admission.wait_confirmed("o", ["n"], 5, {}, LISTING, deadline=deadline)
    await _confirms_ended()
    assert len(barrier["markers"]) == 1 and replicas.statements == 1
    assert not [r for r in caplog.records if r.name == pg_admission.log.name]


async def test_searches_of_one_scope_share_one_confirm(
    replicas: _Replicas, barrier: dict[str, Any]
) -> None:
    """Concurrent searches of one namespace read the same oldest markers: one confirm
    answers them all, and each reads its markers again after it."""
    barrier["markers"] = [_stored(5, "memory", "k", 3, 1.0)]
    for r in (0, 1):
        replicas.land(r, "memory", _row("k", 3))
    deadline = time.monotonic() + 5

    async def search() -> None:
        await pg_admission.wait_confirmed("o", ["n"], 5, {}, LISTING, deadline=deadline)

    await asyncio.gather(*(search() for _ in range(5)))
    assert replicas.statements == 1 and barrier["markers"] == []
    assert len(barrier["captured"]) == 10  # each read its markers, then found none left


async def test_a_marker_makes_a_read_sequential_on_shared_merge_tree_and_one_server_has_none(
    replicas: _Replicas, barrier: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    barrier["barrier"] = pg_memory.Barrier({}, False, marked=5)
    monkeypatch.setattr(unconfirmed, "_listing", unconfirmed.Listing("c", True, {}))
    assert await pg_validation.admit("o", ["n"], stamps=False) is True
    assert barrier["captured"] == [] and replicas.statements == 0
    monkeypatch.setattr(unconfirmed, "_listing", None)
    barrier["barrier"] = pg_memory.Barrier({}, False)
    assert await pg_validation.admit("o", ["n"], stamps=False) is False
    assert barrier["asked"] == [True, False]


# The listing, read at boot


class _Tables:
    """system.tables, system.clusters, system.replicas and system.databases of one
    deployment: `hosts` as (shard, host), `replicas` as Keeper counts loom.memory's."""

    def __init__(
        self,
        engine: str,
        hosts: list[tuple[int, str]],
        *,
        replicas: int = 0,
        database: str = "Atomic",
        memory: bool = True,
    ) -> None:
        self.engine, self.hosts, self.replicas = engine, hosts, replicas
        self.database, self.memory = database, memory

    async def query_all(self, sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        if "system.tables" in sql:
            tables = [{"name": "memory_chunks", "engine": self.engine, "partition_key": "f(t)"}]
            if self.memory:
                tables.append({"name": "memory", "engine": self.engine, "partition_key": ""})
            return tables
        if "system.clusters" in sql:
            assert params == {"c": settings.ch_cluster}
            return [{"shard_num": s, "host_name": h, "port": 9000} for s, h in self.hosts]
        if "system.replicas" in sql:
            return [{"total_replicas": self.replicas}] if self.replicas else []
        assert "system.databases" in sql
        return [{"name": "loom", "engine": self.database}]


async def test_the_listing_names_the_cluster_a_confirm_asks(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(settings, "ch_cluster", "c")
    two = [(1, "a"), (1, "b")]
    assert await unconfirmed.read_listing(_Tables("ReplacingMergeTree(version)", [])) is None
    found = await unconfirmed.read_listing(_Tables("ReplicatedReplacingMergeTree", two, replicas=2))
    assert isinstance(found, unconfirmed.Listing)
    assert (found.cluster, found.shared) == ("c", False)
    assert found.partitions["memory"] is None and found.partitions["memory_chunks"] is not None
    shared = await unconfirmed.read_listing(_Tables("SharedReplacingMergeTree", two[:1]))
    assert isinstance(shared, unconfirmed.Listing) and shared.shared


async def test_a_listing_read_before_loom_memory_exists_is_read_again(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A worker process whose first read comes before the migrations does not keep 'one
    server' for its lifetime."""
    monkeypatch.setattr(settings, "ch_cluster", "c")
    monkeypatch.setattr(unconfirmed, "_listing", unconfirmed._UNREAD)
    replicated = _Tables("ReplicatedReplacingMergeTree", [(1, "a"), (1, "b")], replicas=2)
    replicated.memory = False
    assert await unconfirmed.listing(replicated) is None
    replicated.memory = True
    found = await unconfirmed.listing(replicated)
    assert isinstance(found, unconfirmed.Listing) and await unconfirmed.listing() is found


@pytest.mark.parametrize(
    ("cluster", "hosts", "why"),
    [
        ("", [(1, "a"), (1, "b")], "unset"),
        ("c", [], "lists no replica"),
        ("c", [(1, "a"), (2, "b")], "holds 2 shards"),
        ("default", [(1, "localhost")], "lists 1 of the 2 replicas"),
    ],
    ids=["unset", "empty", "shards", "fewer"],
)
async def test_boot_refuses_the_postgres_authority_on_replicas_no_cluster_lists(
    monkeypatch: pytest.MonkeyPatch, cluster: str, hosts: list[tuple[int, str]], why: str
) -> None:
    from server import boot
    from server.core import cell, pg_profile

    async def nothing(*a: Any) -> Any:
        return None

    async def no_files() -> list[str]:
        return []

    async def deployment() -> str:
        return "dep-1"

    monkeypatch.setattr(settings, "ch_cluster", cluster)
    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg_profile, "start", no_files)
    monkeypatch.setattr(pg_profile, "require_authority", nothing)
    monkeypatch.setattr(pg_profile, "deployment_id", deployment)
    monkeypatch.setattr(boot, "SKIPPED_PG_MIGRATIONS", ())
    monkeypatch.setattr(cell, "_deployment_id", cell.deployment_id())
    monkeypatch.setattr(cell, "_code_orgs", None)
    tables = _Tables("ReplicatedReplacingMergeTree", hosts, replicas=2, database="Replicated")
    with pytest.raises(unconfirmed.ListingMissing, match=why) as refused:
        await boot.require_storage_authority(tables)
    # A Replicated database lists its replicas as the cluster named after it.
    assert "LOOM_CH_CLUSTER" in str(refused.value) and "as cluster loom" in str(refused.value)


# Erasure


def test_the_erasure_census_names_the_marker_table_under_the_memory_step() -> None:
    from server.erasure.store import steps_pg

    assert steps_pg.PG_CENSUS["pg:loom.memory_unconfirmed"] == "pg_memory.delete"
    assert "pg:loom.memory_unconfirmed" in steps_pg.pg_census("user_id")
