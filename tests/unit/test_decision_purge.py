"""`purge_decisions`: its fence, the order of its deletes, every incarnation's id, the
history's mutation held back while entity rows remain, and edges written `deleted` only
for keys whose rows read clean, in ClickHouse and, under Postgres, in the authority, and
with no content send of the namespace still in flight."""

from __future__ import annotations

import contextlib
import time
from collections.abc import AsyncIterator
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any

import pytest

from server.core import ch_params, lease_writes, rmt_carry
from server.memory.app import decision_purge as app
from server.memory.domain.lineage import EXTRACTOR_AGENT
from server.memory.store import decision_purge as store
from server.memory.store import pg_memory
from tests.unit.ch_fake import RecordingCH

ORG = "acme"


def _key(ns: str, k: str) -> tuple[str, str, str, str, str]:
    return (ns, EXTRACTOR_AGENT, "-", "-", k)


class _Edge(SimpleNamespace):
    pass


class _World:
    def __init__(self) -> None:
        self.log: list[str] = []
        self.heads: dict[tuple, Any] = {}
        self.incarnations: dict[str, set[str]] = {}
        self.entity_rows: set[str] = set()  # ids with entity rows
        self.versions_left: set[str] = set()  # keys whose history is still readable
        self.running: dict[str, int] = {}
        self.edges: dict[tuple, list[Any]] = {}
        self.edge_writes: list[tuple[list[Any], dict[str, Any]]] = []
        self.fences: list[dict[str, Any]] = []
        self.fence_fails: set[str] = set()
        self.pg_pairs: list[list[tuple[str, str]]] = []
        self.review_ids: list[list[str]] = []
        self.inside = False
        self.instant = False  # a mutation sent finishes before the residue reads
        # The fence block's time, and the content sends each call's wait leaves.
        self.block_s = 57.0
        self.sends_left: list[list[Any]] = []
        self.waits: list[float] = []


@pytest.fixture
def world(monkeypatch: pytest.MonkeyPatch) -> _World:
    w = _World()

    def note(name: str) -> None:
        w.log.append(f"{name}{'@fence' if w.inside else ''}")

    async def heads(keys: list, **kw: Any) -> dict:
        note("heads")
        assert kw == {"sequential": True, "include_tombstoned": True}
        return {k: w.heads[k] for k in keys if k in w.heads}

    async def incarnations(org: str, ns: str, keys: list[str]) -> dict:
        note("incarnations")
        return {k: set(w.incarnations.get(k, set())) for k in keys if k in w.incarnations}

    async def record_ids(org: str, ns: str, keys: list[str]) -> dict:
        note("record_ids")
        return {}

    async def shared_keys(org: str, ns: str, keys: list[str]) -> set[str]:
        note("shared_keys")
        return set()

    @contextlib.asynccontextmanager
    async def fenced_many(names: list[str], **kw: Any) -> AsyncIterator[Any]:
        w.fences.append({"names": names, **kw})
        if any(g in w.fence_fails for g in kw.get("gates", ())):
            raise lease_writes.FenceUnavailableError("busy", kind="busy")
        w.inside = True
        try:
            with rmt_carry.under_lease(time.monotonic() + w.block_s):
                yield lambda _v: None
        finally:
            w.inside = False

    async def in_scope(org: str, namespaces: Any, conn: Any = None) -> list[Any]:
        note("sends")
        assert namespaces == ["team"] or len(namespaces) == 1
        return ["row"] if w.sends_left else []

    async def wait_gone(org: str, seen: list[Any], *, until: float | None = None) -> list[Any]:
        assert until is not None
        w.waits.append(until - time.monotonic())
        return w.sends_left.pop(0) if w.sends_left else []

    async def delete_embeddings(org: str, ns: str, keys: list[str], **kw: Any) -> None:
        note(f"embeddings:{kw['vectors']}")

    async def delete_rows(org: str, ns: str, keys: list[str], ids: dict, records: list) -> int:
        note("rows")
        return 1

    async def delete_entity_rows(org: str, ns: str, ids: dict) -> list[str]:
        note("entity_mutations")
        all_ids = {i for v in ids.values() for i in v}
        if all_ids & w.entity_rows and "entity_edge_rows" not in w.running:
            return ["entity_edge_rows"]
        return []

    async def graph_owned_only(pair: Any, org: str, ns: str, keys: list[str]) -> list[int]:
        note("graph_owned_only")
        return [1]

    async def delete_graph(pair: Any, org: str, ns: str, owned: list[int]) -> int:
        note("graph_delete")
        return 1

    async def delete_links(org: str, ns: str, keys: list[str]) -> int:
        note("links")
        return 4

    async def delete_after_graph(org: str, ns: str, keys: list[str], ids: dict) -> int:
        note("after_graph")
        return 1

    async def delete_reviews(org: str, ns: str, memory_ids: list[str]) -> None:
        note("reviews")
        w.review_ids.append(list(memory_ids))

    async def holds_rows(table: str, org: str, ns: str, keys: list[str], ids: dict) -> bool:
        if table == "memory_versions":
            return bool(set(keys) & w.versions_left)
        all_ids = {i for v in ids.values() for i in v}
        return table == "entity_edge_rows" and bool(all_ids & w.entity_rows)

    async def unfinished(*, tables: Any = store.MUTATION_TABLES) -> dict[str, int]:
        return {t: n for t, n in w.running.items() if t in tables}

    async def delete_versions(org: str, ns: str, keys: list[str]) -> None:
        note("versions_mutation")
        if w.instant:
            w.versions_left -= set(keys)

    async def delete_heads(org: str, ns: str, keys: list[str]) -> None:
        note("heads_delete")

    async def residue(org: str, ns: str, keys: list[str], ids: dict) -> dict[str, int]:
        note("residue")
        owner = {i: k for k, v in ids.items() for i in v}
        left = {k: 1 for k in keys if k in w.versions_left}
        for i in w.entity_rows:
            if i in owner:
                left[owner[i]] = left.get(owner[i], 0) + 1
        return left

    async def edges_of_decisions(org: str, keys: list) -> dict:
        note("edges")
        return {k: w.edges.get(k, [_Edge(key=k, state="live")]) for k in keys}

    async def set_edge_state(edges: list, **kw: Any) -> int:
        note("set_edge_state")
        w.edge_writes.append((list(edges), kw))
        return len(edges)

    async def downgrade(org: str, ns: str, key: str) -> tuple[int, int]:
        note("downgrade")
        return 0, 0

    async def announce(changes: list, **_: Any) -> bool:
        note("announce")
        return True

    async def delete_pg(org: str, pairs: list, *, rows: list) -> int:
        note("pg")
        w.pg_pairs.append(list(pairs))
        gone = set(pairs)
        w.heads = {k: h for k, h in w.heads.items() if (k[1], h.memory_id) not in gone}
        return len(pairs)

    async def pg_heads(keys: list, **kw: Any) -> dict:
        note("pg_heads")
        assert kw == {"include_tombstoned": True}
        return {k: w.heads[k] for k in keys if k in w.heads}

    monkeypatch.setattr(app, "memory_rows_by_identity_keys", heads)
    for name, fn in {
        "incarnations": incarnations,
        "record_ids": record_ids,
        "shared_keys": shared_keys,
        "delete_embeddings": delete_embeddings,
        "delete_rows": delete_rows,
        "delete_entity_rows": delete_entity_rows,
        "graph_owned_only": graph_owned_only,
        "delete_graph": delete_graph,
        "delete_links": delete_links,
        "delete_after_graph": delete_after_graph,
        "holds_rows": holds_rows,
        "unfinished_mutations": unfinished,
        "delete_versions": delete_versions,
        "delete_heads": delete_heads,
        "residue": residue,
    }.items():
        monkeypatch.setattr(app.store, name, fn)
    monkeypatch.setattr(app.lease_writes, "fenced_many", fenced_many)
    monkeypatch.setattr(app.decision_sources, "edges_of_decisions", edges_of_decisions)
    monkeypatch.setattr(app.decision_sources, "set_edge_state", set_edge_state)
    monkeypatch.setattr(app, "downgrade_consolidated_dependents", downgrade)
    monkeypatch.setattr(app.webhooks, "announce", announce)
    monkeypatch.setattr(app, "memory_change", lambda r, v: {"memory_id": r.memory_id, "v": v})
    monkeypatch.setattr(app.pg_memory, "delete_pg_memory_keys", delete_pg)
    monkeypatch.setattr(app.pg_memory, "heads_by_keys", pg_heads)
    monkeypatch.setattr(app.pg, "enabled", lambda: True)
    monkeypatch.setattr(app.decision_reviews, "delete_by_memory_ids", delete_reviews)
    monkeypatch.setattr(app.content_deliveries, "in_scope", in_scope)
    monkeypatch.setattr(app.content_deliveries, "wait_gone", wait_gone)
    return w


def _head(memory_id: str) -> Any:
    return SimpleNamespace(
        memory_id=memory_id,
        tombstoned_at=None,
        version=7,
        org=ORG,
        namespace="team",
        agent=EXTRACTOR_AGENT,
        user_id="-",
        session_id="-",
        memory_key="decision:a",
    )


async def test_mutations_behind_reads_each_table(monkeypatch: pytest.MonkeyPatch) -> None:
    real = store.unfinished_mutations
    for running, behind in (
        ({"memory_versions": 2}, True),
        ({"memory_versions": 1, "entity_edge_rows": 1, "entity_triple_rows": 1}, False),
        ({}, False),
    ):

        async def unfinished(*, tables: Any = store.MUTATION_TABLES, r: Any = running) -> dict:
            return r

        monkeypatch.setattr(app.store, "unfinished_mutations", unfinished)
        assert await app.mutations_behind() is behind
    ch = RecordingCH().on("system.mutations", [{"table": "memory_versions", "n": 2}])
    assert await real(ch=ch) == {"memory_versions": 2}
    assert "GROUP BY table" in ch.calls[0].sql
    assert ch.calls[0].params["tables"] == list(store.MUTATION_TABLES)


async def test_only_the_extractors_decisions_are_purged(world: _World) -> None:
    with pytest.raises(ValueError):
        await app.purge_decisions(
            ORG, [("team", "someone", "-", "-", "k")], cause="retention", pass_id="p", vectors="now"
        )
    assert world.log == []


async def test_the_deletes_run_inside_the_fence_and_the_rest_outside(world: _World) -> None:
    world.heads = {(ORG, "team", EXTRACTOR_AGENT, "-", "-", "decision:a"): _head("m2")}
    world.incarnations = {"decision:a": {"m1"}}
    world.versions_left = {"decision:a", "decision:b"}
    world.instant = True
    keys = [_key("team", "decision:a"), _key("team", "decision:b"), _key("team", "decision:c")]
    confirmed = await app.purge_decisions(
        ORG,
        keys,
        cause="retention",
        pass_id="p1",
        vectors="window",
        due_by=datetime(2026, 12, 4, tzinfo=UTC),
    )
    assert confirmed == 3
    (fence,) = world.fences
    assert fence["wait_s"] > 0 and fence["gates"] and fence["names"]
    assert fence["names"] == sorted(fence["names"])
    assert world.log == [
        "heads",
        "incarnations",
        "record_ids",
        "shared_keys",
        "pg@fence",
        "sends@fence",
        "embeddings:window@fence",
        "rows@fence",
        "entity_mutations@fence",
        "graph_owned_only@fence",
        "graph_delete@fence",
        "graph_owned_only@fence",
        "graph_delete@fence",
        "links@fence",
        "after_graph@fence",
        "reviews@fence",
        "versions_mutation@fence",
        "heads_delete@fence",
        "downgrade",
        "downgrade",
        "downgrade",
        "announce",
        "residue",
        "pg_heads",
        "edges",
        "set_edge_state",
    ]
    # every incarnation's id reaches Postgres, and their review records go with them
    assert sorted(world.pg_pairs[0]) == [("team", "m1"), ("team", "m2")]
    assert world.review_ids == [["m1", "m2"]]
    (written, kw) = world.edge_writes[0]
    assert kw == {"state": "deleted", "cause": "retention", "pass_id": "p1"}
    assert len(written) == 3


async def test_a_busy_fence_leaves_its_group_for_the_next_call(world: _World) -> None:
    from server.memory.store import refusals

    gate = refusals.forget_fence(
        [
            {
                "org": ORG,
                "namespace": "one",
                "agent": EXTRACTOR_AGENT,
                "user_id": "-",
                "session_id": "-",
                "memory_key": "k",
            }
        ]
    ).gates[0]
    world.fence_fails = {gate}
    confirmed = await app.purge_decisions(
        ORG, [_key("one", "k"), _key("two", "k")], cause="retention", pass_id="p", vectors="now"
    )
    assert confirmed == 1
    assert world.log.count("residue") == 1 and world.log.count("pg@fence") == 1


async def test_a_key_committed_again_during_the_deletes_stays_unconfirmed(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Under Postgres a delivery's send holds no stripe, so a key committed again after the
    purge's Postgres delete can land between its ClickHouse deletes: its head keeps the key
    unconfirmed until a call removes it from both stores."""
    head = (ORG, "team", EXTRACTOR_AGENT, "-", "-", "decision:a")
    world.heads = {head: _head("m1")}
    commits = [_head("m2")]

    async def delete_embeddings(org: str, ns: str, keys: list[str], **kw: Any) -> None:
        if commits:
            world.heads[head] = commits.pop()

    monkeypatch.setattr(app.store, "delete_embeddings", delete_embeddings)
    keys = [_key("team", "decision:a")]
    assert await app.purge_decisions(ORG, keys, cause="retention", pass_id="p", vectors="now") == 0
    assert world.edge_writes == []
    assert await app.purge_decisions(ORG, keys, cause="retention", pass_id="p", vectors="now") == 1
    assert world.pg_pairs == [[("team", "m1")], [("team", "m2")]]
    assert len(world.edge_writes) == 1


async def test_a_content_send_left_at_the_budget_keeps_the_group_for_the_next_call(
    world: _World,
) -> None:
    """Under Postgres the namespace's content delivery rows are read after the Postgres
    deletes and waited for up to half the fence block's time left; the ClickHouse deletes
    run whatever the wait left, and a row still there answers 0 with no residue read and
    no edge written. The next call, the row gone, deletes again and confirms."""
    world.heads = {(ORG, "team", EXTRACTOR_AGENT, "-", "-", "decision:a"): _head("m1")}
    world.block_s = 40.0
    world.sends_left = [["row"]]
    keys = [_key("team", "decision:a")]
    assert await app.purge_decisions(ORG, keys, cause="retention", pass_id="p", vectors="now") == 0
    assert 19 < world.waits[0] <= 20
    first = world.log[: world.log.index("downgrade")]
    assert first.index("pg@fence") < first.index("sends@fence") < first.index("rows@fence")
    assert "announce" in world.log
    assert "residue" not in world.log and world.edge_writes == []
    world.log.clear()
    assert await app.purge_decisions(ORG, keys, cause="retention", pass_id="p", vectors="now") == 1
    assert "sends@fence" in world.log and "rows@fence" in world.log
    assert "residue" in world.log and len(world.edge_writes) == 1


async def test_a_content_send_that_answers_in_the_wait_is_purged_in_one_call(
    world: _World,
) -> None:
    world.heads = {(ORG, "team", EXTRACTOR_AGENT, "-", "-", "decision:a"): _head("m1")}
    world.sends_left = [[]]  # the row went while the purge waited
    keys = [_key("team", "decision:a")]
    assert await app.purge_decisions(ORG, keys, cause="retention", pass_id="p", vectors="now") == 1
    assert world.waits and len(world.edge_writes) == 1


async def test_the_wait_for_content_sends_runs_inside_a_fence() -> None:
    with pytest.raises(RuntimeError, match="inside its fence"):
        await app._content_sends_left(ORG, "team")


async def test_clickhouse_alone_reads_no_postgres_heads(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(app.pg, "enabled", lambda: False)
    world.heads = {(ORG, "team", EXTRACTOR_AGENT, "-", "-", "decision:a"): _head("m1")}
    keys = [_key("team", "decision:a")]
    assert await app.purge_decisions(ORG, keys, cause="retention", pass_id="p", vectors="now") == 1
    assert "pg@fence" not in world.log and "pg_heads" not in world.log
    assert "sends@fence" not in world.log


async def test_a_group_with_entity_rows_waits_one_more_call_for_its_history(
    world: _World,
) -> None:
    world.heads = {(ORG, "team", EXTRACTOR_AGENT, "-", "-", "decision:a"): _head("m2")}
    world.incarnations = {"decision:a": {"m1", "m2"}}
    world.entity_rows = {"m1"}
    world.versions_left = {"decision:a"}
    keys = [_key("team", "decision:a")]
    assert await app.purge_decisions(ORG, keys, cause="retention", pass_id="p", vectors="now") == 0
    assert "versions_mutation@fence" not in world.log
    assert "heads_delete@fence" in world.log and world.edge_writes == []
    # the entity mutation finished
    world.entity_rows = set()
    world.log.clear()
    assert await app.purge_decisions(ORG, keys, cause="retention", pass_id="p", vectors="now") == 0
    assert "versions_mutation@fence" in world.log
    # the history's mutation finished
    world.versions_left = set()
    world.log.clear()
    assert await app.purge_decisions(ORG, keys, cause="retention", pass_id="p", vectors="now") == 1
    assert "versions_mutation@fence" not in world.log


async def test_an_unfinished_history_mutation_is_not_queued_again(world: _World) -> None:
    world.versions_left = {"decision:a"}
    world.running = {"memory_versions": 1}
    keys = [_key("team", "decision:a")]
    assert await app.purge_decisions(ORG, keys, cause="retention", pass_id="p", vectors="now") == 0
    assert "versions_mutation@fence" not in world.log and "rows@fence" in world.log


async def test_six_hundred_keys_go_in_two_groups(world: _World) -> None:
    keys = [_key("team", f"decision:{i:04d}") for i in range(600)]
    world.versions_left = {k[4] for k in keys}
    await app.purge_decisions(ORG, keys, cause="retention", pass_id="p", vectors="now")
    assert len(world.fences) == 2
    assert world.log.count("versions_mutation@fence") == 2


async def test_an_erasure_deletes_every_edge_and_another_cause_the_live_ones(world: _World) -> None:
    k = _key("team", "decision:a")
    world.edges = {k: [_Edge(key=k, state="deleted"), _Edge(key=k, state="live")]}
    await app.purge_decisions(ORG, [k], cause="retention", pass_id="p", vectors="now")
    assert [e.state for e in world.edge_writes[-1][0]] == ["live"]
    await app.purge_decisions(ORG, [k], cause="erasure", pass_id="p", vectors="now")
    assert [e.state for e in world.edge_writes[-1][0]] == ["deleted", "live"]


async def test_a_group_too_wide_for_one_field_is_cut(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    keys = [_key("team", f"decision:{i:016x}") for i in range(500)]
    world.incarnations = {
        k[4]: {f"{i:08d}-0000-0000-0000-{j:012d}" for j in range(40)} for i, k in enumerate(keys)
    }
    parts: list[dict] = []
    checked: list[tuple[list[str], dict]] = []

    async def delete_rows(org: str, ns: str, part: list[str], ids: dict, records: list) -> int:
        parts.append(ids)
        return 1

    async def residue(org: str, ns: str, part: list[str], ids: dict) -> dict[str, int]:
        checked.append((list(part), ids))
        return {}

    monkeypatch.setattr(app.store, "delete_rows", delete_rows)
    monkeypatch.setattr(app.store, "residue", residue)
    confirmed = await app.purge_decisions(ORG, keys, cause="retention", pass_id="p", vectors="now")
    assert len(parts) > 1 and confirmed == 500
    # the residue check binds the same parts as the deletes, never the whole group
    assert [ids for _, ids in checked] == parts
    assert sorted(k for part, _ in checked for k in part) == sorted(k[4] for k in keys)
    for ids in parts:
        width = 2 + sum(ch_params.rendered_width(i) for v in ids.values() for i in v)
        assert width <= ch_params.FIELD_BYTES


async def test_the_embeddings_go_before_their_vectors_request(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[tuple[str, Any]] = []

    async def within(spec: Any, org: str, ns: str, **kw: Any) -> None:
        calls.append(("within", kw.get("due_by")))

    async def now(spec: Any, org: str, ns: str, **kw: Any) -> None:
        calls.append(("now", kw.get("due_by")))

    monkeypatch.setattr(store.index_state, "request_purge_within", within)
    monkeypatch.setattr(store.index_state, "request_purge", now)
    ch = RecordingCH()
    due = datetime(2026, 12, 4, tzinfo=UTC)
    await store.delete_embeddings(ORG, "team", ["k"], vectors="now", ch=ch)
    await store.delete_embeddings(ORG, "team", ["k"], vectors="window", due_by=due, ch=ch)
    assert calls == [("now", None), ("within", due)]
    assert all("memory_embeddings" in s.sql for s in ch.statements(kind="execute"))


async def test_graph_ownership_binds_the_unshared_keys() -> None:
    ch = RecordingCH().on("cityHash64", [{"h": 11}])
    owned = await store.graph_owned_only(store.GRAPH_PAIRS[0], ORG, "team", ["k1"], ch=ch)
    assert owned == [11]
    read = ch.calls[0]
    assert read.params == {"org": ORG, "ns": "team", "keys": ["k1"]}
    assert "countIf(memory_key NOT IN {keys:Array(String)}) = 0" in read.sql
    await store.delete_graph(store.GRAPH_PAIRS[0], ORG, "team", owned, ch=ch)
    assert "DELETE FROM loom.entity_edges" in ch.calls[1].sql


async def test_residue_counts_every_incarnation_for_its_key() -> None:
    ch = RecordingCH()
    ch.on("FROM loom.memory WHERE", [])
    ch.on("FROM loom.memory_versions", [])
    ch.on("FROM loom.entity_edge_rows", [{"id": "m1", "n": 2}])
    ch.on("FROM loom.entity_triple_rows", [])
    left = await store.residue(ORG, "team", ["K"], {"K": {"m1", "m2"}}, ch=ch)
    assert left == {"K": 2}
    for s in ch.calls[2:]:
        assert sorted(s.params["ids"]) == ["m1", "m2"]


async def test_the_postgres_delete_is_one_transaction_in_the_commits_order(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.memory.domain import pg_followers
    from server.memory.store import refusals

    sent: list[str] = []

    class Conn:
        async def execute(self, sql: str, *args: Any) -> None:
            sent.append(sql)

        async def fetchval(self, sql: str, *args: Any) -> int:
            sent.append(sql)
            return 0

        async def fetchrow(self, sql: str, *args: Any) -> dict:
            sent.append(sql)
            return {"n": 1, "left_s": [2.5], "live": 1}

        @contextlib.asynccontextmanager
        async def transaction(self) -> AsyncIterator[None]:
            sent.append("BEGIN")
            yield
            sent.append("COMMIT")

    @contextlib.asynccontextmanager
    async def dedicated(**kw: Any) -> AsyncIterator[Conn]:
        assert kw == {"session_class": "long"}
        yield Conn()

    async def lock(conn: Any, rows: Any, **_: Any) -> None:
        sent.append("lock_postgres")

    async def scrub(conn: Any, org: str, pairs: Any) -> list[float]:
        sent.append(f"scrub_memories {[(ns, str(m)) for ns, m in pairs]}")
        return [1.0]

    async def apply(conn: Any, org: str, kind: Any, delta: int, **_: Any) -> None:
        sent.append(f"usage_counts.apply {delta}")

    waited: list[list[float]] = []

    async def wait_out(leases: Any) -> None:
        sent.append("wait_out")
        waited.append(list(leases))

    monkeypatch.setattr(pg_memory.pg, "dedicated", dedicated)
    monkeypatch.setattr(pg_memory.pg, "wait_out", wait_out)
    monkeypatch.setattr(refusals, "lock_postgres", lock)
    monkeypatch.setattr(pg_memory.jobs, "scrub_memories", scrub)
    monkeypatch.setattr(pg_memory.usage_counts, "apply", apply)
    one = "00000000-0000-0000-0000-000000000001"
    pairs = [("team", one), ("team", one)]
    n = await pg_memory.delete_pg_memory_keys(ORG, pairs, rows=[{"org": ORG, "namespace": "team"}])
    assert n == 2
    order = [
        "BEGIN",
        "lock_postgres",
        "FROM loom.memory_current c WHERE",
        "loom.scope_generations",
        "FOR UPDATE OF d",
        pg_followers.delete_followers_sql(pg_memory._pairs_where("r.")),
        "DELETE FROM loom.memory_usage_counters",
        "DELETE FROM loom.memory_revisions",
        "DELETE FROM loom.memory_current",
        pg_followers.DELETE_CONTENT_KEYS_SQL,
        f"scrub_memories {[('team', one)]}",
        "usage_counts.apply -1",
        "COMMIT",
        "wait_out",
    ]
    at = [next(i for i, sql in enumerate(sent) if needle in sql) for needle in order]
    assert at == sorted(at)
    # one statement scrubs every pair's jobs
    assert sum(sql.startswith("scrub_memories") for sql in sent) == 1
    assert waited == [[2.5, 1.0]]


async def test_no_pairs_send_nothing(monkeypatch: pytest.MonkeyPatch) -> None:
    def dedicated(**_: Any) -> Any:
        raise AssertionError("no transaction for no pairs")

    monkeypatch.setattr(pg_memory.pg, "dedicated", dedicated)
    assert await pg_memory.delete_pg_memory_keys(ORG, [], rows=[]) == 0
