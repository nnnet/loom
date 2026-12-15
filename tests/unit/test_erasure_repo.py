"""Unit tests for the erasure store: the mutation runner, the steps and the census."""

from __future__ import annotations

from typing import Any

import pytest

from server.erasure.store import census as erasure_census
from server.erasure.store import ledger as erasure_ledger
from server.erasure.store import mutations as erasure_mutations
from server.erasure.store import steps_graph as graph_steps
from server.erasure.store import steps_ledgers
from server.erasure.store import steps_memory as memory_steps
from server.erasure.store.predicates import STEWARD_OR_ACTOR, label_actors
from tests.unit.clickhouse_local import CLICKHOUSE, KeptCH, ddl


class StubCH:
    def __init__(self) -> None:
        self.query_one_calls: list[tuple[str, dict[str, Any]]] = []
        self.query_one_returns: list[dict[str, Any] | None] = []
        self.execute_calls: list[tuple[str, dict[str, Any]]] = []
        self.insert_calls: list[tuple[str, list[dict[str, Any]], dict[str, Any]]] = []
        # (needle, rows): the rows a read whose SQL holds the needle gets
        self.reads: list[tuple[str, list[dict[str, Any]]]] = []
        self.read_calls: list[tuple[str, dict[str, Any]]] = []

    async def query_one(self, sql, params=None):
        self.query_one_calls.append((sql, params or {}))
        return self.query_one_returns.pop(0) if self.query_one_returns else None

    async def execute(self, sql, params=None):
        self.execute_calls.append((sql, params or {}))

    async def query_all(self, sql, params=None):
        if "system.mutations" not in sql:
            self.read_calls.append((sql, params or {}))
            return next((rows for needle, rows in self.reads if needle in sql), [])
        # system.mutations poll: the mutation is done.
        return [
            {
                "mutation_id": "mutation_1.txt",
                "is_done": 1,
                "parts_to_do": 0,
                "latest_fail_reason": "",
            }
        ]

    async def insert(self, table, rows, settings=None):
        self.insert_calls.append((table, rows, settings or {}))


@pytest.mark.asyncio
async def test_count_then_mutate_zero_count_short_circuits() -> None:
    """Idempotent re-run: when there's nothing to tombstone, the
    ALTER UPDATE doesn't fire."""
    ch = StubCH()
    ch.query_one_returns.append({"n": 0})
    n = await erasure_mutations.count_then_mutate(
        "loom.memory",
        count_where="org = {org:String}",
        mutation="UPDATE tombstoned_at = {now:DateTime}",
        mutation_where="org = {org:String}",
        params={"org": "clickhouse"},
        ch=ch,
    )
    assert n == 0
    assert ch.execute_calls == []


@pytest.mark.asyncio
async def test_count_then_mutate_runs_alter_when_rows_present() -> None:
    """Happy path: count returns N>0, the mutation runs once with
    mutations_sync=2."""
    ch = StubCH()
    ch.query_one_returns.append({"n": 5})
    n = await erasure_mutations.count_then_mutate(
        "loom.memory",
        count_where="org = {org:String}",
        mutation="UPDATE tombstoned_at = {now:DateTime}",
        mutation_where="org = {org:String}",
        params={"org": "clickhouse"},
        ch=ch,
    )
    assert n == 5
    sql, params = ch.execute_calls[0]
    assert "ALTER TABLE loom.memory" in sql
    assert "mutations_sync = 0" in sql
    assert "now" in params  # auto-populated


@pytest.mark.asyncio
async def test_tombstone_memory_by_user_filters_by_uid() -> None:
    ch = StubCH()
    ch.query_one_returns.append({"n": 3})
    await memory_steps.tombstone_memory_by_user("clickhouse", "alice", ch=ch)
    sel_sql, sel_params = ch.query_one_calls[0]
    assert "FROM loom.memory FINAL" in sel_sql
    assert "user_id = {uid:String}" in sel_sql
    assert sel_params["uid"] == "alice"


@pytest.mark.asyncio
async def test_scrub_events_by_user_no_final_clause() -> None:
    """agent_events is MergeTree (append-only) — must NOT use FINAL on
    the count, that would be a syntax error."""
    ch = StubCH()
    # Each stream's count; the spend rollup holds no row of the user.
    ch.query_one_returns.extend([{"n": 7}, {"n": 3}])
    assert await memory_steps.scrub_events_by_user("clickhouse", "alice", ch=ch) == 10
    *mutations, (wait, _) = ch.execute_calls
    assert wait == "SYSTEM WAIT VIEW loom.agent_spend_hourly_refresh"
    for table, (sel_sql, _), (mut_sql, _) in zip(
        ("loom.agent_events", "loom.agent_events_private"),
        ch.query_one_calls[:2],
        mutations,
        strict=True,
    ):
        assert f"FROM {table}" in sel_sql and "FINAL" not in sel_sql
        assert " ".join(mut_sql.split()).startswith(
            f"ALTER TABLE {table} UPDATE user_id = '<erased>'"
        )


@pytest.mark.asyncio
@pytest.mark.parametrize("by", ["namespace", "user"])
async def test_supersede_chunks_no_final(by: str) -> None:
    """chunks is a plain MergeTree — FINAL would be wrong. Every chunk of the scope
    counts, a retired one too, and goes in a lightweight delete."""
    ch = StubCH()
    ch.query_one_returns.append({"n": 2})
    if by == "namespace":
        await memory_steps.delete_chunks_by_namespace("clickhouse", "ns", ch=ch)
    else:
        await memory_steps.delete_chunks_by_user("clickhouse", "alice", ch=ch)
    sel_sql, _ = ch.query_one_calls[0]
    assert "FROM loom.chunks" in sel_sql
    assert "FROM loom.chunks FINAL" not in sel_sql
    assert "doc_superseded_at" not in sel_sql and "chunk_supersessions" not in sel_sql
    ((mut_sql, _),) = ch.execute_calls
    assert mut_sql.lstrip().startswith("DELETE FROM loom.chunks")


@pytest.mark.asyncio
async def test_entity_canonical_map_by_namespace_deletes() -> None:
    ch = StubCH()
    ch.query_one_returns.append({"n": 2})

    await memory_steps.delete_entity_canonical_map_by_namespace(
        "clickhouse",
        "ns",
        ch=ch,
    )

    sel_sql, sel_params = ch.query_one_calls[0]
    assert "FROM loom.entity_canonical_map" in sel_sql and "FINAL" not in sel_sql
    assert "namespace = {ns:String}" in sel_sql
    assert sel_params["ns"] == "ns"
    mut_sql, _ = ch.execute_calls[0]
    assert " ".join(mut_sql.split()).startswith("ALTER TABLE loom.entity_canonical_map DELETE")


@pytest.mark.asyncio
async def test_delete_derived_facts_by_namespace_hard_delete_no_final() -> None:
    """derived_facts is a plain MergeTree with no
    soft-delete column: erasure must be an ALTER DELETE (not a tombstone) and
    must NOT use FINAL on the count (syntax-wasteful on non-Replacing)."""
    ch = StubCH()
    ch.query_one_returns.append({"n": 4})
    await memory_steps.delete_derived_facts_by_namespace("clickhouse", "ns", ch=ch)
    sel_sql, sel_params = ch.query_one_calls[0]
    assert "FROM loom.derived_facts" in sel_sql
    assert "FROM loom.derived_facts FINAL" not in sel_sql
    assert "namespace = {ns:String}" in sel_sql
    assert sel_params["ns"] == "ns"
    mut_sql, _ = ch.execute_calls[0]
    assert "ALTER TABLE loom.derived_facts" in mut_sql
    # hard delete, NOT a tombstone update
    assert "DELETE" in mut_sql
    assert "tombstoned_at" not in mut_sql


@pytest.mark.asyncio
async def test_delete_derived_facts_by_user_filters_by_uid() -> None:
    ch = StubCH()
    ch.query_one_returns.append({"n": 2})
    await memory_steps.delete_derived_facts_by_user("clickhouse", "alice", ch=ch)
    sel_sql, sel_params = ch.query_one_calls[0]
    assert "FROM loom.derived_facts" in sel_sql
    assert "FINAL" not in sel_sql
    assert "user_id = {uid:String}" in sel_sql
    assert sel_params["uid"] == "alice"
    mut_sql, _ = ch.execute_calls[0]
    assert "ALTER TABLE loom.derived_facts" in mut_sql
    assert "DELETE" in mut_sql


@pytest.mark.asyncio
async def test_delete_derived_facts_zero_count_short_circuits() -> None:
    """Idempotent re-run: nothing to delete → no ALTER fires."""
    ch = StubCH()
    ch.query_one_returns.append({"n": 0})
    n = await memory_steps.delete_derived_facts_by_namespace("clickhouse", "ns", ch=ch)
    assert n == 0
    assert ch.execute_calls == []


@pytest.mark.asyncio
async def test_working_memory_by_user_deletes() -> None:
    ch = StubCH()
    ch.query_one_returns.append({"n": 1})

    await memory_steps.delete_working_memory_by_user("clickhouse", "alice", ch=ch)

    sel_sql, sel_params = ch.query_one_calls[0]
    assert "FROM loom.working_memory" in sel_sql and "FINAL" not in sel_sql
    assert "user_id = {uid:String}" in sel_sql
    assert sel_params["uid"] == "alice"
    mut_sql, _ = ch.execute_calls[0]
    assert " ".join(mut_sql.split()).startswith("ALTER TABLE loom.working_memory DELETE WHERE")


@pytest.mark.asyncio
async def test_working_memory_by_namespace_deletes() -> None:
    ch = StubCH()
    ch.query_one_returns.append({"n": 1})

    await memory_steps.delete_working_memory_by_namespace(
        "clickhouse",
        "ns",
        ch=ch,
    )

    sel_sql, sel_params = ch.query_one_calls[0]
    assert "FROM loom.working_memory" in sel_sql and "FINAL" not in sel_sql
    assert "namespace = {ns:String}" in sel_sql
    assert sel_params["ns"] == "ns"
    mut_sql, _ = ch.execute_calls[0]
    assert " ".join(mut_sql.split()).startswith("ALTER TABLE loom.working_memory DELETE WHERE")


@pytest.mark.asyncio
async def test_insert_request_checkpoint_writes_to_erasure_requests() -> None:
    ch = StubCH()
    await erasure_ledger.insert_request_checkpoint(
        {"id": "x", "status": "completed"},
        ch=ch,
    )
    table, rows, _ = ch.insert_calls[0]
    assert table == "loom.erasure_requests"
    assert rows[0]["id"] == "x"


# ----------------------------------------------------------------------
# Erasure cascade — shared rows promoted from an erased user
# ----------------------------------------------------------------------


@pytest.mark.asyncio
async def test_delete_shared_by_user_uses_arrayexists_on_promoted_from() -> None:
    """Shared rows store source provenance in promoted_from as
    `org/namespace/agent/user_id/session_id/memory_key` strings. The
    user-erasure cascade must find any shared row whose array contains
    a tuple naming the erased user — checked via arrayExists +
    splitByChar('/', x)[4]."""
    ch = StubCH()
    ch.query_one_returns.append({"n": 2})
    n = await memory_steps.delete_shared_by_user("clickhouse", "alice", ch=ch)
    assert n == 2
    sel_sql, sel_params = ch.query_one_calls[0]
    assert "FROM loom.shared" in sel_sql and "FINAL" not in sel_sql
    assert "arrayExists" in sel_sql
    assert "splitByChar('/', x)[4]" in sel_sql
    assert sel_params["uid"] == "alice"
    assert sel_params["org"] == "clickhouse"
    # the mutation fires: the table's partitions follow the namespace
    mut_sql, _ = ch.execute_calls[0]
    assert " ".join(mut_sql.split()).startswith("ALTER TABLE loom.shared DELETE WHERE")


@pytest.mark.asyncio
async def test_delete_shared_by_user_zero_count_short_circuits() -> None:
    """No matching shared rows → no ALTER fires."""
    ch = StubCH()
    ch.query_one_returns.append({"n": 0})
    n = await memory_steps.delete_shared_by_user("clickhouse", "bob", ch=ch)
    assert n == 0
    assert ch.execute_calls == []


@pytest.mark.asyncio
async def test_delete_shared_embeddings_by_user_names_each_namespace_with_its_key() -> None:
    """Shared embeddings don't carry user_id directly (sentinel
    agent='_shared'); the cascade reads the (namespace, key) pairs of the shared rows
    promoted from the user, then deletes the shared embeddings of those pairs
    (the rows on clickhouse-local: test_erasure_shared_embeddings_sql.py)."""
    ch = StubCH()
    ch.reads.append(("FROM loom.shared FINAL", [{"namespace": "team-a", "memory_key": "k1"}]))
    ch.query_one_returns.append({"n": 2})
    await memory_steps.delete_shared_embeddings_by_user(
        "clickhouse",
        "alice",
        ch=ch,
    )
    # the summaries of the user's memories first, then the shared rows promoted from either
    assert "has(tags, 'consolidated')" in ch.read_calls[0][0]
    ((read_sql, read_params),) = [c for c in ch.read_calls if "FROM loom.shared FINAL" in c[0]]
    assert "SELECT DISTINCT namespace, memory_key FROM loom.shared FINAL" in read_sql
    assert "splitByChar('/', x)[4]" in read_sql and read_params["uid"] == "alice"
    sel_sql, _ = ch.query_one_calls[0]
    assert "FROM loom.memory_embeddings" in sel_sql and "FINAL" not in sel_sql
    assert (
        "scope = 'shared' AND (namespace, memory_key) IN {keys:Array(Tuple(String, String))}"
        in sel_sql
    )
    ((mut_sql, mut_params),) = ch.execute_calls
    assert mut_sql.lstrip().startswith("DELETE FROM loom.memory_embeddings")
    assert "SELECT" not in mut_sql and mut_params["keys"] == [("team-a", "k1")]


def _summary_row(memory_id: str) -> dict[str, str]:
    """A summary as `scope_reads.user_summary_rows` reads it."""
    return {
        "ns": "ns",
        "agent": "a",
        "user_id": "-",
        "session_id": "-",
        "memory_key": "t",
        "id": memory_id,
    }


@pytest.mark.asyncio
async def test_consolidated_dependents_of_an_erased_user_leave_both_tables() -> None:
    """A topic memory synthesised from an erased user's rows lives under
    another identity and carries the content verbatim (tag `src:<key>`); the
    per-user step never reaches it. The step deletes the embeddings of any summary
    whose sources overlap the erased keys in its own namespace, stamps its loom.memory
    rows (`memory.retire` deletes them) and deletes its code links (a suggestion
    rewrites its text), every value bound as the replicated tables require."""
    topic = "00000000-0000-0000-0000-0000000000c1"
    ch = StubCH()
    ch.reads.append(("namespace, memory_key FROM", [{"namespace": "ns", "memory_key": "k1"}]))
    ch.reads.append(("toString(memory_id) AS id FROM (SELECT", [_summary_row(topic)]))
    ch.query_one_returns.extend([{"n": 2}, {"n": 2}, {"n": 1}])
    n = await graph_steps.tombstone_consolidated_dependents_by_user("o", "alice", ch=ch)
    assert n == 3  # the search rows and the link; `memory.retire` counts the memory rows
    keys_sql, keys_params = ch.read_calls[0]
    assert "namespace, memory_key FROM" in keys_sql
    assert keys_params == {"org": "o", "uid": "alice"}
    statements = [" ".join(sql.split()) for sql, _ in ch.execute_calls]
    assert statements[0].startswith("DELETE FROM loom.memory_embeddings")
    assert statements[1].startswith("ALTER TABLE loom.memory UPDATE tombstoned_at = {now:DateTime}")
    assert statements[2].startswith("ALTER TABLE loom.memory_code_links DELETE")
    *retired, (links, link_params) = ch.execute_calls
    for sql, params in retired:
        assert "has(tags, 'consolidated') AND hasAny(tags, {src:Array(String)})" in sql
        # Paired with the user's keys in the row's own namespace.
        assert "{pairs:Array(Tuple(String, String))}" in sql
        assert params["src"] == ["src:k1"] and params["pairs"] == [("ns", "src:k1")]
    # the topic rows (and their history) are read after the stamps, then bound with
    # their namespace
    ids_sql, ids_params = ch.read_calls[1]
    assert "has(tags, 'consolidated')" in ids_sql and "FROM loom.memory_versions" in ids_sql
    assert ids_params == {"org": "o", "uid": "alice"}
    assert (
        "DELETE" in links and "(namespace, memory_id) IN {ids:Array(Tuple(String, UUID))}" in links
    )
    assert link_params["ids"] == [("ns", topic)]
    assert not [sql for sql, _ in ch.execute_calls if "SELECT" in sql]


@pytest.mark.asyncio
async def test_a_user_erasure_deletes_the_memory_rows_after_the_steps_that_read_their_keys(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """`memory.tombstone` and the summaries' step stamp loom.memory, so the cache steps
    between can read the keys; `memory.retire` deletes the summaries and then the
    user's rows."""
    # and what a summary written since fed, the user's and the copies' search rows and the
    # spelling rebuild (test_erasure_step_order pins them)
    monkeypatch.setattr(graph_steps, "_SUMMARY_DERIVED_STEPS", ())

    async def none(org: str, user_id: str, *, ch: Any, **_kw: Any) -> Any:
        return 0

    for step in (
        "user_namespaces",
        "delete_embeddings_by_user",
        "delete_shared_embeddings_by_user",
        "rebuild_spellings_by_user",
    ):
        monkeypatch.setattr(graph_steps, step, none)
    pairs = ("namespace, memory_key FROM", [{"namespace": "ns", "memory_key": "k1"}])
    ch = StubCH()
    ch.query_one_returns.append({"n": 1})
    assert await memory_steps.tombstone_memory_by_user("o", "alice", ch=ch) == 0
    ((sql, _),) = ch.execute_calls
    assert " ".join(sql.split()).startswith("ALTER TABLE loom.memory UPDATE tombstoned_at")

    ch = StubCH()
    ch.reads.append(pairs)
    ch.query_one_returns.extend([{"n": 1}, {"n": 1}])
    await graph_steps.tombstone_consolidated_dependents_by_user("o", "alice", ch=ch)
    embeddings, memory = (" ".join(sql.split()) for sql, _ in ch.execute_calls)
    assert embeddings.startswith("DELETE FROM loom.memory_embeddings")
    assert memory.startswith("ALTER TABLE loom.memory UPDATE tombstoned_at")

    # the user's late rows are stamped; the summaries' rows are stamped and their
    # links and event refs go; the answers quoting them
    # go again, while their keys still find them; the rows are deleted last, so a
    # step stopped part way still finds the summaries through them
    topic = "00000000-0000-0000-0000-0000000000c1"
    ch = StubCH()
    ch.reads.append(pairs)
    ch.reads.append(("toString(memory_id) AS id FROM (SELECT", [_summary_row(topic)]))
    keys, one = {"keys": ["t"]}, {"n": 1}
    ch.query_one_returns.extend(
        [one, one, one, one, one, keys, one, keys, one, keys, one, one, {"n": 2}]
    )
    # each row counts once, at its delete (memory.tombstone, the summaries' stamp and the
    # late stamp count none)
    assert await graph_steps.retire_memory_by_user("o", "alice", ch=ch) == 9
    calls = [(" ".join(sql.split()), params) for sql, params in ch.execute_calls]
    stamp, embeddings, summaries, (links, link_params), (refs, ref_params), *rest = calls
    cache, precedents, code, (memory, memory_params), (own, own_params) = rest
    assert stamp[0].startswith("ALTER TABLE loom.memory UPDATE tombstoned_at")
    assert embeddings[0].startswith("DELETE FROM loom.memory_embeddings")
    assert summaries[0].startswith("ALTER TABLE loom.memory UPDATE tombstoned_at")
    assert "loom.memory_code_links" in links and link_params["ids"] == [("ns", topic)]
    assert "loom.memory_event_refs" in refs and ref_params["ids"] == [("ns", topic)]
    assert "loom.llm_response_cache" in cache[0] and cache[1]["keys"] == ["t"]
    assert "loom.memory_ask_precedents" in precedents[0]
    assert "DELETE FROM loom.code_answers" in code[0] and code[1]["keys"] == ["t"]
    assert memory.startswith("DELETE FROM loom.memory WHERE")
    assert "{pairs:Array(Tuple(String, String))}" in memory
    assert memory_params["pairs"] == [("ns", "src:k1")]
    assert own.startswith("DELETE FROM loom.memory WHERE")
    assert "user_id = {uid:String}" in own and own_params["uid"] == "alice"

    # a census residue on loom.memory reopens it
    assert "memory.retire" in erasure_census.steps_to_reopen({"loom.memory": 1}, "user_id")


@pytest.mark.asyncio
async def test_the_saga_names_the_step_each_mutation_belongs_to(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Run through `_do_step`, two steps that submit one statement get two tags, and
    the step's name does not outlast it."""
    from server.erasure.app import saga

    args = ("loom.memory", "UPDATE tombstoned_at = {now:DateTime}", "user_id = {uid:String}")
    tags: list[str] = []

    async def step() -> int:
        tags.append(erasure_mutations.mutation_tag(*args, {"uid": "alice"}))
        return 0

    async def no_checkpoint(**_: Any) -> None:
        return None

    monkeypatch.setattr(saga, "checkpoint", no_checkpoint)
    with erasure_mutations.saga_scope("s1"):
        for name in ("memory.tombstone", "memory.retire"):
            await saga._do_step(step_name=name, step_fn=step, completed=set(), row={})
        outside = erasure_mutations.mutation_tag(*args, {"uid": "alice"})
    assert len(set(tags)) == 2 and outside not in tags


@pytest.mark.asyncio
async def test_the_delete_of_a_wide_table_is_a_lightweight_delete() -> None:
    """`memory_embeddings` gets `DELETE FROM` (a `_row_exists` mask, no part rewrite);
    a narrow table keeps the `ALTER TABLE … DELETE`."""
    ch = StubCH()
    ch.query_one_returns.append({"n": 3})
    await erasure_mutations.delete_scoped(
        "loom.memory_embeddings",
        org="o",
        scope_where="namespace = {ns:String}",
        params={"ns": "bench-1"},
        ch=ch,
    )
    (count_sql, _), ((sql, params),) = ch.query_one_calls[0], ch.execute_calls
    assert "FINAL" not in count_sql and "tombstoned_at" not in count_sql
    assert sql.lstrip().startswith("DELETE FROM loom.memory_embeddings")
    assert "lightweight_deletes_sync = 0" in sql
    assert "tombstoned_at" not in sql  # a tombstoned row goes too
    assert params["erasure_mutation_tag"].startswith("erasure:")

    ch = StubCH()
    ch.query_one_returns.append({"n": 3})
    await erasure_mutations.delete_scoped(
        "loom.memory_code_links",
        org="o",
        scope_where="namespace = {ns:String}",
        params={"ns": "bench-1"},
        ch=ch,
    )
    assert "ALTER TABLE loom.memory_code_links DELETE" in " ".join(ch.execute_calls[0][0].split())


@pytest.mark.parametrize(
    "table", ["loom.memory", "loom.documents", "loom.conversations", "loom.memory_exposures"]
)
def test_a_table_partitioned_by_month_takes_a_lightweight_delete(table: str) -> None:
    """A user's rows sit in every monthly part of these tables: an `ALTER … DELETE`
    would rewrite every column of each part, where the mask writes one column."""
    assert table in erasure_mutations.LIGHTWEIGHT_PURGE_TABLES


@pytest.mark.parametrize("table", ["loom.shared", "loom.working_memory"])
def test_a_table_partitioned_by_namespace_takes_the_mutation(table: str) -> None:
    """A namespace's rows fill whole parts there, so the mutation's rewrite stays small,
    and the bytes leave when it finishes, where a masked part no merge picks would keep
    them."""
    assert table not in erasure_mutations.LIGHTWEIGHT_PURGE_TABLES


@pytest.mark.asyncio
async def test_a_stamp_of_a_wide_table_stays_a_mutation() -> None:
    ch = StubCH()
    ch.query_one_returns.append({"n": 2})
    await erasure_mutations.count_then_mutate(
        "loom.memory_embeddings",
        count_where="org = {org:String} AND tombstoned_at IS NULL",
        mutation="UPDATE tombstoned_at = {now:DateTime}",
        mutation_where="org = {org:String} AND tombstoned_at IS NULL",
        params={"org": "o"},
        ch=ch,
    )
    assert "ALTER TABLE loom.memory_embeddings" in ch.execute_calls[0][0]
    assert "UPDATE tombstoned_at" in ch.execute_calls[0][0]


def _stewardship_row(key: str, event: str, steward: str, actor: str, ns: str = "team") -> str:
    return (
        "INSERT INTO loom.stewardship_events (org, namespace, target_kind, target_key, at, "
        "event, steward, review_every_days, result, actor) VALUES "
        f"('o', '{ns}', 'memory', '{key}', '2026-01-01 00:00:00.000', '{event}', '{steward}', "
        f"{90 if event == 'assign' else 0}, '{'' if event == 'assign' else 'confirmed'}', "
        f"'{actor}')"
    )


async def _stewardship_rows(kept: KeptCH) -> list[tuple[str, str, str, str, int]]:
    rows = await kept.query_all(
        "SELECT namespace, target_key, steward, actor, review_every_days "
        "FROM loom.stewardship_events ORDER BY namespace, target_key, event"
    )
    return [
        (r["namespace"], r["target_key"], r["steward"], r["actor"], r["review_every_days"])
        for r in rows
    ]


@pytest.mark.skipif(CLICKHOUSE is None, reason="needs the clickhouse binary")
async def test_stewardship_scrub_blanks_the_user_as_steward_and_actor(tmp_path: Any) -> None:
    """A user erasure leaves each item in place: the user is blanked as its steward (the
    item then reads unassigned), and as the principal that assigned or reviewed takes the
    sentinel, in every namespace of the org. Nobody else's rows change, a group whose id
    is the user's spelling is not the user, and the census predicate counts none after."""
    kept = KeptCH(tmp_path, ddl("stewardship_events"))
    kept.create(
        _stewardship_row("k1", "assign", "ana@example.com", "human:lead@example.com"),
        _stewardship_row("k1", "review", "", "human:ana@example.com"),
        _stewardship_row("k2", "assign", "bo@example.com", "human:ana@example.com", ns="other"),
        _stewardship_row("k3", "assign", "bo@example.com", "human:lead@example.com"),
        _stewardship_row("k4", "assign", "group:ana@example.com", "process:sa:bot"),
    )
    spellings = ["ana", "ana@example.com"]
    params = {"spellings": spellings, "label_actors": label_actors(spellings)}
    residue = (
        f"SELECT count() AS n FROM loom.stewardship_events WHERE org = 'o' AND {STEWARD_OR_ACTOR}"
    )
    assert (await kept.query_all(residue, params=params))[0]["n"] == 3
    assert await steps_ledgers.scrub_stewardship_by_user("o", spellings, ch=kept) == 3  # type: ignore[arg-type]
    assert (await kept.query_all(residue, params=params))[0]["n"] == 0
    assert await _stewardship_rows(kept) == [
        ("other", "k2", "bo@example.com", "<erased>", 90),
        ("team", "k1", "", "human:lead@example.com", 90),
        ("team", "k1", "", "<erased>", 0),
        ("team", "k3", "bo@example.com", "human:lead@example.com", 90),
        ("team", "k4", "group:ana@example.com", "process:sa:bot", 90),
    ]
    # A second run finds nothing to count and issues no mutation.
    assert await steps_ledgers.scrub_stewardship_by_user("o", spellings, ch=kept) == 0  # type: ignore[arg-type]


@pytest.mark.skipif(CLICKHOUSE is None, reason="needs the clickhouse binary")
async def test_stewardship_scrub_reaches_a_mixed_case_user_id(
    tmp_path: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The steward is stored lower-cased and the principal case-folded, so an erasure
    asked under `Ana@Example.com` reaches both through the saga's own step; a namespace
    erasure deletes that namespace's rows only."""
    from server.auth import aliases
    from server.erasure.app import saga_steps

    kept = KeptCH(tmp_path, ddl("stewardship_events"))
    kept.create(
        _stewardship_row("k1", "assign", "ana@example.com", "human:ana@example.com"),
        _stewardship_row("k2", "assign", "bo@example.com", "human:bo@example.com", ns="other"),
    )
    monkeypatch.setattr(erasure_mutations, "_default_client", lambda: kept)
    monkeypatch.setattr(steps_ledgers, "_default_client", lambda: kept)

    async def spellings(org: str, user_id: str) -> list[str]:
        return [user_id]

    monkeypatch.setattr(aliases, "spellings", spellings)
    assert await saga_steps._step_scrub_stewardship_by_user("o", "Ana@Example.com") == 1
    assert await _stewardship_rows(kept) == [
        ("other", "k2", "bo@example.com", "human:bo@example.com", 90),
        ("team", "k1", "", "<erased>", 90),
    ]
    assert await steps_ledgers.delete_stewardship_by_namespace("o", "other", ch=kept) == 1  # type: ignore[arg-type]
    assert [r[0] for r in await _stewardship_rows(kept)] == ["team"]


async def test_stewardship_steps_bind_the_scope_and_never_format_it() -> None:
    """The user step counts and rewrites by the bound spellings and principals; the
    namespace step deletes by the bound namespace."""
    ch = StubCH()
    ch.query_one_returns.append({"n": 2})
    assert await steps_ledgers.scrub_stewardship_by_user("o", ["b", "a"], ch=ch) == 2  # type: ignore[arg-type]
    sql, params = ch.execute_calls[0]
    assert "ALTER TABLE loom.stewardship_events" in sql
    assert "UPDATE steward = if(has({spellings:Array(String)}, steward), '', steward)" in sql
    assert "actor = if(actor IN {label_actors:Array(String)}, '<erased>', actor)" in sql
    assert "has({spellings:Array(String)}, steward) OR actor IN {label_actors:Array(String)}" in sql
    assert (params["org"], params["spellings"]) == ("o", ["a", "b"])
    assert params["label_actors"] == label_actors(["a", "b"])

    ch = StubCH()
    ch.query_one_returns.append({"n": 4})
    assert await steps_ledgers.delete_stewardship_by_namespace("o", "team", ch=ch) == 4  # type: ignore[arg-type]
    sql, params = ch.execute_calls[0]
    assert "ALTER TABLE loom.stewardship_events" in sql and "DELETE" in sql
    assert "namespace = {ns:String}" in sql and params["ns"] == "team"
