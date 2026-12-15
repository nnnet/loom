"""The saga steps that run after the memory steps.
Statement shapes through a stub client — keyed on (org, namespace) with the
list form under a namespace_list saga, the user axis where the table has
one, no FINAL on a plain MergeTree. CH-free, but for the user census of code calls, which
runs on clickhouse-local; the learnings queue's step runs on clickhouse-local in
test_erasure_learnings_step.py."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

from server.core import pg
from server.erasure.app import saga_steps
from server.erasure.store import census as erasure_census
from server.erasure.store import mutations as erasure_mutations
from server.erasure.store import predicates, steps_pg
from server.erasure.store import steps_ledgers as ledger_steps
from tests.unit.clickhouse_local import CLICKHOUSE, ddl, run
from tests.unit.definition_queue_fake import install


class _StubCH:
    def __init__(self, count: int = 1) -> None:
        self.count = count
        self.counts: list[tuple[str, dict[str, Any]]] = []
        self.commands: list[tuple[str, dict[str, Any]]] = []

    async def query_one(self, sql, params=None):
        self.counts.append((sql, params or {}))
        # count=0 also stands for "no Keeper": the claims table is absent.
        return {"n": self.count, "engine": "KeeperMap" if self.count else ""}

    async def execute(self, sql, params=None):
        self.commands.append((sql, params or {}))

    async def query_all(self, sql, params=None):
        return [{"mutation_id": "m", "is_done": 1, "parts_to_do": 0, "latest_fail_reason": ""}]


def _tables(ch: _StubCH) -> list[str]:
    """The table each `ALTER TABLE` or lightweight `DELETE FROM` names, in order."""
    words = [" ".join(sql.split()).split() for sql, _ in ch.commands]
    return [w[2] for w in words if w[:2] in (["ALTER", "TABLE"], ["DELETE", "FROM"])]


def test_conversations_step_deletes_three_tables() -> None:
    ch = _StubCH()
    n = asyncio.run(ledger_steps.delete_conversations_by_namespace("o", ["a", "b"], ch=ch))
    assert n == 3
    assert _tables(ch) == [
        "loom.conversations",
        "loom.conversation_threads",
        "loom.conversation_embeddings",
    ]
    # the messages and their vectors take a lightweight delete, the narrow threads table
    # the mutation
    kinds = [" ".join(sql.split()).split()[0] for sql, _ in ch.commands]
    assert kinds == ["DELETE", "ALTER", "DELETE"]
    # every row, a tombstoned one too, counted without FINAL
    assert all(" FINAL" not in sql and "tombstoned_at" not in sql for sql, _ in ch.counts)
    for sql, params in ch.commands:
        assert "namespace IN {ns:Array(String)}" in sql and params["ns"] == ["a", "b"]
        assert "DELETE" in sql and "tombstoned_at" not in sql


def test_conversations_user_scope_uses_the_user_column() -> None:
    ch = _StubCH()
    asyncio.run(ledger_steps.delete_conversations_by_user("o", "alice", ch=ch))
    assert len(ch.commands) == 3
    for sql, params in ch.commands:
        assert "user_id = {uid:String}" in sql and params["uid"] == "alice"


def test_query_history_registration_leaves_with_its_namespace(monkeypatch) -> None:
    install(monkeypatch)
    ch = _StubCH()
    count = asyncio.run(ledger_steps.delete_query_history_by_namespace("o", ["a", "b"], ch=ch))
    assert count == 1
    [(sql, params)] = ch.commands
    assert "loom.query_history_sources" in sql
    assert "org = {org:String}" in sql and params["org"] == "o"
    assert "namespace IN {ns:Array(String)}" in sql and params["ns"] == ["a", "b"]


@pytest.mark.parametrize(
    ("namespace", "scope"),
    [
        ("a", "(namespace = {ns:String} OR from_namespace = {ns:String})"),
        (["a", "b"], "(namespace IN {ns:Array(String)} OR from_namespace IN {ns:Array(String)})"),
    ],
    ids=["one namespace", "a list"],
)
def test_copy_rules_leave_with_their_destination_and_with_their_source(
    namespace: Any, scope: str
) -> None:
    """A rule and its last run are deleted when the erased namespace stores the rule or
    is the one it reads, in one org, each table counted and deleted by the same
    predicate, tombstones included: the run rows first, and the step answers both
    counts."""
    ch = _StubCH(count=3)
    assert asyncio.run(ledger_steps.delete_copy_rules_by_namespace("o", namespace, ch=ch)) == 6
    tables = ["loom.memory_copy_rule_runs", "loom.memory_copy_rules"]
    assert _tables(ch) == tables
    assert [sql.split("FROM ")[1].split()[0] for sql, _ in ch.counts] == tables
    for (counted, _), (sql, params) in zip(ch.counts, ch.commands, strict=True):
        assert " DELETE" in sql
        for statement in (counted, sql):
            assert f"org = {{org:String}} AND {scope}" in statement
            assert "tombstoned_at" not in statement and " FINAL" not in statement
        assert (params["org"], params["ns"]) == ("o", namespace)
    assert saga_steps.NAMESPACE_STEPS[-1] == (
        "copy_rules.delete",
        ledger_steps.delete_copy_rules_by_namespace,
    )


@pytest.mark.parametrize(
    ("fn", "tables"),
    [
        (ledger_steps.delete_search_trace_log_by_namespace, ["loom.search_trace_log"]),
        (ledger_steps.delete_memory_exposures_by_namespace, ["loom.memory_exposures"]),
        (ledger_steps.delete_events_by_namespace, ["loom.events"]),
        (ledger_steps.delete_memory_drops_by_namespace, ["loom.memory_drops"]),
        (
            ledger_steps.delete_learnings_queue_by_namespace,
            ["loom.learnings_supporters", "loom.learnings_queue"],
        ),
        (ledger_steps.delete_namespace_guides_by_namespace, ["loom.namespace_guides"]),
        (ledger_steps.delete_skills_by_namespace, ["loom.skills"]),
        (
            ledger_steps.delete_knowledge_suites_by_namespace,
            [
                "loom.knowledge_suites",
                "loom.knowledge_suite_results",
                "loom.knowledge_suite_drafts",
            ],
        ),
        (ledger_steps.delete_consolidation_runs_by_namespace, ["loom.consolidation_runs"]),
        (ledger_steps.delete_projection_failures_by_namespace, ["loom.memory_projection_failures"]),
    ],
)
def test_delete_steps_are_keyed_alter_deletes_over_the_namespace_list(
    fn, tables, monkeypatch
) -> None:
    if fn is ledger_steps.delete_learnings_queue_by_namespace:
        install(monkeypatch)
    ch = _StubCH(count=3)
    n = asyncio.run(fn("o", ["a", "b"], ch=ch))
    assert n == 3 * len(tables)
    assert _tables(ch) == tables
    for sql, params in ch.commands:
        assert "DELETE" in sql and "UPDATE" not in sql
        assert "(org = {org:String} AND namespace IN {ns:Array(String)})" in sql
        assert params["ns"] == ["a", "b"]
    for sql, _ in ch.counts:
        assert " FINAL" not in sql  # none of these carries a live predicate


def test_the_agent_runs_step_drops_the_runs_claims_too() -> None:
    ch = _StubCH(count=3)
    assert asyncio.run(ledger_steps.delete_agent_runs_by_namespace("o", ["a", "b"], ch=ch)) == 3
    assert _tables(ch) == ["loom.agent_run_claims", "loom.agent_runs"]
    assert "namespace IN {ns:Array(String)}" in ch.commands[0][0]
    assert ch.commands[0][1] == {"org": "o", "ns": ["a", "b"]}
    ch = _StubCH()
    asyncio.run(ledger_steps.delete_agent_runs_by_namespace("o", "a", ch=ch))
    assert "namespace IN {ns:Array(String)}" in ch.commands[0][0]
    assert ch.commands[0][1] == {"org": "o", "ns": ["a"]}
    ch = _StubCH()
    asyncio.run(ledger_steps.delete_agent_runs_by_user("o", "alice", ch=ch))
    assert _tables(ch) == ["loom.agent_run_claims", "loom.agent_runs"]
    assert all("user_id = {uid:String}" in sql for sql, _ in ch.commands)


def test_under_postgres_the_agent_runs_step_sends_keeper_no_delete(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # The first boot emptied the KeeperMap before its step passed; the claims are
    # Postgres rows, which `pg_run_claims.delete` deletes.
    monkeypatch.setattr(pg, "enabled", lambda: True)
    ch = _StubCH(count=3)
    assert asyncio.run(ledger_steps.delete_agent_runs_by_namespace("o", ["a", "b"], ch=ch)) == 3
    asyncio.run(ledger_steps.delete_agent_runs_by_user("o", "alice", ch=ch))
    assert _tables(ch) == ["loom.agent_runs", "loom.agent_runs"]


def test_the_postgres_run_claims_step_deletes_the_scopes_claims_and_marks_itself(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sent: list[Any] = []

    class _Conn:
        async def execute(self, sql: str, *args: Any) -> str:
            sent.append((sql, args))
            return "DELETE 2"

    @asynccontextmanager
    async def transaction() -> AsyncIterator[_Conn]:
        sent.append("begin")
        yield _Conn()
        sent.append("commit")

    async def mark(conn: Any, org: str) -> None:
        sent.append(("mark", org))

    monkeypatch.setattr(pg, "transaction", transaction)
    monkeypatch.setattr(steps_pg, "_mark_step", mark)
    assert asyncio.run(steps_pg.delete_pg_run_claims_by_namespace("o", ["b", "a", "b"])) == 2
    assert asyncio.run(steps_pg.delete_pg_run_claims_by_user("o", "alice")) == 2
    assert sent == [
        "begin",
        (
            "DELETE FROM loom.run_claims WHERE org = $1 AND namespace = ANY($2::text[])",
            ("o", ["a", "b"]),
        ),
        ("mark", "o"),
        "commit",
        "begin",
        ("DELETE FROM loom.run_claims WHERE org = $1 AND user_id = $2", ("o", "alice")),
        ("mark", "o"),
        "commit",
    ]
    # No row holds what Postgres cannot store.
    sent.clear()
    assert asyncio.run(steps_pg.delete_pg_run_claims_by_namespace("o", ["a\x00"])) == 0
    assert asyncio.run(steps_pg.delete_pg_run_claims_by_user("o", "u\x00")) == 0
    assert sent == []


def test_curation_step_deletes_three_tables() -> None:
    ch = _StubCH()
    asyncio.run(ledger_steps.delete_curation_by_namespace("o", "ns", ch=ch))
    assert _tables(ch) == [
        "loom.operator_edges",
        "loom.conflict_allowlist",
        "loom.memory_categories",
    ]
    # narrow tables: the mutation, whose bytes leave when it finishes
    assert all(sql.lstrip().startswith("ALTER TABLE") for sql, _ in ch.commands)


def test_context_blobs_are_deleted_in_both_scopes() -> None:
    ch = _StubCH()
    asyncio.run(ledger_steps.delete_context_blobs_by_namespace("o", "ns", ch=ch))
    asyncio.run(ledger_steps.delete_context_blobs_by_user("o", "alice", ch=ch))
    assert _tables(ch) == ["loom.context_blobs", "loom.context_blobs"]
    assert (
        "namespace = {ns:String}" in ch.commands[0][0]
        and "user_id = {uid:String}" in ch.commands[1][0]
    )


# The code telemetry tables in step order, and the statement each one's delete is: the two
# MergeTree tables a mutation, the hook events a lightweight delete.
_CODE_TELEMETRY = [
    ("ALTER TABLE", "loom.code_search_trace"),
    ("ALTER TABLE", "loom.code_search_outcome"),
    ("DELETE FROM", "loom.code_hook_events"),
]


def _statements(ch: _StubCH) -> list[tuple[str, str]]:
    """(statement kind, table) of every delete the stub saw, in order."""
    out = []
    for sql, _ in ch.commands:
        head = sql.split()
        out.append((" ".join(head[:2]), head[2]))
    return out


def test_a_namespace_s_code_telemetry_is_every_row_of_the_three_tables() -> None:
    ch = _StubCH(count=3)
    n = asyncio.run(ledger_steps.delete_code_search_trace_by_namespace("o", ["a", "b"], ch=ch))
    assert n == 3 * len(_CODE_TELEMETRY)
    assert _statements(ch) == _CODE_TELEMETRY
    for sql, params in ch.commands:
        assert "(org = {org:String} AND namespace IN {ns:Array(String)})" in sql
        assert params["ns"] == ["a", "b"]
    assert [sql.split("FROM ")[1].split()[0] for sql, _ in ch.counts] == [
        table for _, table in _CODE_TELEMETRY
    ]
    assert all(" FINAL" not in sql for sql, _ in ch.counts)


def test_a_users_code_telemetry_is_what_they_filed_or_made_under_any_spelling() -> None:
    """The trace, outcome and hook-event rows filed under the user id or stamped with a
    principal of any of the user's spellings. The step deletes every one it finds; each
    table's census row counts the same callers up to the second the erasure was recorded
    in: a call by its `ts`, a hook event by when it was stored."""
    ch = _StubCH(count=2)
    spellings = ["alice@example.com", "alice"]
    n = asyncio.run(ledger_steps.delete_code_search_trace_by_user("o", "Alice", spellings, ch=ch))
    assert n == 2 * len(_CODE_TELEMETRY)
    assert _statements(ch) == _CODE_TELEMETRY
    census = {s.table: s for s in erasure_census._CENSUS}
    up_to = {
        "loom.code_search_trace": predicates.CODE_CALLER_UP_TO,
        "loom.code_search_outcome": predicates.CODE_CALLER_UP_TO,
        "loom.code_hook_events": predicates.HOOK_CALLER_UP_TO,
    }
    assert predicates.CODE_CALLER in predicates.CODE_CALLER_UP_TO
    assert predicates.CODE_CALLER in predicates.HOOK_CALLER_UP_TO
    assert "ingested_at <= {recorded_at:DateTime}" in predicates.HOOK_CALLER_UP_TO
    for (_, table), (sql, params) in zip(_CODE_TELEMETRY, ch.commands, strict=True):
        assert f"org = {{org:String}} AND {predicates.CODE_CALLER}" in sql
        assert "recorded_at" not in sql and "recorded_at" not in params
        row = census[table]
        assert row.user_pred == up_to[table]
        assert (row.ns_step, row.user_step) == ("code_search_trace.delete",) * 2
        assert (params["org"], params["uid"]) == ("o", "Alice")
        assert params["label_actors"] == predicates.label_actors(spellings)
        assert params["label_actors"] == sorted(params["label_actors"])
        assert {"human:alice", "human:user:alice", "process:alice"} <= set(params["label_actors"])


def test_the_users_code_telemetry_step_reads_the_users_spellings(monkeypatch) -> None:
    calls: list[tuple[str, str, list[str]]] = []

    async def spellings(org: str, user_id: str) -> list[str]:
        return ["alice", user_id.lower()]

    async def delete(org: str, user_id: str, spellings: list[str], *, ch: Any = None) -> int:
        calls.append((org, user_id, spellings))
        return 1

    monkeypatch.setattr(saga_steps, "folded_spellings", spellings)
    monkeypatch.setattr(ledger_steps, "delete_code_search_trace_by_user", delete)
    assert dict(saga_steps.USER_STEPS)["code_search_trace.delete"] is (
        saga_steps._step_delete_code_search_trace_by_user
    )
    assert asyncio.run(saga_steps._step_delete_code_search_trace_by_user("o", "Al")) == 1
    assert calls == [("o", "Al", ["alice", "al"])]


def test_user_scope_delete_steps_skip_the_tables_without_a_user_axis() -> None:
    for fn in (
        ledger_steps.delete_memory_exposures_by_user,
        ledger_steps.delete_events_by_user,
        ledger_steps.delete_consolidation_runs_by_user,
    ):
        ch = _StubCH()
        asyncio.run(fn("o", "alice", ch=ch))
        assert len(ch.commands) == 1 and "user_id = {uid:String}" in ch.commands[0][0]


def test_a_users_read_receipts_are_the_reads_they_made_under_any_spelling() -> None:
    """As the end user the read ran as, or as the token's subject. The step deletes every
    one it finds; the census counts the same readers."""
    ch = _StubCH(count=2)
    spellings = ["alice", "alice@example.com"]
    n = asyncio.run(ledger_steps.delete_read_receipts_by_user("o", spellings, ch=ch))
    assert n == 2
    [(sql, params)] = ch.commands
    assert sql.lstrip().startswith("DELETE FROM loom.read_receipts")
    assert predicates.RECEIPT_READER in sql and "recorded_at" not in sql
    assert "lowerUTF8(user_id)" in sql and "lowerUTF8(actor)" in sql
    assert (params["org"], params["spellings"]) == ("o", spellings)
    [row] = [s for s in erasure_census._CENSUS if s.table == "loom.read_receipts"]
    assert row.user_pred == predicates.RECEIPT_READER_UP_TO
    assert predicates.RECEIPT_READER in predicates.RECEIPT_READER_UP_TO
    assert (row.ns_step, row.user_step) == ("read_receipts.delete", "read_receipts.delete")


def test_a_users_bounded_step_deletes_the_receipts_the_census_counts() -> None:
    """A re-verify of a completed erasure runs the user step up to the second the erasure
    was recorded in: the census's own predicate, so the user's later reads stay."""
    ch = _StubCH(count=2)
    spellings = ["alice", "alice@example.com"]
    with erasure_mutations.recorded_scope(datetime(2026, 3, 4, 5, 6, 7, 890000, tzinfo=UTC)):
        n = asyncio.run(
            ledger_steps.delete_read_receipts_by_user("o", spellings, up_to_recorded=True, ch=ch)
        )
    assert n == 2
    [(sql, params)] = ch.commands
    assert sql.lstrip().startswith("DELETE FROM loom.read_receipts")
    assert predicates.RECEIPT_READER_UP_TO in sql
    # Naive UTC to the second, as the census binds it.
    assert params["recorded_at"] == datetime(2026, 3, 4, 5, 6, 7)
    assert (params["org"], params["spellings"]) == ("o", spellings)


def test_a_namespaces_bounded_step_leaves_the_receipts_from_the_census_second_on() -> None:
    """A re-verify of a completed erasure runs the namespace step up to the second before
    its census finished: a receipt stamped in that second or later may be a reused
    namespace's."""
    cut = datetime(2026, 3, 4, 5, 6, 7)

    def step(namespace: Any, **bound: Any) -> tuple[str, dict[str, Any]]:
        ch = _StubCH(count=3)
        run = ledger_steps.delete_read_receipts_by_namespace("o", namespace, ch=ch, **bound)
        assert asyncio.run(run) == 3
        [(sql, params)] = ch.commands
        assert sql.lstrip().startswith("DELETE FROM loom.read_receipts")
        return " ".join(sql.split()), params

    sql, params = step(["a", "b"], before=cut)
    assert (
        "(org = {org:String} AND (namespace IN {ns:Array(String)} AND ts < {verified_at:DateTime}))"
    ) in sql
    assert (params["ns"], params["verified_at"]) == (["a", "b"], cut)
    sql, params = step("a", before=cut)
    assert (
        "(org = {org:String} AND (namespace = {ns:String} AND ts < {verified_at:DateTime}))"
    ) in sql
    assert (params["ns"], params["verified_at"]) == ("a", cut)
    # The saga passes no bound and deletes every receipt of the namespace.
    sql, params = step(["a", "b"])
    assert "verified_at" not in sql and "verified_at" not in params


def test_the_late_receipt_count_reads_the_bounded_steps_predicate_in_each_scope() -> None:
    """What a re-verify counts is what its bounded step deletes: the count's statement and
    values are the step's own count, for one namespace, a list and a user."""
    cut = datetime(2026, 3, 4, 5, 6, 7)
    spellings = ["alice", "alice@example.com"]

    def first_count(run: Any) -> tuple[str, dict[str, Any]]:
        ch = _StubCH(count=1)
        asyncio.run(run(ch))
        sql, params = ch.counts[0]
        return " ".join(sql.split()), params

    def late(scope_type: str, scope_value: Any) -> tuple[str, dict[str, Any]]:
        return first_count(
            lambda ch: ledger_steps.count_late_read_receipts(
                "o", scope_type, scope_value, spellings=spellings, verified_at=cut, ch=ch
            )
        )

    for namespace in ("a", ["a", "b"]):
        step = first_count(
            lambda ch, ns=namespace: ledger_steps.delete_read_receipts_by_namespace(
                "o", ns, before=cut, ch=ch
            )
        )
        assert late("namespace", namespace) == step
        assert "ts < {verified_at:DateTime}" in step[0] and step[1]["verified_at"] == cut
    with erasure_mutations.recorded_scope(datetime(2026, 3, 4, 5, 6, 7, 890000, tzinfo=UTC)):
        step = first_count(
            lambda ch: ledger_steps.delete_read_receipts_by_user(
                "o", spellings, up_to_recorded=True, ch=ch
            )
        )
        assert late("user_id", "alice") == step
    assert predicates.RECEIPT_READER_UP_TO in step[0]
    assert step[1]["recorded_at"] == cut and "verified_at" not in step[1]


def test_a_users_census_counts_the_receipts_up_to_the_second_the_erasure_was_recorded_in(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A user who asked to be erased keeps reading, and each read writes a receipt: the
    census counts up to the second the erasure was recorded in, so those are not residue.
    That second counts: a read answered earlier in it came before the erasure."""

    async def no_copies(*args: Any, **kwargs: Any) -> dict[str, int]:
        return {}

    monkeypatch.setattr(erasure_census, "copy_residue", no_copies)
    recorded = datetime(2026, 3, 4, 5, 6, 7, 890000, tzinfo=UTC)

    def receipts_count() -> tuple[str, dict[str, Any]]:
        ch = _StubCH(count=0)
        asyncio.run(
            erasure_census.table_residue("o", "user_id", "alice", ch=ch, spellings=["alice"])
        )
        [(sql, params)] = [c for c in ch.counts if "loom.read_receipts" in c[0]]
        return sql, params

    with erasure_mutations.recorded_scope(recorded):
        sql, params = receipts_count()
    assert "ts <= {recorded_at:DateTime}" in sql and predicates.RECEIPT_READER in sql
    # Naive UTC to the second, as the column holds `ts`.
    assert params["recorded_at"] == datetime(2026, 3, 4, 5, 6, 7)
    # Outside an erasure the count runs up to now.
    monkeypatch.setattr(erasure_mutations, "_now_naive", lambda: datetime(2026, 3, 9, 1, 2, 3, 9))
    assert receipts_count()[1]["recorded_at"] == datetime(2026, 3, 9, 1, 2, 3)
    # A namespace's census counts every receipt under it, whenever it was written.
    ch = _StubCH(count=0)
    asyncio.run(erasure_census.table_residue("o", "namespace", "n", ch=ch))
    [(sql, params)] = [c for c in ch.counts if "loom.read_receipts" in c[0]]
    assert "recorded_at" not in sql and "recorded_at" not in params


@pytest.mark.skipif(CLICKHOUSE is None, reason="clickhouse binary not installed")
def test_a_users_census_counts_their_code_calls_up_to_the_second_the_erasure_was_recorded_in(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """A user who asked to be erased keeps making code calls, each stamped with the user's
    actor: the census counts the trace and outcome rows up to the second the erasure was
    recorded in, so a call made while the saga runs does not fail it. That second counts."""

    async def no_copies(*args: Any, **kwargs: Any) -> dict[str, int]:
        return {}

    monkeypatch.setattr(erasure_census, "copy_residue", no_copies)
    tables = ("loom.code_search_trace", "loom.code_search_outcome")
    # Within the tables' 180-day TTL, which a merge on clickhouse-local would apply.
    second = datetime.now(UTC).replace(microsecond=0, tzinfo=None) - timedelta(hours=1)
    # (offset from the recorded second, user_id, actor): the user's calls under the user id
    # and under the token, before, in and after that second, and another caller's.
    calls = ((-1, "alice", ""), (0, "-", "human:alice"), (1, "alice", ""), (1, "-", "human:alice"))
    calls += ((-5, "-", "human:bob"),)
    values = ", ".join(
        f"('{second + timedelta(seconds=s)}', 'o', 'n', '{uid}', '{actor}')"
        for s, uid, actor in calls
    )
    inserts = [
        f"INSERT INTO {t} (ts, org, namespace, user_id, actor) VALUES {values}" for t in tables
    ]
    run([ddl(t.removeprefix("loom.")) for t in tables] + inserts, "SELECT 1", path=tmp_path)

    class _Local(_StubCH):
        """Counts the two tables on clickhouse-local; every other table holds none."""

        async def query_one(self, sql, params=None):
            if not any(f"FROM {t} " in sql for t in tables):
                return {"n": 0}
            return run([], sql, params, path=tmp_path)[0]

    with erasure_mutations.recorded_scope(second.replace(microsecond=890000, tzinfo=UTC)):
        out = asyncio.run(
            erasure_census.table_residue(
                "o", "user_id", "alice", ch=_Local(count=0), spellings=["alice"]
            )
        )
    assert {t: out[t] for t in tables} == dict.fromkeys(tables, 2)


class _DeadlineCH(_StubCH):
    """A stub that finds no row and keeps the deadline each table's count was sent under."""

    def __init__(self) -> None:
        super().__init__(count=0)
        self.deadlines: dict[str, float] = {}

    async def query_one(self, sql, params=None):
        from server.core.ch import class_timeout_s

        self.deadlines[sql.split("FROM ")[1].split()[0]] = class_timeout_s("read")
        return await super().query_one(sql, params)


def test_a_users_receipt_counts_run_under_the_ddl_deadline(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The sort key does not order a reader's rows, so the user step's count, the user
    census's and a re-verify's late count read every receipt of the org: they take the DDL
    class's deadline, where the read deadline would fail the erasure of a large org."""
    from server.settings import settings

    async def no_copies(*args: Any, **kwargs: Any) -> dict[str, int]:
        return {}

    def deadlines(run: Any, *args: Any, **kwargs: Any) -> dict[str, float]:
        ch = _DeadlineCH()
        asyncio.run(run(*args, ch=ch, **kwargs))
        return ch.deadlines

    def late(scope_type: str, scope_value: str) -> dict[str, float]:
        return deadlines(
            ledger_steps.count_late_read_receipts,
            "o",
            scope_type,
            scope_value,
            spellings=["alice"],
            verified_at=datetime(2026, 3, 4, 5, 6, 7),
        )

    def by_user() -> tuple[float, set[float], float]:
        step = deadlines(ledger_steps.delete_read_receipts_by_user, "o", ["alice"])
        census = deadlines(
            erasure_census.table_residue, "o", "user_id", "alice", spellings=["alice"]
        )
        assert set(step) == {"loom.read_receipts"} and "loom.read_receipts" in census
        counted = late("user_id", "alice")
        assert set(counted) == {"loom.read_receipts"}
        return step["loom.read_receipts"], set(census.values()), counted["loom.read_receipts"]

    monkeypatch.setattr(erasure_census, "copy_residue", no_copies)
    monkeypatch.setattr(settings, "ch_timeout_read_s", 30.0)
    monkeypatch.setattr(settings, "ch_timeout_ddl_s", 300.0)
    assert by_user() == (300.0, {300.0}, 300.0)
    # A namespace's counts are keyed by the namespace and keep the read deadline.
    step = deadlines(ledger_steps.delete_read_receipts_by_namespace, "o", "n")
    census = deadlines(erasure_census.table_residue, "o", "namespace", "n")
    assert step == {"loom.read_receipts": 30.0} and set(census.values()) == {30.0}
    assert late("namespace", "n") == {"loom.read_receipts": 30.0}
    # With the DDL deadline off the scope sets nothing, and the read deadline stands.
    monkeypatch.setattr(settings, "ch_timeout_ddl_s", 0.0)
    assert by_user() == (30.0, {30.0}, 30.0)


def test_a_namespaces_read_receipts_leave_by_a_lightweight_delete_in_every_mode() -> None:
    """A namespace's receipts sit in every monthly part, so a mutation would rewrite the
    whole table: the step masks the rows instead, with or without a purge."""
    ch = _StubCH(count=3)
    assert asyncio.run(ledger_steps.delete_read_receipts_by_namespace("o", ["a", "b"], ch=ch)) == 3
    [(sql, params)] = ch.commands
    assert sql.lstrip().startswith("DELETE FROM loom.read_receipts")
    assert "(org = {org:String} AND namespace IN {ns:Array(String)})" in sql
    assert (params["org"], params["ns"]) == ("o", ["a", "b"])
    assert all(" FINAL" not in count for count, _ in ch.counts)  # a plain MergeTree
    assert "loom.read_receipts" in erasure_mutations.LIGHTWEIGHT_PURGE_TABLES


def test_the_sagas_run_every_late_step_in_the_scope_that_owns_it() -> None:
    # `pg_run_claims.delete` deletes Postgres rows with no memory content, which no census
    # counts (`steps_pg.PG_NO_MEMORY_CONTENT`).
    pg_only = saga_steps.PG_ONLY_STEPS
    ns_steps = {name for name, _ in saga_steps._LATE_STEPS_NS} - pg_only
    user_steps = {name for name, _ in saga_steps._LATE_STEPS_USER} - pg_only
    owners_ns = set(erasure_census.step_owners("namespace"))
    owners_user = set(erasure_census.step_owners("user_id"))
    assert ns_steps <= owners_ns, ns_steps - owners_ns
    assert user_steps <= owners_user, user_steps - owners_user
    assert user_steps <= ns_steps
    # every census row is owned by a saga step in the scope it is counted in
    for sub in erasure_census._CENSUS:
        if sub.ns_step in ns_steps:
            assert sub.table in erasure_census.census_tables("namespace")
            assert (sub.user_step is not None) == (
                sub.table in erasure_census.census_tables("user_id")
            )
