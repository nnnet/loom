"""The learnings queue's Postgres erasure step, `pg_learnings.delete`
(server/erasure/store/steps_pg.py): where it runs in the saga and under which authority,
its pages (keys read with no transaction open, deleted by key in a transaction under the
org's definition lock held alone, at most 1000 rows a table), its ClickHouse read of the
reports outside every transaction, its census, and the table's migration
(schemas/pg_migrations/052_learnings.sql). What its statements do to rows is in
tests/integration/test_pg_learnings_erasure.py."""

from __future__ import annotations

import asyncio
import contextlib
import re
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any
from uuid import UUID

import pytest

from server.core import ch_params, jobs, lease_writes, leases, pg
from server.erasure.app import saga_steps
from server.erasure.store import census, steps_pg
from server.memory.domain.assistant_rules import SOURCE_KIND as ASSISTANT_RULE_KIND
from server.memory.domain.curator import REPORT_SOURCE_PREFIX
from server.memory.domain.definitions import CURATOR_DRAFT_KIND, PRIVATE_CANDIDATE_KINDS

MIGRATION = Path(__file__).resolve().parents[2] / "schemas/pg_migrations/052_learnings.sql"
STEP = "pg_learnings.delete"
BATCH = steps_pg._LEARNINGS_BATCH


@pytest.mark.parametrize("steps", [saga_steps.USER_STEPS, saga_steps.NAMESPACE_STEPS])
def test_the_step_follows_the_clickhouse_learnings_step_under_postgres_only(
    steps: tuple[tuple[str, Any], ...], monkeypatch: pytest.MonkeyPatch
) -> None:
    """After the reports' step, whose deletions the user scope reads, and after the
    ClickHouse step, which deletes the rows a boot's copy would read."""
    names = [s[0] for s in steps]
    assert names.index("knowledge_reports.delete") < names.index(STEP)
    assert names.index("learnings_queue.delete") + 1 == names.index(STEP)
    assert STEP in saga_steps.PG_ONLY_STEPS
    monkeypatch.setattr(pg, "enabled", lambda: True)
    assert STEP in [s[0] for s in saga_steps.authority_steps(steps)]
    monkeypatch.setattr(pg, "enabled", lambda: False)
    assert STEP not in [s[0] for s in saga_steps.authority_steps(steps)]


class _Conn:
    """A dedicated connection that records each statement, whether a transaction was open,
    and answers reads from scripted pages, matched by the start of their SQL."""

    def __init__(self, pages: dict[str, list[list[Any]]]) -> None:
        self.pages = pages
        self.sent: list[tuple[str, tuple[Any, ...], bool]] = []
        self.in_tx = False
        self.transactions: list[list[tuple[str, tuple[Any, ...]]]] = []

    @contextlib.asynccontextmanager
    async def _tx(self) -> AsyncIterator[None]:
        assert not self.in_tx
        self.in_tx = True
        self.transactions.append([])
        try:
            yield
        finally:
            self.in_tx = False

    def transaction(self) -> contextlib.AbstractAsyncContextManager[None]:
        return self._tx()

    def _record(self, sql: str, args: tuple[Any, ...]) -> None:
        self.sent.append((sql, args, self.in_tx))
        if self.in_tx:
            self.transactions[-1].append((sql, args))

    async def fetch(self, sql: str, *args: Any) -> list[Any]:
        self._record(sql, args)
        for start, pages in self.pages.items():
            if sql.startswith(start):
                return pages.pop(0) if pages else []
        raise AssertionError(f"unscripted read: {sql}")

    async def fetchval(self, sql: str, *args: Any) -> Any:
        self._record(sql, args)
        return 1 if "DELETE" in sql else 0

    async def execute(self, sql: str, *args: Any) -> str:
        self._record(sql, args)
        return "OK"


def _run(monkeypatch: pytest.MonkeyPatch, conn: _Conn, held: set[tuple[str, str]]) -> list[Any]:
    """Route the step to `conn`, its ClickHouse reports read to `held`, record each writer
    fence it takes among its statements (`FENCE`), and refuse any other lease: what each
    reports read was given and whether a transaction was open."""
    reads: list[Any] = []

    @contextlib.asynccontextmanager
    async def _fence(names: list[str], **kw: Any) -> AsyncIterator[Any]:
        assert not kw, kw  # no wait: a review's fence fails the step, which runs again
        conn.sent.append(("FENCE", tuple(names), conn.in_tx))
        yield lambda _uncertain: None

    @contextlib.asynccontextmanager
    async def _dedicated(**_: Any) -> AsyncIterator[_Conn]:
        yield conn

    async def _held(org: str, pairs: list[tuple[str, str]]) -> set[tuple[str, str]]:
        reads.append((pairs, conn.in_tx))
        return {p for p in pairs if p in held}

    async def _mark(c: Any, org: str) -> None:
        await c.execute("MARK", org)

    def _no_lease(*_a: Any, **_k: Any) -> Any:
        raise AssertionError("a lease taken")

    monkeypatch.setattr(pg, "dedicated", _dedicated)
    monkeypatch.setattr(steps_pg, "_held_reports", _held)
    monkeypatch.setattr(steps_pg, "_mark_step", _mark)
    monkeypatch.setattr(lease_writes, "fenced", _no_lease)
    monkeypatch.setattr(lease_writes, "fenced_many", _fence)
    monkeypatch.setattr(leases, "holding", _no_lease)
    return reads


def _locked(tx: list[tuple[str, tuple[Any, ...]]]) -> list[tuple[str, tuple[Any, ...]]]:
    """A transaction's statements after its lock, which must open it."""
    assert tx[0][0].startswith("SET LOCAL lock_timeout"), tx[0]
    assert tx[1] == (f"SELECT pg_advisory_xact_lock({pg.DEFINITION_LOCK_KEY})", ("o",))
    return tx[2:]


def _keys(n: int, start: int = 0) -> list[tuple[UUID, str, str]]:
    return [(UUID(int=start + i), "u", "s") for i in range(n)]


def test_a_namespace_run_reads_each_page_outside_a_transaction_and_deletes_it_by_key(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Supporters, then candidates, of each storable namespace in order: a page of keys
    read with no transaction open, the next read starting after its last key, and one
    transaction per page that takes the lock alone first and deletes those keys. The last
    transaction locks again and marks the step; no read under the lock. Each namespace's
    writer fence is taken once and let go, with no transaction open, before its walk."""
    full, rest = _keys(BATCH), _keys(3, BATCH)
    conn = _Conn(
        {
            "SELECT candidate_id, user_id, session_id FROM loom.learning_supporters": [full, rest],
            "SELECT candidate_id FROM loom.learning_candidates": [[(UUID(int=7),)], []],
        }
    )
    _run(monkeypatch, conn, set())
    names = ["b", "a\x00", "a", "b"]
    asyncio.run(steps_pg.delete_pg_learnings_by_namespace("o", names))

    reads = [
        (sql, args) for sql, args, _ in conn.sent if sql.startswith("SELECT ") and "FROM" in sql
    ]
    assert all(not in_tx for sql, _, in_tx in conn.sent if sql.startswith("SELECT candidate"))
    assert [args for _, args in reads] == [
        ("o", "a"),
        ("o", "a", *full[-1]),  # after the last key of the full page
        ("o", "a"),
        ("o", "b"),
        ("o", "b"),
    ]
    assert "(candidate_id, user_id, session_id) > ($3, $4, $5)" in reads[1][0]
    assert all(f"LIMIT {BATCH}" in sql for sql, _ in reads)
    pages = [_locked(tx) for tx in conn.transactions]
    assert len(pages) == 4  # three pages and the last transaction
    first, second, third, last = pages
    assert first == [
        (steps_pg._DROP_NAMESPACE_SUPPORTERS, ("o", "a", *map(list, zip(*full, strict=True))))
    ]
    assert second[0][1][1] == "a" and len(second[0][1][2]) == 3
    assert third == [(steps_pg._DROP_NAMESPACE_CANDIDATES, ("o", "a", [UUID(int=7)]))]
    assert last == [("MARK", ("o",))]
    fences = [(i, args, in_tx) for i, (sql, args, in_tx) in enumerate(conn.sent) if sql == "FENCE"]
    first_b = next(i for i, (_, args, _) in enumerate(conn.sent) if args[1:2] == ("b",))
    assert fences == [
        (0, ("definition.writer/o/a",), False),
        (first_b - 1, ("definition.writer/o/b",), False),
    ]


def test_a_review_holding_a_namespace_fence_fails_the_step_before_any_delete(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The saga runs the step again, as it runs the ClickHouse step whose fence is busy."""
    conn = _Conn({"SELECT ": []})
    _run(monkeypatch, conn, set())

    def _busy(names: list[str], **_k: Any) -> Any:
        raise lease_writes.FenceUnavailableError("busy", kind="busy")

    monkeypatch.setattr(lease_writes, "fenced_many", _busy)
    with pytest.raises(lease_writes.FenceUnavailableError):
        asyncio.run(steps_pg.delete_pg_learnings_by_namespace("o", ["a"]))
    assert conn.sent == [] and conn.transactions == []


def test_a_user_run_drops_a_page_of_supporters_with_its_counters_and_rules_then_orphan_drafts(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Each page of the user's supporter rows in one transaction under the lock: the
    delete by key, the counters of the candidates it returned, the rules it left with no
    supporter. Then each page of report drafts, read, and checked against ClickHouse,
    with no transaction open; only the drafts whose report is gone are dropped."""
    page = [("a", UUID(int=1), "s1"), ("a", UUID(int=1), "s2")]
    gone = [
        {"namespace": "a", "candidate_id": UUID(int=1), "actor": "w", "confidence": 0.5},
        {"namespace": "a", "candidate_id": UUID(int=1), "actor": "w", "confidence": 0.25},
    ]
    drafts = [
        {"namespace": "a", "candidate_id": UUID(int=5), "source_resource_id": "report:r1"},
        {"namespace": "a", "candidate_id": UUID(int=6), "source_resource_id": "report:r2"},
    ]
    conn = _Conn(
        {
            "SELECT namespace, candidate_id, session_id FROM loom.learning_supporters": [page],
            steps_pg._DROP_SUPPORTERS: [gone],
            steps_pg._REPORT_DRAFTS: [drafts],
        }
    )
    reads = _run(monkeypatch, conn, {("a", "r1")})
    asyncio.run(steps_pg.delete_pg_learnings_by_user("o", "u1"))

    supporters_read = conn.sent[0]
    assert (
        "WHERE org = $1 AND user_id = $2 ORDER BY namespace, candidate_id, session_id"
        in (supporters_read[0])
    )
    assert supporters_read[1:] == (("o", "u1"), False)
    supporters, drafts_tx, last = (_locked(tx) for tx in conn.transactions)
    assert supporters == [
        (steps_pg._DROP_SUPPORTERS, ("o", "u1", ["a", "a"], [UUID(int=1)] * 2, ["s1", "s2"])),
        (
            steps_pg._SUPPORT_DOWN,
            ("o", "u1", ["a", "a"], [UUID(int=1)] * 2, ["w", "w"], [0.5, 0.25]),
        ),
        (steps_pg._DROP_UNBACKED_RULES, ("o", ["a", "a"], [UUID(int=1)] * 2)),
    ]
    assert reads == [([("a", "r1"), ("a", "r2")], False)]
    assert drafts_tx == [(steps_pg._DROP_ORPHAN_DRAFTS, ("o", ["a"], [UUID(int=6)]))]
    assert last == [("MARK", ("o",))]
    # A user's erasure deletes no namespace fact: it waits for no review.
    assert not [s for s in conn.sent if s[0] == "FENCE"]
    assert not any(in_tx for sql, _, in_tx in conn.sent if sql == steps_pg._REPORT_DRAFTS)


def test_a_run_whose_scope_holds_nothing_still_locks_and_marks(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A writer that held the lock when the erasure began has committed before the
    census counts, though no page took the lock."""
    for run in (
        steps_pg.delete_pg_learnings_by_user("o", "u1"),
        steps_pg.delete_pg_learnings_by_namespace("o", "a"),
    ):
        conn = _Conn(
            {"SELECT ": [], steps_pg._REPORT_DRAFTS: []},
        )
        _run(monkeypatch, conn, set())
        assert asyncio.run(run) == 0
        assert [_locked(tx) for tx in conn.transactions] == [[("MARK", ("o",))]]


def test_the_reports_read_binds_pairs_cut_to_one_parameter_in_sequence(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.core import ch

    sent: list[tuple[list[tuple[str, str]], bool]] = []

    class _CH:
        async def query_all(self, sql: str, params: dict[str, Any]) -> list[dict[str, str]]:
            assert "FROM loom.knowledge_reports" in sql and "FINAL" not in sql
            sent.append((params["pairs"], ch.sequential_reads_active()))
            return [{"namespace": ns, "report_id": r} for ns, r in params["pairs"][:1]]

    monkeypatch.setattr(ch, "get_client", lambda: _CH())
    pairs = [("ns", f"{i:0>40}") for i in range(3000)]
    held = asyncio.run(steps_pg._held_reports("o", pairs))
    assert len(sent) > 1
    assert all(seq and ch_params.fits(part) for part, seq in sent)
    assert [p for part, _ in sent for p in part] == pairs
    assert held == {part[0] for part, _ in sent}


@pytest.mark.parametrize("bad", ["u\x00", "u\ud800"])
def test_an_org_or_namespace_postgres_cannot_store_sends_no_statement(
    monkeypatch: pytest.MonkeyPatch, bad: str
) -> None:
    def _never(*_a: Any, **_k: Any) -> Any:
        raise AssertionError("sent to Postgres")

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg, "dedicated", _never)

    async def _check() -> None:
        assert await steps_pg.delete_pg_learnings_by_user(bad, "u") == 0
        assert await steps_pg.delete_pg_learnings_by_namespace("o", [bad]) == 0
        assert await steps_pg.delete_pg_learnings_by_namespace(bad, "n") == 0
        for residue in (
            await steps_pg.pg_residue(bad, "user_id", "u"),
            await steps_pg.pg_residue("o", "namespace", [bad]),
        ):
            assert residue["pg:loom.learning_candidates"] == 0
            assert residue["pg:loom.learning_supporters"] == 0

    asyncio.run(_check())


@pytest.mark.parametrize("bad", ["u\x00", "u\ud800"])
def test_a_user_id_postgres_cannot_store_still_takes_and_counts_the_orphan_drafts(
    monkeypatch: pytest.MonkeyPatch, bad: str
) -> None:
    """Postgres holds no supporter row of such a user, but ClickHouse held the user's
    reports, which the reports' step deleted: the step and the census still take and count
    the drafts that answered them, and no statement names the user."""
    drafts = [{"namespace": "a", "candidate_id": UUID(int=1), "source_resource_id": "report:r1"}]
    conn = _Conn({steps_pg._REPORT_DRAFTS: [drafts, drafts]})
    _run(monkeypatch, conn, set())
    monkeypatch.setattr(pg, "enabled", lambda: True)

    residue = asyncio.run(steps_pg.pg_residue("o", "user_id", bad))
    zero = dict.fromkeys(steps_pg.pg_census("user_id"), 0)
    assert residue == {**zero, "pg:loom.learning_candidates": 1}
    assert asyncio.run(steps_pg.delete_pg_learnings_by_user("o", bad)) == 1

    assert not [sql for sql, args, _ in conn.sent if bad in args]
    drafts_tx, last = (_locked(tx) for tx in conn.transactions)
    assert drafts_tx == [(steps_pg._DROP_ORPHAN_DRAFTS, ("o", ["a"], [UUID(int=1)]))]
    assert last == [("MARK", ("o",))]


def test_the_census_counts_both_tables_in_both_scopes_for_the_step(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    tables = ("pg:loom.learning_candidates", "pg:loom.learning_supporters")
    assert all(steps_pg.PG_CENSUS[t] == STEP for t in tables)
    assert all(t.removeprefix("pg:") in steps_pg.PG_IN_USE_TABLES for t in tables)
    monkeypatch.setattr(pg, "enabled", lambda: True)
    for scope in ("namespace", "user_id"):
        assert set(census.step_owners(scope)[STEP]) == set(tables)


def test_a_users_residue_counts_their_supporters_and_the_orphan_drafts(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A candidate has no user column: a user's scope counts the drafts whose report is
    gone, by the step's own reader, and the user's supporter rows by `user_id`."""
    drafts = [
        {"namespace": "a", "candidate_id": UUID(int=i), "source_resource_id": f"report:r{i}"}
        for i in range(3)
    ]
    conn = _Conn({steps_pg._REPORT_DRAFTS: [drafts]})
    _run(monkeypatch, conn, {("a", "r0")})
    monkeypatch.setattr(pg, "enabled", lambda: True)
    out = asyncio.run(steps_pg.pg_residue("o", "user_id", "u1"))
    assert out["pg:loom.learning_candidates"] == 2
    counts = [sql for sql, _, _ in conn.sent if "learning_" in sql and "count(*)" in sql]
    assert counts == [
        "SELECT count(*) FROM loom.learning_supporters WHERE org = $1 AND user_id = $2"
    ]


def test_a_namespaces_residue_counts_both_tables_and_jobs_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A namespace scope counts both tables by namespace, reads no curator draft, and
    counts the jobs through their own statement alone."""
    conn = _Conn({})
    _run(monkeypatch, conn, set())
    monkeypatch.setattr(pg, "enabled", lambda: True)
    asyncio.run(steps_pg.pg_residue("o", "namespace", ["a"]))
    counts = [sql for sql, _, _ in conn.sent if "count(*) FROM loom." in sql]
    assert [c for c in counts if "learning_" in c] == [
        f"SELECT count(*) FROM loom.{t} WHERE org = $1 AND namespace = ANY($2::text[])"
        for t in ("learning_candidates", "learning_supporters")
    ]
    assert [c for c in counts if "FROM loom.jobs " in c] == [jobs.NAMESPACE_RESIDUE]


def _indexes(table: str) -> list[str]:
    return re.findall(
        rf"CREATE INDEX IF NOT EXISTS \w+\s+ON loom\.{table} [^;]+;", MIGRATION.read_text()
    )


def test_the_partial_indexes_spell_the_domain_kinds() -> None:
    """A partial index serves a statement only when the statement spells its predicate."""
    text = " ".join(" ".join(_indexes("learning_candidates")).split())
    kinds = ", ".join(f"'{k}'" for k in PRIVATE_CANDIDATE_KINDS)
    assert f"source_kind IN ({kinds})" in text
    assert text.count(f"source_kind = '{CURATOR_DRAFT_KIND}'") == 3
    report = f"source_resource_id LIKE '{REPORT_SOURCE_PREFIX}%'"
    assert report in text and report in steps_pg._REPORT_DRAFTS
    assert f"source_kind = '{CURATOR_DRAFT_KIND}' AND proposed_value <> ''" in (
        steps_pg._REPORT_DRAFTS
    )
    assert f"c.source_kind = '{ASSISTANT_RULE_KIND}'" in steps_pg._DROP_UNBACKED_RULES


def test_a_counter_update_can_be_a_hot_update() -> None:
    """No index of the candidates names a support counter, and the table leaves room on
    its pages and is vacuumed by fixed counts, inserts included."""
    text = MIGRATION.read_text()
    created = text[text.index("CREATE TABLE IF NOT EXISTS loom.learning_candidates") :]
    settings = created[created.index(") WITH (") : created.index(");")]
    for setting in (
        "fillfactor = 80",
        "autovacuum_vacuum_scale_factor = 0",
        "autovacuum_vacuum_threshold = 1000",
        "autovacuum_vacuum_insert_scale_factor = 0",
        "autovacuum_vacuum_insert_threshold = 1000",
    ):
        assert setting in settings
    indexes = _indexes("learning_candidates")
    assert len(indexes) == 8
    assert not [i for i in indexes if "support_" in i]
