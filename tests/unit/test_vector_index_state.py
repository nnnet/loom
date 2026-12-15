"""The state of a namespace's document vector index (`loom.chunk_vector_state`): who
writes each slot, which row of a slot is the one read, and the statements that write
and read it, run on clickhouse-local against the table as schemas/schema.sql has it.

A defect these fail on: a second writer of a slot, a state write outside the store
module, a state write that leaves a column of the table to its default, a method that
an older row turns back on, a second reset that ClickHouse drops as a duplicate of the
first, a reset or a method that loses to an older one written by a clock that is ahead,
a cache check that counts the asking namespace's own graph or one turned off, an erasure
that drops a partition while a fill statement can still commit, and a fleet gate that
names another migration. Under the Postgres authority (`pg_state`): a reset that locks
its rows in the database's collation order, a computed state, stamp, wait or graph size
that differs from what ClickHouse's statement gives on the same rows, a detail value
Postgres refuses, a statement sent for a name Postgres cannot store, a Postgres
statement that writes a slot it does not name, and a caller of the document index's
org state that reads more than its namespace, slot and value columns.
"""

from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any

import pytest

from server.core import pg
from server.core.vectors.index import domain as vi
from server.core.vectors.index import pg_state
from server.core.vectors.index import state as index_state
from server.knowledge.domain import vector_index as docs
from server.knowledge.domain.vector_index import DOCUMENT_INDEX
from server.knowledge.store import vector_index as repo
from tests.unit.clickhouse_local import CLICKHOUSE, ddl, run
from tests.unit.schema_ddl import column_names

ROOT = Path(__file__).resolve().parents[2]
S = index_state.sql(DOCUMENT_INDEX)

# Each slot's writer, and the only modules under server/ that may call it. The purge slots'
# Postgres statements, `write_purge` and `write_purge_due`, have names of their own: core's
# state module sends the document index's purge requests to them under its authority.
SLOT_WRITERS: dict[str, dict[str, set[str]]] = {
    # the op that sets a namespace's document method, and the memory index's selection;
    # core's state module sends the document index's to Postgres under its authority
    vi.METHOD: {
        "write_method": {
            "server/core/vectors/index/state.py",
            "server/knowledge/app/vector_search_option.py",
            "server/memory/app/vector_index_build.py",
        }
    },
    vi.RESET: {
        # the two statements, called by the app module that owns the slot
        "write_reset": {"server/core/vectors/index/state.py"},
        "write_reset_every_index": {"server/core/vectors/index/state.py"},
        # an erasure's step, a write, a move or a restore that raced an erasure, and
        # the op that sets the method, before its `hnsw` row
        "request_reset": {
            "server/erasure/app/saga_steps.py",
            "server/knowledge/app/chunk_writes.py",
            "server/knowledge/app/vector_search_option.py",
            "server/memory/app/vector_index_build.py",
        },
        # the embedding rebuild's publication
        "request_reset_every_index": {"server/insights/app/provider_rebuild_backend.py"},
    },
    # the index build, which alone says what an index is; core's state module sends the
    # document index's to Postgres under its authority
    vi.BUILD: {
        "write_build": {
            "server/core/vectors/index/build.py",
            "server/core/vectors/index/state.py",
        }
    },
    # a redaction and a refusal cleanup that deleted search documents, and the purges of
    # documents and decisions asked to finish now
    vi.PURGE: {
        "request_purge": {
            "server/memory/store/redaction.py",
            "server/memory/store/refusals.py",
            "server/knowledge/store/document_purge.py",
            "server/memory/store/decision_purge.py",
        },
        "write_purge": {"server/core/vectors/index/state.py"},
    },
    # the automatic purges of documents and decisions, which share a window's rebuild
    vi.PURGE_DUE: {
        "request_purge_within": {
            "server/knowledge/store/document_purge.py",
            "server/memory/store/decision_purge.py",
        },
        "write_purge_due": {"server/core/vectors/index/state.py"},
    },
    # the memory index's selection
    vi.SIZE: {"write_size": {"server/memory/app/vector_index_build.py"}},
}
# The module that renders every statement on a state table, and the one that renders the
# document index's statements on its Postgres table.
STORE = "server/core/vectors/index/state.py"
PG_STORE = "server/core/vectors/index/pg_state.py"


def _sources() -> dict[str, str]:
    return {
        str(p.relative_to(ROOT)): p.read_text() for p in sorted((ROOT / "server").rglob("*.py"))
    }


def test_each_slot_has_its_writers() -> None:
    """Only the listed modules call each slot's writer (a name covers the writer of either
    store where `pg_state` names it as `state` does, and a slot lists a Postgres writer of
    another name under its own), every statement that writes the table is rendered by core's
    state module (in Postgres, by its Postgres module), and none of them writes another
    slot."""
    sources = _sources()
    assert set(SLOT_WRITERS) == set(vi.SLOTS)
    for writers in SLOT_WRITERS.values():
        for name, allowed in writers.items():
            call = re.compile(rf"(?<![\w.])(?:\w+\.)*{name}\(")
            callers = {
                path
                for path, text in sources.items()
                if any(
                    call.search(line) and not line.lstrip().startswith(("async def ", "def "))
                    for line in text.splitlines()
                )
            }
            assert callers == allowed, name
    writing = {
        path
        for path, text in sources.items()
        if re.search(r"INSERT\s+INTO\s+loom\.chunk_vector_state\b", text)
        or re.search(r"""insert\(\s*["']loom\.chunk_vector_state["']""", text)
    }
    assert writing == {PG_STORE}
    inserts = {
        S.write_method: vi.METHOD,
        S.write_reset: vi.RESET,
        S.write_reset_every_index: vi.RESET,
        S.write_build: vi.BUILD,
        S.write_purge: vi.PURGE,
        S.write_purge_due: vi.PURGE_DUE,
        S.write_size: vi.SIZE,
    }
    assert all(s.startswith("INSERT INTO loom.chunk_vector_state ") for s in inserts)
    assert len(inserts) == (ROOT / STORE).read_text().count('f"INSERT INTO {t} ')
    for statement, slot in inserts.items():
        # the slot is a literal of the statement, and the version is ClickHouse's clock
        written = statement.split(" FROM ")[0]
        assert f", '{slot}', " in written and "now64(3)" in statement
        assert not any(f"'{other}'" in written for other in vi.SLOTS if other != slot)
    # Postgres: one statement per slot, and the postings' two (tests/unit/
    # test_chunk_terms_worker.py pins their slots); none takes the slot as a parameter.
    # Beside them, the boot's copy inserts the rows ClickHouse held and its marker row.
    pg_inserts = {
        pg_state.WRITE_METHOD: vi.METHOD,
        pg_state.WRITE_RESET: vi.RESET,
        pg_state.WRITE_RESET_EVERY_INDEX: vi.RESET,
        pg_state.WRITE_BUILD: vi.BUILD,
        pg_state.WRITE_PURGE: vi.PURGE,
        pg_state.WRITE_PURGE_DUE: vi.PURGE_DUE,
    }
    statements = {
        v
        for name, v in vars(pg_state).items()
        if not name.startswith("_") and isinstance(v, str) and v.startswith("INSERT INTO ")
    }
    copy = {pg_state.COPY_ROWS, pg_state.OPEN_COPY}
    assert statements == set(pg_inserts) | {pg_state.WRITE_TERMS, pg_state.WRITE_TERMS_RESET} | copy
    for statement, slot in pg_inserts.items():
        written = statement.split(" FROM ")[0]
        assert f", '{slot}', " in written and "clock_timestamp()" in statement
        assert not any(f"'{other}'" in written for other in vi.SLOTS if other != slot)


def test_the_fleet_gate_names_its_migration_file() -> None:
    creates = re.compile(r"CREATE TABLE IF NOT EXISTS loom\.chunk_vector_state\b")
    files = [
        f.name
        for f in sorted((ROOT / "schemas" / "migrations").glob("*.sql"))
        if creates.search(f.read_text())
    ]
    assert files == [f"{DOCUMENT_INDEX.migration:03d}_chunk_vector_state.sql"]


def test_the_indexed_namespaces_are_those_whose_method_row_says_hnsw() -> None:
    rows = [
        {"namespace": "a", "slot": "method", "value": "hnsw"},
        {"namespace": "b", "slot": "method", "value": "brute_force"},
        {"namespace": "c", "slot": "reset", "value": "hnsw"},  # another slot's value
        {"namespace": "d", "slot": "build", "value": "ready"},
    ]
    assert vi.indexed_namespaces(rows) == frozenset({"a"})
    assert vi.indexed_namespaces([]) == frozenset()


needs_clickhouse = pytest.mark.skipif(CLICKHOUSE is None, reason="needs the clickhouse binary")

_METHOD_ROW = (
    "INSERT INTO loom.chunk_vector_state (org, namespace, slot, value, written_at) "
    "SELECT {org:String}, {ns:String}, 'method', {value:String}, "
    "now64(3) + toIntervalSecond({at:Int32})"
)
_BUILD_ROW = (
    "INSERT INTO loom.chunk_vector_state (org, namespace, slot, value, detail, written_at) "
    "SELECT {org:String}, {ns:String}, 'build', 'building', {detail:String}, now64(3)"
)
_FILL_STARTED = "SELECT toString(now64(3, 'UTC') - toIntervalSecond({ago:Int32})) AS t"


class _Local:
    """The table kept under `path`, each statement a clickhouse-local run."""

    def __init__(self, path: Path) -> None:
        self.path = path
        run([ddl("chunk_vector_state")], "SELECT 1", path=path)

    def run(self, sql: str, **params: Any) -> list[dict[str, Any]]:
        return run([], sql, params, path=self.path)

    def state(self, org: str = "o") -> dict[tuple[str, str], dict[str, Any]]:
        return {(r["namespace"], r["slot"]): r for r in self.run(S.state, org=org)}


@needs_clickhouse
def test_the_newest_row_of_a_slot_wins(tmp_path: Path) -> None:
    """A method set to `hnsw` and then to `brute_force` reads `brute_force`, whatever
    order the rows were inserted in; another org's rows are not read."""
    ch = _Local(tmp_path)
    ch.run(_METHOD_ROW, org="o", ns="a", value="brute_force", at=0)
    ch.run(_METHOD_ROW, org="o", ns="a", value="hnsw", at=-60)  # older, inserted later
    ch.run(_METHOD_ROW, org="o", ns="b", value="brute_force", at=-60)
    ch.run(_METHOD_ROW, org="o", ns="b", value="hnsw", at=0)
    ch.run(_METHOD_ROW, org="other", ns="a", value="hnsw", at=0)

    rows = ch.run(S.state, org="o")
    assert sorted((r["namespace"], r["value"]) for r in rows) == [
        ("a", "brute_force"),
        ("b", "hnsw"),
    ]
    assert vi.indexed_namespaces(rows) == frozenset({"b"})


@needs_clickhouse
def test_a_repeated_reset_lands_with_a_newer_time(tmp_path: Path) -> None:
    """Two resets with the same reason are two requests: the second is not dropped as
    a duplicate of the first, and its time is ClickHouse's, later than the first's."""
    ch = _Local(tmp_path)
    reset = {"org": "o", "ns": ["a", "b"], "detail": '{"reason": "erasure"}', "actor": "x"}
    ch.run(S.write_reset, **reset)
    first = ch.state()
    assert set(first) == {("a", "reset"), ("b", "reset")}
    assert first[("a", "reset")]["value"] == ""
    assert first[("a", "reset")]["detail"] == '{"reason": "erasure"}'

    ch.run(S.write_reset, **reset)
    second = ch.state()
    for key in first:
        assert second[key]["written_at"] > first[key]["written_at"], key
    (count,) = ch.run("SELECT count() AS n FROM loom.chunk_vector_state WHERE org = 'o'")
    assert int(count["n"]) == 4


@needs_clickhouse
def test_an_erasures_pending_drop_is_found_until_its_second_reset(tmp_path: Path) -> None:
    ch = _Local(tmp_path)
    reset = {"org": "o", "ns": ["a", "b"], "actor": "process:erasure"}
    ch.run(S.write_reset, **reset, detail='{"drop": "pending", "reason": "erasure"}')
    ch.run(S.write_reset, org="o", ns=["c"], actor="w", detail='{"reason": "erasure"}')
    assert [r["namespace"] for r in ch.run(S.pending_drops, org="o")] == ["a", "b"]
    assert ch.run(S.pending_drops, org="other") == []

    # No other request is written over a drop that is still to come: the erasure's
    # resume finds its namespaces by the row, and its second reset is the later one.
    ch.run(_METHOD_ROW, org="o", ns="a", value="hnsw", at=0)
    ch.run(S.write_reset, org="o", ns=["a", "c"], actor="w", detail='{"reason": "erasure"}')
    ch.run(S.write_reset_every_index, detail='{"reason": "reembed"}', actor="r")
    assert [r["namespace"] for r in ch.run(S.pending_drops, org="o")] == ["a", "b"]
    (count,) = ch.run(
        "SELECT count() AS n FROM loom.chunk_vector_state "
        "WHERE org = 'o' AND namespace = 'c' AND slot = 'reset'"
    )
    assert int(count["n"]) == 2  # the namespace with no drop to come took its row

    ch.run(S.write_reset, **reset, detail='{"drop": "done", "reason": "erasure"}')
    assert ch.run(S.pending_drops, org="o") == []
    ch.run(S.write_reset_every_index, detail='{"reason": "reembed"}', actor="r")
    assert ch.state()[("a", "reset")]["detail"] == '{"reason": "reembed"}'


_RESET_AHEAD = (
    "INSERT INTO loom.chunk_vector_state (org, namespace, slot, detail, actor, written_at) "
    "SELECT {org:String}, arrayJoin({ns:Array(String)}), 'reset', {detail:String}, 'ahead', "
    "now64(3) + toIntervalHour(1)"
)


@needs_clickhouse
def test_a_reset_replaces_one_written_by_a_clock_that_is_ahead(tmp_path: Path) -> None:
    """The replica that runs a reset can be behind the one that wrote the slot's newest
    row. The later request still wins: an erasure's second reset ends its pending drop,
    and a rebuild's reset is the one read after it."""
    ch = _Local(tmp_path)
    pending, done = (
        '{"drop": "pending", "reason": "erasure"}',
        '{"drop": "done", "reason": "erasure"}',
    )
    ch.run(_METHOD_ROW, org="o", ns="a", value="hnsw", at=0)
    ch.run(_RESET_AHEAD, org="o", ns=["a", "b"], detail=pending)
    ch.run(_RESET_AHEAD, org="other", ns=["c"], detail=pending)  # another org's slot
    ahead = ch.state()[("a", "reset")]["written_at"]

    ch.run(S.write_reset, org="o", ns=["a", "b", "c"], actor="x", detail=done)

    assert ch.run(S.pending_drops, org="o") == []
    state = ch.state()
    assert {state[(ns, "reset")]["detail"] for ns in ("a", "b", "c")} == {done}
    assert state[("a", "reset")]["written_at"] > ahead
    assert state[("c", "reset")]["written_at"] < ahead  # no reset before it: the clock's time
    assert [r["namespace"] for r in ch.run(S.pending_drops, org="other")] == ["c"]

    ch.run(S.write_reset_every_index, detail='{"reason": "reembed"}', actor="r")
    after = ch.state()[("a", "reset")]
    assert after["detail"] == '{"reason": "reembed"}'
    assert after["written_at"] > state[("a", "reset")]["written_at"]


def test_a_state_write_names_every_column_of_the_table() -> None:
    """Under `FINAL` the newest row of a slot is served whole, so a write that left a
    column out would land that column's default over the value the slot held."""
    named = re.findall(r"\w+", index_state._STATE_COLUMNS)
    assert named == column_names("chunk_vector_state")
    for statement in (S.write_method, S.write_reset, S.write_reset_every_index):
        assert statement.startswith(
            f"INSERT INTO loom.chunk_vector_state {index_state._STATE_COLUMNS} "
        )


def test_the_index_columns_are_listed_once() -> None:
    """The batch insert and the two statements that copy inside ClickHouse name the
    same columns, in the table's order."""
    assert repo._INDEX_COLUMNS == f"({', '.join(docs.INDEX_COLUMNS)})"
    assert list(docs.INDEX_COLUMNS) == column_names("chunk_vectors")
    for statement in (repo.COPY_REVISION, repo.FILL_VERSIONS):
        assert statement.startswith(f"INSERT INTO loom.chunk_vectors {repo._INDEX_COLUMNS} ")


@needs_clickhouse
def test_an_embedding_rebuild_resets_every_namespace_whose_method_is_hnsw(tmp_path: Path) -> None:
    ch = _Local(tmp_path)
    ch.run(_METHOD_ROW, org="o", ns="a", value="hnsw", at=0)
    ch.run(_METHOD_ROW, org="o", ns="b", value="hnsw", at=-60)
    ch.run(_METHOD_ROW, org="o", ns="b", value="brute_force", at=0)  # turned off since
    ch.run(_METHOD_ROW, org="p", ns="a", value="hnsw", at=0)

    ch.run(S.write_reset_every_index, detail='{"reason": "reembed"}', actor="r")

    resets = ch.run(
        "SELECT org, namespace, detail, actor FROM loom.chunk_vector_state FINAL "
        "WHERE slot = 'reset' ORDER BY org, namespace"
    )
    assert resets == [
        {"org": "o", "namespace": "a", "detail": '{"reason": "reembed"}', "actor": "r"},
        {"org": "p", "namespace": "a", "detail": '{"reason": "reembed"}', "actor": "r"},
    ]


@needs_clickhouse
def test_the_wait_is_what_is_left_of_the_fill_limit(tmp_path: Path) -> None:
    """On ClickHouse's clock: nothing with no build row, nothing when the last fill
    started longer ago than a fill statement may run, the rest of the limit otherwise,
    and the whole limit when the fill start cannot be read."""
    ch = _Local(tmp_path)

    def wait(*namespaces: str) -> float:
        (row,) = ch.run(S.fill_wait, org="o", ns=list(namespaces))
        return int(row["wait_ms"] or 0) / 1000

    def build(namespace: str, ago: int | None, raw: str = "") -> None:
        started = raw or ch.run(_FILL_STARTED, ago=ago)[0]["t"]
        detail = json.dumps({vi.FILL_STARTED_AT: started} if ago != -1 else {})
        ch.run(_BUILD_ROW, org="o", ns=namespace, detail=detail)

    assert wait("a", "b") == 0.0  # no build row at all
    build("idle", -1)  # a build that never filled
    assert wait("idle") == 0.0
    build("old", vi.FILL_TIME_LIMIT_SECONDS + 60)
    assert wait("old") == 0.0
    build("recent", 80)
    assert 30.0 <= wait("recent") <= 40.0
    assert 30.0 <= wait("old", "recent", "idle") <= 40.0  # the longest of the scope
    assert wait("old") == 0.0  # another namespace's fill is not waited for
    build("garbled", None, raw="not a time")
    assert wait("garbled") == float(vi.FILL_TIME_LIMIT_SECONDS)
    ch.run(_BUILD_ROW, org="other", ns="old", detail=ch.state()[("recent", "build")]["detail"])
    assert wait("old") == 0.0  # another org's build of the same namespace name


_METHOD_AHEAD = _METHOD_ROW.replace("toIntervalSecond({at:Int32})", "toIntervalHour({at:Int32})")


@needs_clickhouse
def test_a_method_set_replaces_the_one_held_whatever_clock_wrote_it(tmp_path: Path) -> None:
    """The op's `method` row is newer than the row the namespace holds, also one a
    replica whose clock is ahead wrote, and a method set twice is two rows: the second
    is not dropped as a duplicate of the first. Another namespace's and another org's
    rows are neither read nor replaced."""
    ch = _Local(tmp_path)
    ch.run(_METHOD_AHEAD, org="o", ns="a", value="hnsw", at=1)
    ch.run(_METHOD_AHEAD, org="other", ns="a", value="hnsw", at=1)
    ahead = ch.state()[("a", "method")]["written_at"]

    ch.run(S.write_method, org="o", ns="a", value="brute_force", actor="user:ada")
    ch.run(S.write_method, org="o", ns="b", value="hnsw", actor="user:ada")

    state = ch.state()
    assert state[("a", "method")]["value"] == "brute_force"
    assert state[("b", "method")]["value"] == "hnsw"
    assert state[("a", "method")]["written_at"] > ahead > state[("b", "method")]["written_at"]
    assert ch.state("other")[("a", "method")]["value"] == "hnsw"
    ch.run(S.write_method, org="o", ns="a", value="brute_force", actor="user:ada")
    written = ch.run(
        "SELECT value, actor, detail FROM loom.chunk_vector_state "
        "WHERE org = 'o' AND namespace = 'a' AND slot = 'method' ORDER BY written_at"
    )
    assert written == [
        {"value": "hnsw", "actor": "", "detail": "{}"},
        {"value": "brute_force", "actor": "user:ada", "detail": "{}"},
        {"value": "brute_force", "actor": "user:ada", "detail": "{}"},
    ]


_GRAPH_ROW = (
    "INSERT INTO loom.chunk_vector_state (org, namespace, slot, value, detail, written_at) "
    "SELECT {org:String}, {ns:String}, 'build', {value:String}, {detail:String}, now64(3)"
)


@needs_clickhouse
def test_the_other_graphs_are_the_ready_indexes_of_every_other_namespace(tmp_path: Path) -> None:
    """The room in the index cache that is taken: the graphs of the namespaces whose
    method is `hnsw` and whose index is ready, or has been and is catching up, in every
    org. The asking namespace's own graph, an index that was never ready and one whose
    method was turned off take none."""
    ch = _Local(tmp_path)
    ready_at = ch.run(_FILL_STARTED, ago=60)[0]["t"]

    def index(org: str, ns: str, value: str, graph: int, *, was_ready: bool = False) -> None:
        detail: dict[str, Any] = {"graph_bytes": graph}
        if was_ready:
            detail[vi.READY_AT] = ready_at
        ch.run(_METHOD_ROW, org=org, ns=ns, value="hnsw", at=0)
        ch.run(_GRAPH_ROW, org=org, ns=ns, value=value, detail=json.dumps(detail))

    def others(org: str, ns: str) -> int:
        (row,) = ch.run(S.other_graph_bytes, org=org, ns=ns)
        return int(row["bytes"] or 0)

    assert others("o", "mine") == 0  # an empty table sums to nothing
    index("o", "mine", "ready", 1)
    index("o", "ready", "ready", 10, was_ready=True)
    index("p", "ready", "ready", 100)  # another org's index shares the cache
    index("o", "catching-up", "building", 1000, was_ready=True)
    index("o", "building", "building", 10_000)
    index("o", "failed", "failed", 100_000)
    index("o", "off", "ready", 1_000_000)
    ch.run(_METHOD_ROW, org="o", ns="off", value="brute_force", at=1)

    assert others("o", "mine") == 1110
    assert others("o", "ready") == 1101
    assert others("p", "mine") == 1111  # the same name in another org is another namespace


@needs_clickhouse
def test_the_build_state_holds_when_the_build_row_was_written(tmp_path: Path) -> None:
    ch = _Local(tmp_path)
    ch.run(_METHOD_ROW, org="o", ns="a", value="hnsw", at=0)
    (row,) = ch.run(S.build_state, org="o", ns="a")
    assert vi.index_state(row).build_written_at is None

    ch.run(_BUILD_ROW, org="o", ns="a", detail="{}")
    (row,) = ch.run(S.build_state, org="o", ns="a")
    written = ch.state()[("a", "build")]["written_at"]
    assert str(vi.index_state(row).build_written_at)[:19] == str(written)[:19]


# --- The state under the Postgres authority ---

NOW_MS = 1_800_000_000_000


def test_a_postgres_reset_locks_its_rows_in_the_byte_order_of_the_key() -> None:
    """Two resets that share rows take their row locks in one order whatever the
    database's collation, so they queue instead of deadlocking; a held reset is kept
    by containment, which is never NULL (tests/integration/test_chunk_vector_state_pg.py
    runs both)."""
    assert 'ORDER BY ns COLLATE "C"' in pg_state.WRITE_RESET
    every = pg_state.WRITE_RESET_EVERY_INDEX
    assert 'ORDER BY m.org COLLATE "C", m.namespace COLLATE "C"' in every
    for sql in (pg_state.WRITE_RESET, every):
        assert sql.endswith(
            "WHERE EXCLUDED.detail ? 'drop' OR NOT t.detail @> "
            '\'{"drop": "pending", "reason": "erasure"}\'::jsonb'
        )


@needs_clickhouse
def test_a_stamp_reads_as_clickhouse_reads_it() -> None:
    stamps = [
        "2026-03-04 05:06:07.089",  # toString(now64(3, 'UTC')), what every writer stamps
        "2026-03-04 05:06:07",
        "2026-03-04T05:06:07.089Z",
        "",
        "garbage",
        "2026-13-04 05:06:07",
    ]
    rows = run(
        [],
        "SELECT v, toUnixTimestamp64Milli(parseDateTime64BestEffortOrNull(v, 3, 'UTC')) AS ms "
        "FROM (SELECT arrayJoin({vals:Array(String)}) AS v)",
        {"vals": stamps},
    )
    clickhouse = {r["v"]: None if r["ms"] is None else int(r["ms"]) for r in rows}
    assert {v: vi.stamp_ms(v) for v in stamps} == clickhouse
    assert clickhouse["2026-03-04 05:06:07.089"] is not None
    assert vi.stamp_ms(17) is None and vi.stamp_ms(None) is None


@needs_clickhouse
def test_the_graph_bytes_read_as_clickhouse_reads_them() -> None:
    """The whole number the build writes, and values neither store counts."""
    values = [
        "12",
        "0",
        "-3",
        "-3.5",
        '"abc"',
        "true",
        "null",
        "[1]",
        "18446744073709551615",
        "18446744073709551616",  # past an unsigned 64-bit integer
    ]
    rows = run(
        [],
        "SELECT v, JSONExtractUInt(concat('{\"graph_bytes\": ', v, '}'), 'graph_bytes') AS n "
        "FROM (SELECT arrayJoin({vals:Array(String)}) AS v)",
        {"vals": values},
    )
    clickhouse = {r["v"]: int(r["n"]) for r in rows}
    assert {v: vi.graph_bytes(json.loads(v)) for v in values} == clickhouse
    assert vi.graph_bytes(None) == 0  # a build row without the key
    # ClickHouse would read 12 from each; no writer writes either.
    assert vi.graph_bytes("12") == vi.graph_bytes(12.7) == 0


@needs_clickhouse
def test_a_pending_drop_reads_as_clickhouse_reads_it() -> None:
    """A missing or non-string `reason` or `drop` is not pending."""
    details = [
        {"reason": vi.RESET_ERASURE, "drop": vi.DROP_PENDING},
        {"reason": vi.RESET_ERASURE, "drop": vi.DROP_PENDING, "by": "x"},
        {"reason": vi.RESET_ERASURE},
        {"drop": vi.DROP_PENDING},
        {"reason": vi.RESET_ERASURE, "drop": "done"},
        {"reason": [vi.RESET_ERASURE], "drop": vi.DROP_PENDING},
        {"reason": vi.RESET_ERASURE, "drop": None},
        {},
    ]
    texts = [json.dumps(d) for d in details]
    rows = run(
        [],
        f"SELECT detail, {index_state._PENDING_DETAIL} AS pending "
        "FROM (SELECT arrayJoin({vals:Array(String)}) AS detail)",
        {"vals": texts},
    )
    clickhouse = {r["detail"]: bool(r["pending"]) for r in rows}
    assert {t: vi.reset_pending(d) for t, d in zip(texts, details, strict=True)} == clickhouse
    assert [vi.reset_pending(d) for d in details] == [True, True] + [False] * 6


def _ago(ms: int) -> str:
    """A stamp `ms` before NOW_MS, as a writer stamps one."""
    return vi.from_epoch_ms(NOW_MS - ms).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]


def test_the_postgres_rows_read_as_the_build_state() -> None:
    detail = {"reset": NOW_MS - 4_000, "graph_bytes": 7, vi.STARTED_AT: _ago(3_000)}
    pending = {"reason": vi.RESET_ERASURE, "drop": vi.DROP_PENDING}
    rows = [
        {"slot": vi.METHOD, "value": vi.HNSW, "detail": {}, "written_ms": NOW_MS - 5_000},
        {"slot": vi.RESET, "value": "", "detail": pending, "written_ms": NOW_MS - 4_000},
        {"slot": vi.BUILD, "value": vi.BUILDING, "detail": detail, "written_ms": NOW_MS - 1_000},
        {"slot": vi.PURGE, "value": "", "detail": {}, "written_ms": NOW_MS - 2_500},
        {
            "slot": vi.PURGE_DUE,
            "value": "",
            "detail": {"due_at": _ago(-60_000)},
            "written_ms": NOW_MS - 1_500,
        },
    ]
    other = {"slot": vi.RESET, "value": "", "detail": {"reason": 5}, "written_ms": NOW_MS - 2_000}
    unread = {"slot": vi.PURGE_DUE, "value": "", "detail": {"due_at": "x"}, "written_ms": NOW_MS}
    raw = [{"org": "o", "namespace": "a", **r} for r in rows]
    raw.append({"org": "o", "namespace": "b", **other})
    raw.append({"org": "o", "namespace": "c", **unread})
    a, b, c = (vi.index_state(r) for r in vi.build_rows(raw, NOW_MS))

    assert a == vi.IndexState(
        org="o",
        namespace="a",
        method=vi.HNSW,
        method_age_ms=5_000,
        reset=NOW_MS - 4_000,
        reset_pending=True,
        build=vi.BUILDING,
        build_age_ms=1_000,
        detail=detail,
        ages_ms={vi.STARTED_AT: 3_000},
        build_written_at=vi.from_epoch_ms(NOW_MS - 1_000),
        reset_reason=vi.RESET_ERASURE,
        purge_age_ms=2_500,
        purge_due_age_ms=1_500,
        purge_due_past_ms=-60_000,  # the window closes in a minute
    )
    assert b == vi.IndexState("o", "b", "", 0, NOW_MS - 2_000, False, "", 0, {}, {})
    # a close that is no time: the request is read, its close is not
    assert (c.purge_age_ms, c.purge_due_age_ms, c.purge_due_past_ms) == (None, 0, None)
    assert vi.build_rows([], NOW_MS) == []


def test_the_fill_wait_is_what_is_left_of_the_limit_since_the_newest_start() -> None:
    assert vi.fill_wait_ms([], NOW_MS, 60) == 0
    assert vi.fill_wait_ms([_ago(10_000)], NOW_MS, 60) == 50_000
    assert vi.fill_wait_ms([_ago(100_000), _ago(10_000)], NOW_MS, 60) == 50_000
    assert vi.fill_wait_ms([_ago(100_000)], NOW_MS, 60) == 0
    assert vi.fill_wait_ms([_ago(-5_000)], NOW_MS, 60) == 60_000  # a clock that is ahead
    # a start that is no time waits the whole limit
    assert vi.fill_wait_ms(["garbage", _ago(100_000)], NOW_MS, 60) == 60_000
    assert vi.fill_wait_ms([""], NOW_MS, 60) == 60_000


def test_a_detail_keeps_text_postgres_cannot_store_and_refuses_such_a_key() -> None:
    """A cursor or a sampled key copies a chunk key, which may hold a NUL character or
    a lone surrogate: each goes in base64 and comes back exactly."""
    held = {
        "cursor": "doc://a\x00b",
        "sampled": [["k\ud800", 1, 1], ["k", 2, 1]],
        "n": 3,
        "nested": {"c": "\x00", "d": None},
    }
    kept = pg_state.encoded(json.dumps(held))
    text = json.dumps(kept)
    assert "\\u0000" not in text and "\\ud800" not in text  # what jsonb refuses
    assert kept["n"] == 3 and kept["sampled"][1] == ["k", 2, 1]
    assert pg.restore_text(kept) == held
    for refused in ("[1]", '"x"', '{"a\\u0000": 1}', '{"x": [{"\\ud800": 1}]}'):
        with pytest.raises(ValueError):
            pg_state.encoded(refused)


async def test_a_name_postgres_cannot_store_has_no_state_and_sends_nothing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sent: list[tuple[str, tuple[Any, ...]]] = []

    async def record(sql: str, *args: Any) -> list[Any]:
        sent.append((sql, args))
        return []

    monkeypatch.setattr(pg, "fetch", record)
    monkeypatch.setattr(pg, "execute", record)
    bad = "a\x00b"
    assert await pg_state.read_state(bad) == []
    assert await pg_state.org_build_states(bad) == []
    assert await pg_state.build_state("o", bad) == vi.index_state({"org": "o", "namespace": bad})
    assert await pg_state.pending_drops(bad) == []
    assert await pg_state.fill_wait_seconds(bad, None, slot=vi.BUILD, limit_s=60) == 0.0
    assert await pg_state.fill_wait_seconds("o", [bad], slot=vi.BUILD, limit_s=60) == 0.0
    assert await pg_state.read_slots([vi.BUILD], org="o", namespace=bad) == ([], 0)
    await pg_state.write_method(bad, "ns", vi.HNSW, actor="a")
    await pg_state.write_reset("o", [bad], detail="{}", actor="a")
    await pg_state.write_build("o", bad, vi.BUILDING, detail="{}", actor="a")
    await pg_state.write_terms(bad, "ns", "filling", detail="{}", actor="a")
    await pg_state.write_terms_reset("o", bad, actor="a")
    assert sent == []
    with pytest.raises(ValueError):
        await pg_state.read_slots([vi.BUILD], namespace="a")  # a namespace of no org
    assert sent == []

    # the storable names are reset once each, and an actor Postgres cannot store is blank
    await pg_state.write_reset("o", [bad, "b", "b"], detail='{"reason": "x"}', actor="\ud800")
    assert sent == [(pg_state.WRITE_RESET, ("o", ["b"], {"reason": "x"}, ""))]


async def test_the_document_callers_of_the_org_state_read_its_three_columns(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Postgres's read of an org's state returns namespace, slot and value: every caller of
    the document index's cached or fresh rows (the state, the indexed namespaces, the
    pending drop and a purge request's method check) answers on them as on ClickHouse's
    rows, which also hold each detail and version."""
    full = [
        {"namespace": "a", "slot": vi.METHOD, "value": vi.HNSW},
        {"namespace": "a", "slot": vi.BUILD, "value": vi.READY, "detail": '{"model": "m"}'},
        {"namespace": "b", "slot": vi.METHOD, "value": vi.BRUTE_FORCE},
        {"namespace": "b", "slot": vi.BUILD, "value": vi.READY},
        {"namespace": "c", "slot": vi.METHOD, "value": vi.BRUTE_FORCE},
        {"namespace": "c", "slot": vi.BUILD, "value": vi.OFF},
        {"namespace": "d", "slot": vi.RESET, "value": "", "detail": '{"reason": "erasure"}'},
        {"namespace": "e", "slot": "terms", "value": "ready", "detail": '{"suspects": [1]}'},
    ]
    for r in full:
        r.update(detail=r.get("detail", "{}"), written_at="2026-03-04 05:06:07.089")
    narrow = [{k: r[k] for k in ("namespace", "slot", "value")} for r in full]

    async def answers(rows: list[dict[str, Any]]) -> Any:
        state = index_state._State(rows, vi.indexed_namespaces(rows), 0)

        async def cached(spec: Any, org: str, *, fresh: bool = False) -> index_state._State:
            return state

        monkeypatch.setattr(index_state, "_state", cached)
        drops = {ns: vi.drop_to_come(rows, ns) for ns in "abcdef"}
        purges = {ns: await index_state._has_method(DOCUMENT_INDEX, "o", ns) for ns in "abcdef"}
        return state.indexed, state.values, drops, purges

    got = await answers(narrow)
    assert got == await answers(full)
    assert got[2] == dict.fromkeys("abcdef", False) | {"b": True}
    # a purge request is written for a namespace with a method row
    assert got[3] == dict.fromkeys("abcdef", False) | dict.fromkeys("abc", True)


def test_only_the_memory_index_reads_the_build_targets() -> None:
    """`build_targets` reads each build row's detail, which Postgres's read of an org's
    state leaves out: only `index_targets` calls it on the org's rows, and only for the
    memory index, whose state stays in ClickHouse. A document caller would find no
    target, so no document write would get an index row."""
    call = re.compile(r"(?<![\w.])(?:\w+\.)*(index_targets|build_targets)\((\w*)")
    calls = {
        (path, m.group(1), m.group(2))
        for path, text in _sources().items()
        for line in text.splitlines()
        if not line.lstrip().startswith(("async def ", "def "))
        for m in call.finditer(line)
    }
    assert calls == {
        ("server/core/vectors/index/state.py", "build_targets", "state"),
        ("server/memory/store/vector_index.py", "index_targets", "MEMORY_INDEX"),
    }
    index_targets = (ROOT / STORE).read_text().split("async def index_targets(")[1]
    assert "build_targets(state.rows)" in index_targets.split("\nasync def ")[0]


def test_a_search_reads_no_namespace_that_holds_only_postings_rows() -> None:
    """ClickHouse's build state groups every slot, so a namespace that holds only
    postings rows is an all-empty state; Postgres's build-slot reads leave it out. A
    search asks the same of either."""
    ready = vi.index_state(
        {"org": "o", "namespace": "a", "method": vi.HNSW, "build": vi.READY, "build_detail": "{}"}
    )
    empty = [vi.index_state({"org": "o", "namespace": ns}) for ns in ("p", "q")]
    without = index_state.Verified({"a": ready}, 0, 0.0)
    padded = index_state.Verified({s.namespace: s for s in [ready, *empty]}, 0, 0.0)
    for ns in ("a", "p", "q", "z"):
        assert padded.indexed(ns) == without.indexed(ns) == (ns == "a")
    assert padded.refusal("a", model="m", width=4) == without.refusal("a", model="m", width=4)
