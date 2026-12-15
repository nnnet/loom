"""The worker `knowledge_chunk_terms`: it writes the postings of chunks stored before
the view, calls a namespace complete after a check that wrote nothing, fills a hole a
check finds, removes the postings of versions whose chunks are gone once two reads
agree, answers a reset, and has ClickHouse store the chunk length. Its statements run
on clickhouse-local over the production tables; the time each hold waits is given to
the step as the state's ages.

A defect these fail on: a fill that writes another posting than the view, a walk that
starts over or skips a batch after a stop, a `complete` written while a fill statement
may still run or after a check that filled something, an orphan deleted on one read,
chunk rows deleted before their term rows, a retired version's postings removed, a
reset that deletes before a search has read `filling`, a second writer of the `terms`
slot, a length materialized on every pass, a fill statement that starts after the wait
of an erasure allows for, a `terms` row written for a namespace an erasure emptied, a
count that reads every chunk row of its namespace, a complete namespace checked before
a filling one is filled, and a pass that left postings to write waiting a whole
interval.
"""

from __future__ import annotations

import re
from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest

from server.core.ch import DEADLINE_MESSAGE, LateSendError, statement_timeout_var
from server.core.vectors.index import domain as vi
from server.core.vectors.index import pg_state
from server.core.vectors.index import state as index_state
from server.erasure.app import saga_steps
from server.knowledge.domain import chunk_terms as terms
from server.knowledge.domain.chunk_terms import version_id_sql
from server.knowledge.domain.vector_index import DOCUMENT_INDEX
from server.knowledge.store import chunk_terms as store
from server.knowledge.workers import chunk_terms as worker
from server.settings import settings
from server.workers import pass_context, registry, supervisor
from tests.unit import clickhouse_local
from tests.unit.ch_fake import server_error
from tests.unit.clickhouse_local import ROOT, KeptCH, ddl, migration
from tests.unit.test_chunk_terms_view import (
    _STORED,
    _chunk,
    _chunks_table,
    _setup,
    postings_schema,
)
from tests.unit.test_chunk_terms_writes import _INSERT_CHUNKS

needs_clickhouse = pytest.mark.skipif(
    not clickhouse_local.CLICKHOUSE, reason="clickhouse binary not installed"
)
MODEL = "m"  # the model of `_chunk`
# A beat of a process below the migration that is older than any check.
NO_OLDER_BUILD = 10**13
_RESET_ROW = (
    "INSERT INTO loom.chunk_vector_state (org, namespace, slot, written_at) "
    "SELECT 'o', 'n', 'terms_reset', now64(3)"
)
# What the worker's fills are given here in place of `START_SLACK_SECONDS`.
SLACK_SECONDS = 600


@pytest.fixture(autouse=True)
def _a_process_a_statement(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """clickhouse-local starts a process for each statement, which a busy machine can
    take longer over than the fill's slack; the worker's fills here may start later."""
    monkeypatch.setattr(worker, "START_SLACK_SECONDS", SLACK_SECONDS)
    yield


class _Kept(KeptCH):
    """The kept database, recording every statement it is sent. Its read of a
    namespace's state answers as ClickHouse would `later_s` seconds from now: every age
    is that much older."""

    def __init__(self, path: Path, *setup: str) -> None:
        super().__init__(path, *setup)
        self.sent: list[tuple[str, Any]] = []
        self.later_s = 0
        # Settings of the server's profile: what a statement that names none runs under.
        self.profile: dict[str, Any] = {}
        # A statement that starts with this text raises once it was sent `fail_after` times.
        self.fail_on, self.fail_after = "", 0

    def of(self, head: str) -> list[tuple[str, Any]]:
        return [(sql, params) for sql, params in self.sent if sql.startswith(head)]

    async def execute(self, sql: str, params: Any = None, *, settings: Any = None) -> None:
        if self.fail_on and sql.startswith(self.fail_on):
            if len(self.of(self.fail_on)) >= self.fail_after:
                raise ConnectionError("the process stopped here")
        self.sent.append((sql, params))
        await super().execute(sql, params, settings=settings)

    async def query_all(self, sql: str, params: Any = None, *, settings: Any = None) -> list[Any]:
        self.sent.append((sql, params))
        # The server's session is in the `loom` database, which `currentDatabase()` names.
        rows = await super().query_all(
            sql, params, settings={**self.profile, **(settings or {}), "database": "loom"}
        )
        if sql != store.STATE:
            return rows
        ms = self.later_s * 1000
        return [
            {k: int(v) + ms if k.endswith("age_ms") and v is not None else v for k, v in r.items()}
            for r in rows
        ]


def _db(tmp_path: Path, *, before: tuple[str, ...] = (), after: tuple[str, ...] = ()) -> _Kept:
    """The chunk table holding `before`, then the postings table, its view and the state
    table, then `after`: the first chunks have no posting, the second the view's."""
    setup = [_chunks_table(), *([_INSERT_CHUNKS + ", ".join(before)] if before else [])]
    setup += [*postings_schema(), ddl("chunk_vector_state")]
    setup += [_INSERT_CHUNKS + ", ".join(after)] if after else []
    return _Kept(tmp_path, *setup)


def _run(below_age_ms: int = NO_OLDER_BUILD) -> worker.Pass:
    return worker.Pass(model=MODEL, below_age_ms=below_age_ms)


async def _state(ch: _Kept, *, later_s: int = 0) -> terms.TermsState:
    """Namespace o/n as a pass reads it `later_s` seconds from now."""
    ch.later_s = later_s
    try:
        return await store.state("o", "n", model=MODEL, ch=ch)  # type: ignore[arg-type]
    finally:
        ch.later_s = 0


async def _step(ch: _Kept, *, later_s: int = 0, run: worker.Pass | None = None) -> str:
    """What one pass does for namespace o/n `later_s` seconds from now."""
    ch.later_s = later_s
    try:
        state = await store.state("o", "n", model=MODEL, ch=ch)  # type: ignore[arg-type]
        return await worker.advance(state, run or _run(), ch=ch)  # type: ignore[arg-type]
    finally:
        ch.later_s = 0


async def _postings(ch: _Kept, where: str = "1") -> list[dict[str, Any]]:
    """Every stored posting, as the view's own test reads them."""
    return await ch.query_all(_STORED.replace(" ORDER BY", f" WHERE {where} ORDER BY"))


def _view_writes(*chunks: str) -> list[dict[str, Any]]:
    """The postings the view writes for `chunks` inside their insert."""
    return clickhouse_local.run(_setup(*chunks), _STORED)


async def _version_id(ch: _Kept, uri: str, version: int = 7) -> int:
    row = await ch.query_one(
        f"SELECT {version_id_sql('{ns:String}', '{uri:String}', '{v:UInt64}')} AS id",
        {"ns": "n", "uri": uri, "v": version},
    )
    return int(row["id"])


def _same(found: list[dict[str, Any]], expected: list[dict[str, Any]]) -> bool:
    """Whether two reads hold the same postings, each once; ids compare as text or
    number alike."""
    key = lambda r: tuple(str(v) for v in r.values())  # noqa: E731
    return sorted(map(key, found)) == sorted(map(key, expected))


DOCS = (
    _chunk("guide", "alpha beta alpha", context="Guide"),
    _chunk("guide", "gamma delta", context="Guide", idx=1, hidden=1),  # a fill copies the flag
    _chunk("notes", "epsilon of zeta", user_id="alice"),
)


@needs_clickhouse
async def test_a_namespace_written_before_the_view_is_complete_after_one_walk_and_one_check(
    tmp_path: Path,
) -> None:
    """Chunks stored before the view get the postings the view would have written, in
    one sweep, and the namespace is complete after the next one, which writes nothing.
    Fails when the fill's rows differ from the view's in any column, when it writes the
    postings of an erased chunk, of another model's or of another namespace's, when the
    namespace is complete after the sweep that filled it, or when it never is."""
    other = _chunk("guide", "another namespace", namespace="other")
    erased = _chunk("gone", "erased words", erased=True)
    ch = _db(tmp_path, before=(*DOCS, other, erased))
    assert await _postings(ch) == []

    assert await _step(ch) == "filled"
    assert _same(await _postings(ch), _view_writes(*DOCS))
    state = await _state(ch)
    assert (state.value, state.chunks, state.cursor()) == (terms.FILLING, 3, None)
    assert state.detail["checked"] == {"missing": 3, "suspects": 0}
    assert len(ch.of("INSERT INTO loom.chunk_terms")) == 1

    assert await _step(ch, later_s=terms.COMPLETE_HOLD_SECONDS) == "complete"
    state = await _state(ch)
    assert (state.value, state.detail["checked"]["missing"]) == (terms.COMPLETE, 0)
    assert len(ch.of("INSERT INTO loom.chunk_terms")) == 1  # the check wrote nothing
    assert _same(await _postings(ch), _view_writes(*DOCS))
    # the neighbour is another namespace's work: no posting and no row of it here
    rows = await ch.query_all("SELECT namespace, slot FROM loom.chunk_vector_state FINAL")
    assert rows == [{"namespace": "n", "slot": "terms"}]
    assert await _step(ch, later_s=terms.CHECK_SECONDS - 600) == "idle"


@needs_clickhouse
async def test_a_walk_killed_mid_way_resumes_from_its_cursor(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A process that stops at its second fill statement leaves the cursor of that
    batch in the row, and the next pass reads no chunk before it. Fails when a resumed
    walk starts over (its first batch is counted and filled twice), skips the batch it
    stopped in, or loses what it had counted."""
    monkeypatch.setattr(worker, "FILL_BATCH_ROWS", 2)
    chunks = tuple(_chunk(f"doc{i}", f"word{i} shared") for i in range(5))
    ch = _db(tmp_path, before=chunks)
    ch.fail_on, ch.fail_after = "INSERT INTO loom.chunk_terms", 1
    with pytest.raises(ConnectionError):
        await _step(ch)
    state = await _state(ch)
    assert (state.value, state.cursor()) == (terms.FILLING, ("doc1", 0))
    assert state.detail["missing"] == 2 and terms.FILL_STARTED_AT in state.ages_ms
    assert _same(await _postings(ch), _view_writes(*chunks[:2]))

    ch.fail_on = ""
    ch.sent.clear()
    assert await _step(ch) == "filled"
    read_from = [params["after_uri"] for _, params in ch.of("SELECT max((source_uri")]
    assert read_from == ["doc1", "doc3"]
    assert (await _state(ch)).detail["checked"]["missing"] == 5
    assert _same(await _postings(ch), _view_writes(*chunks))


@needs_clickhouse
async def test_a_namespace_born_after_the_view_is_complete_with_nothing_inserted(
    tmp_path: Path,
) -> None:
    """A namespace whose every chunk the view wrote is complete after one sweep that
    sends no fill, with one row written. Fails when the worker fills chunks that hold
    postings, or waits for a second sweep with nothing to wait for."""
    ch = _db(tmp_path, after=DOCS)
    stored = await _postings(ch)
    assert await _step(ch) == "complete"
    assert ch.of("INSERT INTO loom.chunk_terms") == []
    assert len(ch.of("INSERT INTO loom.chunk_vector_state")) == 1
    state = await _state(ch)
    assert state.value == terms.COMPLETE and terms.FILL_STARTED_AT not in state.ages_ms
    assert await _postings(ch) == stored


@needs_clickhouse
async def test_a_hole_in_a_complete_namespace_is_filled_and_counted(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A chunk of a complete namespace that lost its postings is found by the hourly
    check, or at once after a beat of a process below the table's migration, filled,
    and counted as missing; the namespace is `filling` until a clean check. Fails when
    a complete namespace is never read again, when the hole is filled and not counted,
    or when the namespace stays complete across it."""
    counted: list[tuple[str, int]] = []
    monkeypatch.setattr(worker, "_count", lambda name, n: counted.append((name, n)))
    ch = _db(tmp_path, after=DOCS)
    assert await _step(ch) == "complete"
    stored = await _postings(ch)
    await ch.execute(
        "DELETE FROM loom.chunk_terms WHERE chunk_idx = 1 SETTINGS lightweight_deletes_sync = 0"
    )
    assert len(await _postings(ch)) < len(stored)

    assert await _step(ch, later_s=terms.CHECK_SECONDS - 600) == "idle"
    # a process below the migration beat five seconds ago, after the last check
    assert await _step(ch, later_s=10, run=_run(below_age_ms=5_000)) == "filled"
    assert counted == [("filled", 1), ("missing", 1)]
    assert (await _state(ch)).value == terms.FILLING
    assert _same(await _postings(ch), stored)
    assert await _step(ch, later_s=terms.COMPLETE_HOLD_SECONDS) == "complete"

    # the same hole, found by the hourly check
    await ch.execute(
        "DELETE FROM loom.chunk_terms WHERE chunk_idx = 1 SETTINGS lightweight_deletes_sync = 0"
    )
    assert await _step(ch, later_s=terms.CHECK_SECONDS) == "filled"
    assert counted[2:] == [("filled", 1), ("missing", 1)]


_PURGE = (
    "ALTER TABLE loom.chunks DELETE WHERE source_uri = {uri:String} SETTINGS mutations_sync = 0"
)


@needs_clickhouse
async def test_an_orphan_is_deleted_only_after_two_reads(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The postings of a version whose chunks left loom.chunks are removed once two
    reads `ORPHAN_CONFIRM_SECONDS` apart both find it without a chunk; a version whose
    chunks are back at the second read keeps them. Fails when the first read deletes
    (a chunk insert whose rows a read does not see yet would lose its postings), when
    the second read comes sooner, or when a version with chunks is deleted."""
    counted: list[tuple[str, int]] = []
    monkeypatch.setattr(worker, "_count", lambda name, n: counted.append((name, n)))
    back = _chunk("back", "returns later")
    ch = _db(tmp_path, after=(*DOCS, back))
    assert await _step(ch) == "complete"
    stored = await _postings(ch)
    for uri in ("notes", "back"):
        await ch.execute(_PURGE, {"uri": uri})

    assert await _step(ch, later_s=terms.CHECK_SECONDS) == "complete"
    state = await _state(ch)
    assert sorted(state.suspects()) == sorted(
        [await _version_id(ch, "notes"), await _version_id(ch, "back")]
    )
    assert await _postings(ch) == stored  # one read deletes nothing
    assert await _step(ch, later_s=terms.ORPHAN_CONFIRM_SECONDS - 60) == "idle"
    assert await _postings(ch) == stored

    await ch.execute(_INSERT_CHUNKS + back)  # the same version, stored again
    assert await _step(ch, later_s=terms.ORPHAN_CONFIRM_SECONDS) == "orphans"
    assert counted == [("orphans_removed", 1)]
    left = await _postings(ch)
    assert {r["source_uri"] for r in left if r["term"] == ""} == {"guide", "back"}
    gone = str(await _version_id(ch, "notes"))
    assert gone in {str(r["version_id"]) for r in stored}
    assert gone not in {str(r["version_id"]) for r in left}
    assert (await _state(ch)).suspects() == []


@needs_clickhouse
async def test_orphan_deletes_remove_term_rows_before_chunk_rows(tmp_path: Path) -> None:
    """The delete of an orphan's postings is the one a write's delete of its versions
    sends: the term rows by a literal set of ids, waited for; a count of the term rows
    left; then every row of the ids, not waited for. A pass that has sent its four
    statements sends no more and keeps the ids. Fails when chunk rows go first or with
    term rows left (a term row carries no writer, so no erasure of the writer would
    find it), when an id set is computed inside the delete, or when one pass queues
    more mutations than its bound."""
    ch = _db(tmp_path, after=DOCS)
    assert await _step(ch) == "complete"
    await ch.execute(_PURGE, {"uri": "notes"})
    assert await _step(ch, later_s=terms.CHECK_SECONDS) == "complete"
    ids = (await _state(ch)).suspects()

    spent = _run()
    spent.deletes = terms.MAX_ORPHAN_DELETES
    ch.sent.clear()
    assert await _step(ch, later_s=terms.ORPHAN_CONFIRM_SECONDS, run=spent) == "orphans"
    assert ch.of("DELETE FROM loom.chunk_terms") == []
    assert (await _state(ch)).suspects() == ids

    ch.sent.clear()
    run = _run()
    assert await _step(ch, later_s=terms.ORPHAN_CONFIRM_SECONDS, run=run) == "orphans"
    sent = [sql for sql, _ in ch.sent if "loom.chunk_terms WHERE" in sql and "NOT IN" not in sql]
    term_rows, count, rows = sent
    assert term_rows.startswith("DELETE FROM loom.chunk_terms WHERE") and "term != ''" in term_rows
    assert term_rows.endswith("SETTINGS lightweight_deletes_sync = 2")
    assert count.startswith("SELECT count() AS term_rows FROM loom.chunk_terms")
    assert rows == term_rows.replace(" AND term != ''", "").replace("sync = 2", "sync = 0")
    assert all(
        "version_id IN {ids:Array(UInt64)}" in s and "SELECT" not in s for s in (term_rows, rows)
    )
    assert [params["ids"] for _, params in ch.of("DELETE FROM loom.chunk_terms")] == [ids, ids]
    assert run.deletes == 2
    assert {r["source_uri"] for r in await _postings(ch) if r["term"] == ""} == {"guide"}


@needs_clickhouse
async def test_a_retired_version_keeps_its_postings_and_a_purged_one_loses_them(
    tmp_path: Path,
) -> None:
    """A version retired through loom.chunk_supersessions still holds its chunk rows:
    a sweep writes its postings and no check removes them. Once its chunk rows are
    deleted, as the retired-version purge deletes them, two reads remove its postings.
    Fails when the fill skips a retired version (a restore would bring back a document
    no lexical search finds), when a check removes the postings of one, or when a
    purged version's postings stay."""
    old = _chunk("guide", "the older text", version=6)
    ch = _db(tmp_path, before=(old,), after=DOCS)
    ch.create(ddl("chunk_supersessions"))
    await ch.execute(
        "INSERT INTO loom.chunk_supersessions (org, namespace, embedding_model, source_uri, "
        "doc_version, superseded_at) VALUES ('o', 'n', 'm', 'guide', 6, now())"
    )
    assert await _step(ch) == "filled"
    assert await _step(ch, later_s=terms.COMPLETE_HOLD_SECONDS) == "complete"
    assert _same(await _postings(ch), _view_writes(old, *DOCS))
    assert (await _state(ch)).suspects() == []

    await ch.execute(
        "ALTER TABLE loom.chunks DELETE WHERE doc_version = 6 SETTINGS mutations_sync = 0"
    )
    hour = terms.CHECK_SECONDS + terms.COMPLETE_HOLD_SECONDS
    assert await _step(ch, later_s=hour) == "complete"
    assert (await _state(ch)).suspects() == [await _version_id(ch, "guide", 6)]
    assert await _step(ch, later_s=terms.ORPHAN_CONFIRM_SECONDS) == "orphans"
    assert _same(await _postings(ch), _view_writes(*DOCS))


@needs_clickhouse
async def test_a_reset_writes_filling_before_any_posting_is_deleted(tmp_path: Path) -> None:
    """A reset newer than the one the row names is answered by a `filling` row alone;
    the postings are deleted `RESET_HOLD_SECONDS` after that row, term rows first, and
    written again by the sweep that follows. Fails when the pass that reads the reset
    deletes (a search that read `complete` a moment before would rank from half a
    namespace), when the hold is cut short, when the namespace is not filled again, or
    when an answered reset is answered twice."""
    ch = _db(tmp_path, after=DOCS)
    assert await _step(ch) == "complete"
    stored = await _postings(ch)
    await ch.execute(_RESET_ROW)

    assert await _step(ch) == "reset"
    state = await _state(ch)
    assert (state.value, state.detail["phase"]) == (terms.FILLING, terms.PHASE_RESET)
    assert state.detail["reset"] == state.reset > 0
    assert ch.of("DELETE FROM loom.chunk_terms") == [] and await _postings(ch) == stored
    assert await _step(ch, later_s=terms.RESET_HOLD_SECONDS - 30) == "held"
    assert await _postings(ch) == stored

    ch.sent.clear()
    assert await _step(ch, later_s=terms.RESET_HOLD_SECONDS) == "filled"
    deletes = [" ".join(sql.split()) for sql, _ in ch.sent if "DELETE FROM loom.chunk_terms" in sql]
    assert ["term != ''" in sql for sql in deletes] == [True, False]
    order = [
        "delete" if "DELETE FROM loom.chunk_terms" in sql else "fill"
        for sql, _ in ch.sent
        if "DELETE FROM loom.chunk_terms" in sql or sql.startswith("INSERT INTO loom.chunk_terms")
    ]
    assert order == ["delete", "delete", "fill"]
    assert _same(await _postings(ch), stored)
    assert await _step(ch, later_s=terms.COMPLETE_HOLD_SECONDS) == "complete"
    # the answered reset is not answered again
    assert await _step(ch, later_s=terms.RESET_HOLD_SECONDS) == "idle"


class _WrittenDuringDelete(_Kept):
    """The kept database, storing `chunk` between a delete of term rows and the count
    of the term rows left: a write that lands inside a reset's delete."""

    chunk = ""

    async def query_all(self, sql: str, params: Any = None, *, settings: Any = None) -> list[Any]:
        if "AS term_rows" in sql and self.chunk:
            chunk, self.chunk = self.chunk, ""
            await self.execute(_INSERT_CHUNKS + chunk)
        return await super().query_all(sql, params, settings=settings)


@needs_clickhouse
async def test_a_reset_s_delete_a_write_interrupted_is_run_again(tmp_path: Path) -> None:
    """A chunk written between a reset's delete of term rows and its count keeps the
    chunk rows of the others stored. The pass does not sweep: the row still asks for
    the delete, and the next pass deletes every row and fills the namespace. Fails when
    the pass sweeps after such a delete: the chunks that kept a chunk row and no term
    row read as filled, and the namespace is complete without their terms."""
    late = _chunk("late", "written during the delete")
    ch = _WrittenDuringDelete(
        tmp_path,
        _chunks_table(),
        *postings_schema(),
        ddl("chunk_vector_state"),
        _INSERT_CHUNKS + ", ".join(DOCS),
    )
    assert await _step(ch) == "complete"
    await ch.execute(_RESET_ROW)
    assert await _step(ch) == "reset"

    ch.chunk = late
    assert await _step(ch, later_s=terms.RESET_HOLD_SECONDS) == "held"
    assert ch.of("INSERT INTO loom.chunk_terms") == []
    state = await _state(ch)
    assert (state.value, state.detail["phase"]) == (terms.FILLING, terms.PHASE_RESET)

    assert await _step(ch, later_s=terms.RESET_HOLD_SECONDS) == "filled"
    assert _same(await _postings(ch), _view_writes(*DOCS, late))
    assert await _step(ch, later_s=terms.COMPLETE_HOLD_SECONDS) == "complete"


@needs_clickhouse
async def test_complete_is_not_written_within_120_s_of_a_fill(tmp_path: Path) -> None:
    """A check that wrote nothing leaves `filling` while a fill statement of the
    namespace may still run, and writes `complete` once its start is
    `COMPLETE_HOLD_SECONDS` old. Fails when `complete` is written sooner: a second
    process's fill of the same batch could still be writing."""
    ch = _db(tmp_path, before=DOCS)
    assert await _step(ch) == "filled"
    assert await _step(ch) == "settling"
    assert await _step(ch, later_s=terms.COMPLETE_HOLD_SECONDS - 60) == "settling"
    state = await _state(ch)
    assert (state.value, state.detail["checked"]["missing"]) == (terms.FILLING, 0)
    assert await _step(ch, later_s=terms.COMPLETE_HOLD_SECONDS) == "complete"
    assert terms.FENCE_SECONDS > terms.FILL_SECONDS >= terms.COMPLETE_HOLD_SECONDS


@needs_clickhouse
async def test_the_length_column_is_materialized_once_when_a_part_lacks_it(tmp_path: Path) -> None:
    """A part of loom.chunks written before the length column holds no stored length:
    the pass asks for it once, and not again once every part holds it. Fails when the
    statement is sent on every pass (a mutation of the whole table a minute), or never
    (the corpus statistics would compute the length from the text on every read)."""
    [add_column] = migration("152_chunk_doc_len.sql")
    table = re.sub(r"\n\s*`doc_len` [^\n]*", "", _chunks_table())
    assert "doc_len" not in table
    ch = _Kept(tmp_path, table, _INSERT_CHUNKS + ", ".join(DOCS), add_column)
    assert await store.materialize_length(ch=ch) is True  # type: ignore[arg-type]
    assert [sql for sql, _ in ch.of("ALTER TABLE")] == [store.MATERIALIZE_LENGTH]
    assert await store.materialize_length(ch=ch) is False  # type: ignore[arg-type]
    assert len(ch.of("ALTER TABLE")) == 1
    await ch.execute(_INSERT_CHUNKS + _chunk("later", "a part written with the column"))
    assert await store.materialize_length(ch=ch) is False  # type: ignore[arg-type]


class _Parts:
    """A client that answers the read of the parts and keeps what it is sent."""

    def __init__(self, lacking: int, mutating: int) -> None:
        self.row = {"lacking": lacking, "mutating": mutating}
        self.executed: list[str] = []

    async def query_one(self, sql: str, params: Any = None) -> dict[str, int]:
        assert sql == store.LENGTH_PARTS
        return self.row

    async def execute(self, sql: str, params: Any = None, **_: Any) -> None:
        self.executed.append(sql)


async def test_the_length_is_not_materialized_beside_an_unfinished_mutation() -> None:
    """Fails when the pass queues its mutation behind another of loom.chunks: an
    erasure's stamp or a reclaim would wait for a rewrite of every part."""
    busy, idle, whole = _Parts(3, 1), _Parts(3, 0), _Parts(0, 0)
    assert await store.materialize_length(ch=busy) is False  # type: ignore[arg-type]
    assert await store.materialize_length(ch=whole) is False  # type: ignore[arg-type]
    assert await store.materialize_length(ch=idle) is True  # type: ignore[arg-type]
    assert (busy.executed, whole.executed, idle.executed) == ([], [], [store.MATERIALIZE_LENGTH])
    assert store.MATERIALIZE_LENGTH.endswith("SETTINGS mutations_sync = 0")


def _sources() -> dict[str, str]:
    return {
        str(p.relative_to(ROOT)): p.read_text() for p in sorted((ROOT / "server").rglob("*.py"))
    }


def test_the_worker_writes_only_the_terms_slot() -> None:
    """The `terms` row is the statement core's state module renders for a row with
    times, of the `terms` slot, its version is ClickHouse's clock, and the worker alone
    calls it; the worker reads `terms_reset` and never writes it. Fails on a second writer
    of the slot, on a worker that writes another slot of the table (it would overwrite
    a method or a build row), on a row written with the process's clock, on a copy of
    the statement outside core's module, and on a fill start recorded under another key
    than the one an erasure's wait reads. Under the Postgres authority each of the two
    slots has its own statement in core's Postgres module, with its slot a literal."""
    sources = _sources()
    insert = re.compile(r"INSERT\s+INTO\s+loom\.chunk_vector_state\b")
    # The Postgres authority's statements on its table.
    assert {p for p, text in sources.items() if insert.search(text)} == {
        "server/core/vectors/index/pg_state.py"
    }
    rendered = index_state.write_layered_sql("loom.chunk_vector_state", terms.TERMS)
    assert store.WRITE_TERMS == rendered
    assert rendered == index_state.sql(DOCUMENT_INDEX).write_build.replace(
        f"'{vi.BUILD}'", f"'{terms.TERMS}'"
    )
    layered = re.compile(r"(?<![\w.])(?:\w+\.)*write_layered_sql\(")
    assert {p for p, text in sources.items() if layered.search(text)} == {
        "server/core/vectors/index/state.py",
        "server/knowledge/store/chunk_terms.py",
    }
    assert terms.FILL_STARTED_AT is vi.FILL_STARTED_AT
    assert f"'{vi.FILL_STARTED_AT}'" in store.STATES
    written = store.WRITE_TERMS.split(" FROM ")[0]
    assert store.WRITE_TERMS.startswith("INSERT INTO loom.chunk_vector_state ")
    assert f", '{terms.TERMS}', " in written and "now64(3)" in store.WRITE_TERMS
    assert not any(f"'{slot}'" in written for slot in (*vi.SLOTS, terms.TERMS_RESET))
    assert not {terms.TERMS, terms.TERMS_RESET} & set(vi.SLOTS)
    call = re.compile(r"(?<![\w.])(?:\w+\.)*write_terms\(")
    callers = {
        path
        for path, text in sources.items()
        if any(
            call.search(line) and not line.lstrip().startswith(("async def ", "def "))
            for line in text.splitlines()
        )
    }
    assert callers == {"server/knowledge/workers/chunk_terms.py"}
    for statement, slot in (
        (pg_state.WRITE_TERMS, terms.TERMS),
        (pg_state.WRITE_TERMS_RESET, terms.TERMS_RESET),
    ):
        written = statement.split(" FROM ")[0]
        assert f", '{slot}', " in written and "clock_timestamp()" in statement
        others = (*vi.SLOTS, terms.TERMS, terms.TERMS_RESET)
        assert not any(f"'{other}'" in written for other in others if other != slot)
    # Postgres's `terms_reset` writer has no caller yet.
    reset = re.compile(r"(?<![\w.])(?:\w+\.)*write_terms_reset\(")
    assert not any(
        reset.search(line) and not line.lstrip().startswith(("async def ", "def "))
        for text in sources.values()
        for line in text.splitlines()
    )
    # The reset's writer is the operator's command
    # (tests/unit/test_cli_lexical_postings.py); the worker's module does not name the slot.
    assert "TERMS_RESET" not in sources["server/knowledge/workers/chunk_terms.py"]
    assert store.STATES.count(f"'{terms.TERMS_RESET}'") == 2  # read, never written


def test_the_older_build_s_beat_names_the_table_s_migration() -> None:
    """Fails when the migration that creates the table is renumbered and the constant
    is not: a check would follow the beat of a build that already has the table, or
    miss one that has not."""
    [file] = sorted((ROOT / "schemas" / "migrations").glob("*_chunk_terms.sql"))
    assert file.name == f"{terms.MIGRATION:03d}_chunk_terms.sql"


@needs_clickhouse
async def test_a_pass_takes_the_namespaces_without_a_row_first_then_the_largest(
    tmp_path: Path,
) -> None:
    """Fails when a namespace that waits for its first fill is taken after one that is
    only checked, when a small namespace is filled before a large one, or when a
    namespace with no chunk the view would write is listed."""
    chunks = (
        *DOCS,
        _chunk("a", "one chunk", namespace="small"),
        *(_chunk(f"d{i}", "many chunks", namespace="large") for i in range(4)),
        _chunk("x", "erased alone", namespace="erased", erased=True),
        _chunk("y", "no vector", namespace="unembedded", dim=0),
        _chunk("z", "an access list", namespace="acl-0123456789abcdef01234567"),
    )
    ch = _db(tmp_path, after=chunks)
    assert await _step(ch) == "complete"  # o/n holds a row; the others do not
    states = await store.states(model=MODEL, ch=ch)  # type: ignore[arg-type]
    assert [(s.namespace, s.chunks, s.value) for s in states] == [
        ("large", 4, ""),
        ("small", 1, ""),
        ("n", 3, terms.COMPLETE),
    ]
    # A namespace whose chunks are no longer the serving model's keeps its row, so its
    # postings are checked, and removed, by the passes that follow.
    other = await store.states(model="another-model", ch=ch)  # type: ignore[arg-type]
    assert [(s.namespace, s.chunks, s.value) for s in other] == [("n", 0, terms.COMPLETE)]


@needs_clickhouse
async def test_the_order_of_a_pass_holds_on_a_profile_that_joins_with_nulls(
    tmp_path: Path,
) -> None:
    """A server profile with `join_use_nulls = 1` reads the state of a namespace that
    holds no row as NULL, and NULL sorts last. The read names the setting, so the
    namespaces that wait for their first fill still come first, and a namespace that
    is filling comes before a larger one that is complete. Fails when the read leaves
    the setting to the profile, or orders the namespaces that hold a row by size alone:
    checks of complete namespaces would use a pass's budget before a namespace that
    lacks postings is filled."""
    chunks = (
        *DOCS,
        *(_chunk(f"d{i}", "many chunks", namespace="large") for i in range(4)),
        *(_chunk(f"m{i}", "half filled", namespace="mid") for i in range(2)),
    )
    ch = _db(tmp_path, after=chunks)
    assert await _step(ch) == "complete"  # o/n holds a row; `large` does not
    await ch.execute(
        "INSERT INTO loom.chunk_vector_state (org, namespace, slot, value, written_at) "
        "SELECT 'o', 'mid', 'terms', 'filling', now64(3)"
    )
    ch.profile = {"join_use_nulls": 1}
    states = await store.states(model=MODEL, ch=ch)  # type: ignore[arg-type]
    assert [(s.namespace, s.chunks, s.value) for s in states] == [
        ("large", 4, ""),
        ("mid", 2, terms.FILLING),
        ("n", 3, terms.COMPLETE),
    ]
    held = await store.state("o", "large", model=MODEL, ch=ch)  # type: ignore[arg-type]
    assert (held.value, held.reset, held.age_ms, held.ages_ms) == ("", 0, 0, {})


class _NoDocuments:
    """A client of a deployment that holds no document chunk and no state row."""

    def __init__(self) -> None:
        self.sent: list[str] = []

    async def query_all(self, sql: str, params: Any = None, **_: Any) -> list[Any]:
        self.sent.append(sql)
        return []


async def test_a_deployment_with_no_documents_runs_one_read(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when a pass over nothing reads the fleet, the parts or the mutations: a
    deployment that never stored a document would pay for them every minute."""

    class _Embedder:
        model_name = MODEL

    monkeypatch.setattr(worker, "get_embedder", lambda: _Embedder())
    ch = _NoDocuments()
    assert await worker.run_once(ch=ch) == {}  # type: ignore[arg-type]
    assert ch.sent == [store.STATES]


def test_the_step_a_state_asks_for() -> None:
    """The decision alone, on states as the read returns them. Fails when a reset is
    answered after a sweep, when a namespace with no row waits, when a check is not
    started by its hour or by an older build's beat, or when a state row whose detail
    is not JSON stops the worker."""

    def state(value: str = "", detail: dict[str, Any] | None = None, **kw: Any) -> terms.TermsState:
        row = {
            "org": "o",
            "namespace": "n",
            "chunks": 1,
            "terms": value,
            "reset": kw.pop("reset", 0),
        }
        made = terms.terms_state({**row, **kw})
        return made._replace(detail=detail or {})

    step = lambda s, below=NO_OLDER_BUILD: s.step(below_age_ms=below)  # noqa: E731
    assert step(state()) == terms.STEP_SWEEP
    assert step(state(reset=5)) == terms.STEP_RESET
    assert (
        step(state(terms.COMPLETE, {"reset": 4}, reset=5, checked_at_age_ms=1)) == terms.STEP_RESET
    )
    held = state(
        terms.FILLING, {"reset": 5, "phase": terms.PHASE_RESET}, reset=5, terms_age_ms=59_999
    )
    assert step(held) == terms.STEP_HOLD
    assert step(held._replace(age_ms=60_000)) == terms.STEP_DELETE
    done = state(terms.COMPLETE, {"reset": 0}, checked_at_age_ms=1_000)
    assert step(done) == terms.STEP_IDLE
    assert step(done, below=999) == terms.STEP_SWEEP
    assert step(done._replace(ages_ms={terms.CHECKED_AT: 3_600_000})) == terms.STEP_SWEEP
    assert step(done._replace(ages_ms={})) == terms.STEP_SWEEP
    assert step(done._replace(detail={"reset": 0, "cursor": ["a", 1]})) == terms.STEP_SWEEP
    suspected = done._replace(detail={"reset": 0, "suspects": ["18446744073709551615"]})
    assert suspected.suspects() == [2**64 - 1]
    early = {terms.CHECKED_AT: 1_000, terms.SUSPECTS_AT: 119_999}
    assert step(suspected._replace(ages_ms=early)) == terms.STEP_IDLE
    due = {terms.CHECKED_AT: 1_000, terms.SUSPECTS_AT: 120_000}
    assert step(suspected._replace(ages_ms=due)) == terms.STEP_ORPHANS
    garbled = terms.terms_state(
        {"org": "o", "namespace": "n", "terms": "complete", "terms_detail": "["}
    )
    assert (garbled.detail, garbled.cursor(), garbled.suspects()) == ({}, None, [])
    assert step(garbled) == terms.STEP_SWEEP


def test_the_postgres_rows_read_as_the_terms_state() -> None:
    """Under the Postgres authority the worker's state half comes from the raw rows
    of both slots and Postgres's clock (`terms_rows`), with ClickHouse's columns: the
    `terms` row's value, detail, age and stamp ages, and the `terms_reset` version."""
    now = 1_800_000_000_000
    checked = vi.from_epoch_ms(now - 7_000).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
    detail = {"reset": now - 9_000, terms.CHECKED_AT: checked, "suspects": [4], "cursor": ["a", 3]}
    rows = [
        {"slot": terms.TERMS, "value": terms.COMPLETE, "detail": detail, "written_ms": now - 2_000},
        {"slot": terms.TERMS_RESET, "value": "", "detail": {}, "written_ms": now - 9_000},
    ]
    raw = [{"org": "o", "namespace": "a", **r} for r in rows]
    raw.append({**raw[1], "namespace": "b", "written_ms": now - 1_000})
    a, b = (terms.terms_state(r) for r in terms.terms_rows(raw, now))

    assert a == terms.TermsState(
        "o", "a", 0, terms.COMPLETE, detail, 2_000, now - 9_000, {terms.CHECKED_AT: 7_000}
    )
    assert b == terms.TermsState("o", "b", 0, "", {}, 0, now - 1_000, {})
    assert (a.cursor(), a.suspects()) == (("a", 3), [4])
    assert b.step(below_age_ms=NO_OLDER_BUILD) == terms.STEP_RESET
    assert terms.terms_rows([], now) == []


# --- The fill's start, the pass's bounds and a namespace an erasure emptied ---


def _epoch_ms(text: str) -> int:
    """A time a `terms` row holds, ClickHouse's UTC text, in epoch milliseconds."""
    return round(datetime.fromisoformat(text).replace(tzinfo=UTC).timestamp() * 1000)


@needs_clickhouse
async def test_a_fill_statement_that_starts_after_its_deadline_writes_nothing(
    tmp_path: Path,
) -> None:
    """The fill refuses to start after the time it is given, on ClickHouse's clock, and
    the worker gives it the clock it read before the row that records the fill's start,
    plus the slack: an erasure waits the fence from that row's time. Fails when a fill
    that starts after its deadline, sent again after a network error or held behind
    other statements, still writes (its rows could land after the erasure's delete), or
    when the deadline is counted from a clock read after the row was written."""
    ch = _db(tmp_path, before=DOCS)
    fill = {"model": MODEL, "after": store.START, "upto": ("notes", 0)}
    now = await store.clock_ms(ch=ch)  # type: ignore[arg-type]
    with pytest.raises(AssertionError, match=DEADLINE_MESSAGE):
        await store.fill("o", "n", **fill, start_by_ms=now - 1, ch=ch)  # type: ignore[arg-type]
    assert await _postings(ch) == []
    assert store.FILL.count(DEADLINE_MESSAGE) == 1 and "{start_by:Int64}" in store.FILL
    assert DEADLINE_MESSAGE not in store.MISSING

    ch.sent.clear()
    assert await _step(ch) == "filled"
    assert _same(await _postings(ch), _view_writes(*DOCS))
    order = [
        "clock" if "now64(3)) AS ms" in sql else "row" if "chunk_vector_state" in sql else "fill"
        for sql, _ in ch.sent
        if "now64(3)) AS ms" in sql or sql.startswith("INSERT INTO loom.chunk_")
    ]
    assert order == ["clock", "row", "fill", "row"]
    [(_, sent)] = ch.of("INSERT INTO loom.chunk_terms")
    started = _epoch_ms((await _state(ch)).detail[terms.FILL_STARTED_AT])
    assert now < sent["start_by"] - SLACK_SECONDS * 1000 <= started
    # the slack and the statement's limit end inside the erasure's wait
    assert 0 < terms.START_SLACK_SECONDS < terms.FENCE_SECONDS - terms.FILL_SECONDS


async def test_a_fill_refused_for_its_late_start_is_a_late_send() -> None:
    """Fails when the refusal reaches the pass as a statement error it cannot tell from
    a broken statement, or when another server error is reported as a late start."""

    class _Refusing:
        def __init__(self, error: Exception) -> None:
            self.error, self.params, self.settings = error, {}, {}

        async def execute(self, sql: str, params: Any = None, *, settings: Any = None) -> None:
            assert sql == store.FILL
            self.params, self.settings = params, settings
            raise self.error

    fill = {"model": MODEL, "after": store.START, "upto": ("notes", 0), "start_by_ms": 17}
    late = _Refusing(server_error(f"{DEADLINE_MESSAGE}: while executing 'FUNCTION throwIf'"))
    with pytest.raises(LateSendError, match="a postings fill reached the server too late"):
        await store.fill("o", "n", **fill, ch=late)  # type: ignore[arg-type]
    assert late.params["start_by"] == 17
    # the client gives the insert its own deduplication token: the fill names no switch
    assert late.settings == {"max_execution_time": terms.FILL_SECONDS}
    broken = _Refusing(server_error("Memory limit exceeded", 241))
    with pytest.raises(type(broken.error)) as raised:
        await store.fill("o", "n", **fill, ch=broken)  # type: ignore[arg-type]
    assert not isinstance(raised.value, LateSendError)


@pytest.mark.parametrize(
    ("outcome", "wait"),
    [
        ({"behind": 1}, 10.0),
        ({"complete": 2, "waiting": 3}, 10.0),
        ({"filled": 1, "complete": 2}, 60.0),
        ({"idle": 3, "held": 1}, 60.0),
        ({}, 60.0),
    ],
    ids=["stopped mid-walk", "namespaces not reached", "walked to the end", "idle", "none"],
)
async def test_a_pass_that_left_postings_to_write_is_followed_by_the_next_one_soon(
    monkeypatch: pytest.MonkeyPatch, outcome: dict[str, int], wait: float
) -> None:
    """Fails when a pass that stopped at its budget waits the whole interval, so a fill
    gets 50 s of work in two minutes, or when a pass that reached every namespace asks
    for the next one early."""

    async def run_once() -> dict[str, int]:
        return dict(outcome)

    monkeypatch.setattr(worker, "run_once", run_once)
    ctx = pass_context.begin(worker.WORKER)
    try:
        assert await worker.run_pass() == outcome
    finally:
        pass_context.clear()
    spec = registry.worker_spec(worker.WORKER)
    assert settings.knowledge_chunk_terms_behind_interval_seconds == 10
    assert (spec.interval_seconds, spec.behind_interval_seconds) == (60, 10)
    assert supervisor.next_interval_seconds(spec, ctx) == wait


async def test_the_read_of_every_namespace_takes_the_sweep_s_limit() -> None:
    """The read of every namespace's chunks and state reads the view's filter columns
    of every chunk row. Fails when it runs under the read deadline (a large deployment
    would fail every pass before it reached a namespace), or when the pass deadline is
    shorter than that read, the budget and the last batch's count and fill."""

    class _Reading:
        seen: tuple[Any, float] = ({}, 0.0)

        async def query_all(self, sql: str, params: Any = None, *, settings: Any = None) -> Any:
            assert sql == store.STATES
            self.seen = (settings, statement_timeout_var.get())
            return []

    ch = _Reading()
    assert await store.states(model=MODEL, ch=ch) == []  # type: ignore[arg-type]
    assert ch.seen == ({"max_execution_time": terms.FILL_SECONDS}, float(terms.FILL_SECONDS))
    deadline = registry.pass_deadline_seconds(worker.WORKER)
    assert deadline == worker.MAX_PASS_SECONDS
    assert deadline > 3 * terms.FILL_SECONDS + worker.PASS_BUDGET_SECONDS


@needs_clickhouse
async def test_a_count_reads_the_chunk_rows_of_its_batch_s_versions(tmp_path: Path) -> None:
    """A batch's count compares its chunks with the stored chunk rows of the versions
    the batch holds, not with every chunk row of the namespace. Fails when the set is
    not bound to the batch: a sweep would read the whole namespace's chunk rows once a
    batch, and its cost would grow with the square of the namespace."""
    ch = _db(tmp_path, after=DOCS)
    # The chunk rows of 20,000 other versions of the namespace, in one part.
    await ch.execute(
        "INSERT INTO loom.chunk_terms (org, namespace, term, version_id, chunk_idx, "
        "source_uri, doc_version) SELECT 'o', 'n', '', sipHash64('n', toString(number), "
        "toUInt64(7)), 0, toString(number), 7 FROM numbers(20000)"
    )
    await ch.execute("OPTIMIZE TABLE loom.chunk_terms FINAL")
    batch = store._range("o", "n", MODEL, store.START, ("notes", 0))
    assert (
        await store.missing(  # type: ignore[arg-type]
            "o", "n", model=MODEL, after=store.START, upto=("notes", 0), ch=ch
        )
        == 0
    )
    assert ch.rows_read(store.MISSING, batch) < 10_000
    # a chunk whose chunk row is gone is still counted
    await ch.execute(
        "DELETE FROM loom.chunk_terms WHERE chunk_idx = 1 SETTINGS lightweight_deletes_sync = 0"
    )
    assert (
        await store.missing(  # type: ignore[arg-type]
            "o", "n", model=MODEL, after=store.START, upto=("notes", 0), ch=ch
        )
        == 1
    )


class _Emptied:
    """The store as it answers for a namespace an erasure emptied after the pass read
    it: no chunk, no orphan, no row of either slot, and every `terms` row it is asked
    to write."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self.written: list[tuple[str, str]] = []
        self.read = 0
        for name in ("batch_end", "orphans", "state", "write_terms", "unfinished_mutations"):
            monkeypatch.setattr(store, name, getattr(self, name))

        async def delete(org: str, namespace: str, *, ch: Any = None) -> bool:
            return True

        monkeypatch.setattr(saga_steps, "delete_chunk_terms_of_fill", delete)

    async def batch_end(self, org: str, namespace: str, **kw: Any) -> tuple[terms.Cursor, int]:
        return kw["after"], 0

    async def orphans(self, org: str, namespace: str, **kw: Any) -> list[int]:
        return []

    async def unfinished_mutations(self, **kw: Any) -> int:
        return 0

    async def state(self, org: str, namespace: str, **kw: Any) -> terms.TermsState:
        self.read += 1
        return terms.terms_state({"org": org, "namespace": namespace})

    async def write_terms(self, org: str, namespace: str, value: str, **kw: Any) -> None:
        self.written.append((namespace, value))


def _read_before_the_erasure(
    value: str = "", detail: dict[str, Any] | None = None, **row: Any
) -> terms.TermsState:
    """Namespace o/n as a pass read it while it held three chunks."""
    made = terms.terms_state({"org": "o", "namespace": "n", "chunks": 3, "terms": value, **row})
    return made._replace(detail=detail or {})


@pytest.mark.parametrize(
    ("state", "spent"),
    [
        (_read_before_the_erasure(), False),
        (_read_before_the_erasure(), True),
        (_read_before_the_erasure(terms.COMPLETE, {"reset": 0}), False),
        (
            _read_before_the_erasure(
                terms.COMPLETE,
                {"reset": 0, "suspects": ["7"]},
                checked_at_age_ms=1_000,
                suspects_at_age_ms=terms.ORPHAN_CONFIRM_SECONDS * 1000,
            ),
            False,
        ),
        (_read_before_the_erasure(terms.COMPLETE, {"reset": 0}, reset=5), False),
        (
            _read_before_the_erasure(
                terms.FILLING,
                {"reset": 5, "phase": terms.PHASE_RESET},
                reset=5,
                terms_age_ms=terms.RESET_HOLD_SECONDS * 1000,
            ),
            False,
        ),
    ],
    ids=["first sweep", "sweep at the budget", "check", "orphans", "reset", "reset's delete"],
)
async def test_a_namespace_an_erasure_emptied_gets_no_terms_row(
    monkeypatch: pytest.MonkeyPatch, state: terms.TermsState, spent: bool
) -> None:
    """A namespace erasure deletes the namespace's chunks, postings and state rows. A
    pass that read the namespace before it reads it again before each row it writes,
    and writes none for a namespace that holds no chunk and no row. Fails when the row
    is written from what the pass read first: it would stay after the erasure, name a
    namespace that holds nothing, and be checked every hour."""
    emptied = _Emptied(monkeypatch)
    run = _run()
    if spent:
        run.started -= worker.PASS_BUDGET_SECONDS + 1
    assert await worker.advance(state, run) == "idle"
    assert emptied.written == [] and emptied.read == 1


async def test_a_namespace_that_still_holds_a_row_keeps_its_terms_row(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A namespace whose chunks are gone and whose `terms` row is stored is still
    written: its postings are checked, and removed, by the passes that follow. Fails
    when the read before a write takes a namespace without chunks for an erased one."""
    emptied = _Emptied(monkeypatch)

    async def state(org: str, namespace: str, **kw: Any) -> terms.TermsState:
        return terms.terms_state({"org": org, "namespace": namespace, "terms": terms.COMPLETE})

    monkeypatch.setattr(store, "state", state)
    held = _read_before_the_erasure(terms.COMPLETE, {"reset": 0})
    assert await worker.advance(held, _run()) == "complete"
    assert emptied.written == [("n", terms.COMPLETE)]
