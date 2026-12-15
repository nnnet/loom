"""The conversation thread heads of the Postgres authority, without a Postgres: the place of
`pg_threads.delete` in each saga and in the census, a ClickHouse-only deployment running
none of it, and the text Postgres cannot store refused or read as no head before any
statement (server/knowledge/store/pg_threads.py, the step in
server/erasure/store/steps_pg.py). The statements run against Postgres in
tests/integration/test_pg_threads_pg.py."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime
from typing import Any

import pytest

from server.core import pg
from server.core.errors import ValidationError
from server.erasure.app import replay, saga_steps
from server.erasure.store import census, steps_pg
from server.knowledge.domain.conversations import (
    TITLE_REFUSED,
    readable_metadata,
    shows_titler_work,
)
from server.knowledge.store import pg_threads
from server.knowledge.store.conversations import READABLE_METADATA, TITLED_ROW
from tests.unit import clickhouse_local

STEP = "pg_threads.delete"
TABLE = "pg:loom.conversation_threads"
SESSION = '{"namespace": "n", "session_id": "s"}'


def _names(steps: Any) -> list[str]:
    return [name for name, _ in steps]


@pytest.fixture
def no_postgres(monkeypatch: pytest.MonkeyPatch) -> None:
    """Fails a test that opens a Postgres transaction or connection."""

    def sent(*_a: Any, **_k: Any) -> Any:
        raise AssertionError("sent to Postgres")

    for name in ("transaction", "dedicated", "fetch", "fetchrow", "fetchval", "execute"):
        monkeypatch.setattr(pg, name, sent)


@pytest.mark.parametrize("steps", [saga_steps.USER_STEPS, saga_steps.NAMESPACE_STEPS])
def test_the_step_runs_after_the_knowledge_step_and_before_the_jobs_step(steps: Any) -> None:
    """The jobs step then fences the publications of the heads it deleted."""
    names = _names(steps)
    assert names.index("pg_knowledge.delete") < names.index(STEP)
    assert names.index(STEP) < names.index("pg_cell_jobs.delete")


def test_a_session_saga_deletes_its_thread_head_first_under_postgres_only(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails while the step is no Postgres authority step: a ClickHouse-only session saga
    would run it."""
    assert _names(saga_steps.SESSION_STEPS)[:2] == [STEP, "conversations.tombstone"]
    assert STEP in saga_steps.PG_ONLY_STEPS
    monkeypatch.setattr(pg, "enabled", lambda: True)
    assert _names(saga_steps.authority_steps(saga_steps.SESSION_STEPS)) == _names(
        saga_steps.SESSION_STEPS
    )
    monkeypatch.setattr(pg, "enabled", lambda: False)
    assert STEP not in _names(saga_steps.authority_steps(saga_steps.SESSION_STEPS))


@pytest.mark.parametrize("scope", ["namespace", "user_id", "session"])
def test_every_scope_counts_the_heads_and_reopens_the_step(
    monkeypatch: pytest.MonkeyPatch, scope: str
) -> None:
    monkeypatch.setattr(pg, "enabled", lambda: True)
    assert TABLE in census.census_tables(scope)
    assert TABLE in census.step_owners(scope)[STEP]
    assert census.steps_to_reopen({TABLE: 1}, scope) == {STEP}
    monkeypatch.setattr(pg, "enabled", lambda: False)
    assert TABLE not in census.census_tables(scope)
    assert STEP not in census.step_owners(scope)


def test_a_session_counts_its_thread_head_alone() -> None:
    assert steps_pg.pg_census("session") == {TABLE: STEP}


def test_a_postgres_restore_replays_the_step_in_every_scope() -> None:
    for scope in ("namespace", "user_id", "session"):
        assert STEP in _names(replay._replayed(scope, "postgres")), scope
        assert STEP not in _names(replay._replayed(scope, "clickhouse")), scope


def test_a_head_holds_its_namespace_in_use() -> None:
    assert "loom.conversation_threads" in steps_pg.PG_IN_USE_TABLES


def _nested(levels: int, leaf: str = "1") -> str:
    """Metadata holding the titler's mark and `leaf` in arrays at level `levels`, the outer
    object being the first. ClickHouse refuses the whole document past level 1024."""
    arrays = levels - 2
    return '{"title_refused": true, "x": ' + "[" * arrays + leaf + "]" * arrays + "}"


_TITLER_WORK = [
    ("", "{}", False),
    ("Refunds", "{}", True),
    ("", '{"title_refused": true}', True),
    ("", '{"title_refused": false}', False),
    # A caller's metadata may hold the mark as a number, which JSONExtractBool reads.
    ("", '{"title_refused": 1}', True),
    ("", '{"title_refused": -1}', True),
    ("", '{"title_refused": 18446744073709551615}', True),
    ("", '{"title_refused": 0}', False),
    ("", '{"title_refused": 18446744073709551616}', False),
    ("", '{"title_refused": 1.0}', False),
    ("", '{"title_refused": "true"}', False),
    # Python's json reads each of these; ClickHouse rejects the whole document in the
    # first four and reads the last two.
    ("", '{"title_refused": true, "x": NaN}', False),
    ("", '{"title_refused": true, "x": Infinity}', False),
    ("", '{"title_refused": true, "x": 1e400}', False),
    ("", '{"title_refused": true, "x": "\\ud800"}', False),
    ("", '{"title_refused": true, "x": "\\ud83d\\ude00"}', True),
    ("", '{"title_refused": true, "x": 1e-400, "y": 100000000000000000000000}', True),
    ("", _nested(1024), True),
    ("", _nested(1025), False),
    ("", "not json", False),
    ("", "[1]", False),
]


@pytest.mark.parametrize(("title", "metadata", "shown"), [*_TITLER_WORK, ("", None, False)])
def test_the_titlers_work_is_a_title_or_its_refusal_mark(
    title: str, metadata: str | None, shown: bool
) -> None:
    assert shows_titler_work(title, metadata) is shown


@pytest.mark.skipif(clickhouse_local.CLICKHOUSE is None, reason="needs the clickhouse binary")
def test_titled_row_in_clickhouse_reads_the_titlers_work_as_python_does() -> None:
    """Fails when the two disagree: the titler would title in one mode a thread the
    other leaves alone."""
    rows = clickhouse_local.run(
        [],
        f"SELECT toBool({TITLED_ROW}) AS shown FROM (SELECT arrayJoin(arrayZip("
        "{titles:Array(String)}, {metas:Array(String)})) AS c, c.1 AS title, c.2 AS metadata)",
        {
            "titles": [t for t, _, _ in _TITLER_WORK],
            "metas": [m for _, m, _ in _TITLER_WORK],
            "refused": TITLE_REFUSED,
        },
    )
    assert [r["shown"] for r in rows] == [shown for _, _, shown in _TITLER_WORK]


# Stored thread metadata, and whether ClickHouse reads it as a JSON object. A write refuses
# the ones it does not; the titler leaves such stored metadata alone.
_READABLE = [
    ("{}", True),
    ('{"x": "\\ud83d\\ude00", "y": 1e-400, "z": 100000000000000000000000}', True),
    ('{"x": NaN}', False),
    ('{"x": -Infinity}', False),
    ('{"x": [1e400]}', False),
    ('{"x": "\\ud800"}', False),
    ('{"\\udc00": 1}', False),
    (_nested(1024), True),
    (_nested(1025), False),
    (_nested(1024, "{}"), True),
    (_nested(1025, "{}"), False),
    ("[1]", False),
    ("", False),
    ("not json", False),
]


@pytest.mark.parametrize(("metadata", "readable"), _READABLE)
def test_readable_metadata_is_a_json_object_clickhouse_reads(metadata: str, readable: bool) -> None:
    assert (readable_metadata(metadata) is not None) is readable


@pytest.mark.skipif(clickhouse_local.CLICKHOUSE is None, reason="needs the clickhouse binary")
def test_readable_metadata_in_clickhouse_reads_as_python_does() -> None:
    """Fails when the two disagree: the scan would hand the titler a thread whose metadata
    it leaves alone, or keep one from it."""
    rows = clickhouse_local.run(
        [],
        f"SELECT toBool({READABLE_METADATA}) AS readable FROM "
        "(SELECT arrayJoin({metas:Array(String)}) AS metadata)",
        {"metas": [m for m, _ in _READABLE]},
    )
    assert [r["readable"] for r in rows] == [readable for _, readable in _READABLE]


_FIELDS = {
    "org": "o",
    "namespace": "n",
    "thread_id": "t",
    "agent": "a",
    "title": "x",
    "metadata": "{}",
    "run_id": "-",
    "user_id": "u",
}


@pytest.mark.parametrize("column", list(_FIELDS))
@pytest.mark.parametrize("bad", ["a\x00b", "a\ud800b"], ids=["nul", "surrogate"])
def test_a_write_refuses_text_postgres_cannot_store_naming_the_column(
    no_postgres: None, column: str, bad: str
) -> None:
    """Fails while a write sends such text: asyncpg raises an encoding error, a 500."""
    fields = {**_FIELDS, column: bad}
    keys = {k: fields.pop(k) for k in ("org", "namespace", "thread_id")}
    with pytest.raises(ValidationError) as refused:
        asyncio.run(pg_threads.create(*keys.values(), **fields))
    assert refused.value.extra["field"] == column
    assert bad not in refused.value.message
    if column in ("title", "metadata", "run_id"):
        with pytest.raises(ValidationError) as refused:
            asyncio.run(pg_threads.update(*keys.values(), "a", **{column: bad}))
        assert refused.value.extra["field"] == column


def test_a_key_postgres_cannot_store_holds_no_head(no_postgres: None) -> None:
    bad = "t\x00"
    seen = datetime(2030, 1, 1, tzinfo=UTC)

    async def run() -> None:
        assert await pg_threads.fetch_head("o", "n", bad) is None
        assert await pg_threads.update("o", "n", bad, "a", title="x") is None
        assert await pg_threads.update("o", "n", "t", bad, title="x") is None
        assert await pg_threads.fetch_heads([("o", "n", bad)]) == {}
        assert await pg_threads.titles("o", [("n", bad)]) == {}
        assert await pg_threads.untitle("o", "n", [bad]) == []
        assert await pg_threads.expire("o", "n", [(bad, seen)]) == []
        assert await pg_threads.aged(bad, "n", changed_before=seen, after=None, limit=1) == []
        assert await steps_pg.delete_pg_threads_by_namespace("o", [bad]) == 0
        assert await steps_pg.delete_pg_threads_by_user("o", bad) == 0
        assert await steps_pg.delete_pg_threads_by_session("o", "n", bad) == 0

    asyncio.run(run())


def test_a_session_census_of_a_name_postgres_cannot_store_counts_zero(
    no_postgres: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(pg, "enabled", lambda: True)
    bad = '{"namespace": "n", "session_id": "s\\u0000"}'
    assert asyncio.run(steps_pg.pg_residue("o", "session", bad)) == {TABLE: 0}


def test_a_clickhouse_only_census_sends_no_postgres_statement(
    no_postgres: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(pg, "enabled", lambda: False)
    assert asyncio.run(steps_pg.pg_residue("o", "session", SESSION)) == {}
