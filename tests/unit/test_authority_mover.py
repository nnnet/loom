"""`loom authority migrate`'s pre-copy (docs/architecture/authority-migration.md): every
Postgres table has a class, a ClickHouse row converts to the row a commit stores, the
copy and its read-back hash alike, a fingerprint pass reads again exactly the
partitions it must, a scope cut short or failing verification is copied again, and the
preconditions refuse what they name. The copy's Postgres statements run against real
stores in `tests/integration/test_authority_migrate.py`."""

from __future__ import annotations

import asyncio
import contextlib
import json
import re
from collections import Counter
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from typing import Any
from uuid import UUID

import pytest

from server.cli import authority_migrate
from server.cli import authority_mover as mover
from server.core import authority_copy, cell_ch, pg
from server.core.errors import ValidationError
from server.core.paths import MIGRATIONS_DIR, PG_MIGRATIONS_DIR
from server.memory.store import pg_memory
from server.memory.store.rows import MEMORY_PERSISTED_COLS, build_first_version_row
from server.settings import settings
from tests.fixtures.previous_usage_fold import fold_alter
from tests.unit.clickhouse_local import CLICKHOUSE, LocalCH, ddl, run

NOW = datetime(2030, 1, 2, 3, 4, 5)
# The pre-copy a pass bound.
_COPY = authority_copy.Marker("d", "c")


def test_every_postgres_table_has_a_class() -> None:
    created = {
        m.group(1)
        for path in sorted(PG_MIGRATIONS_DIR.glob("*.sql"))
        for m in re.finditer(
            r"CREATE (?:UNLOGGED )?TABLE IF NOT EXISTS loom\.(\w+)", path.read_text()
        )
    }
    assert created == set(authority_copy.TABLE_CLASSES)


def test_an_erasure_reaches_every_table_the_pre_copy_fills_but_the_refusals() -> None:
    """A refusal outlives an erasure under the Postgres authority too."""
    assert set(authority_copy.SCOPE_TABLES) == {
        t
        for t, c in authority_copy.TABLE_CLASSES.items()
        if c.startswith("copied") and "window" not in c
    } - {"memory_refusals"}
    # Each is removed by namespace and found by user.
    for table in authority_copy.SCOPE_TABLES:
        sql = "\n".join(p.read_text() for p in sorted(PG_MIGRATIONS_DIR.glob("*.sql")))
        body = sql.split(f"CREATE TABLE IF NOT EXISTS loom.{table} (", 1)[1].split(");", 1)[0]
        assert "namespace text" in body and "user_id text" in body, table


def _writer_row(**over: Any) -> dict[str, Any]:
    """A `loom.memory` row as a writer builds it."""
    row = build_first_version_row(
        {
            "org": "o",
            "namespace": "n",
            "agent": "a",
            "user_id": "u",
            "session_id": "-",
            "memory_key": "k",
            "memory_type": "fact",
            "value": '{"x": 1}',
            "confidence": 0.9,
            "version": 1_900_000_000_123_456_789,
            "content_sha256": "ab" * 32,
            "status": "active",
            "actor": "sa:w",
            "source_class": "direct",
            "memory_id": str(UUID(int=1)),
        },
        now=NOW,
    )
    row.update(over)
    return {c: row.get(c) for c in MEMORY_PERSISTED_COLS}


def _ch_row(**over: Any) -> dict[str, Any]:
    """The same row as a raw ClickHouse read returns it: the hash as padded bytes, ids as
    UUIDs and `value_json` as a parsed object."""
    row = _writer_row(**over)
    row["memory_id"] = UUID(str(row["memory_id"]))
    row["conflict_with"] = [UUID(str(i)) for i in row["conflict_with"] or []]
    row["content_sha256"] = str(row["content_sha256"]).encode().ljust(64, b"\x00")
    row["value_json"] = json.loads(row["value"]) if row["value"].startswith("{") else {}
    return row


def test_a_clickhouse_row_converts_to_the_row_a_commit_stores() -> None:
    """The mover stores what a commit of the writer's row stores."""
    for over in (
        {},
        {"conflict_with": [str(UUID(int=7))]},
        {"value": "plain text"},
        # Shorter than the FixedString(64) column, which pads it with NULs.
        {"content_sha256": "ab" * 8},
    ):
        writer = _writer_row(**over)
        writer["value_json"] = writer["value"] if writer["value"].startswith("{") else "{}"
        assert mover.stored_row(_ch_row(**over)) == pg_memory.sparse_row(
            pg_memory.encode_row(writer)
        )


def test_a_row_lacking_a_column_is_refused() -> None:
    row = _ch_row()
    del row["actor"]
    with pytest.raises(RuntimeError, match="actor"):
        mover.stored_row(row)


def test_a_value_postgres_cannot_store_is_refused_naming_its_scope_and_key() -> None:
    with pytest.raises(mover.Refused, match=r"scope o/n, key 'k'"):
        mover._convert(("o", "n"), _ch_row(value="a\x00b"))
    with pytest.raises(ValidationError):
        mover.stored_row(_ch_row(value="a\x00b"))


def test_a_revision_keeps_only_a_profile_payload_and_always_its_metadata() -> None:
    fact = mover.revision(mover.stored_row(_ch_row()))
    assert fact["row"] is None
    assert (fact["agent"], fact["memory_key"], fact["status"]) == ("a", "k", "active")
    assert fact["committed_at"] == datetime(2030, 3, 17, 17, 46, 40, 123456, tzinfo=UTC)
    assert fact["audit"] == {"migrated": True}
    assert set(fact) == set(mover.REVISION_COLUMNS)
    profile = mover.revision(mover.stored_row(_ch_row(agent="-", memory_type="profile")))
    assert profile["row"] is not None and profile["row"]["memory_type"] == "profile"
    # An agent's own `profile` row is cleared, as `pg_memory.CLEARABLE` clears it.
    agents = mover.revision(mover.stored_row(_ch_row(agent="a", memory_type="profile")))
    assert agents["row"] is None


def test_the_copy_and_its_read_back_hash_alike() -> None:
    """Postgres reads a timestamptz back aware in its session's zone, a uuid as a UUID,
    and jsonb through JSON; the copy built them naive or aware, as text, and as dicts."""
    stored = mover.stored_row(_ch_row(agent="-", memory_type="profile"))
    built = mover.revision(stored)
    naive = dict(built) | {"committed_at": built["committed_at"].replace(tzinfo=None)}
    read_back = dict(built) | {
        "memory_id": UUID(built["memory_id"]),
        "committed_at": built["committed_at"].astimezone(datetime.now().astimezone().tzinfo),
        "row": json.loads(json.dumps(built["row"])),
        "audit": json.loads(json.dumps(built["audit"])),
    }
    assert mover.digest(built) == mover.digest(read_back) == mover.digest(naive)
    assert mover.digest(built) != mover.digest(built | {"status": "deleted"})
    assert mover.digest(mover.head(stored)) != mover.digest(
        mover.head(mover.stored_row(_ch_row(redacted_at=NOW)))
    )


# ---- real SQL on clickhouse-local -------------------------------------------------------

needs_clickhouse = pytest.mark.skipif(CLICKHOUSE is None, reason="no clickhouse binary")


def _insert(*rows: dict[str, Any]) -> str:
    cols = sorted({c for r in rows for c in r})
    values = ", ".join(
        "(" + ", ".join("NULL" if r.get(c) is None else repr(r[c]) for c in cols) + ")"
        for r in rows
    )
    return f"INSERT INTO loom.memory ({', '.join(cols)}) VALUES {values}"


def _row(key: str, version: int, **over: Any) -> dict[str, Any]:
    return {
        "org": "o",
        "namespace": "n",
        "agent": "a",
        "user_id": "u",
        "session_id": "-",
        "memory_key": key,
        "version": version,
        "content_sha256": "x",
        "created_at": "2026-01-05 00:00:00",
        **over,
    }


async def _fingerprint(*rows: dict[str, Any]) -> str:
    ch = LocalCH("USE loom", ddl("memory"), _insert(*rows))
    out = await mover._partition_fingerprints(ch, "memory", "202601", 1, mover.ServerPin())
    return out[("o", "n")]


@needs_clickhouse
@pytest.mark.asyncio
async def test_the_fingerprint_counts_a_row_holding_a_null() -> None:
    """cityHash64 of a NULL argument is NULL, which `sum` skips: the row with no
    `redacted_at` still changes the hash when its hash column does."""
    one = await _fingerprint(_row("k", 1), _row("j", 1))
    assert one.startswith(f"{mover.FORM}:2:2:")
    assert await _fingerprint(_row("k", 1), _row("j", 1, content_sha256="y")) != one
    assert await _fingerprint(_row("k", 1), _row("j", 1, redacted_at=str(NOW))) != one


@needs_clickhouse
@pytest.mark.asyncio
async def test_a_lightweight_update_changes_its_partition_part_set() -> None:
    """A lightweight update writes a patch part under `patch-<hash>-<partition>`: it
    counts in the data partition's set."""
    setup = ["USE loom", "SET enable_lightweight_update = 1", ddl("memory"), _insert(_row("k", 1))]
    before = await mover._part_sets(LocalCH(*setup), "memory", mover.ServerPin())
    after = await mover._part_sets(
        LocalCH(*setup, "UPDATE loom.memory SET recall_count = 3 WHERE memory_key = 'k'"),
        "memory",
        mover.ServerPin(),
    )
    assert set(before) == set(after) == {"202601"}
    assert before["202601"] != after["202601"]


@needs_clickhouse
@pytest.mark.asyncio
async def test_pages_read_every_row_once_across_tied_leading_keys(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(mover, "PAGE_ROWS", 2)
    rows = [
        _row(key, v, agent=agent)
        for agent in ("a", "b")
        for key, v in (("k", 1), ("k", 2), ("j", 1))
    ]
    ch = LocalCH(
        "USE loom",
        ddl("memory_versions"),
        _insert(*rows).replace("loom.memory ", "loom.memory_versions "),
    )
    for size in (2, 3, 6, 7):
        monkeypatch.setattr(mover, "PAGE_ROWS", size)
        seen = [
            (r["agent"], r["memory_key"], int(r["version"]))
            async for page in mover._pages(
                ch, "memory_versions", ("o", "n"), mover.REVISION_ORDER, 1, mover.ServerPin()
            )
            for r in page
        ]
        assert sorted(seen) == sorted((r["agent"], r["memory_key"], r["version"]) for r in rows)
        assert len(seen) == len(set(seen)) == 6, size


@needs_clickhouse
@pytest.mark.asyncio
async def test_a_head_whose_versions_sit_in_two_partitions_is_read_once() -> None:
    """Fails when a profile that sets `do_not_merge_across_partitions_select_final`
    makes FINAL keep a head's older version from another partition beside its newest."""
    ch = LocalCH(
        "USE loom",
        "SET do_not_merge_across_partitions_select_final = 1",
        ddl("memory"),
        _insert(_row("k", 1), _row("k", 2, created_at="2026-02-05 00:00:00")),
    )
    seen = [
        int(r["version"])
        async for page in mover._pages(
            ch, "memory", ("o", "n"), mover.HEAD_ORDER, 1, mover.ServerPin()
        )
        for r in page
    ]
    assert seen == [2]


@needs_clickhouse
@pytest.mark.asyncio
async def test_every_read_of_a_pass_refuses_a_second_server() -> None:
    """Fails when the part sets, a partition's fingerprints or a scope's pages are read
    from a server other than the one the pass read before."""
    ch = LocalCH("USE loom", ddl("memory"), _insert(_row("k", 1)))
    reads = (
        lambda pin: mover._part_sets(ch, "memory", pin),
        lambda pin: mover._partition_fingerprints(ch, "memory", "202601", 1, pin),
        lambda pin: _drain(mover._pages(ch, "memory", ("o", "n"), mover.HEAD_ORDER, 1, pin)),
    )
    for read in reads:
        assert await read(mover.ServerPin())
        pin = mover.ServerPin()
        pin.check("another-server")
        with pytest.raises(mover.Refused, match="two ClickHouse servers"):
            await read(pin)


# A profile that would cut each read's answer short: `ANY` keeps one row of a page's join,
# the limit and the filters drop rows, and an aggregate over no rows answers none.
_SHORT_PROFILE = (
    "SET join_default_strictness = 'ANY'",
    "SET limit = 1",
    "SET offset = 1",
    "SET additional_result_filter = 'mover_row = 0'",
    "SET additional_table_filters = {'loom.memory': 'memory_key = ''k1'''}",
    "SET empty_result_for_aggregation_by_empty_set = 1",
    # The row naming the server answers NULL, not 0, for the read's columns.
    "SET join_use_nulls = 1",
)


class _Profiled(LocalCH):
    """A session whose user's profile runs `profile` first."""

    def __init__(self, *setup: str, profile: tuple[str, ...] = _SHORT_PROFILE) -> None:
        super().__init__(*setup)
        self.profile = profile

    async def query_all(self, sql: str, params: dict[str, Any] | None = None, **_: Any) -> Any:
        return run([*self.setup, *self.profile], sql, params)

    async def query_one(self, sql: str, params: dict[str, Any] | None = None, **_: Any) -> Any:
        rows = await self.query_all(sql, params)
        return rows[0] if rows else None


@needs_clickhouse
@pytest.mark.asyncio
async def test_a_read_answers_whole_whatever_the_users_profile_sets() -> None:
    """Fails when a read takes its join strictness, a row limit, a filter or the empty
    aggregate's answer from the mover user's profile: a short page, verified against the
    copy's own read, would leave rows uncopied, and a check that reads no row would crash or
    pass."""
    ch = _Profiled(
        "USE loom",
        ddl("memory"),
        ddl("erasure_requests"),
        _insert(_row("k1", 1), _row("k2", 1), _row("k3", 1)),
    )
    pin = mover.ServerPin()
    pages = await _drain(mover._pages(ch, "memory", ("o", "n"), mover.HEAD_ORDER, 1, pin))
    assert sorted(r["memory_key"] for page in pages for r in page) == ["k1", "k2", "k3"]
    assert await _drain(mover._pages(ch, "memory", ("o", "none"), mover.HEAD_ORDER, 1, pin)) == []
    assert await mover._ledger(ch, "o", 1, pin) == []
    assert int((await mover.pending_mutations(ch, pin))["n"]) == 0


@needs_clickhouse
@pytest.mark.asyncio
async def test_a_read_past_a_profiles_limit_refuses_instead_of_answering_part() -> None:
    """Fails when a read past a limit of the mover user's profile answers the rows read so
    far (`break`): the copy would hold part of the scope and verify it."""
    ch = _Profiled(
        "USE loom",
        ddl("memory"),
        _insert(_row("k1", 1), _row("k2", 1), _row("k3", 1)),
        profile=("SET max_result_rows = 2", "SET result_overflow_mode = 'break'"),
    )
    with pytest.raises(Exception, match="TOO_MANY_ROWS_OR_BYTES"):
        await _drain(mover._pages(ch, "memory", ("o", "n"), mover.HEAD_ORDER, 1, mover.ServerPin()))


async def _drain(pages: Any) -> list[Any]:
    return [page async for page in pages]


@needs_clickhouse
@pytest.mark.asyncio
async def test_a_copied_head_carries_the_counters_a_read_serves() -> None:
    """Fails when a head is copied with the counters of its last write: the usage fold
    does not raise them on `loom.memory`, so a Postgres-served export would lose them."""
    used, seeded = (f"00000000-0000-0000-0000-00000000000{i}" for i in (1, 2))
    recalled = datetime(2026, 1, 6)
    ch = LocalCH(
        "USE loom",
        ddl("memory"),
        ddl("memory_usage_totals"),
        _insert(_row("used", 1, memory_id=used), _row("seeded", 1, memory_id=seeded)),
        "ALTER TABLE loom.memory UPDATE evidence_count = 7 WHERE memory_key = 'seeded' "
        "SETTINGS mutations_sync = 2",
        "INSERT INTO loom.memory_usage_totals (memory_id, org, namespace, evidence_count, "
        f"recall_count, last_recalled_at) VALUES ('{used}', 'o', 'n', 2, 50, '{recalled}'), "
        # The same id in another namespace counts for nothing here.
        f"('{seeded}', 'o', 'other', 40, 40, '{recalled}')",
    )
    [page] = await _drain(
        mover._pages(ch, "memory", ("o", "n"), mover.HEAD_ORDER, 1, mover.ServerPin())
    )
    heads = mover._counted(page, await mover._scope_totals(ch, ("o", "n"), 1))
    # clickhouse-local answers a time as its text.
    assert {
        r["memory_key"]: (r["evidence_count"], r["recall_count"], r["last_recalled_at"])
        for r in heads
    } == {"used": (3, 50, str(recalled)), "seeded": (7, 0, None)}


class _CappedLater(LocalCH):
    """The last page's read capped below the scope's rows: ClickHouse refuses it when
    its index analysis leaves the whole scope to read."""

    async def query_all(self, sql: str, params: dict[str, Any] | None = None, **_: Any) -> Any:
        if params and params.get("k3", "") >= "k039999":
            return run([*self.setup, "SET max_rows_to_read = 20000"], sql, params)
        return await super().query_all(sql, params)


@needs_clickhouse
@pytest.mark.asyncio
async def test_a_later_page_reads_a_range_of_the_index_not_the_scope(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when a page past the first reads the scope from its start (a tuple
    comparison, which the primary index does not narrow on): a copy quadratic in the
    scope's rows."""
    monkeypatch.setattr(mover, "PAGE_ROWS", 10_000)
    ch = _CappedLater(
        "USE loom",
        ddl("memory"),
        "INSERT INTO loom.memory (org, namespace, agent, user_id, session_id, memory_key, "
        "version, created_at) SELECT 'o', 'n', 'a', 'u', '-', "
        "concat('k', leftPad(toString(number), 6, '0')), 1, '2026-01-05' FROM numbers(50000)",
    )
    sizes = [
        len(page)
        async for page in mover._pages(
            ch, "memory", ("o", "n"), mover.HEAD_ORDER, 1, mover.ServerPin()
        )
    ]
    assert sizes == [10_000] * 5


class _Reads:
    """A ClickHouse answering nothing, keeping the statements it was sent."""

    def __init__(self) -> None:
        self.sql: list[str] = []
        self.params: list[Any] = []

    async def query_all(self, sql: str, params: Any = None) -> list[Any]:
        self.sql.append(sql)
        self.params.append(params)
        return [{"mover_host": "h", "mover_row": 0}]  # the server's row alone


@pytest.mark.asyncio
async def test_a_pass_reads_with_its_read_settings() -> None:
    """Fails when a page, a document page's size probe, a refusal page or a partition
    fingerprint reads without sequential consistency (a replica that has not fetched a
    quorum insert answers without it) or without the settings that keep its answer whole (a
    short refusal read verifies against itself), folds a key only within a partition,
    ignores the thread cap, or leaves the joined answer unordered."""
    ch = _Reads()
    await _drain(mover._pages(ch, "memory", ("o", "n"), mover.HEAD_ORDER, 2, mover.ServerPin()))
    await mover._partition_fingerprints(ch, "memory", "202601", 2, mover.ServerPin())
    await _drain(
        mover._pages(ch, "documents", ("o", "n"), ("source_uri",), 2, mover.ServerPin(), size="1")
    )
    await _drain(mover._refusal_pages(ch, "o", 2, mover.ServerPin()))
    assert len(ch.sql) == 4 and [p["threads"] for p in ch.params] == [2] * 4
    assert "mover_bytes" in ch.sql[2]  # the size probe
    orders = (", ".join(mover.HEAD_ORDER), "org, namespace", "source_uri", mover._REFUSAL_ORDER)
    # Ordered after the join too: the keyset goes on from the last row of a page.
    for sql, order in zip(ch.sql, orders, strict=True):
        assert sql.endswith(
            f"ORDER BY {order} "
            "SETTINGS max_threads = {threads:UInt32}, select_sequential_consistency = 1, "
            f"do_not_merge_across_partitions_select_final = 0, {cell_ch.WHOLE_SETTINGS}"
        ), sql


class _Kept(_Reads):
    """A ClickHouse with an empty ledger and no erased chunks, keeping the statements."""

    async def query_all(self, sql: str, params: Any = None) -> list[Any]:
        await super().query_all(sql, params)
        return [{"mover_host": "h", "mover_row": 0, "requests": [], "uris": []}]


class _NoTotals(_Reads):
    """A ClickHouse with no usage totals, keeping the statements."""

    async def query_all(self, sql: str, params: Any = None) -> list[Any]:
        await super().query_all(sql, params)
        return []


@pytest.mark.asyncio
async def test_the_usage_totals_read_whole() -> None:
    """Fails when the scope's usage totals go without `WHOLE_SETTINGS`: a profile's row
    limit would copy heads with their counters short of what a read serves."""
    ch = _NoTotals()
    assert await mover._scope_totals(ch, ("o", "n"), 2) == {}
    (sql,) = ch.sql
    assert sql.endswith(f"SETTINGS max_threads = {{threads:UInt32}}, {cell_ch.WHOLE_SETTINGS}")


@pytest.mark.asyncio
async def test_the_part_sets_ledger_and_erased_chunks_read_with_their_settings() -> None:
    """Fails when the part sets, the erasure ledger or the erased-chunk read goes without
    the settings that keep its answer whole or, for the last two, sequentially consistent: a
    partition missing from the part sets is never fingerprinted, and a stamp or a request
    missing from the others lets an erased head into the copy."""
    ch = _Kept()
    pin = mover.ServerPin()
    await mover._part_sets(ch, "memory", pin)
    await mover._ledger(ch, "o", 2, pin)
    await mover._erased_chunks(ch, ("o", "n"), ["u"], 2, pin)
    part_sets, ledger, chunks = ch.sql
    assert part_sets.endswith(f"ORDER BY partition SETTINGS {cell_ch.WHOLE_SETTINGS}")
    for sql in (ledger, chunks):
        assert sql.endswith(
            "SETTINGS max_threads = {threads:UInt32}, select_sequential_consistency = 1, "
            f"do_not_merge_across_partitions_select_final = 0, {cell_ch.WHOLE_SETTINGS}"
        ), sql


class _Checked:
    """A ClickHouse with nothing for the mover's checks to refuse, keeping the statements it
    was sent."""

    def __init__(self) -> None:
        self.sql: list[str] = []

    def _answer(self, sql: str) -> list[dict[str, Any]]:
        self.sql.append(sql)
        if "currentUser()" in sql:
            return [{"u": "mover"}]
        if "AS users" in sql:
            return [{"h": "h", "users": 1, "storage": "local_directory"}]
        if "system.users" in sql:
            return [{"storage": "local_directory"}]
        if "system.grants" in sql:
            return [{"h": "h", "writes": 1, "revoked": 0, "changes": 0}]
        if "system.role_grants" in sql:
            return [{"h": "h", "roles": 0}]
        if "engine = 'Replicated'" in sql:
            return []
        if "system.databases" in sql:
            return [{"engine": "Atomic"}]
        if authority_copy.MARKER in sql:
            return [{"m": []}]
        if "system.mutations" in sql:
            return [{"n": 0, "id": "", "failed": "", "degraded": 0, "mover_host": "h"}]
        if "storage_authority" in sql:
            return [{"authority": "clickhouse", "epoch": 1, "deployment_id": "d"}]
        return []

    async def raw_bytes(self, sql: str) -> bytes:
        assert sql == "CHECK GRANT INSERT ON loom.memory"
        return b"1"

    async def query_all(self, sql: str, params: Any = None) -> list[dict[str, Any]]:
        return self._answer(sql)

    async def query_one(self, sql: str, params: Any = None) -> dict[str, Any] | None:
        rows = self._answer(sql)
        return rows[0] if rows else None


@pytest.mark.asyncio
@pytest.mark.authority_copy
async def test_every_check_reads_its_whole_answer(monkeypatch: pytest.MonkeyPatch) -> None:
    """Fails when a check, ClickHouse's record or the marker's read goes without
    `WHOLE_SETTINGS`: a profile's row limit or filter could hide a grant that lets Loom's
    user undo its fence, a live build whose erasures miss the copy, a table with a TTL, a
    table's bytes or the marker an erasure must reach, and an empty aggregate would answer
    no row."""
    monkeypatch.setattr(pg, "enabled", lambda: False)
    monkeypatch.setattr(mover, "as_analyst", lambda *_: contextlib.nullcontext())
    ch = _Checked()
    await mover.ch_record(ch)
    await mover.check_fenceable(ch, "loom")
    await mover.check_next_user(ch, "loom", "loom_next", "pw")
    await mover.check_live_builds(ch)
    await mover.check_no_ttl(ch)
    await mover.check_capacity(ch, 1.0)
    await mover.pending_mutations(ch, mover.ServerPin())
    assert await mover.last_rate(ch) is None
    assert await authority_copy.marker(ch) is None
    assert len(ch.sql) == 16
    for sql in ch.sql:
        assert " SETTINGS " in sql and sql.rstrip().endswith(cell_ch.WHOLE_SETTINGS), sql


class _CarriesConstants:
    """A ClickHouse that carries a constant of a read through the join, as some versions do:
    the row naming the server answers the constant when the read finds no rows."""

    async def query_all(self, sql: str, params: Any = None) -> list[Any]:
        carried = re.search(r"(?<!materialize\()\b1 AS mover_row", sql) is not None
        return [{"mover_host": "h", "mover_row": int(carried)}]


@pytest.mark.asyncio
async def test_an_empty_read_answers_no_row_where_clickhouse_carries_a_constant() -> None:
    """Fails when the selected row marker is a constant: on a ClickHouse that carries it
    through the join, the row naming the server reads as a row of the scope."""
    pages = await _drain(
        mover._pages(
            _CarriesConstants(), "memory", ("o", "n"), mover.HEAD_ORDER, 1, mover.ServerPin()
        )
    )
    assert pages == []


@pytest.mark.asyncio
async def test_a_copy_reads_documents_within_their_byte_budget() -> None:
    """Fails when the copy reads document pages by rows alone: a page of 1000 documents of
    tens of MB each."""
    ch = _Reads()
    await mover._copy_documents(ch, None, ("o", "n"), 1, mover.ServerPin(), mover.Copied())
    assert mover._DOCUMENT_BYTES in ch.sql[0]


class _ElsewhereEmpty:
    """A ClickHouse server other than the pass's, answering every read with no rows."""

    async def query_all(self, sql: str, params: Any = None) -> list[Any]:
        return [{"mover_host": "other", "mover_row": 0}]


@pytest.mark.asyncio
async def test_an_empty_read_from_another_server_refuses() -> None:
    """Fails when a read that answers no rows goes unchecked, or is checked by another
    request, which can reach another server: a replica lacking a unit's rows answers that
    way, and the pass would record the fingerprint read elsewhere for a unit it never
    copied."""
    reads = (
        lambda pin: _drain(
            mover._pages(_ElsewhereEmpty(), "memory", ("o", "n"), mover.HEAD_ORDER, 1, pin)
        ),
        lambda pin: _drain(
            mover._pages(
                _ElsewhereEmpty(), "documents", ("o", "n"), ("source_uri",), 1, pin, size="1"
            )
        ),
        lambda pin: _drain(mover._refusal_pages(_ElsewhereEmpty(), "o", 1, pin)),
        lambda pin: mover._partition_fingerprints(_ElsewhereEmpty(), "memory", "202601", 1, pin),
        lambda pin: mover._part_sets(_ElsewhereEmpty(), "memory", pin),
    )
    for read in reads:
        pin = mover.ServerPin()
        pin.check("h")
        with pytest.raises(mover.Refused, match="two ClickHouse servers"):
            await read(pin)


def _fold_statement() -> tuple[str, Any]:
    """The previous build's usage fold fallback ALTER UPDATE and its parameters."""
    when = datetime(2026, 1, 1, tzinfo=UTC)
    return fold_alter(
        "o", "n", "00000000-0000-0000-0000-000000000001", evidence=3, recall=2, recalled=when
    )


def _held_back(sql: str, params: Any) -> list[tuple[str, bool]]:
    """Each mutation `sql` makes in clickhouse-local, and whether the pass's predicate
    holds a pass back for it."""
    rows = run(
        ["USE loom", ddl("memory"), sql],
        "SELECT command, NOT match(command, {c:String}) AS held FROM system.mutations",
        {**params, "c": mover.COUNTERS_ONLY},
    )
    return [(str(r["command"]), bool(int(r["held"]))) for r in rows]


def _fold_command() -> str:
    """`system.mutations.command` of the usage fold's fallback, as ClickHouse spells it."""
    [(command, held)] = _held_back(*_fold_statement())
    assert not held, command
    return command


@needs_clickhouse
@pytest.mark.asyncio
async def test_only_the_usage_folds_counter_mutation_holds_no_pass_back() -> None:
    """Fails when the usage fold's counter-only fallback, as the previous build's fold
    writes it, holds passes back, or when a mutation that sets any column beside the recall
    counters (before, between or after them) or removes rows is left out of the
    hold-back."""
    fold = _fold_command()
    # Spelt with or without the parentheses ClickHouse puts around it.
    assert re.match(mover.COUNTERS_ONLY, fold) and re.match(mover.COUNTERS_ONLY, fold[1:])
    first = "(UPDATE evidence_count = "
    between = "), recall_count = "
    before_where = ") WHERE "
    assert fold.count(between) == 1 and fold.count(before_where) == 1
    recall = fold[fold.index("recall_count = ") : fold.index("), last_recalled_at = ")]
    held = (
        fold.replace(first, "(UPDATE value = lower(value), evidence_count = "),
        # The fold's whole text after another assignment: held only with the anchor.
        "(UPDATE value = lower(value), " + fold[1:],
        fold.replace(between, "), value = lower(value), recall_count = "),
        # An assignment between two copies of the fold's own text, which a span that may
        # cross `=` would swallow.
        fold.replace(between, f"), value = lower(value), {recall}{between}"),
        fold.replace(before_where, "), value = lower(value) WHERE "),
        fold.replace(before_where, "), tombstoned_at = now() WHERE "),
        "(UPDATE tombstoned_at = now(), value = '' WHERE org = 'o')",
        "(DELETE WHERE org = 'o' AND user_id = 'u')",
    )
    ch = LocalCH()
    for command in (fold, *held):
        [row] = await ch.query_all(
            "SELECT NOT match({s:String}, {c:String}) AS held",
            params={"s": command, "c": mover.COUNTERS_ONLY},
        )
        assert bool(int(row["held"])) is (command != fold), command
    # A further command in the fold's ALTER is a mutation of its own, held back.
    sql, params = _fold_statement()
    both = sql.replace(
        " SETTINGS mutations_sync", ", DELETE WHERE org = 'o' SETTINGS mutations_sync"
    )
    assert sorted(held for _command, held in _held_back(both, params)) == [False, True]


def test_reads_from_two_servers_refuse() -> None:
    pin = mover.ServerPin()
    pin.check("h1")
    pin.check("h1")
    with pytest.raises(mover.Refused, match="two ClickHouse servers"):
        pin.check("h2")


# ---- the fingerprint pass ---------------------------------------------------------------


class _CH:
    def __init__(self, parts: dict[str, str], scopes: dict[str, dict[tuple[str, str], int]]):
        self.parts, self.scopes = parts, scopes
        self.read: list[str] = []

    async def query_all(self, sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        if "system.parts" in sql:
            rows = [{"partition": p, "parts": s} for p, s in self.parts.items()]
        else:
            self.read.append(params["p"])
            rows = [
                {"org": o, "namespace": n, "n": f, "u": 1, "h": 2}
                for (o, n), f in self.scopes.get(params["p"], {}).items()
            ]
        return [dict(r, mover_host="h", mover_row=1) for r in rows] or [
            {"mover_host": "h", "mover_row": 0}
        ]


class _MoverRows:
    """A Postgres connection whose mover rows are `rows`."""

    def __init__(self, rows: list[tuple[str, str, str, str, str]]) -> None:
        self.rows = rows

    async def fetch(self, sql: str, *args: Any) -> list[dict[str, Any]]:
        assert "FROM loom.authority_mover_scopes WHERE source_table = $1" in sql
        return [
            {"org": o, "namespace": n, "partition_id": p, "fingerprint": f, "parts": s}
            for o, n, p, f, s in self.rows
        ]


def _recording(monkeypatch: pytest.MonkeyPatch, rows: list[tuple[str, str, str, str, str]]) -> None:
    @asynccontextmanager
    async def dedicated(**_: Any) -> Any:
        yield _MoverRows(rows)

    monkeypatch.setattr(pg, "dedicated", dedicated)


def _fp(n: int) -> str:
    return f"{mover.FORM}:{n}:1:2"


async def _pass(ch: _CH) -> mover.Pass:
    return await mover.fingerprint_pass(ch, "memory", threads=1, pin=mover.ServerPin())


@pytest.mark.asyncio
async def test_a_pass_reads_only_partitions_whose_parts_or_form_changed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _recording(
        monkeypatch,
        [
            ("o", "same", "p1", _fp(3), "s1"),
            ("o", "merged", "p2", _fp(3), "old"),
            ("o", "written", "p3", _fp(3), "old"),
            ("o", "gone", "p4", _fp(3), "s4"),
            ("o", "old-form", "p5", "3:1:2", "s5"),
        ],
    )
    ch = _CH(
        {"p1": "s1", "p2": "new", "p3": "new", "p5": "s5", "p6": "s6"},
        {
            "p2": {("o", "merged"): 3},
            "p3": {("o", "written"): 4},
            "p5": {("o", "old-form"): 3},
            "p6": {("o", "fresh"): 1},
        },
    )
    out = await _pass(ch)
    assert sorted(ch.read) == ["p2", "p3", "p5", "p6"]
    assert out.changed == {("o", "written"), ("o", "gone"), ("o", "old-form"), ("o", "fresh")}
    assert out.parts["p4"] == "" and out.scopes["p4"] == {}
    assert mover._fingerprints_for(("o", "gone"), {"memory": out}) == {("memory", "p4"): ""}
    # Only the recomputed partitions a scope holds rows or a mover row in: a first pass
    # writes no mover row for a partition the scope never had rows in.
    assert mover._fingerprints_for(("o", "fresh"), {"memory": out}) == {("memory", "p6"): _fp(1)}
    # Rows count every partition: as recorded where skipped, as read where recomputed.
    assert out.rows[("o", "same")] == 3 and out.rows[("o", "written")] == 4
    assert ("o", "gone") not in out.rows


@pytest.mark.asyncio
@pytest.mark.parametrize("marked", [mover.PENDING + _fp(3), mover.PENDING, "forgotten"])
async def test_a_scope_left_unverified_or_forgotten_is_copied_again(
    monkeypatch: pytest.MonkeyPatch, marked: str
) -> None:
    """A copy cut short or failing verification leaves its rows pending with no part set,
    and an erasure marks them forgotten: their partitions are read again and the scope
    counts as changed though nothing was written since, while a verified scope beside
    it stays unchanged."""
    _recording(
        monkeypatch,
        [("o", "a", "p1", _fp(3), "s1"), ("o", "s", "p1", marked, "")],
    )
    ch = _CH({"p1": "s1"}, {"p1": {("o", "a"): 3, ("o", "s"): 3}})
    out = await _pass(ch)
    assert ch.read == ["p1"]
    assert out.changed == {("o", "s")}


# ---- the pass loop ----------------------------------------------------------------------


class _Calls:
    def __init__(self, outcomes: list[Any]) -> None:
        self.outcomes, self.verified = outcomes, 0
        self.waits: list[float] = []


def _loop(monkeypatch: pytest.MonkeyPatch, outcomes: list[Any]) -> _Calls:
    """`_copy_verified` with each copy's outcome scripted: a list of problems, or an
    exception the copy raises."""
    calls = _Calls(outcomes)

    async def copy_scope(*_: Any) -> mover.Copied:
        outcome = calls.outcomes.pop(0)
        if isinstance(outcome, Exception):
            raise outcome
        calls.problems = outcome  # type: ignore[attr-defined]
        return mover.Copied(heads=1, revisions=2)

    async def verify_scope(copy: Any, scope: Any, copied: Any) -> list[str]:
        return calls.problems  # type: ignore[attr-defined,no-any-return]

    async def verified(copy: Any, scope: Any) -> None:
        calls.verified += 1

    async def sleep(seconds: float) -> None:
        calls.waits.append(seconds)

    monkeypatch.setattr(mover, "copy_scope", copy_scope)
    monkeypatch.setattr(mover, "verify_scope", verify_scope)
    monkeypatch.setattr(mover, "_verified", verified)
    monkeypatch.setattr(asyncio, "sleep", sleep)
    return calls


@pytest.mark.asyncio
async def test_a_scope_verifying_on_a_later_try_is_recorded_verified(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when a scope verifying on a later try is not recorded, or when a torn read,
    which a replica's fetch of the revision's part may end, is tried again at once."""
    calls = _loop(monkeypatch, [["hashes differ"], mover.Torn("torn"), []])
    copied = await mover._copy_verified(None, _COPY, ("o", "n"), {}, 1, mover.ServerPin())
    assert (copied.heads, copied.revisions, calls.verified) == (1, 2, 1)
    assert calls.waits == [mover.TORN_WAIT_S]


@pytest.mark.asyncio
async def test_three_failures_stop_the_run_naming_the_scope_its_rows_left_pending(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls = _loop(monkeypatch, [["a"], mover.Torn("heads read without their revision"), ["c"]])
    with pytest.raises(mover.Refused, match=r"scope o/n failed verification 3 times: c"):
        await mover._copy_verified(None, _COPY, ("o", "n"), {}, 1, mover.ServerPin())
    assert calls.verified == 0 and not calls.outcomes
    # A torn last try refuses without a wait after it.
    calls = _loop(monkeypatch, [["a"], ["b"], mover.Torn("heads read without their revision")])
    with pytest.raises(mover.Refused, match="3 times: heads read without"):
        await mover._copy_verified(None, _COPY, ("o", "n"), {}, 1, mover.ServerPin())
    assert calls.waits == []


@pytest.mark.asyncio
async def test_a_copy_error_is_not_retried_as_a_verification(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _loop(monkeypatch, [RuntimeError("Postgres went away"), []])
    with pytest.raises(RuntimeError, match="went away"):
        await mover._copy_verified(None, _COPY, ("o", "n"), {}, 1, mover.ServerPin())


# ---- preconditions ----------------------------------------------------------------------


# What every server answers for a user the fence can lock (`check_fenceable`).
_LOCKABLE_USER = {
    "users": 1,
    "storage": "local_directory",
    "writes": 1,
    "revoked": 0,
    "changes": 0,
    "roles": 0,
}


class _GrantsCH:
    """The answers to the fence's checks and the next user's: `servers` maps each host to
    what differs there from a user the fence can lock, `cluster` is the one the mover reads
    every replica through, `login` whether that cluster logs in as Loom's user, and
    `configured` the cluster LOOM_CH_CLUSTER names, which `system.clusters` lists as the
    servers `listed`."""

    def __init__(
        self,
        servers: dict[str, dict[str, Any]] | None = None,
        *,
        me: str = "loom_mover",
        cluster: str = "",
        login: bool = False,
        engine: str = "Atomic",
        users: dict[str, str] | None = None,
        granted: bytes = b"1\n",
        configured: str = "",
        listed: tuple[str, ...] = ("h1",),
    ) -> None:
        self.servers = {"h1": {}} if servers is None else servers
        self.configured, self.listed = configured, listed
        self.me, self.cluster, self.login, self.engine = me, cluster, login, engine
        self.granted = granted
        self.users = {"loom_app": "local_directory", "loom_next": "local_directory"}
        self.users.update(users or {})

    async def query_one(self, sql: str, params: dict[str, Any] | None = None) -> Any:
        if "currentUser" in sql:
            return {"u": self.me}
        if "engine = 'Replicated'" in sql:
            return {"name": self.cluster} if self.cluster else None
        if "system.databases" in sql:
            return {"engine": self.engine}
        if "system.clusters" in sql:
            assert params == {"c": self.cluster, "u": "loom_app"}, params
            return {"n": int(self.login)}
        storage = self.users.get((params or {})["u"])
        return None if storage is None else {"storage": storage}

    async def query_all(self, sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        if "FROM system.clusters" in sql:
            assert params == {"c": self.configured}, params
            return [{"host_name": h, "port": 9000, "shard_num": 1} for h in self.listed]
        # Each server's row of the columns this read selects, so a read left out leaves its
        # columns unread.
        assert params["u"] == "loom_app" and params["d"] == settings.ch_database, params
        assert ("clusterAllReplicas" in sql) == bool(self.cluster), sql
        columns = re.findall(r" AS (\w+)", sql)
        # "h1#2": a second server answering under the host name "h1".
        return [
            {"h": host.split("#", 1)[0]}
            | {c: ({**_LOCKABLE_USER, **diff})[c] for c in columns if c != "h"}
            for host, diff in self.servers.items()
        ]

    async def raw_bytes(self, sql: str) -> bytes:
        return self.granted


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "ch",
    [
        _GrantsCH(),
        _GrantsCH({"h1": {"storage": "replicated"}}),
        # A `Shared` database whose configured cluster lists every replica.
        _GrantsCH(
            {"h1": {}, "h2": {}},
            cluster="loom",
            engine="Shared",
            configured="loom",
            listed=("h1", "h2"),
        ),
        # One whose configured cluster lists one server: the connected server is every one.
        _GrantsCH({"h1": {"storage": "replicated"}}, engine="Shared", configured="default"),
    ],
)
async def test_a_user_that_cannot_change_users_can_be_locked(
    monkeypatch: pytest.MonkeyPatch, ch: _GrantsCH
) -> None:
    """Fails when the fence's check refuses a user it can lock: on one server, on a `Shared`
    database whose configured cluster lists every replica, or on one whose cluster lists one
    server, which a configured cluster cannot list more of."""
    monkeypatch.setattr(settings, "ch_cluster", ch.configured)
    await mover.check_fenceable(ch, "loom_app")


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("ch", "reason"),
    [
        (_GrantsCH({"h1": {"users": 0}}), "no user loom_app on h1"),
        (_GrantsCH({"h1": {"storage": "users_xml"}}), "stored in users_xml on h1"),
        (_GrantsCH({"h1": {"storage": "ldap"}}), "stored in ldap on h1"),
        (
            _GrantsCH(engine="Shared"),
            "^a `Shared` database whose servers no configured cluster lists lets the mover "
            "check loom_app on the connected server alone: set LOOM_CH_CLUSTER to the cluster "
            "that lists them, so it reads every replica$",
        ),
        # Replicated access storage reaches the other replicas late: the check reads them.
        (
            _GrantsCH({"h1": {"storage": "replicated"}}, engine="Shared"),
            "no configured cluster lists",
        ),
        # A cluster configured that `system.clusters` does not list.
        (_GrantsCH(engine="Shared", configured="loom", listed=()), "no configured cluster lists"),
        (_GrantsCH({"h1": {"writes": 0}}), "may not insert into loom on h1"),
        (_GrantsCH({"h1": {"revoked": 1}}), "may not insert into loom on h1"),
        (_GrantsCH({"h1": {"changes": 1}}), "can change users on h1"),
        (_GrantsCH({"h1": {"roles": 1}}), "holds roles on h1"),
        # A writer through a role holds roles, whatever it may write.
        (_GrantsCH({"h1": {"roles": 1, "writes": 0}}), "holds roles on h1"),
        (_GrantsCH(me="loom_app"), "the user it locks"),
        (_GrantsCH({"h1": {}, "h2": {}}, cluster="loom", login=True), "logs in to its servers"),
        # One server of several differs, and the refusal names it.
        (_GrantsCH({"h1": {}, "h2": {"users": 0}}, cluster="loom"), "no user loom_app on h2"),
        (_GrantsCH({"h1": {}, "h2": {"changes": 1}}, cluster="loom"), "change users on h2"),
        (_GrantsCH({"h1": {}, "h2": {"storage": "ldap"}}, cluster="loom"), "ldap on h2"),
        # Two servers under one host name: the fence refuses the same pair, so this check
        # must too, before a freeze records `migrating`.
        (
            _GrantsCH({"a": {}, "a#2": {}}, cluster="c"),
            r"two servers of cluster c answer under one host name \(a, a\)",
        ),
        # The reads of every replica need READ ON REMOTE, checked before them.
        (
            _GrantsCH({"h1": {}, "h2": {}}, cluster="loom", granted=b"0\n"),
            "lacks READ ON REMOTE, which --precopy needs",
        ),
    ],
)
async def test_a_user_the_lock_cannot_hold_is_refused(
    monkeypatch: pytest.MonkeyPatch, ch: _GrantsCH, reason: str
) -> None:
    """Fails when the fence's check admits, on any server, a user that could give itself its
    hosts back (a privilege that changes users, or a role that could carry one), one ALTER
    USER cannot lock (not stored in SQL-managed storage), one that is not the deployment's
    writer, one the mover checks on the connected server alone where the others cannot be
    read, the mover's own user, the one the cluster logs in as, or two servers that answer
    under one host name."""
    monkeypatch.setattr(settings, "ch_cluster", ch.configured)
    with pytest.raises(mover.Refused, match=reason):
        await mover.check_fenceable(ch, "loom_app")


@pytest.mark.asyncio
async def test_a_check_of_the_user_clickhouse_does_not_answer_is_refused() -> None:
    """Fails when a read of the replicas that ClickHouse refuses (a login the replicas
    refuse, a grant the mover lacks) ends `--precopy` with a traceback, not a refusal naming
    the error."""
    from clickhouse_connect.driver.exceptions import DatabaseError

    ch = _GrantsCH({"h1": {}, "h2": {}}, cluster="loom")

    async def refused(sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        raise DatabaseError("Code: 497. DB::Exception: Not enough privileges")

    ch.query_all = refused  # type: ignore[method-assign]
    with pytest.raises(
        mover.Refused, match=r"^ClickHouse refused or did not answer what loom_app may do \("
    ):
        await mover.check_fenceable(ch, "loom_app")


@pytest.mark.skipif(CLICKHOUSE is None, reason="needs the clickhouse binary")
@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("grants", "reason"),
    [
        ("GRANT INSERT ON loom.* TO u", None),
        ("GRANT ALL ON loom.* TO u", None),
        # What `loom ch-setup --print-sql` grants Loom's user on its database.
        ("GRANT CURRENT GRANTS ON loom.* TO u", None),
        ("GRANT SELECT ON loom.*, INSERT ON *.* TO u", None),
        ("GRANT INSERT ON loom.*, SELECT ON system.* TO u", None),
        ("GRANT INSERT ON *.* TO u; REVOKE INSERT ON other.t FROM u", None),
        # The reader `loom ch-setup` creates, and writers elsewhere or of one table.
        ("GRANT SELECT ON loom.* TO u", "may not insert"),
        ("GRANT INSERT ON other.* TO u", "may not insert"),
        ("GRANT INSERT ON loom.memory TO u", "may not insert"),
        ("GRANT INSERT ON *.* TO u; REVOKE INSERT ON loom.memory FROM u", "may not insert"),
        ("GRANT INSERT ON loom.* TO u; REVOKE INSERT ON loom.memory FROM u", "may not insert"),
        ("GRANT INSERT ON loom.*, ALTER USER ON *.* TO u", "can change users"),
        ("GRANT INSERT ON loom.*, ACCESS MANAGEMENT ON *.* TO u", "can change users"),
        ("GRANT INSERT ON loom.*, ROLE ADMIN ON *.* TO u", "can change users"),
        ("GRANT INSERT ON loom.*, CREATE USER ON *.* TO u", "can change users"),
        ("GRANT INSERT ON loom.*, DROP USER ON *.* TO u", "can change users"),
        ("CREATE USER o; GRANT INSERT ON loom.* TO u; GRANT IMPERSONATE ON o TO u", "change users"),
        ("CREATE ROLE r; GRANT INSERT ON loom.* TO u; GRANT r TO u", "holds roles"),
    ],
)
async def test_the_fence_checks_read_clickhouses_own_grants(
    monkeypatch: pytest.MonkeyPatch, grants: str, reason: str | None
) -> None:
    """Fails when the checks misread `system.grants` as ClickHouse writes it: `ALL` and
    `ACCESS MANAGEMENT` listed as the privileges they hold, a partial revoke as a row of its
    own, `IMPERSONATE` on a user with no database."""
    monkeypatch.setattr(settings, "ch_database", "loom")
    ch = LocalCH("CREATE USER u", *grants.split("; "))
    if reason is None:
        await mover.check_fenceable(ch, "u")
    else:
        with pytest.raises(mover.Refused, match=reason):
            await mover.check_fenceable(ch, "u")


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("ch", "next_user", "reason"),
    [
        (_GrantsCH(), "loom_app", "a user of its own"),
        (_GrantsCH(me="loom_next"), "loom_next", "a user of its own"),
        (_GrantsCH(users={"loom_next": "users_xml"}), "loom_next", "defined in XML"),
        (_GrantsCH(), "loom_none", "no user loom_none"),
        (_GrantsCH(granted=b"0\n"), "loom_next", "lacks INSERT"),
    ],
)
async def test_a_next_user_the_switch_cannot_start_on_is_refused(
    ch: _GrantsCH, next_user: str, reason: str
) -> None:
    with pytest.raises(mover.Refused, match=reason):
        await mover.check_next_user(ch, "loom_app", next_user, "pw")


@pytest.mark.asyncio
async def test_a_next_user_that_writes_memory_passes() -> None:
    await mover.check_next_user(_GrantsCH(), "loom_app", "loom_next", "pw")


class _OneCH:
    def __init__(self, one: Any = None, rows: list[dict[str, Any]] | None = None) -> None:
        self.one, self.rows = one, rows or []

    async def query_one(self, sql: str, params: Any = None) -> Any:
        return self.one

    async def query_all(self, sql: str, params: Any = None) -> list[dict[str, Any]]:
        return self.rows


class _PartsCH:
    """Answers the sizing read with `per_table` bytes, recording the tables it sums."""

    def __init__(self, per_table: dict[str, int]) -> None:
        self.per_table = per_table

    async def query_all(self, sql: str, params: Any = None) -> list[dict[str, Any]]:
        assert "GROUP BY table" in sql
        self.tables = params["t"]
        return [{"table": t, "b": b} for t, b in self.per_table.items()]


@pytest.mark.asyncio
async def test_the_capacity_estimate_keeps_its_headroom() -> None:
    """Fails when the estimate leaves out a table the copy fills, or grows a table's bytes
    by another table's factor, or loses its headroom."""
    assert set(mover.GROWTH) == set(mover.FINGERPRINTED)
    ch = _PartsCH({"memory": 2 * 10**9, "datasets": 10**9})
    estimate = 2 * 10**9 * mover.GROWTH["memory"] + 10**9 * mover.GROWTH["datasets"]
    assert await mover.check_capacity(ch, estimate * 1.3 / 1e9 + 0.1) == int(estimate)
    assert set(ch.tables) == {
        "memory",
        "memory_versions",
        "documents",
        "datasets",
        "memory_refusals",
    }
    with pytest.raises(mover.Refused, match="30% headroom exceeds --pg-capacity-gb"):
        await mover.check_capacity(ch, estimate * 1.3 / 1e9 - 0.1)


@pytest.mark.asyncio
async def test_a_table_ttl_refuses_and_a_column_naming_ttl_does_not() -> None:
    """Fails when a TTL that deletes rows passes, or one that only moves parts (tiering,
    which the Postgres authority keeps) or a column's text naming TTL refuses."""
    column = "CREATE TABLE loom.memory (`c` String COMMENT ' TTL ') ENGINE = RMT ORDER BY c"
    await mover.check_no_ttl(_OneCH(rows=[{"name": "memory", "create_table_query": column}]))
    table = "CREATE TABLE loom.memory (`c` DateTime) ENGINE = RMT ORDER BY c TTL c + 1"
    with pytest.raises(mover.Refused, match="memory"):
        await mover.check_no_ttl(_OneCH(rows=[{"name": "memory", "create_table_query": table}]))
    base = "CREATE TABLE loom.memory (`c` DateTime) ENGINE = RMT ORDER BY c TTL "
    tiering = (
        "multiIf(namespace = 'a,b', c + toIntervalDay(3), c + toIntervalDay(9)) TO VOLUME 'warm'"
    )
    kept = (
        tiering,
        f"{tiering}, c + toIntervalDay(30) TO DISK 'cold' SETTINGS index_granularity = 64",
        "c + toIntervalDay(1) RECOMPRESS CODEC(ZSTD(9))",
    )
    deleting = (
        f"{tiering}, c + toIntervalDay(90)",
        f"c + toIntervalDay(90) DELETE, {tiering}",
        "c + toIntervalDay(90) DELETE WHERE namespace = 'x'",
        "c + toIntervalDay(90) GROUP BY c SET n = sum(n)",
        # Quoted text that spells a clause is not one.
        "c + toIntervalDay(90) DELETE WHERE namespace = ' TO VOLUME '",
        "c + toIntervalDay(90) TO VOLUME ' SETTINGS ', c + toIntervalDay(99)",
    )
    for ttl in kept:
        assert not mover.deleting_ttl(base + ttl), ttl
    for ttl in deleting:
        assert mover.deleting_ttl(base + ttl), ttl
    # A column TTL clears the column's values in place.
    columns = "CREATE TABLE loom.memory (`c` DateTime, `value` String TTL c + toIntervalDay(30)"
    assert mover.deleting_ttl(columns + ") ENGINE = RMT ORDER BY c")
    named = "CREATE TABLE loom.memory (`c` DateTime, ` TTL ` String DEFAULT ' TTL '"
    assert not mover.deleting_ttl(named + ") ENGINE = RMT ORDER BY c")


@needs_clickhouse
def test_a_ttl_as_clickhouse_spells_it() -> None:
    """Fails when the TTL's elements are read past its clause into the table's settings,
    which ClickHouse lists after it, several of them."""
    create = (
        "CREATE TABLE loom.t (c DateTime, n UInt32) ENGINE = MergeTree ORDER BY c "
        "TTL c + toIntervalDay(1) RECOMPRESS CODEC(ZSTD(9))"
    )
    [kept] = run(
        [create + " SETTINGS index_granularity = 64, merge_with_ttl_timeout = 3600"],
        "SELECT create_table_query FROM system.tables WHERE name = 't'",
    )
    query = str(kept["create_table_query"])
    assert query.count(" SETTINGS ") == 1 and ", merge_with_ttl_timeout" in query, query
    assert not mover.deleting_ttl(query)
    [deleting] = run(
        [f"{create}, c + toIntervalDay(90) SETTINGS index_granularity = 64"],
        "SELECT create_table_query FROM system.tables WHERE name = 't'",
    )
    assert mover.deleting_ttl(str(deleting["create_table_query"]))
    [column] = run(
        [
            "CREATE TABLE loom.t (c DateTime, v String TTL c + toIntervalDay(30) COMMENT 'x') "
            "ENGINE = MergeTree ORDER BY c"
        ],
        "SELECT create_table_query FROM system.tables WHERE name = 't'",
    )
    assert mover.deleting_ttl(str(column["create_table_query"])), column


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("record", "reason"),
    [
        (None, "records no authority"),
        ({"authority": "migrating", "epoch": 2}, "the switch has begun"),
        ({"authority": "postgres", "epoch": 1}, "already postgres"),
    ],
)
async def test_the_pre_copy_needs_a_clickhouse_record(
    monkeypatch: pytest.MonkeyPatch, record: Any, reason: str
) -> None:
    """Fails when a pass starts without ClickHouse recording `clickhouse`, or when a refusal
    of a `migrating` record does not send the operator to `--abort`, which undoes the
    freeze."""
    from server.core import pg_profile

    async def recorded(ch: Any, *, warn: bool = True) -> Any:
        return record

    monkeypatch.setattr(pg_profile, "ch_record_if_migrated", recorded)
    with pytest.raises(mover.Refused, match=reason) as refused:
        await mover.ch_record(None)
    if record and record["authority"] == "migrating":
        assert "--abort" in str(refused.value)  # which undoes the freeze
        # `--apply` and `--abort` read past it.
        assert await mover.ch_record(None, migrating=True) == record
    else:
        with pytest.raises(mover.Refused, match=reason):
            await mover.ch_record(None, migrating=True)


@pytest.mark.parametrize(
    ("field", "value", "reason"),
    [
        ("storage_authority", "postgres", "LOOM_STORAGE_AUTHORITY=clickhouse"),
        ("pg_dsn", "", "LOOM_PG_DSN"),
        ("retention_memory_days", 30, "TTLs"),
        ("retention_memory_embeddings_days", 30, "TTLs"),
        ("retention_documents_days", 30, "TTLs"),
        ("ch_timeout_read_s", 0, "LOOM_CH_TIMEOUT_READ_S"),
        ("ch_timeout_read_s", float("nan"), "LOOM_CH_TIMEOUT_READ_S"),
        ("ch_timeout_read_s", float("inf"), "LOOM_CH_TIMEOUT_READ_S"),
    ],
)
def test_the_settings_a_pre_copy_refuses(
    monkeypatch: pytest.MonkeyPatch, field: str, value: Any, reason: str
) -> None:
    monkeypatch.setattr(settings, "storage_authority", "clickhouse")
    monkeypatch.setattr(settings, "pg_dsn", "postgres://x")
    monkeypatch.setattr(settings, "ch_timeout_read_s", 30)
    mover.check_settings()
    monkeypatch.setattr(settings, field, value)
    with pytest.raises(mover.Refused, match=reason):
        mover.check_settings()


class _PG:
    """A Postgres with the mover's binding statements: `held` is its authority record
    (absent when the table is), `memory` whether it holds a memory head, `copy` the id of
    the pre-copy it holds."""

    def __init__(
        self, held: dict[str, Any] | None, *, tables: bool, memory: bool, copy: str | None = None
    ) -> None:
        self.held, self.tables, self.memory, self.copy = held, tables, memory, copy
        self.migrated = False
        self.inserted: list[Any] = []

    async def fetchval(self, sql: str, *args: Any) -> Any:
        if "to_regclass" in sql:
            return self.tables or self.migrated
        if "SELECT copy_id" in sql:
            return self.copy
        assert sql.startswith("SELECT 1 FROM loom."), sql
        return 1 if self.memory else None

    async def fetchrow(self, sql: str, *args: Any) -> Any:
        return self.held

    async def execute(self, sql: str, *args: Any) -> None:
        if "INSERT INTO loom.authority_mover_copy" in sql:
            self.copy = args[0]
        self.inserted.append(args)


def _bound(monkeypatch: pytest.MonkeyPatch, store: _PG) -> None:
    from server.core.schema import pg_migrate

    async def migrate(**_: Any) -> None:
        store.migrated = True

    @asynccontextmanager
    async def transaction() -> Any:
        yield store

    monkeypatch.setattr(pg_migrate, "migrate", migrate)
    monkeypatch.setattr(pg, "fetchval", store.fetchval)
    monkeypatch.setattr(pg, "fetchrow", store.fetchrow)
    monkeypatch.setattr(pg, "transaction", transaction)
    monkeypatch.setattr(pg, "connection", transaction)


_RECORD = {"authority": "clickhouse", "epoch": 4, "deployment_id": "d1"}
_MIGRATING = {"authority": "migrating", "deployment_id": "d1"}
_ABORTING = {"authority": "aborting", "deployment_id": "d1"}


@pytest.mark.asyncio
async def test_an_empty_postgres_is_bound_to_the_deployment_with_a_copy_of_its_own(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    store = _PG(None, tables=False, memory=False)
    _bound(monkeypatch, store)
    copy = await mover.bind_postgres(_RECORD, None)
    assert copy.deployment_id == "d1" and copy.copy_id == store.copy
    assert store.migrated and store.inserted == [(4, "d1"), (copy.copy_id,)]


@pytest.mark.asyncio
async def test_a_command_beside_another_on_the_postgres_refuses(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when two commands hold one Postgres at once (two first passes would both insert
    its record; a pass beside `--abort` could mark a copy it empties), when the lock
    outlives the command's session, when it is taken on a pooled connection, which a command
    that stopped would hand back still holding it, or when the command's refusal is replaced
    by a statement on a session that went (the pass whose lock went with it is told to run
    again)."""
    import asyncpg

    sent: list[str] = []
    held = [False]

    class _Session:
        async def fetchval(self, sql: str, *args: Any) -> bool:
            assert args == (mover._PASS_LOCK,)
            sent.append(sql)
            return not held[0]

        async def execute(self, sql: str, *args: Any) -> None:
            sent.append(sql)
            raise asyncpg.exceptions.ConnectionDoesNotExistError("connection was closed")

    classes: list[str] = []
    closed: list[bool] = []

    @asynccontextmanager
    async def dedicated(**kwargs: Any) -> Any:
        classes.append(kwargs.get("session_class", "short"))
        try:
            yield _Session()
        finally:
            closed.append(True)  # closing the session frees its lock

    monkeypatch.setattr(pg, "dedicated", dedicated)
    monkeypatch.setattr(pg, "connection", None)
    with pytest.raises(mover.Refused, match="no longer holds"):
        async with mover.pass_lock():
            raise mover.Refused("this Postgres no longer holds the pre-copy c")
    assert sent == ["SELECT pg_try_advisory_lock($1)"] and closed == [True]
    # Nor after a command that ended well: its session may have gone too.
    sent.clear()
    async with mover.pass_lock():
        pass
    assert sent == ["SELECT pg_try_advisory_lock($1)"] and closed == [True, True]
    # A long place: the command's own short sessions still open under a cap of 1.
    assert classes == ["long", "long"]
    held[0] = True
    with pytest.raises(mover.Refused, match="another `loom authority migrate` command"):
        async with mover.pass_lock():
            raise AssertionError("ran beside another command")


@pytest.mark.asyncio
async def test_binding_migrates_on_a_short_place_while_the_pass_lock_holds_the_long_one(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when a pass's Postgres migrations wait for a long place, which the pass lock
    holds under the default cap of 1: `--precopy` would wait forever."""
    from server.core.schema import pg_migrate

    store = _PG(None, tables=False, memory=False)
    _bound(monkeypatch, store)

    class _Conn:
        async def close(self, **_: Any) -> None:
            return None

    async def connect_dedicated(**_: Any) -> _Conn:
        return _Conn()

    async def migrate(*, connect: Any = None) -> None:
        async with (connect or pg.migration_session)():  # the real default
            store.migrated = True

    monkeypatch.setattr(pg, "connect_dedicated", connect_dedicated)
    monkeypatch.setattr(pg_migrate, "migrate", migrate)
    monkeypatch.setattr(settings, "pg_dedicated_long_max_sessions", 1)
    async with pg.dedicated(session_class="long"):  # the pass lock's place
        await asyncio.wait_for(mover.bind_postgres(_RECORD, None), 5)
    assert store.migrated


@pytest.mark.asyncio
async def test_the_movers_own_copy_is_taken_up_again(monkeypatch: pytest.MonkeyPatch) -> None:
    store = _PG(_MIGRATING, tables=True, memory=True, copy="c1")
    _bound(monkeypatch, store)
    marked = authority_copy.Marker("d1", "c1")
    assert await mover.bind_postgres(_RECORD, marked) == marked
    assert store.inserted == []


@pytest.mark.asyncio
async def test_a_copy_that_changed_while_postgres_migrated_is_refused(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when the binding trusts its check from before the migrations: another
    mover bound the same Postgres in between."""
    from server.core.schema import pg_migrate

    store = _PG(_MIGRATING, tables=True, memory=True, copy="c1")
    _bound(monkeypatch, store)

    async def migrate(**_: Any) -> None:
        store.copy = "c2"

    monkeypatch.setattr(pg_migrate, "migrate", migrate)
    with pytest.raises(mover.Refused, match="marks the pre-copy c1, .* holds c2"):
        await mover.bind_postgres(_RECORD, authority_copy.Marker("d1", "c1"))
    assert store.inserted == []
    # Another deployment's mover recorded `migrating` here while this one migrated.
    other = _PG(None, tables=False, memory=False)
    _bound(monkeypatch, other)

    async def taken(**_: Any) -> None:
        other.migrated = True
        other.held = {"authority": "migrating", "deployment_id": "d2"}

    monkeypatch.setattr(pg_migrate, "migrate", taken)
    with pytest.raises(mover.Refused, match="not this mover's copy"):
        await mover.bind_postgres(_RECORD, None)
    assert other.inserted == []


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("store", "marked", "reason"),
    [
        # Another Postgres holds the marked copy: the erasures reach only that one.
        (_PG(None, tables=False, memory=False), "c1", "holds none"),
        (_PG(_MIGRATING, tables=True, memory=True, copy="c2"), "c1", "holds c2"),
    ],
)
async def test_a_postgres_other_than_the_marked_copy_is_refused_before_it_is_migrated(
    monkeypatch: pytest.MonkeyPatch, store: _PG, marked: str, reason: str
) -> None:
    _bound(monkeypatch, store)
    with pytest.raises(mover.Refused, match=f"marks the pre-copy {marked}, .* {reason}"):
        await mover.bind_postgres(_RECORD, authority_copy.Marker("d1", marked))
    assert not store.migrated and store.inserted == []
    with pytest.raises(mover.Refused, match="marks a pre-copy of deployment d0"):
        await mover.bind_postgres(_RECORD, authority_copy.Marker("d0", "c1"))


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("held", "memory", "reason"),
    [
        ({"authority": "migrating", "deployment_id": "d2"}, False, "not this mover's copy"),
        ({"authority": "postgres", "deployment_id": "d1"}, False, "records postgres"),
        (None, True, "holds copied rows and records no authority"),
    ],
)
async def test_a_postgres_another_deployment_holds_is_refused_before_it_is_migrated(
    monkeypatch: pytest.MonkeyPatch, held: Any, memory: bool, reason: str
) -> None:
    store = _PG(held, tables=True, memory=memory)
    _bound(monkeypatch, store)
    with pytest.raises(mover.Refused, match=reason):
        await mover.bind_postgres(_RECORD, None)
    assert not store.migrated and store.inserted == []


@pytest.mark.asyncio
async def test_a_postgres_an_unfinished_abort_left_is_refused(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when a pass binds a Postgres recording `aborting`, which only an `--abort` that
    has not finished leaves: the pass would take the copy back up, and that abort, going on,
    would delete its marker and its id under the pass, so erasures would skip what the pass
    copies."""
    from server.core.schema import pg_migrate

    store = _PG(_ABORTING, tables=True, memory=False, copy="c1")
    _bound(monkeypatch, store)
    refused = (
        r"^an `--abort` of the pre-copy c1 on this Postgres has not finished; run "
        r"`loom authority migrate --abort` again$"
    )
    with pytest.raises(mover.Refused, match=refused):
        await mover.bind_postgres(_RECORD, authority_copy.Marker("d1", "c1"))
    assert not store.migrated and store.inserted == []
    # The abort's transaction committed while the migrations ran: refused under the lock.
    store = _PG(_MIGRATING, tables=True, memory=True, copy="c1")
    _bound(monkeypatch, store)

    async def aborted(**_: Any) -> None:
        store.held, store.memory = _ABORTING, False

    monkeypatch.setattr(pg_migrate, "migrate", aborted)
    with pytest.raises(mover.Refused, match=refused):
        await mover.bind_postgres(_RECORD, authority_copy.Marker("d1", "c1"))
    assert store.inserted == []


@pytest.mark.asyncio
async def test_a_copy_with_memory_that_no_marker_names_is_refused(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when a pass reuses a copy holding memory after its marker went: erasures
    since did not reach it. A copy bound before its first mark holds no memory yet."""
    store = _PG(_MIGRATING, tables=True, memory=True, copy="c1")
    _bound(monkeypatch, store)
    refused = "holds the pre-copy c1 with copied rows, .* marks no"
    with pytest.raises(mover.Refused, match=refused) as e:
        await mover.bind_postgres(_RECORD, None)
    assert str(e.value).endswith("run `loom authority migrate --abort` on it, then `--precopy`")
    assert not store.migrated and store.inserted == []
    empty = _PG(_MIGRATING, tables=True, memory=False, copy="c1")
    _bound(monkeypatch, empty)
    copy = await mover.bind_postgres(_RECORD, None)
    assert copy == authority_copy.Marker("d1", "c1") and empty.migrated


# ---- status and the command -------------------------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("copy", "reason"),
    [(None, "no pre-copy pass has run"), ("c1", "an `--abort` of the pre-copy c1 on this")],
)
async def test_status_refuses_a_postgres_with_no_pass_or_an_unfinished_abort(
    monkeypatch: pytest.MonkeyPatch, copy: str | None, reason: str
) -> None:
    """Fails when `--status` on the Postgres a stopped `--abort` left (the copy's id, a
    record of `aborting`) says to start with `--precopy`, which refuses that Postgres, or
    reports the copy as changed."""

    async def fetchval(sql: str, *args: Any) -> Any:
        return copy is not None

    async def fetchrow(sql: str, *args: Any) -> Any:
        return _ABORTING

    class _Conn:
        async def fetchval(self, sql: str, *args: Any) -> Any:
            return copy is not None if "to_regclass" in sql else copy

    @asynccontextmanager
    async def connection() -> Any:
        yield _Conn()

    monkeypatch.setattr(pg, "fetchval", fetchval)
    monkeypatch.setattr(pg, "fetchrow", fetchrow)
    monkeypatch.setattr(pg, "connection", connection)
    with pytest.raises(mover.Refused, match=reason):
        await mover.status(None, 1, "d1")


@pytest.mark.asyncio
async def test_status_refuses_a_postgres_that_is_not_this_movers_copy(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when `--status` reports every scope of a Postgres-authority deployment as
    changed instead of refusing it."""
    store = _PG({"authority": "postgres", "deployment_id": "d1"}, tables=True, memory=True)
    _bound(monkeypatch, store)
    with pytest.raises(mover.Refused, match="records postgres"):
        await mover.status(None, 1, "d1")


@pytest.mark.authority_copy
@pytest.mark.asyncio
async def test_status_counts_the_changed_scopes_rows_and_predicts_from_the_copy_rate(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when --status counts other scopes' rows or leaves out a changed org's refusals,
    predicts from anything but the last copy rate, misses a scope a pass would refuse, or
    reads a Postgres that is not the copy ClickHouse marks."""

    async def fingerprints(
        ch: Any, threads: int, pin: Any, timeout_s: float
    ) -> dict[str, mover.Pass]:
        assert timeout_s == 45.0
        return {
            "memory": mover.Pass(
                changed={("o", "a"), ("o", "b\x00")},
                rows={("o", "a"): 40, ("o", "quiet"): 9000},
            ),
            "memory_versions": mover.Pass(changed=set(), rows={("o", "a"): 60}),
            # An org Postgres cannot store: never copied, so neither changed nor counted.
            "memory_refusals": mover.Pass(
                changed={("o\x00", ""), ("p", "")}, rows={("o\x00", ""): 500, ("p", ""): 30}
            ),
        }

    async def last_rate(ch: Any) -> float:
        return 50.0

    marked: list[Any] = [authority_copy.Marker("d1", "c")]

    async def marker(*_: Any) -> Any:
        return marked[0]

    _bound(monkeypatch, _PG(_MIGRATING, tables=True, memory=True, copy="c"))
    monkeypatch.setattr(authority_copy, "marker", marker)
    monkeypatch.setattr(mover, "fingerprints", fingerprints)
    monkeypatch.setattr(mover, "last_rate", last_rate)
    state = await mover.status(None, 1, "d1", 45.0)
    assert state.rows == 130  # a changed org's refusals count too
    assert state.changed == {"memory": 2, "memory_versions": 0, "memory_refusals": 1}
    assert state.predicted_seconds == pytest.approx(state.fingerprint_seconds + 2.6)
    assert (state.unstorable, state.unstorable_orgs) == ([("o", "b\x00")], ["o\x00"])
    marked[0] = authority_copy.Marker("d1", "other")
    with pytest.raises(mover.Refused, match="marks the pre-copy other"):
        await mover.status(None, 1, "d1")
    # No marker, and a copy with memory: erasures since did not reach it.
    marked[0] = None
    with pytest.raises(mover.Refused, match="holds the pre-copy c with copied rows"):
        await mover.status(None, 1, "d1")

    # Two first passes raced: a refusal naming both copies, not a traceback.
    async def two(*_: Any) -> Any:
        raise authority_copy.TwoMarkers(
            [authority_copy.Marker("d1", "c1"), authority_copy.Marker("d1", "c2")]
        )

    monkeypatch.setattr(authority_copy, "marker", two)
    with pytest.raises(mover.Refused, match=r"\(c1, c2\)"):
        await mover.status(None, 1, "d1")


@pytest.mark.asyncio
async def test_the_last_rate_is_rows_per_second_of_copying() -> None:
    assert await mover.last_rate(_OneCH({"rows": "600", "copy_ms": "2000"})) == 300.0
    assert await mover.last_rate(_OneCH(None)) is None


def _run(argv: list[str]) -> int:
    import argparse

    parser = argparse.ArgumentParser()
    authority_migrate.add_parser(parser.add_subparsers(dest="cmd"))
    args = parser.parse_args(argv)
    return int(args.func(args))


def test_the_command_refuses_bad_arguments_before_connecting(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    def no_connect(*_: Any, **__: Any) -> int:
        raise AssertionError("connected")

    monkeypatch.setattr(authority_migrate, "run_connected", no_connect)
    assert _run(["authority", "migrate", "--status", "--threads", "0"]) == 2
    for timeout in ("0", "nan", "inf"):
        assert _run(["authority", "migrate", "--status", "--fingerprint-timeout", timeout]) == 2
    for capacity in ("0", "nan", "inf"):
        argv = ["authority", "migrate", "--precopy", "--loom-user", "u", "--next-user", "n"]
        assert _run([*argv, "--pg-capacity-gb", capacity]) == 2
    assert _run(["authority", "migrate", "--precopy", "--loom-user", "u"]) == 2
    assert "--next-user, --pg-capacity-gb" in capsys.readouterr().err


def test_the_fingerprint_timeout_defaults_to_the_movers() -> None:
    import argparse

    parser = argparse.ArgumentParser()
    authority_migrate.add_parser(parser.add_subparsers(dest="cmd"))
    args = parser.parse_args(["authority", "migrate", "--status"])
    assert args.fingerprint_timeout == mover.FINGERPRINT_TIMEOUT_S


@pytest.mark.asyncio
async def test_status_passes_the_fingerprint_timeout(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when `--status` drops the fingerprint timeout, counts an org-unit table's
    changes as scopes, leaves the orgs out of the rows line, or drops the line naming the
    orgs whose refusals a pass skips."""
    import argparse

    seen: list[Any] = []

    async def ch_record(_: Any) -> dict[str, Any]:
        return {"deployment_id": "d"}

    async def status(*a: Any) -> mover.Status:
        seen.append(a)
        return mover.Status(
            changed={"memory": 2, "memory_refusals": 1},
            rows=7,
            fingerprint_seconds=1.5,
            last_rate=None,
            unstorable_orgs=["o\x00"],
        )

    monkeypatch.setattr(mover, "check_settings", lambda: None)
    monkeypatch.setattr(mover, "ch_record", ch_record)
    monkeypatch.setattr(mover, "status", status)
    args = argparse.Namespace(threads=2, fingerprint_timeout=60.0)
    assert await authority_migrate._status(None, args) == 0
    assert seen == [(None, 2, "d", 60.0)]
    assert capsys.readouterr().out == (
        "memory: 2 scopes changed since their last copy\n"
        "memory_refusals: 1 orgs changed since their last copy\n"
        "rows in the changed scopes and orgs: 7\n"
        "orgs Postgres cannot store, whose refusals a pass skips: ['o\\x00']\n"
        "fingerprint pass: 1.5 s\n"
        "predicted window: unknown until a pre-copy pass has copied rows\n"
    )


@pytest.mark.asyncio
async def test_status_checks_the_settings_before_it_reads_clickhouse(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import argparse

    async def ch_record(_: Any) -> dict[str, Any]:
        raise AssertionError("read ClickHouse")

    monkeypatch.setattr(settings, "storage_authority", "clickhouse")
    monkeypatch.setattr(settings, "pg_dsn", "postgres://x")
    monkeypatch.setattr(settings, "ch_timeout_read_s", 0)
    monkeypatch.setattr(mover, "ch_record", ch_record)
    args = argparse.Namespace(threads=1, fingerprint_timeout=60.0)
    with pytest.raises(mover.Refused, match="LOOM_CH_TIMEOUT_READ_S"):
        await authority_migrate._status(None, args)


@pytest.mark.asyncio
async def test_only_the_fingerprint_reads_run_under_the_fingerprint_timeout(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when a fingerprint read keeps the read class's deadline, or when the wider
    one outlives the fingerprints (a copy's reads, which bound its idle transaction)."""
    from server.core import ch as ch_mod

    monkeypatch.setattr(settings, "ch_timeout_read_s", 30)
    seen: list[float] = []

    async def fingerprint_pass(ch: Any, table: str, threads: int, pin: Any) -> Any:
        seen.append(ch_mod.class_timeout_s("read"))
        return mover.Pass()

    monkeypatch.setattr(mover, "fingerprint_pass", fingerprint_pass)
    await mover.fingerprints(None, 1, mover.ServerPin(), 77.0)
    assert seen == [77.0] * len(mover.FINGERPRINTED)
    assert ch_mod.class_timeout_s("read") == 30


@pytest.mark.asyncio
async def test_recording_part_sets_takes_each_org_s_lock_first(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when `_settle_parts` changes mover rows outside the lock of the org they belong
    to, which an erasure's removal from the copy takes to mark the same rows, or without
    checking first, as each of a pass's transactions does, that this Postgres still holds
    the pass's copy."""

    events: list[Any] = []

    class _Conn(_CopyConn):
        async def fetch(self, sql: str, *args: Any) -> list[Any]:
            events.append(("pg", "orgs", args))
            return [{"org": "b"}, {"org": "a"}]

        async def execute(self, sql: str, *args: Any) -> str:
            statements.append(sql)
            return await super().execute(sql, *args)

        def transaction(self) -> Any:
            @asynccontextmanager
            async def tx() -> Any:
                events.append(("pg", "begin", ()))
                self.open = True
                yield
                self.open = False
                events.append(("pg", "commit", ()))

            return tx()

    statements: list[str] = []
    conn = _Conn(events)

    @asynccontextmanager
    async def dedicated(**_: Any) -> Any:
        yield conn

    monkeypatch.setattr(pg, "dedicated", dedicated)
    passes = {
        "memory": mover.Pass(parts={"202601": "p1"}),
        "memory_versions": mover.Pass(parts={"202601": "p2", "202602": "p3"}),
    }
    await mover._settle_parts(_COPY, passes)
    tables = ["memory", "memory_versions", "memory_versions"]
    partitions = ["202601", "202601", "202602"]
    lock = "SELECT pg_advisory_xact_lock($1, hashtext($2))"
    update = "UPDATE loom.authority_mover_scopes s SET parts = v.parts FROM unnest($2::text[], $3::text[], $4::text[]) AS v(t, p, parts)"
    assert events == [
        ("pg", "orgs", (tables, partitions)),
        ("pg", "begin", ()),
        ("pg", "held", ("d",)),
        ("pg", lock, (authority_copy.ORG_LOCK, "a")),
        ("pg", update, ("a", tables, partitions, ["p1", "p2", "p3"])),
        ("pg", "commit", ()),
        ("pg", "begin", ()),
        ("pg", "held", ("d",)),
        ("pg", lock, (authority_copy.ORG_LOCK, "b")),
        ("pg", update, ("b", tables, partitions, ["p1", "p2", "p3"])),
        ("pg", "commit", ()),
    ]
    # Each update reaches only the rows of the org whose lock it holds.
    updates = [sql for sql in statements if sql.startswith("UPDATE")]
    assert len(updates) == 2 and all("WHERE s.org = $1 AND" in sql for sql in updates)
    events.clear()
    await mover._settle_parts(_COPY, {"memory": mover.Pass()})
    assert events == []


@pytest.mark.asyncio
async def test_promoting_a_verified_scope_takes_the_org_lock_first(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when `_verified` changes a unit's mover rows before it holds the org lock a
    removal from the copy takes to mark the same rows (the two deadlock): an erasure's marks
    a scope's rows, the org's deletion its refusal unit's (namespace '') too; or when it
    touches rows other than the unit's pending ones: a verified fingerprint in a skipped
    partition, cut out of its form, would make every later pass copy it again."""

    events: list[Any] = []
    statements: list[str] = []

    class _Conn(_CopyConn):
        async def execute(self, sql: str, *args: Any) -> str:
            statements.append(sql)
            return await super().execute(sql, *args)

    @asynccontextmanager
    async def dedicated(**_: Any) -> Any:
        yield _Conn(events)

    monkeypatch.setattr(pg, "dedicated", dedicated)
    await mover._verified(_COPY, ("o", "n"))
    # The binding check first, then the lock, as in every transaction of a pass.
    assert events[:2] == [
        ("pg", "held", ("d",)),
        ("pg", "SELECT pg_advisory_xact_lock($1, hashtext($2))", (authority_copy.ORG_LOCK, "o")),
    ]
    assert [e[1].split()[0] for e in events[2:]] == ["DELETE", "UPDATE"]
    deleted, promoted = statements[1:]
    assert deleted.endswith("WHERE org = $1 AND namespace = $2 AND fingerprint = $3")
    assert events[2][2] == ("o", "n", mover.PENDING)
    assert promoted.endswith("WHERE org = $1 AND namespace = $2 AND fingerprint LIKE $3")
    assert events[3][2] == ("o", "n", mover.PENDING + "%", len(mover.PENDING) + 1)
    # An org's rows (namespace ''), which the org's deletion marks: under the lock too.
    events.clear()
    await mover._verified(_COPY, ("o", ""))
    assert events[1][1:] == (
        "SELECT pg_advisory_xact_lock($1, hashtext($2))",
        (authority_copy.ORG_LOCK, "o"),
    )
    assert [e[1].split()[0] for e in events[2:]] == ["DELETE", "UPDATE"]


@pytest.mark.asyncio
async def test_the_command_closes_its_postgres_pool(monkeypatch: pytest.MonkeyPatch) -> None:
    closed: list[bool] = []

    async def close_pool() -> None:
        closed.append(True)

    async def work() -> int:
        raise mover.Refused("no")

    monkeypatch.setattr(pg, "close_pool", close_pool)
    with pytest.raises(mover.Refused):
        await authority_migrate._closing_pg(work())
    assert closed == [True]


def test_the_build_check_names_the_markers_migration() -> None:
    """Fails when the marker's migration is renumbered and the build check still admits
    a process whose schema lacks it: its erasures would not reach the copy."""
    [marker] = MIGRATIONS_DIR.glob("*_authority_copy.sql")
    assert marker.name == f"{mover.COPY_MIGRATION:03d}_authority_copy.sql"


@pytest.mark.asyncio
async def test_a_live_process_of_an_older_build_refuses_the_pass(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when a pass starts while a process whose erasures and org deletions cannot
    reach the copy serves the deployment, or when the refusal does not say so."""
    from server.core import instances

    live: list[dict[str, Any]] = []

    async def read_live(ch: Any, *, all_deployments: bool = False) -> list[dict[str, Any]]:
        assert all_deployments
        return live

    monkeypatch.setattr(instances, "read_live", read_live)
    live[:] = [{"label": "new", "instance_id": "i1", "schema_version": mover.COPY_MIGRATION}]
    await mover.check_live_builds(None)
    live.append({"label": "", "instance_id": "i2", "schema_version": mover.COPY_MIGRATION - 1})
    with pytest.raises(
        mover.Refused,
        match=f"^these live processes run a build before migration {mover.COPY_MIGRATION}, "
        "whose erasures, redactions and org deletions do not reach the copy: i2; roll this "
        "build out first$",
    ):
        await mover.check_live_builds(None)


class _Mutations:
    """A server applying `pending[i]` mutations at its i-th check, with `degraded`
    read-only replicas."""

    def __init__(self, *pending: int, degraded: int = 0) -> None:
        self.pending, self.degraded = list(pending), degraded

    async def query_one(self, sql: str, params: Any = None) -> dict[str, Any]:
        assert "FROM system.mutations" in sql and "NOT is_done" in sql
        assert "FROM system.replicas" in sql and "is_readonly OR is_session_expired" in sql
        # An erasure rewrites each copied table, and the chunks name the documents it
        # reached; the usage fold's counter updates hold nothing back.
        assert set(params["t"]) == {
            "memory",
            "memory_versions",
            "documents",
            "datasets",
            "memory_refusals",
            "chunks",
        }
        assert params["c"] == mover.COUNTERS_ONLY
        assert "AND NOT match(command, {c:String})" in sql
        n = self.pending.pop(0)
        failed = "Memory limit exceeded" if n else ""
        return {
            "n": n,
            "id": "0000000007" if n else "",
            "failed": failed,
            "degraded": self.degraded,
            "mover_host": "h1",
        }


@pytest.mark.asyncio
async def test_a_copy_waits_for_its_servers_mutations(monkeypatch: pytest.MonkeyPatch) -> None:
    """Fails when a copy reads while the server still applies a mutation of a copied
    table (an erasure another replica finished), or waits past its bound."""
    monkeypatch.setattr(mover, "_MUTATION_POLL_S", 0)
    ch = _Mutations(2, 1, 0)
    await mover.wait_for_mutations(ch, mover.ServerPin())
    assert ch.pending == []
    monkeypatch.setattr(mover, "MUTATION_WAIT_S", -1)
    with pytest.raises(
        mover.Refused,
        match="still waits: mutation 0000000007 .* is applying, failing with: Memory limit "
        "exceeded; .*KILL MUTATION",
    ):
        await mover.wait_for_mutations(_Mutations(1), mover.ServerPin())
    with pytest.raises(mover.Refused, match="still waits: its replica .* is read-only"):
        await mover.wait_for_mutations(_Mutations(0, degraded=1), mover.ServerPin())
    with pytest.raises(mover.Refused, match="two ClickHouse servers"):
        pin = mover.ServerPin()
        pin.check("h0")
        await mover.wait_for_mutations(_Mutations(0), pin)


@pytest.mark.authority_copy
@pytest.mark.asyncio
async def test_the_pre_copy_checks_everything_before_it_binds_or_marks(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when a step of `--precopy` is dropped or reordered: the marker before the first
    copy, and every precondition before Postgres is bound or the marker set; or when its
    report prints a count in another's place or leaves one out."""
    import argparse

    calls: list[str] = []

    passed: dict[str, tuple[Any, ...]] = {}

    def step(name: str, result: Any = None) -> Any:
        async def run(*a: Any, **__: Any) -> Any:
            calls.append(name)
            passed[name] = a
            if name == refuse_at:
                raise mover.Refused(name)
            return result

        return run

    refuse_at = ""
    monkeypatch.setattr(mover, "check_settings", lambda: calls.append("settings"))
    report = mover.Report(
        changed={"memory": 2, "memory_refusals": 1},
        scopes=4,
        orgs=5,
        deferred=6,
        unstorable_orgs=7,
        rows=800,
        added=3,
        skipped=Counter({"memory": 9, "memory_versions": 0}),
        left_out=10,
        replaced=11,
        seconds=12.0,
        copy_seconds=4.0,
    )
    for name, result in {
        "ch_record": {"deployment_id": "d", "epoch": 1},
        "check_no_ttl": None,
        "check_fenceable": None,
        "check_next_user": None,
        "check_live_builds": None,
        "check_capacity": 2.5e9,
        "bind_postgres": authority_copy.Marker("d", "c"),
        # A distinct count for each line of the report.
        "precopy": report,
        "record_pass": None,
    }.items():
        monkeypatch.setattr(mover, name, step(name, result))
    marked: list[Any] = [None]

    async def marker(*_: Any) -> Any:
        calls.append("marker")
        if marked[0] == "two":
            raise authority_copy.TwoMarkers(
                [authority_copy.Marker("d", "c"), authority_copy.Marker("d", "other")]
            )
        return marked[0]

    async def mark(_ch: Any, copy: Any) -> None:
        calls.append("mark")
        assert copy == authority_copy.Marker("d", "c")
        marked[0] = landed

    landed: Any = authority_copy.Marker("d", "c")

    @asynccontextmanager
    async def pass_lock() -> Any:
        calls.append("lock")
        try:
            yield
        finally:
            calls.append("unlock")

    monkeypatch.setattr(authority_copy, "marker", marker)
    monkeypatch.setattr(mover, "mark", mark)
    monkeypatch.setattr(mover, "pass_lock", pass_lock)
    args = argparse.Namespace(
        loom_user="u", next_user="n", pg_capacity_gb=1.0, threads=1, fingerprint_timeout=60.0
    )
    assert await authority_migrate._precopy(None, args) == 0
    assert passed["precopy"] == (None, authority_copy.Marker("d", "c"), 1, 60.0)
    assert capsys.readouterr().out == (
        "pre-copy: 4 scopes and 5 orgs' refusals copied and verified (memory 2, "
        "memory_refusals 1 changed, 6 scopes or orgs' refusals left for the next pass while "
        "their server could hold deleted rows), 800 rows sent in 12.0 s (200 rows/s copied), "
        "3 refusals new to Postgres; estimated size 2.50 GB\n"
        "not copied: 10 deleted document heads an erasure reached; rows Postgres cannot "
        "store: memory 9; orgs whose name Postgres cannot store, whose refusals are "
        "skipped: 7\n"
        "copied with '-': 11 refusals read with text Postgres cannot store in a column no "
        "match reads, that column stored as '-' where new\n"
    )
    order = [
        "settings",
        "ch_record",
        "check_no_ttl",
        "check_fenceable",
        "check_next_user",
        "check_live_builds",
        "check_capacity",
        "lock",
        "marker",
        "bind_postgres",
        "mark",
        "marker",
        "precopy",
        "unlock",
        "record_pass",
    ]
    assert calls == order
    # A pass after the first keeps the marker it finds: its copy id names this Postgres.
    calls.clear()
    report.skipped["memory"] = 0  # every row stored: the line says so
    assert await authority_migrate._precopy(None, args) == 0
    assert calls == [c for c in order if c != "mark"][:-4] + ["precopy", "unlock", "record_pass"]
    assert "; rows Postgres cannot store: none; orgs whose" in capsys.readouterr().out
    # Another first pass marked its own copy at the same time: this one copies nothing.
    marked[0], landed = None, authority_copy.Marker("d", "other")
    calls.clear()
    with pytest.raises(mover.Refused, match="marks other, not the pre-copy c"):
        await authority_migrate._precopy(None, args)
    assert "precopy" not in calls
    # It reads both rows: the refusal names both copies, and this one copies nothing.
    marked[0], landed = None, "two"
    calls.clear()
    with pytest.raises(mover.Refused, match=r"\(c, other\)"):
        await authority_migrate._precopy(None, args)
    assert calls[-3:] == ["mark", "marker", "unlock"]
    marked[0] = None
    for refuse_at in order[1:7]:
        calls.clear()
        with pytest.raises(mover.Refused):
            await authority_migrate._precopy(None, args)
        assert "bind_postgres" not in calls and "mark" not in calls, refuse_at


@pytest.mark.authority_copy
@pytest.mark.asyncio
async def test_a_pass_refuses_two_markers_before_it_binds(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when `--precopy` binds its Postgres while ClickHouse marks two pre-copies: the
    refusal, which names both, must come first, so the pass writes nothing to a copy
    erasures, redactions and org deletions fail closed on."""
    import argparse

    async def nothing(*_: Any, **__: Any) -> Any:
        return {"deployment_id": "d", "epoch": 1}

    async def two(*_: Any) -> Any:
        raise authority_copy.TwoMarkers(
            [authority_copy.Marker("d", "c1"), authority_copy.Marker("d", "c2")]
        )

    async def bind(*_: Any) -> Any:
        raise AssertionError("bound")

    monkeypatch.setattr(mover, "check_settings", lambda: None)
    for name in ("ch_record", "check_no_ttl", "check_fenceable", "check_next_user"):
        monkeypatch.setattr(mover, name, nothing)
    for name in ("check_live_builds", "check_capacity"):
        monkeypatch.setattr(mover, name, nothing)

    @asynccontextmanager
    async def pass_lock() -> Any:
        yield

    monkeypatch.setattr(authority_copy, "marker", two)
    monkeypatch.setattr(mover, "bind_postgres", bind)
    monkeypatch.setattr(mover, "pass_lock", pass_lock)
    args = argparse.Namespace(
        loom_user="u", next_user="n", pg_capacity_gb=1.0, threads=1, fingerprint_timeout=60.0
    )
    with pytest.raises(mover.Refused, match="c1, c2"):
        await authority_migrate._precopy(None, args)


class _CopyConn:
    """A dedicated Postgres connection that appends each statement to `events`."""

    def __init__(self, events: list[Any]) -> None:
        self.events = events
        self.open = False
        self.sql: list[str] = []  # each statement whole

    def transaction(self) -> Any:
        from contextlib import asynccontextmanager

        @asynccontextmanager
        async def tx() -> Any:
            self.open = True
            yield
            self.open = False

        return tx()

    async def execute(self, sql: str, *args: Any) -> str:
        assert self.open
        self.sql.append(sql)
        self.events.append(("pg", sql.split(" WHERE")[0], args))
        return "OK"

    async def fetch(self, sql: str, *args: Any) -> list[Any]:
        self.events.append(("pg", "fetch", ()))
        return []

    async def fetchrow(self, sql: str, *args: Any) -> dict[str, int]:
        self.events.append(("pg", "fetchrow", ()))
        return {"n": 0, "digest": 0}

    async def fetchval(self, sql: str, *args: Any) -> str:
        """The pass's binding check: this Postgres holds `_COPY`."""
        assert self.open and sql == mover._STILL_HELD, sql
        self.events.append(("pg", "held", args))
        return _COPY.copy_id


class _EmptyCH:
    """A ClickHouse with no rows in the scope and no pending mutation."""

    def __init__(self, events: list[Any]) -> None:
        self.events = events

    async def query_one(self, sql: str, params: Any = None) -> dict[str, Any]:
        assert "FROM system.mutations" in sql
        self.events.append(("ch", "mutations"))
        return {"n": 0, "id": "", "failed": "", "degraded": 0, "mover_host": "h"}

    async def query_all(self, sql: str, params: Any = None) -> list[Any]:
        if "loom.memory_usage_totals" in sql:
            self.events.append(("ch", "loom.memory_usage_totals"))
            return []
        self.events.append(("ch", sql.split(" FINAL")[0].rsplit(" ", 1)[1]))
        return [{"mover_host": "h", "mover_row": 0}]

    async def insert(self, table: str, rows: list[Any], settings: Any = None) -> None:
        self.events.append(("ch", table, rows))


@pytest.mark.asyncio
async def test_a_copy_locks_then_checks_mutations_before_it_touches_the_scope(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when a copy deletes or reads before it holds the lock an erasure's removal from
    the copy takes, or before it checks that this Postgres still holds the pass's copy;
    reads before the mutation check under that lock; holds the pool's idle timeout or none
    instead of one covering a ClickHouse read with its retries twice over; or reads the
    revisions before the heads."""

    events: list[Any] = []

    conns: list[_CopyConn] = []

    @asynccontextmanager
    async def dedicated(**_: Any) -> Any:
        events.append(("pg", "dedicated"))
        conns.append(_CopyConn(events))
        yield conns[-1]

    monkeypatch.setattr(pg, "dedicated", dedicated)
    monkeypatch.setattr(pg, "idle_across_ch_read_ms", lambda: 1234)
    await mover.copy_scope(_EmptyCH(events), _COPY, ("o", "n"), {}, 1, mover.ServerPin())
    assert events[:9] == [
        ("pg", "dedicated"),
        ("pg", "SET LOCAL idle_in_transaction_session_timeout = 2468", ()),
        ("pg", "held", ("d",)),
        ("pg", "SELECT pg_advisory_xact_lock($1, hashtext($2))", (authority_copy.ORG_LOCK, "o")),
        ("ch", "mutations"),
        ("pg", "DELETE FROM loom.memory_current", ("o", "n")),
        ("pg", "DELETE FROM loom.memory_revisions", ("o", "n")),
        ("pg", "DELETE FROM loom.knowledge_heads", ("o", "n")),
        ("pg", "DELETE FROM loom.knowledge_datasets", ("o", "n")),
    ]
    assert [e[1] for e in events if e[0] == "ch"][1:] == [
        "loom.memory_usage_totals",
        "loom.memory",
        "loom.memory_versions",
        "loom.documents",
        "loom.datasets",
    ]
    # The scope's mover rows are written pending, the partitions it left included, and
    # nothing promotes them until `_verified`.
    events.clear()
    read = {("memory", "202601"): "f1:3:3:9", ("memory_versions", "202602"): ""}
    await mover.copy_scope(_EmptyCH(events), _COPY, ("o", "n"), read, 1, mover.ServerPin())
    rows = [e for e in events if e[0] == "pg" and "authority_mover_scopes" in e[1]]
    assert [e[1].split()[0] for e in rows] == ["DELETE", "INSERT"]
    assert rows[0][2] == ("o", "n", ["memory", "memory_versions"], ["202601", "202602"])
    assert rows[1][2] == (
        "o",
        "n",
        ["memory", "memory_versions"],
        ["202601", "202602"],
        mover.PENDING,
        ["f1:3:3:9", ""],
    )
    # Only the partitions this pass read again: a skipped partition keeps the scope's
    # verified row, so the next pass skips it too.
    deleted = next(q for q in conns[-1].sql if q.startswith("DELETE FROM loom.authority_mover"))
    assert deleted.endswith(
        "AND (source_table, partition_id) IN (SELECT * FROM unnest($3::text[], $4::text[]))"
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("held", [None, "c-later"], ids=["aborted", "bound again"])
@pytest.mark.parametrize(
    "step", ["mark", "copy_scope", "copy_refusals", "_verified", "_settle_parts"]
)
async def test_a_pass_whose_copy_is_gone_writes_nothing(
    monkeypatch: pytest.MonkeyPatch, step: str, held: str | None
) -> None:
    """Fails when a transaction of a pass writes before it checks that this Postgres still
    holds the pass's copy: a pass whose lock went with its connection would mark in
    ClickHouse a copy an `--abort` emptied (a marker no Postgres holds fails every erasure,
    redaction and org deletion), or copy into, or mark the rows of, that Postgres or a copy
    bound after it. The check holds the record FOR SHARE, which `--abort` takes FOR UPDATE.
    """
    events: list[Any] = []

    class _Gone(_CopyConn):
        async def fetchval(self, sql: str, *args: Any) -> str | None:
            await super().fetchval(sql, *args)
            return held

        async def fetch(self, sql: str, *args: Any) -> list[Any]:
            return [{"org": "o"}]  # the orgs `_settle_parts` reads first

    @asynccontextmanager
    async def dedicated(**_: Any) -> Any:
        yield _Gone(events)

    monkeypatch.setattr(pg, "dedicated", dedicated)
    monkeypatch.setattr(pg, "idle_across_ch_read_ms", lambda: 1234)
    steps = {
        "mark": lambda: mover.mark(_EmptyCH(events), _COPY),
        "copy_scope": lambda: mover.copy_scope(
            _EmptyCH(events), _COPY, ("o", "n"), {}, 1, mover.ServerPin()
        ),
        "copy_refusals": lambda: mover.copy_refusals(
            _EmptyCH(events), _COPY, "o", {}, 1, mover.ServerPin()
        ),
        "_verified": lambda: mover._verified(_COPY, ("o", "n")),
        "_settle_parts": lambda: mover._settle_parts(
            _COPY, {"memory": mover.Pass(parts={"202601": "p1"})}
        ),
    }
    with pytest.raises(
        mover.Refused,
        match=r"^this Postgres no longer holds the pre-copy c this pass bound: an `--abort` "
        r"ran after the pass's lock went with its connection; run `--precopy` again$",
    ):
        await steps[step]()
    assert ("pg", "held", ("d",)) in events
    writes = ("SELECT pg_advisory", "DELETE", "UPDATE", "INSERT")
    assert not [e for e in events if e[0] == "pg" and str(e[1]).startswith(writes)]
    assert not [e for e in events if e[0] == "ch"]


@pytest.mark.asyncio
async def test_a_pass_marks_its_copy_while_postgres_holds_the_record_for_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when the marker is written once the transaction that checked the record has
    ended, or with the session's default idle bound or one that leaves out the insert's two
    reads or its retry, which an insert waiting for its quorum outlasts, so Postgres ends
    the transaction under it: an `--abort` that empties the copy and deletes the marker
    could run in between, and the marker written after it would name a copy no Postgres
    holds."""
    events: list[Any] = []
    conn = _CopyConn(events)

    @asynccontextmanager
    async def dedicated(**_: Any) -> Any:
        yield conn

    class _MarkCH(_EmptyCH):
        async def insert(self, table: str, rows: list[Any], settings: Any = None) -> None:
            assert conn.open, "the record is no longer held"
            await super().insert(table, rows, settings)

    monkeypatch.setattr(pg, "dedicated", dedicated)
    monkeypatch.setattr(
        pg, "idle_across_ch_ms", lambda *, reads=0, writes=0: 1000 * writes + 10 * reads
    )
    await mover.mark(_MarkCH(events), _COPY)
    assert events == [
        # Idle past the session's default while the insert, and its one retry after a
        # failure, waits for its quorum, and the client's two reads before the first: the
        # ledger and the table's columns.
        ("pg", "SET LOCAL idle_in_transaction_session_timeout = 2020", ()),
        ("pg", "held", ("d",)),
        ("ch", authority_copy.MARKER, [{"deployment_id": "d", "copy_id": "c"}]),
    ]
    assert mover._STILL_HELD.endswith(
        "WHERE a.authority = 'migrating' AND a.deployment_id = $1 FOR SHARE OF a"
    )


@pytest.mark.asyncio
async def test_a_refusal_copy_reads_under_a_bounded_idle_and_the_org_lock(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when an org's refusal copy holds no idle bound before its first read, or reads
    before it holds the org's lock, which the org's deletion takes to remove the org's
    refusals from the copy: a copy that read them before the deletion would commit them
    after the removal, and every later pass would fail their verification. Fails too when a
    ClickHouse read, the mutation check included, is not followed by a Postgres statement,
    which keeps the transaction from idling across two reads."""

    events: list[Any] = []

    @asynccontextmanager
    async def dedicated(**_: Any) -> Any:
        yield _CopyConn(events)

    monkeypatch.setattr(pg, "dedicated", dedicated)
    monkeypatch.setattr(pg, "idle_across_ch_read_ms", lambda: 1234)
    read = {("memory_refusals", "all"): "f1:1:1:1"}
    await mover.copy_refusals(_EmptyCH(events), _COPY, "o", read, 1, mover.ServerPin())
    # The org's mover rows, under its unit (namespace '').
    rows = [e for e in events if e[0] == "pg" and "authority_mover_scopes" in e[1]]
    assert [e[2][:2] for e in rows] == [("o", ""), ("o", "")]
    assert events[0] == ("pg", "SET LOCAL idle_in_transaction_session_timeout = 2468", ())
    lock = ("pg", "SELECT pg_advisory_xact_lock($1, hashtext($2))", (authority_copy.ORG_LOCK, "o"))
    assert events[1:3] == [("pg", "held", ("d",)), lock]
    # The mutation check under the lock, then the page read, each followed by a statement.
    assert events[3:5] == [("ch", "mutations"), ("pg", "SELECT 1", ())]
    assert events[5][0] == "ch"
    assert events[6] == ("pg", "SELECT 1", ())


@pytest.mark.asyncio
async def test_no_two_reads_of_a_copy_leave_its_transaction_idle_between_them(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when a copy runs two ClickHouse reads with no Postgres statement between them:
    pages that store nothing (heads left out, rows skipped) would add their reads to one
    idle stretch, past the bound the transaction sets for one."""

    events: list[Any] = []

    @asynccontextmanager
    async def dedicated(**_: Any) -> Any:
        yield _CopyConn(events)

    monkeypatch.setattr(pg, "dedicated", dedicated)
    await mover.copy_scope(_EmptyCH(events), _COPY, ("o", "n"), {}, 1, mover.ServerPin())
    kinds = [e[0] for e in events]
    reads = [i for i, k in enumerate(kinds) if k == "ch"][1:]  # after the mutation check
    assert len(reads) >= 4  # heads, revisions, documents, datasets
    assert all(kinds[i + 1] == "pg" for i in reads)


class _Applying(_EmptyCH):
    """A server applying a mutation (`n`), or with a read-only replica (`degraded`)."""

    def __init__(self, events: list[Any], n: int = 1, degraded: int = 0) -> None:
        super().__init__(events)
        self.n, self.degraded = n, degraded

    async def query_one(self, sql: str, params: Any = None) -> dict[str, Any]:
        self.events.append(("ch", "mutations"))
        return {
            "n": self.n,
            "id": "0000000009",
            "failed": "",
            "degraded": self.degraded,
            "mover_host": "h",
        }


@pytest.mark.asyncio
async def test_a_copy_meeting_a_mutation_under_its_lock_is_deferred_having_written_nothing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when a copy reads while its server applies a mutation an erasure on another
    replica already waited out and removed from the copy."""

    events: list[Any] = []

    @asynccontextmanager
    async def dedicated(**_: Any) -> Any:
        yield _CopyConn(events)

    monkeypatch.setattr(pg, "dedicated", dedicated)
    with pytest.raises(mover.Deferred, match="mutation 0000000009 .* is applying"):
        await mover.copy_scope(_Applying(events), _COPY, ("o", "n"), {}, 1, mover.ServerPin())
    assert events[-1] == ("ch", "mutations")
    assert not [e for e in events if e[0] == "pg" and "DELETE" in str(e[1])]
    events.clear()
    with pytest.raises(mover.Deferred, match="read-only or lost its Keeper session"):
        await mover.copy_scope(
            _Applying(events, n=0, degraded=1), _COPY, ("o", "n"), {}, 1, mover.ServerPin()
        )
    assert events[-1] == ("ch", "mutations")
    assert not [e for e in events if e[0] == "pg" and "DELETE" in str(e[1])]


class _ReadBack:
    """A Postgres copy holding nothing, on whichever connection reads it."""

    def __init__(self, events: list[Any]) -> None:
        self.events = events

    def transaction(self) -> Any:
        from contextlib import nullcontext

        return nullcontext()

    async def cursor(self, sql: str, *args: Any, prefetch: int) -> Any:
        self.events.append(("read", sql.split(" FROM ")[1].split(" ")[0]))
        rows: list[dict[str, Any]] = []
        for row in rows:
            yield row

    async def fetchval(self, sql: str, *args: Any) -> Any:
        if sql == mover._STILL_HELD:  # the binding check: this Postgres holds `_COPY`
            self.events.append(("held", args))
            return _COPY.copy_id
        return 0


@pytest.mark.asyncio
async def test_verification_reads_on_a_dedicated_connection(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when verification reads the copy through the pool, whose statement timeout a
    large scope's read-back runs past, or reads a table before it takes the record
    `FOR SHARE`: an `--abort` beside a pass that lost its lock takes the record, then
    empties the tables, and each would wait on the other's lock."""

    events: list[Any] = []

    @asynccontextmanager
    async def dedicated(**_: Any) -> Any:
        events.append(("dedicated",))
        yield _ReadBack(events)

    def pooled(*_: Any, **__: Any) -> Any:
        raise AssertionError("verification read through the pool")

    monkeypatch.setattr(pg, "dedicated", dedicated)
    monkeypatch.setattr(pg, "connection", pooled)
    monkeypatch.setattr(pg, "transaction", pooled)
    assert await mover.verify_scope(_COPY, ("o", "n"), mover.Copied()) == []
    assert events == [
        ("dedicated",),
        ("held", ("d",)),
        ("read", "loom.memory_revisions"),
        ("read", "loom.memory_current"),
        ("read", "loom.knowledge_heads"),
        ("read", "loom.knowledge_datasets"),
    ]


def test_a_pass_refuses_scopes_postgres_cannot_store_before_any_copy() -> None:
    """Fails when a scope whose org or namespace holds a NUL or a lone surrogate reaches
    the copy, where Postgres would fail it mid-pass."""
    mover.check_storable({("o", "a"), ("o2", "b")})
    with pytest.raises(mover.Refused, match=re.escape("cannot store: [('o', 'b\\x00')]")):
        mover.check_storable({("o", "a"), ("o", "b\x00")})
    with pytest.raises(mover.Refused, match="cannot store"):
        mover.check_storable({("o\ud800", "a")})


@pytest.mark.asyncio
async def test_a_pass_leaves_a_deferred_scope_and_records_no_part_set(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when a pass waits on mutations after it read the fingerprints, stops at a
    deferred scope, or records the part sets a deferred scope's older fingerprints would
    then be skipped at."""
    monkeypatch.setattr(settings, "ch_timeout_read_s", 30)

    calls: list[Any] = []

    async def wait(*_: Any) -> None:
        calls.append("wait")

    async def fingerprints(*a: Any) -> dict[str, mover.Pass]:
        calls.append(f"fingerprints {a[3]:.0f}")
        return {"memory": mover.Pass(changed={("o", "a"), ("o", "b")})}

    async def copy(ch: Any, copy: Any, scope: Any, *_: Any) -> mover.Copied:
        from server.core import ch as ch_mod

        assert copy == _COPY
        # A copy's reads, which bound its idle transaction, keep the read class's deadline.
        assert ch_mod.class_timeout_s("read") == settings.ch_timeout_read_s
        calls.append(scope)
        if scope == ("o", "a"):
            raise mover.Deferred("mutation 1 is applying")
        return mover.Copied(heads=2, revisions=3)

    async def settle(*_: Any) -> None:
        calls.append("settle")

    async def held(copy: Any) -> None:
        assert copy == _COPY
        calls.append("held")

    monkeypatch.setattr(mover, "wait_for_mutations", wait)
    monkeypatch.setattr(mover, "fingerprints", fingerprints)
    monkeypatch.setattr(mover, "_copy_verified", copy)
    monkeypatch.setattr(mover, "_settle_parts", settle)
    monkeypatch.setattr(mover, "_check_still_held", held)
    report = await mover.precopy(None, _COPY, 1, 45.0)
    assert (report.scopes, report.deferred, report.rows) == (1, 1, 5)
    assert calls == ["wait", "fingerprints 45", ("o", "a"), ("o", "b"), "held"]
    calls.clear()
    monkeypatch.setattr(mover, "_copy_verified", lambda *_: _copied())
    await mover.precopy(None, _COPY, 1)
    assert calls == [
        "wait",
        f"fingerprints {mover.FINGERPRINT_TIMEOUT_S:.0f}",
        "settle",
        "held",
    ]
    # A changed scope Postgres cannot store refuses the pass before any copy.
    calls.clear()
    changed = {("o", "a"), ("o", "b\x00")}
    monkeypatch.setattr(mover, "fingerprints", lambda *_: _passes(changed))
    with pytest.raises(mover.Refused, match="cannot store"):
        await mover.precopy(None, _COPY, 1)
    assert calls == ["wait"]


async def _passes(changed: set[Any]) -> dict[str, mover.Pass]:
    return {"memory": mover.Pass(changed=changed)}


@pytest.mark.asyncio
async def test_a_pass_with_nothing_to_write_refuses_once_its_copy_is_gone(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when a pass that copied nothing finishes, and `--precopy` records it, after an
    `--abort` emptied its copy: its lock went with its connection, and none of its
    transactions read the record. Fails too when the check reads on the pool, whose
    statement timeout an `--abort` holding the record can outlast."""
    held: list[Any] = ["c"]

    class _Conn:
        async def fetchval(self, sql: str, *args: Any) -> Any:
            assert (sql, args) == (mover._STILL_HELD, ("d",))
            return held[0]

    @asynccontextmanager
    async def dedicated(**kwargs: Any) -> Any:
        assert kwargs == {}  # a short place, with no statement timeout
        yield _Conn()

    async def nothing(*_: Any) -> None:
        return None

    monkeypatch.setattr(pg, "dedicated", dedicated)
    monkeypatch.setattr(pg, "connection", None)  # the pool's statement timeout
    monkeypatch.setattr(mover, "wait_for_mutations", nothing)
    monkeypatch.setattr(mover, "fingerprints", lambda *_: _passes(set()))
    monkeypatch.setattr(mover, "_settle_parts", nothing)
    assert (await mover.precopy(None, _COPY, 1)).scopes == 0
    held[0] = None
    with pytest.raises(mover.Refused, match="^this Postgres no longer holds the pre-copy c "):
        await mover.precopy(None, _COPY, 1)


async def _copied() -> mover.Copied:
    return mover.Copied()


class _Recorded:
    def __init__(self) -> None:
        self.rows: list[dict[str, Any]] = []

    async def insert(self, table: str, rows: list[dict[str, Any]], **_: Any) -> None:
        assert table == "loom.agent_events"
        self.rows += rows


_EVENT_COLUMNS = {
    "ts": "DateTime64(3)",
    "org": "String",
    "namespace": "String",
    "agent": "String",
    "operation": "String",
    "args": "Map(String, String)",
}


@needs_clickhouse
@pytest.mark.asyncio
async def test_the_last_rate_reads_what_a_pass_records() -> None:
    """Fails when `record_pass` and `last_rate` disagree on the event they share, or the
    rate comes from a pass other than the last one that copied rows."""
    recorded = _Recorded()
    await mover.record_pass(recorded, mover.Report(scopes=1, rows=100, copy_seconds=1.0))
    await mover.record_pass(recorded, mover.Report(scopes=2, rows=900, copy_seconds=3.0))
    await mover.record_pass(recorded, mover.Report(scopes=0, rows=0, copy_seconds=0.5))
    await mover.record_pass(recorded, mover.Report(scopes=1, rows=10, copy_seconds=0.0))
    for i, row in enumerate(recorded.rows):
        row["ts"] = datetime(2020, 1, 1, 0, 0, i, tzinfo=UTC).strftime("%Y-%m-%d %H:%M:%S")
    names = ", ".join(_EVENT_COLUMNS)
    structure = ", ".join(f"{c} {t}" for c, t in _EVENT_COLUMNS.items())
    data = "\n".join(
        json.dumps({c: r[c] for c in _EVENT_COLUMNS}, default=str) for r in recorded.rows
    )
    ch = LocalCH(
        "USE loom",
        ddl("agent_events"),
        f"INSERT INTO loom.agent_events ({names}) SELECT {names} "
        f"FROM format(JSONEachRow, '{structure}', $${data}$$)",
    )
    assert await mover.last_rate(ch) == pytest.approx(300.0)


@pytest.mark.asyncio
async def test_a_pass_event_records_what_the_pass_did_not_copy() -> None:
    """Fails when the pass event leaves out a count the pass reports: the scopes and orgs
    copied, the scopes and orgs left for the next pass, the refusals added, the orgs
    Postgres cannot store, the deleted heads left out, the rows skipped per table or the
    refusals stored with '-'."""
    recorded = _Recorded()
    report = mover.Report(
        scopes=8,
        deferred=10,
        rows=9,
        orgs=7,
        added=2,
        unstorable_orgs=1,
        left_out=3,
        replaced=4,
        copy_seconds=1.0,
    )
    report.skipped.update({"documents": 5, "memory_refusals": 6})
    await mover.record_pass(recorded, report)
    (row,) = recorded.rows
    counts = {
        "scopes": "8",
        "deferred": "10",
        "rows": "9",
        "orgs": "7",
        "added": "2",
        "unstorable_orgs": "1",
        "left_out": "3",
        "replaced": "4",
        "skipped_documents": "5",
        "skipped_memory_refusals": "6",
    }
    assert counts.items() <= row["args"].items()


@pytest.mark.asyncio
async def test_the_held_copy_probe_reads_every_table_a_pass_fills_that_exists() -> None:
    """Fails when the probe for a held copy reads only the memory tables (a copy of a
    deployment with documents or refusals and no memory would pass the unmarked-copy and
    unbound-Postgres checks), or reads a table before the Postgres migrations created it: it
    runs before they do."""
    existing = {"loom.memory_current", "loom.memory_refusals"}
    holding = "loom.memory_refusals"
    read: list[str] = []

    async def fetchval(sql: str, *args: Any) -> Any:
        if "to_regclass" in sql:
            return args[0] in existing
        table = sql.split()[3]
        assert table in existing, sql  # a missing table is an UndefinedTable error
        read.append(table)
        return 1 if table == holding else None

    assert await mover._holds_copied(fetchval)
    assert sorted(read) == sorted(existing)
    # Every table, each holding nothing.
    existing = {f"loom.{t}" for t in (*authority_copy.SCOPE_TABLES, "memory_refusals")}
    holding = ""
    read.clear()
    assert not await mover._holds_copied(fetchval)
    assert sorted(read) == sorted(existing)


def test_no_copy_rate_predicts_no_window() -> None:
    assert (
        mover.Status(changed={}, rows=5, fingerprint_seconds=1.0, last_rate=None).predicted_seconds
        is None
    )


def test_the_staged_text_sorts_as_the_revisions_do() -> None:
    """Fails when a staging table's text column takes the database's default collation: a
    recopy on a database whose default is not "C" could number a version's revisions in
    another order than `loom.memory_revisions` sorts them."""
    for create, _insert in (mover._STAGE_HEADS, mover._STAGE_REVISIONS):
        columns = create.split("(", 1)[1].rsplit(")", 1)[0].split(", ")
        text = [c for c in columns if " text" in c]
        assert text and all(c.endswith(' text COLLATE "C"') for c in text), create
