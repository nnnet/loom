"""Deleted content cannot return through another key or a containing passage."""

import re
from pathlib import Path

import pytest

from server.memory.domain.refusals import fingerprint, matches, tokens
from tests.unit.clickhouse_local import CLICKHOUSE, KeptCH, ddl


def _capture_reads(monkeypatch) -> tuple[list[tuple[str, str, str]], list[list[str]]]:
    """The statements the erasure captures send to an empty ClickHouse, each as its table,
    its text and its query tag, and the names of each fence they take."""
    from contextlib import asynccontextmanager

    from server.core import lease_writes
    from server.core.ch import current_query_tag
    from server.erasure.store import refusals

    read: list[tuple[str, str, str]] = []
    fences: list[list[str]] = []

    class CH:
        async def query_all(self, sql, params=None, *, settings=None):
            table = re.search(r"FROM (loom\.\w+)", sql).group(1)
            read.append((table, sql, current_query_tag()))
            return []

    @asynccontextmanager
    async def fenced(names, **kw):
        fences.append(names)
        yield lambda uncertain: None

    monkeypatch.setattr(refusals, "_default_client", CH)
    monkeypatch.setattr(lease_writes, "fenced_many", fenced)
    return read, fences


def _paged(read: list[tuple[str, str, str]]) -> list[str]:
    return [table for table, sql, _ in read if "page_key" in sql]


async def test_the_refusal_step_reads_history_but_not_the_delivered_tables(monkeypatch):
    """Under Postgres the refusal step drains the scope's fences and pages every source
    but what a delivery writes: `memory.refusals.delivered` reads those, once nothing a
    removed delivery sent can still land."""
    from server.core import pg
    from server.erasure.store import refusals

    monkeypatch.setattr(pg, "enabled", lambda: True)
    read, fences = _capture_reads(monkeypatch)
    assert await refusals.capture_user("o", "alice") == 0
    assert await refusals.capture_namespace("o", "n") == 0
    assert len(fences) == 2  # each capture's drain
    others = {table for table, _ in refusals._sources()} - set(refusals._DELIVERED)
    assert set(_paged(read)) == others
    assert {tag for *_, tag in read} == {"erasure.memory_refusals"}


async def test_under_clickhouse_alone_the_refusal_step_reads_every_table(monkeypatch):
    """A ClickHouse-authority saga runs no second capture, so its refusal step pages
    memory rows and search documents too."""
    from server.core import pg
    from server.erasure.store import refusals

    monkeypatch.setattr(pg, "enabled", lambda: False)
    read, fences = _capture_reads(monkeypatch)
    assert await refusals.capture_user("o", "alice") == 0
    assert len(fences) == 1
    assert set(_paged(read)) == {table for table, _ in refusals._sources()}


async def test_under_postgres_the_two_captures_read_each_source_once(monkeypatch):
    """Each source query of `_sources()` is paged by exactly one of the two captures."""
    from server.core import pg
    from server.erasure.store import refusals

    monkeypatch.setattr(pg, "enabled", lambda: True)
    read, _ = _capture_reads(monkeypatch)
    await refusals.capture_namespace("o", "n")
    await refusals.capture_delivered_by_namespace("o", "n")
    assert sorted(_paged(read)) == sorted(table for table, _ in refusals._sources())


async def test_the_delivered_capture_reads_only_the_delivered_tables_under_its_own_tag(
    monkeypatch,
):
    """The capture after `pg_memory.delete`'s wait takes no fence and reads only what a
    delivery writes, tagged apart from the refusal step."""
    from server.erasure.store import refusals

    read, fences = _capture_reads(monkeypatch)
    assert await refusals.capture_delivered_by_user("o", "alice") == 0
    assert await refusals.capture_delivered_by_namespace("o", "n") == 0
    assert fences == []
    assert set(_paged(read)) == {"loom.memory_versions", "loom.memory_embeddings"}
    assert {tag for *_, tag in read} == {"erasure.memory_refusals_delivered"}


def test_each_capture_source_pages_on_its_tables_sort_key():
    """A page starts after the last row's sort key, bound as each column's declared type,
    a range the primary index finds: a key that is not the table's would reread the scope
    on every page. So does a page of the refusal twin a restore copies back."""
    from server.erasure.store import refusals

    schema = (Path(__file__).parents[2] / "schemas" / "schema.sql").read_text()
    assert {table for table, _ in refusals._sources()} | {refusals._TWIN} == set(
        refusals._SORT_KEYS
    )
    for table in refusals._SORT_KEYS:
        body = schema.split(f"CREATE TABLE IF NOT EXISTS {table}\n", 1)[1]
        body, order = body.split("ORDER BY (", 1)
        keys = refusals._SORT_KEYS[table]
        columns = [c.strip() for c in order.split(")", 1)[0].split(",")]
        assert ["org", *(column for column, _ in keys)] == columns, table
        # The type a cursor binds must keep the whole value, or the next page starts
        # before rows it already read.
        for column, bound in keys:
            declared = re.search(rf"^\s+`{column}` (.+?)(?: DEFAULT .*| CODEC.*)?,?$", body, re.M)
            kind = re.sub(r"^LowCardinality\((.*)\)$", r"\1", declared.group(1))
            assert ("String" if kind.startswith("Enum8(") else kind) == bound, (table, column)


@pytest.mark.skipif(CLICKHOUSE is None, reason="clickhouse binary not installed")
def test_a_later_page_reads_only_the_granules_past_its_cursor():
    """The primary index finds the cursor's range, so a page near the end of a scope does
    not read the scope's earlier granules."""
    from server.erasure.store import refusals
    from tests.unit.clickhouse_local import run

    keys = refusals._SORT_KEYS["loom.memory_versions"]
    # 40 granules of 128 rows; the cursor leaves the last 1120 of them
    insert = (
        "INSERT INTO loom.memory_versions "
        "(org, namespace, agent, user_id, session_id, memory_key, version) "
        "SELECT 'o', 'n', 'a', 'u', 's', concat('k', leftPad(toString(number), 5, '0')), 1 "
        "FROM numbers(5120)"
    )
    last = ("n", "a", "u", "s", "k04000", 1)
    params = {"org": "o", "scope": "n", **{f"after{n}": v for n, v in enumerate(last)}}

    def granules(cursor: str) -> int:
        rows = run(
            [ddl("memory_versions"), insert],
            "EXPLAIN indexes = 1 SELECT memory_key FROM loom.memory_versions "
            f"WHERE org = {{org:String}} AND namespace = {{scope:String}}{cursor}",
            params,
        )
        plan = "\n".join(row["explain"] for row in rows)
        primary = plan.split("PrimaryKey", 1)[1]
        return int(re.search(r"Granules: (\d+)/", primary).group(1))

    assert granules("") == 40
    assert granules(f" AND {refusals._after(keys)}") <= 10


async def test_a_short_page_is_the_last():
    """A page shorter than `_PAGE` holds every row left, so no statement reads past it."""
    from server.erasure.store import refusals

    reads = []

    class CH:
        async def query_all(self, sql, params=None, *, settings=None):
            reads.append(sql)
            return [] if len(reads) > 1 else [{"value": "x", "page_key": ("n",)}]

    table = "loom.memory_versions"
    pages = [page async for page in refusals._pages(CH(), table, "value", "1", {}, "t")]
    assert len(pages) == len(reads) == 1


def _as_the_driver_answers(value, ch_type: str):
    """A sort-key value as clickhouse-connect answers it, not as JSON text."""
    from datetime import datetime
    from uuid import UUID

    if ch_type.startswith("FixedString"):
        return value.encode()
    if ch_type == "DateTime":
        return datetime.fromisoformat(value)
    if ch_type == "UUID":
        return UUID(value)
    if ch_type.startswith("UInt"):
        return int(value)
    return value


def _insert(table: str, rows: list[dict]) -> str:
    import json

    columns = ", ".join(rows[0])
    lines = "\n".join(json.dumps(row) for row in rows)
    return f"INSERT INTO {table} ({columns}) SELECT {columns} FROM format(JSONEachRow, $${lines}$$)"


@pytest.mark.skipif(CLICKHOUSE is None, reason="clickhouse binary not installed")
@pytest.mark.parametrize("page", [1, 2])
async def test_a_paged_capture_records_each_row_of_one_unpaged_read_once(
    monkeypatch, tmp_path, page
):
    """Paged one or two rows at a time, each source records the rows one unpaged read
    returns: both `scope` values, evidence sharing an `observed_at`, the arrayJoin rows
    of one chunk or summary, which share a key, and chunks that differ only in hash. So
    does a native erasure's capture of chunks and search documents by parent key, which
    writes each page's refusal rows to the twin too."""
    import json
    from types import SimpleNamespace

    from server.core import pg
    from server.erasure.store import refusals
    from tests.unit.clickhouse_local import VECTOR

    vector = json.loads(VECTOR)
    ident = {"org": "o", "agent": "a", "user_id": "u"}
    tables = ("session_summaries", "memory_evidence", "memory_chunks", "memory_embeddings")
    ch = KeptCH(tmp_path, "SET enable_quantized_codec = 1", *(ddl(t) for t in tables))
    summaries = [
        {
            **ident,
            "namespace": ns,
            "session_id": s,
            "summary_text": f"summary {ns} {s}",
            "key_facts": [f"fact {s} 1", f"fact {s} 2"],
            "embedding_model": "m",
            "summary_embedding": vector,
        }
        for ns, s in (("n", "s1"), ("n", "s2"), ("other", "s1"))
    ]
    evidence = [
        {
            **ident,
            "namespace": ns,
            "session_id": "s",
            "evidence_id": f"00000000-0000-0000-0000-00000000000{i}",
            "observed_at": at,
            "content": f"evidence {i}",
            "content_sha256": "a" * 64,
            "metadata": json.dumps({"note": f"meta {i}"}),
        }
        for i, (ns, at) in enumerate(
            (
                ("n", "2026-01-01 00:00:00"),
                ("n", "2026-01-01 00:00:00"),
                ("n", "2026-01-02 00:00:00"),
                ("other", "2026-01-01 00:00:00"),
            )
        )
    ]
    chunks = [
        {
            **ident,
            "namespace": ns,
            "user_id": uid,
            "session_id": s,
            "chunk_index": i,
            "content_sha256": sha * 64,
            "parent_memory_key": parent,
            "content": f"chunk {s} {i} {sha}",
            "caption": f"caption {s} {i}",
            "source_url": "",
            "embedding": vector,
            "embedding_model": "m",
        }
        for ns, uid, s, i, sha, parent in (
            ("n", "u", "s1", 0, "a", "k"),
            ("n", "u", "s1", 0, "b", "k"),
            ("n", "u", "s1", 1, "a", "k"),
            ("n", "u", "s2", 0, "a", "j"),
            ("n", "-", "s3", 0, "a", "k"),
            ("other", "u", "s1", 0, "a", "k"),
        )
    ]
    embeddings = [
        {
            **ident,
            "namespace": ns,
            "session_id": "s",
            "memory_key": key,
            "scope": scope,
            "memory_type": "fact",
            "content_excerpt": f"excerpt {key} {scope}",
            "embedding_model": "m",
            "embedding": vector,
            "memory_key_embedding": vector,
        }
        for ns, key, scope in (
            ("n", "k", "private"),
            ("n", "k", "shared"),
            ("n", "j", "private"),
            ("n", "j", "shared"),
            ("other", "k", "private"),
        )
    ]
    embeddings.append({**embeddings[0], "user_id": "-", "content_excerpt": "excerpt k legacy"})
    for table, rows in zip(tables, (summaries, evidence, chunks, embeddings), strict=True):
        await ch.execute(_insert(f"loom.{table}", rows))

    query_all, reads = ch.query_all, []

    async def driver(sql, params=None, *, settings=None):
        reads.append(sql)
        assert len(reads) < 30, "the cursor does not move on"
        rows = await query_all(sql, params)
        keys = refusals._SORT_KEYS[re.search(r"FROM (loom\.\w+)", sql).group(1)]
        for row in rows:
            row["page_key"] = tuple(
                _as_the_driver_answers(v, t)
                for v, (_, t) in zip(row["page_key"], keys, strict=True)
            )
        return rows

    recorded: list[dict] = []
    twinned: list[dict] = []

    async def record(ch, rows, **kwargs):
        recorded.extend(rows)
        return list(rows)

    async def twin(ch, rows):
        twinned.extend(rows)

    ch.query_all = driver
    monkeypatch.setattr(pg, "enabled", lambda: False)
    policy = SimpleNamespace(
        record_clickhouse=record, record_postgres=record, insert_clickhouse=twin
    )
    monkeypatch.setattr(refusals, "current_policy", lambda: policy)
    monkeypatch.setattr(refusals, "_PAGE", page)
    for table, projection in refusals._sources():
        if table.removeprefix("loom.") not in tables:
            continue
        recorded.clear()
        reads.clear()
        count = await refusals._capture_source(
            ch, table, projection, "o", "namespace", "n", tag="t"
        )
        unpaged = await query_all(
            f"SELECT {projection} FROM {table} WHERE org = 'o' AND namespace = 'n' "
            "AND value != '\"\"'"
        )
        canonical = sorted(json.dumps(r, sort_keys=True) for r in recorded)
        assert count == len(recorded) and len(reads) > 1, table
        assert canonical == sorted(json.dumps(r, sort_keys=True) for r in unpaged), table
    # a native erasure's capture by parent key, and the '-' chunk of a parent the user wrote
    identities = [("n", "a", "u", "k"), ("n", "a", "-", "k")]
    for table, parent in (
        ("loom.memory_chunks", "parent_memory_key"),
        ("loom.memory_embeddings", "memory_key"),
    ):
        recorded.clear()
        twinned.clear()
        reads.clear()
        await refusals._capture_native_dependents(
            None, "o", "u", identities, [("n", "k")], table, parent, ch
        )
        unpaged = await query_all(
            f"SELECT {dict(refusals._sources())[table]} FROM {table} WHERE org = 'o' "
            f"AND ((namespace, agent, user_id, {parent}) IN {identities} "
            f"OR (user_id = '-' AND (namespace, {parent}) IN [('n', 'k')])) AND value != '\"\"'"
        )
        canonical = sorted(json.dumps(r, sort_keys=True) for r in recorded)
        assert len(reads) > 1 and len(unpaged) > page and twinned == recorded, table
        assert canonical == sorted(json.dumps(r, sort_keys=True) for r in unpaged), table


@pytest.mark.skipif(CLICKHOUSE is None, reason="clickhouse binary not installed")
async def test_a_user_capture_binds_the_summaries_it_reads_once(monkeypatch, tmp_path):
    """A user's capture records the rows the user-scope predicates select, another user's
    summary of the user's memories and its old version among them, reading the summaries
    once: no page holds a subquery."""
    import json
    from types import SimpleNamespace

    from server.core import pg
    from server.erasure.store import refusals
    from server.erasure.store.predicates import USER_SUMMARIES, USER_SUMMARY_VECTORS
    from tests.unit.clickhouse_local import VECTOR

    vector = json.loads(VECTOR)
    tables = ("memory", "memory_versions", "memory_embeddings")
    ch = KeptCH(tmp_path, "SET enable_quantized_codec = 1", *(ddl(t) for t in tables))
    summary = ["consolidated", "src:k"]
    rows = [  # namespace, user, key, tags, in loom.memory
        ("n", "u", "k", [], True),
        ("n", "u", "k2", [], True),
        ("n", "u", "mine", summary, True),  # the user's own: recorded once
        ("n", "v", "sum", summary, True),
        ("n", "v", "old", summary, False),  # rebuilt without the user: history only
        ("other", "v", "sum", summary, True),  # a copy: not built from the user's rows there
        ("n", "v", "x", [], True),
    ]
    common = {"org": "o", "agent": "a", "session_id": "s", "memory_type": "fact", "version": 1}
    for ns, uid, key, tags, current in rows:
        row = {**common, "namespace": ns, "user_id": uid, "memory_key": key, "tags": tags}
        row["value"] = f"value {ns} {uid} {key}"
        await ch.execute(_insert("loom.memory_versions", [row]))
        if current:
            await ch.execute(_insert("loom.memory", [row]))
        excerpt = {"scope": "private", "content_excerpt": f"excerpt {ns} {uid} {key}"}
        vectors = {"embedding_model": "m", "embedding": vector, "memory_key_embedding": vector}
        embedding = {k: v for k, v in row.items() if k not in ("tags", "value")}
        await ch.execute(_insert("loom.memory_embeddings", [{**embedding, **excerpt, **vectors}]))

    query_all, reads = ch.query_all, []

    async def driver(sql, params=None, *, settings=None):
        reads.append(sql)
        rows = await query_all(sql, params)
        for row in rows:
            if "page_key" in row:
                row["page_key"] = tuple(row["page_key"])
        return rows

    recorded: list[dict] = []

    async def record(ch, rows, **kwargs):
        recorded.extend(rows)

    ch.query_all = driver
    monkeypatch.setattr(pg, "enabled", lambda: False)
    policy = SimpleNamespace(record_clickhouse=record)
    monkeypatch.setattr(refusals, "current_policy", lambda: policy)
    monkeypatch.setattr(refusals, "_PAGE", 1)
    for table, predicate in (
        ("loom.memory_versions", USER_SUMMARIES),
        ("loom.memory_embeddings", USER_SUMMARY_VECTORS),
    ):
        recorded.clear()
        reads.clear()
        await refusals._capture_source(
            ch, table, dict(refusals._sources())[table], "o", "user_id", "u", tag="t"
        )
        unpaged = await query_all(
            f"SELECT {dict(refusals._sources())[table]} FROM {table} WHERE org = {{org:String}} "
            f"AND (user_id = {{uid:String}} OR {predicate})",
            {"org": "o", "uid": "u"},
        )
        assert {(r["namespace"], r["memory_key"]) for r in recorded} == {
            ("n", "k"),
            ("n", "k2"),
            ("n", "mine"),
            ("n", "sum"),
            ("n", "old"),
        }, table
        canonical = sorted(json.dumps(r, sort_keys=True) for r in recorded)
        assert canonical == sorted(json.dumps(r, sort_keys=True) for r in unpaged), table
        pages = [sql for sql in reads if "page_key" in sql]
        assert len(pages) > 4 and all(sql.count("SELECT") == 1 for sql in pages), table


@pytest.mark.parametrize("twin_fails", [False, True])
async def test_a_postgres_capture_page_reaches_the_twin_after_its_commit(monkeypatch, twin_fails):
    """Under Postgres each page's refusal rows go to ClickHouse's `loom.memory_refusals`
    once their transaction has committed, and before the next page, so the step ends (and
    its checkpoint follows) only once every page's rows are in both stores. A twin insert
    that fails fails the step, which runs again."""
    from contextlib import asynccontextmanager
    from types import SimpleNamespace

    from server.core import pg
    from server.erasure.store import refusals

    events: list[tuple[str, list[str]]] = []
    pages = [[{"value": "a", "page_key": ("n", "k1")}], [{"value": "b", "page_key": ("n", "k2")}]]

    class CH:
        async def query_all(self, sql, params=None, *, settings=None):
            return pages.pop(0) if pages else []

    @asynccontextmanager
    async def transaction():
        events.append(("begin", []))
        yield "conn"
        events.append(("commit", []))

    async def record_postgres(conn, rows, *, scope_kind, scope_value):
        assert conn == "conn" and (scope_kind, scope_value) == ("namespace", "n")
        events.append(("postgres", [r["value"] for r in rows]))
        return [{"digest": r["value"]} for r in rows]

    async def insert_clickhouse(ch, policy):
        events.append(("twin", [r["digest"] for r in policy]))
        if twin_fails:
            raise ConnectionError("clickhouse unreachable")

    policy = SimpleNamespace(record_postgres=record_postgres, insert_clickhouse=insert_clickhouse)
    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg, "transaction", transaction)
    monkeypatch.setattr(refusals, "current_policy", lambda: policy)
    monkeypatch.setattr(refusals, "_PAGE", 1)
    capture = refusals._capture_source(
        CH(), "loom.memory_evidence", "value", "o", "namespace", "n", tag="t"
    )
    if twin_fails:
        with pytest.raises(ConnectionError):
            await capture
        assert events == [("begin", []), ("postgres", ["a"]), ("commit", []), ("twin", ["a"])]
        return
    assert await capture == 2
    assert events == [
        ("begin", []),
        ("postgres", ["a"]),
        ("commit", []),
        ("twin", ["a"]),
        ("begin", []),
        ("postgres", ["b"]),
        ("commit", []),
        ("twin", ["b"]),
    ]


@pytest.mark.skipif(CLICKHOUSE is None, reason="clickhouse binary not installed")
@pytest.mark.parametrize("page", [1, 1000])
async def test_a_copy_back_reads_every_twin_row_of_its_scope_and_no_other(
    monkeypatch, tmp_path, page
):
    """A user erasure's copy reads each row its captures recorded: those under the user's
    scope and, for a row of another identity, its `erased_identity` row. Another erasure's
    rows stay where they are. Each reaches Postgres as it was recorded, its digest as text
    and its time as aware UTC."""
    from contextlib import asynccontextmanager
    from datetime import UTC, datetime
    from types import SimpleNamespace

    from server.core import pg
    from server.erasure.store import refusals
    from server.memory.store import refusals as policy_rows

    def captured(kind, value, *rows):
        """The refusal rows a capture records from `rows` (namespace, user, value)."""
        sources = [
            {
                "org": "o",
                "namespace": ns,
                "agent": "a",
                "user_id": uid,
                "session_id": "s",
                "value": f'"{text}"',
            }
            for ns, uid, text in rows
        ]
        recorded = policy_rows._recording_policy(sources, scope_kind=kind, scope_value=value)
        for row in recorded:
            row["created_at"] = datetime(2026, 1, 1, 12, 0, 0)
        return recorded

    monkeypatch.setattr(policy_rows, "_writer", lambda: "process:erasure")
    mine = captured("user_id", "u", ("n", "u", "the vault code"), ("m", "v", "a summary of u"))
    others = [
        *captured("user_id", "w", ("n", "v", "a summary of w"), ("n", "w", "w wrote this")),
        *captured("namespace", "n", ("n", "x", "a namespace fact")),
    ]
    assert {r["scope_kind"] for r in mine} == {"user_id", "erased_identity"}
    ch = KeptCH(tmp_path, ddl("memory_refusals"))
    await policy_rows.insert_clickhouse(ch, [*mine, *others])
    query_all, reads = ch.query_all, []

    async def driver(sql, params=None, *, settings=None):
        """The answer as clickhouse-connect gives it: a FixedString as bytes."""
        reads.append(sql)
        assert len(reads) < 200, "the cursor does not move on"
        rows = await query_all(sql, params, settings=settings)
        for row in rows:
            row["digest"] = row["digest"].encode()
            *key, digest = row["page_key"]  # the sort key ends in the digest
            row["page_key"] = (*key, digest.encode())
        return rows

    copied: list[dict] = []

    @asynccontextmanager
    async def transaction():
        yield "conn"

    async def insert_postgres(conn, rows):
        copied.extend(rows)

    ch.query_all = driver
    monkeypatch.setattr(refusals, "_default_client", lambda: ch)
    monkeypatch.setattr(pg, "transaction", transaction)
    monkeypatch.setattr(
        refusals, "current_policy", lambda: SimpleNamespace(insert_postgres=insert_postgres)
    )
    monkeypatch.setattr(refusals, "_PAGE", page)
    assert await refusals.copy_twin("o", "user_id", "u") == len(mine) == len(copied)
    expected = [{**r, "created_at": r["created_at"].replace(tzinfo=UTC)} for r in mine]

    def key(row):
        return tuple(str(row[c]) for c in sorted(row))

    assert sorted(copied, key=key) == sorted(expected, key=key)
    assert all(isinstance(r["digest"], str) for r in copied)


@pytest.mark.parametrize("twin_fails", [False, True])
async def test_a_delete_page_writes_its_twin_rows_before_it_commits(monkeypatch, twin_fails):
    """A page of `pg_memory.delete` commits the removal of the history its refusals come
    from, so their twin rows go in before the commit, after their Postgres rows: a twin
    insert that fails rolls the page back and the step's rerun captures it again. Written
    after the commit, such a page's rows could never be written again."""
    from contextlib import asynccontextmanager
    from types import SimpleNamespace

    from server.erasure.store import refusals, steps_pg

    events: list[str] = []
    head = {
        "org": "o",
        "namespace": "n",
        "agent": "a",
        "user_id": "u",
        "session_id": "s",
        "memory_key": "k",
        "memory_id": "m",
        "version": 2,
        "content_sha256": "c",
        "content_key": None,
    }

    class Connection:
        async def cursor(self, sql, *args):
            if "loom.memory_revisions" in sql:
                yield {**head, "row": {"value": '"the old fact"'}}
            else:
                yield {**head, "row": {"value": '"the current fact"'}}

        @asynccontextmanager
        async def transaction(self):
            events.append("begin")
            try:
                yield
            except ConnectionError:
                events.append("rollback")
                raise
            events.append("commit")

    async def record(conn, rows, **kwargs):
        events.append(f"postgres {len(rows)}")
        return [{"digest": row["value"]} for row in rows]

    async def twin(ch, rows):
        events.append(f"twin {len(rows)}")
        if twin_fails:
            raise ConnectionError("clickhouse unreachable")

    policy = SimpleNamespace(record_postgres=record, insert_clickhouse=twin)
    monkeypatch.setattr(refusals, "current_policy", lambda: policy)
    monkeypatch.setattr(refusals, "_default_client", lambda: None)
    conn = Connection()

    async def page():
        async with conn.transaction():
            await steps_pg._capture_history(conn, "r.org=$1", "org=$1", ["o"], None)

    if twin_fails:
        with pytest.raises(ConnectionError):
            await page()
        assert events == ["begin", "postgres 2", "twin 2", "rollback"]
    else:
        await page()
        assert events == ["begin", "postgres 2", "twin 2", "commit"]


@pytest.mark.parametrize("user_id", [None, "alice"])
async def test_native_erasure_keeps_cleared_revision_identity_without_fingerprinting_null(
    monkeypatch, user_id
):
    from types import SimpleNamespace

    from server.erasure.store import refusals, steps_pg

    identity = {"org": "o", "namespace": "n", "agent": "a", "user_id": "alice", "memory_key": "k"}
    # A head's identity is in its typed columns, whether or not its row repeats it.
    head = {**identity, "session_id": "s", "memory_id": "m", "version": 3, "content_sha256": "c"}
    payload = {"value": '"current fact"', "value_json": "{}"}
    recorded, dependents = [], []

    class Connection:
        async def cursor(self, sql, *args):
            if "loom.memory_revisions" in sql:
                assert "coalesce(r.memory_key, r.row->>'memory_key'" in sql
                yield {**identity, "row": None, "content_key": None}
            else:
                yield {**head, "row": payload, "content_key": None}

    async def record(conn, rows, **kwargs):
        assert all(isinstance(row, dict) for row in rows)
        recorded.extend(rows)
        return []

    async def twin(ch, rows):
        pass

    async def capture(conn, rows, uid):
        assert uid == "alice"
        dependents.extend(rows)

    policy = SimpleNamespace(record_postgres=record, insert_clickhouse=twin)
    monkeypatch.setattr(refusals, "current_policy", lambda: policy)
    monkeypatch.setattr(refusals, "_default_client", lambda: None)
    monkeypatch.setattr(refusals, "capture_native_chunks", capture)
    await steps_pg._capture_history(Connection(), "r.org=$1", "org=$1", ["o"], user_id)
    assert recorded == [{**payload, **head}]
    assert dependents == ([identity, head] if user_id else [])


@pytest.mark.parametrize("user_id", [None, "u"])
async def test_an_erasure_refuses_a_scopes_held_text_a_batch_at_a_time_before_deleting_it(
    monkeypatch, user_id
):
    """Each batch's refusals go to Postgres and the refusal twin before the delete, which
    removes the rows they come from."""
    from types import SimpleNamespace

    from server.erasure.store import consent, refusals, steps_pg
    from server.memory.store.refusals import held_text_rows

    identity = {"org": "o", "namespace": "n", "agent": "a", "user_id": "u", "memory_key": "k"}
    events = []

    class Connection:
        async def cursor(self, sql, *args):
            # The scope's undecided held writes only.
            assert "FROM loom.memory_held_writes WHERE org=$1 AND verdict = 'held'" in sql
            assert args == ("o",)
            for i in range(1001):
                yield {**identity, "session_id": "s", "v": f"held fact {i}"}

        async def fetchval(self, sql, *args):
            # Decided rows too: a verdict kept past its write goes with the scope.
            assert "DELETE FROM loom.memory_held_writes WHERE org=$1" in sql
            assert "verdict" not in sql
            assert args == ("o",)
            events.append("delete")
            return 1001

    async def record(conn, rows, **kwargs):
        # The held text is refused in the erasure's own scope, as the committed rows' is.
        assert kwargs == {
            "scope_kind": "user_id" if user_id else "namespace",
            "scope_value": user_id,
        }
        events.append(rows)
        return rows

    async def twin(ch, rows):
        events.append(f"twin {len(rows)}")

    policy = SimpleNamespace(
        record_postgres=record, insert_clickhouse=twin, held_text_rows=held_text_rows
    )
    monkeypatch.setattr(consent, "current_policy", lambda: policy)
    monkeypatch.setattr(refusals, "current_policy", lambda: policy)
    monkeypatch.setattr(refusals, "_default_client", lambda: None)
    assert await steps_pg._erase_held(Connection(), "org=$1", ["o"], user_id) == 1001
    assert [e if isinstance(e, str) else len(e) for e in events] == [
        1000,
        "twin 1000",
        1,
        "twin 1",
        "delete",
    ]
    # In the shape a commit's refusal check reads.
    assert events[0][0] == {
        **identity,
        "session_id": "s",
        "value_json": '"held fact 0"',
        "value": '"held fact 0"',
        "tombstoned_at": None,
    }


@pytest.mark.parametrize("value", [None, "", 0, False, {"b": 2, "a": 1}, [1, 2]])
def test_canonical_values_are_refused(value):
    assert matches(value, fingerprint(value))
    assert matches({"wrapped": value}, fingerprint(value))
    assert not matches("unrelated", fingerprint(value))


def test_normalized_literal_is_refused_inside_later_text():
    policy = fingerprint("My code is ＡＢＣ-123")
    assert matches("Reminder: MY code is abc-123. Do not repeat it.", policy)
    assert not matches("My code is abc-124", policy)


def test_oversized_scan_refuses_instead_of_allowing_a_prefix():
    from server.core.errors import ValidationError

    with pytest.raises(ValidationError):
        matches("other " * 250_001, fingerprint("forgotten value"))


@pytest.mark.parametrize("value", ["alpha", None, False, 17, 0, [], {}, {"k": "v"}])
def test_persisted_scalar_and_object_values_use_the_served_column(value):
    import json

    from server.core.hashing import served_row_value

    stored = {
        "value": json.dumps(value),
        "value_json": json.dumps(value) if isinstance(value, dict) else "{}",
    }
    assert served_row_value(stored) == value
    assert matches(served_row_value(stored), fingerprint(value))


def test_absent_raw_metadata_does_not_reintroduce_a_deleted_null():
    from server.core.hashing import served_row_value
    from server.memory.store.refusals import content_policy_row

    row = content_policy_row({"org": "o", "namespace": "n"}, ["an unrelated passage"])
    assert not matches(served_row_value(row), fingerprint(None))


@pytest.mark.parametrize("metadata", [None, "", "{}", " { } ", {}, [], "null"])
def test_default_raw_metadata_does_not_freeze_unrelated_intake(metadata):
    from server.memory.store.refusals import _raw_content_values

    values = _raw_content_values({"content": "an unrelated passage", "metadata": metadata})
    assert values == ["an unrelated passage"]


@pytest.mark.parametrize("content", ["null", "{}", "[]"])
def test_erasure_keeps_literal_content_distinct_from_empty_metadata(monkeypatch, content):
    import json

    from server.memory.store import refusals as policy

    monkeypatch.setattr(policy, "_writer", lambda: "process:test")
    row = {"org": "o", "namespace": "n", "value_json": "{}", "value": json.dumps(content)}
    captured = policy._policy([row])
    patterns = [(r["kind"], r["units"], r["digest"]) for r in captured]
    assert matches(policy._raw_content_values({"content": content}), patterns)


@pytest.mark.parametrize("metadata", [" { } ", " [ ] ", "null", '""', ""])
def test_erasure_ignores_only_decoded_empty_metadata(monkeypatch, metadata):
    from server.memory.store import refusals as policy

    monkeypatch.setattr(policy, "_writer", lambda: "process:test")
    row = {
        "org": "o",
        "namespace": "n",
        "value_json": "{}",
        "value": metadata,
        "capture_kind": "metadata",
    }
    assert policy._policy([row]) == []


def test_erased_structured_metadata_matches_later_metadata(monkeypatch):
    import json

    from server.memory.store import refusals as policy

    monkeypatch.setattr(policy, "_writer", lambda: "process:test")
    metadata = json.dumps({"secret": "copper lark"})
    row = {
        "org": "o",
        "namespace": "n",
        "value_json": "{}",
        "value": metadata,
        "capture_kind": "metadata",
    }
    captured = policy._policy([row])
    patterns = [(r["kind"], r["units"], r["digest"]) for r in captured]
    assert matches(
        policy._raw_content_values({"content": "unrelated", "metadata": metadata}), patterns
    )


async def test_candidate_lookups_fit_the_http_parameter_limit():
    from clickhouse_connect.driver.binding import format_bind_value

    from server.core.ch_params import FIELD_BYTES
    from server.memory.store import refusals as policy

    batches = []

    class CH:
        async def query_all(self, sql, params=None):
            if "SELECT DISTINCT" in sql:
                return [{"units": 1}]
            batch = params["candidates"]
            assert len(format_bind_value(batch).encode()) <= FIELD_BYTES
            batches.append(batch)
            return []

    value = " ".join(f"word{i}" for i in range(2100))
    await policy.check_clickhouse(
        CH(), [policy.content_policy_row({"org": "o", "namespace": "n"}, value)]
    )
    assert len(batches) >= 3
    assert sum(len(batch) for batch in batches) >= 2100


async def test_a_current_source_hash_cannot_publish_a_refused_excerpt(monkeypatch):
    from server.core.errors import ValidationError
    from server.core.hashing import sha256_value
    from server.memory.store import refusals as policy

    source = policy.content_policy_row({"org": "o", "namespace": "n"}, "current fact")
    excerpt = "retired secret"
    row = {**source, "content_sha256": sha256_value("current fact"), "content_excerpt": excerpt}
    patterns = set(fingerprint(excerpt))

    class CH:
        async def query_all(self, sql, params=None):
            if "SELECT DISTINCT" in sql:
                return [{"units": 2}]
            return [{"found": 1}] if patterns.intersection(params["candidates"]) else []

    async def heads(*args, **kwargs):
        return [row], [source]

    monkeypatch.setattr(policy, "_embedding_sources", heads)
    with pytest.raises(ValidationError, match="refused"):
        async with policy.publication(CH(), [row], embeddings=True):
            pytest.fail("The refused excerpt reached its publisher")


@pytest.mark.parametrize("native_bytes", [False, True])
async def test_embedding_admission_accepts_the_current_fixed_string_hash(monkeypatch, native_bytes):
    from server.core.hashing import sha256_value
    from server.memory.store import refusals as policy
    from server.memory.store.rows import identity_key
    from tests.unit.test_memory_verify import _row

    source = _row(value="current fact")
    digest = sha256_value(source.value)
    vector = {
        **source.model_dump(),
        "content_sha256": digest.encode() if native_bytes else digest,
    }

    async def heads(*args, **kwargs):
        return {identity_key(source): source}

    monkeypatch.setattr("server.memory.store.reads.memory_rows_by_identity_keys", heads)
    admitted, sources = await policy._embedding_sources(object(), [vector])
    assert admitted == [vector] and len(sources) == 1


@pytest.mark.parametrize(
    "change", [{"value": "a replacement"}, {"status": "rejected"}, {"tombstoned_at": "2026-01-01"}]
)
async def test_embedding_admission_withholds_a_changed_or_deleted_source(monkeypatch, change):
    from server.core.hashing import sha256_value
    from server.memory.store import refusals as policy
    from server.memory.store.rows import identity_key
    from tests.unit.test_memory_verify import _row

    source = _row(value="current fact")
    vector = {**source.model_dump(), "content_sha256": sha256_value(source.value)}
    current = source.model_copy(update=change)

    async def heads(*args, **kwargs):
        return {identity_key(current): current}

    monkeypatch.setattr("server.memory.store.reads.memory_rows_by_identity_keys", heads)
    assert await policy._embedding_sources(object(), [vector]) == ([], [])


async def _admits(monkeypatch, head, digest: str) -> bool:
    """Whether the embeddings insert admits a vector row that carries `digest` for the key
    whose stored head is `head`."""
    from server.memory.store import refusals as policy
    from server.memory.store.rows import identity_key

    async def heads(*args, **kwargs):
        return {identity_key(head): head}

    monkeypatch.setattr("server.memory.store.reads.memory_rows_by_identity_keys", heads)
    vector = {**head.model_dump(), "content_sha256": digest}
    admitted, sources = await policy._embedding_sources(object(), [vector])
    assert (admitted, len(sources)) in (([vector], 1), ([], 0))
    return bool(admitted)


# An object as written and its JSON column's rendering: the column keeps no null member
# and no empty object, renders a whole float as an integer and nests a key that holds a dot.
_NOT_KEPT_BY_THE_COLUMN = [
    ({"score": 1.0}, '{"score":1}'),
    ({"note": None, "a": "b"}, '{"a":"b"}'),
    ({"meta": {}, "a": "b"}, '{"a":"b"}'),
    ({"a.b": "x"}, '{"a":{"b":"x"}}'),
]


@pytest.mark.parametrize(("written", "rendered"), _NOT_KEPT_BY_THE_COLUMN)
async def test_embedding_admission_accepts_the_hash_of_an_object_as_its_text_holds_it(
    monkeypatch, written, rendered
):
    """Fails when the admission hashes the head's object only as a read serves it: a write
    stores the hash of the value sent, which for these objects is not the served one's, so
    their embedding row is dropped and no search leg returns the memory."""
    import json

    from server.core.hashing import sha256_value
    from tests.unit.test_memory_verify import _row

    head = _row(value=json.loads(rendered), value_text=json.dumps(written), value_json=rendered)
    assert sha256_value(written) != sha256_value(head.value)
    assert await _admits(monkeypatch, head, sha256_value(written))


async def test_embedding_admission_accepts_the_hash_of_an_object_as_a_read_serves_it(monkeypatch):
    """Fails when the admission takes the hash of the head's text alone: a verification
    stores the hash of the served value on the memory row, which a stub queued after it
    copies, and a restore puts that hash on the embedding row it writes."""
    import json

    from server.core.hashing import sha256_value
    from tests.unit.test_memory_verify import _row

    served = sha256_value({"a": "b"})
    head = _row(
        value={"a": "b"},
        value_text=json.dumps({"note": None, "a": "b"}),
        value_json='{"a":"b"}',
        content_sha256=served,
    )
    assert await _admits(monkeypatch, head, served)


async def test_embedding_admission_withholds_a_vector_of_a_redacted_value(monkeypatch):
    """Fails when the admission compares with the hash the head stores: a redaction
    replaces a version's value and keeps its hash, so a late vector of the redacted text
    carries the head's stored hash."""
    from server.core.hashing import sha256_value
    from server.memory.domain.redaction_lineage import REDACTED_VALUE
    from tests.unit.test_memory_verify import _row

    digest = sha256_value({"note": None, "a": "b"})
    head = _row(
        value="[REDACTED]", value_text=REDACTED_VALUE, value_json="{}", content_sha256=digest
    )
    assert not await _admits(monkeypatch, head, digest)


async def test_embedding_admission_withholds_a_row_over_a_text_the_parser_cannot_read(monkeypatch):
    """Fails when the hash of the head's text is taken of a text nested past what the
    parser reads: the insert raises for every row sent with it, where it refused the one."""
    from tests.unit.test_memory_verify import _row

    deep = "[" * 100_000 + "]" * 100_000
    head = _row(value={"a": 1}, value_text=deep, value_json='{"a":1}')
    assert not await _admits(monkeypatch, head, "0" * 64)


@pytest.mark.parametrize("entry", ["handler", "queue"])
async def test_prior_transcript_messages_cannot_bypass_refusal(monkeypatch, entry):
    from server.core.errors import ValidationError
    from server.identity.domain.read_scope import WHOLE_NAMESPACE
    from server.memory.api.models_bulk import MemorySetFromMessagesInput
    from server.memory.app import extraction_queue
    from server.memory.app.extract import handler

    secret = "The retired phrase is copper lark"
    patterns = set(fingerprint(secret))

    class CH:
        async def query_all(self, sql, params=None):
            if "SELECT DISTINCT" in sql:
                return [{"units": len(tokens(secret))}]
            return [{"found": 1}] if patterns.intersection(params["candidates"]) else []

        async def insert(self, *args, **kwargs):
            pytest.fail("Refused context reached persistent storage")

    ch = CH()
    monkeypatch.setattr(handler, "get_client", lambda: ch)
    request = MemorySetFromMessagesInput(
        org="o",
        namespace="n",
        agent="a",
        defer=True,
        messages=[{"role": "user", "content": "hello"}],
        last_messages=[{"role": "user", "content": secret}],
    )
    with pytest.raises(ValidationError, match="refused"):
        if entry == "handler":
            await handler.handle_memory_set_from_messages(request)
        else:
            await extraction_queue.enqueue(request, scope=WHOLE_NAMESPACE, ch=ch)


def test_every_extraction_field_has_an_explicit_content_classification():
    from server.memory.api.models_bulk import MemorySetFromMessagesInput
    from server.memory.domain.refusals import EXTRACTION_CONTENT_FIELDS, EXTRACTION_PROTOCOL_FIELDS

    assert not EXTRACTION_CONTENT_FIELDS & EXTRACTION_PROTOCOL_FIELDS
    assert EXTRACTION_CONTENT_FIELDS | EXTRACTION_PROTOCOL_FIELDS == set(
        MemorySetFromMessagesInput.model_fields
    )


# One value per content field, holding the probe where a caller's text goes.
_PROBE = "retired copper lark"
_CONTENT_PROBES = {
    "messages": [{"role": "user", "content": _PROBE}],
    "last_messages": [{"role": "user", "content": _PROBE}],
    "session_values": [_PROBE],
    "changed_files": [{"path": _PROBE, "modified_at": "2025-01-01T12:00:00Z"}],
    "extra_tags": [_PROBE],
    "served_keys": [_PROBE],
    "extraction_instructions": _PROBE,
    "record_schema": {"choice": [_PROBE]},
    "pipeline_steps": [{"step": "custom", "note": _PROBE}],
    "observation_date": _PROBE,
    "memory_key": _PROBE,
}


def test_the_refusal_scan_reads_every_content_field():
    """Fails when a field classified as content is not read by `transcript_content`, the
    scan of the intake check, a queue transition and an erasure's payload capture."""
    from server.memory.domain.refusals import (
        EXTRACTION_CONTENT_FIELDS,
        payload_fingerprints,
        transcript_content,
    )

    assert set(_CONTENT_PROBES) == EXTRACTION_CONTENT_FIELDS
    patterns = set(fingerprint(_PROBE))
    for field, value in _CONTENT_PROBES.items():
        payload = {field: value}
        assert matches(transcript_content(payload), patterns), field
        assert patterns <= payload_fingerprints(payload), field


@pytest.mark.parametrize(
    "field,value",
    [
        ("extraction_instructions", "retired copper lark"),
        ("session_values", ["retired copper lark"]),
        (
            "changed_files",
            [{"path": "retired copper lark", "modified_at": "2025-01-01T12:00:00Z"}],
        ),
        (
            "changed_files",
            [{"path": "source/module.py", "modified_at": "retired copper lark"}],
        ),
        (
            "changed_files",
            [
                {
                    "path": "source/module.py",
                    "modified_at": "2025-01-01T12:00:00Z",
                    "definitions": ["retired copper lark"],
                }
            ],
        ),
        ("extra_tags", ["retired copper lark"]),
        ("served_keys", ["retired copper lark"]),
        ("record_schema", {"choice": ["retired copper lark"]}),
        ("pipeline_steps", [{"step": "custom", "note": "retired copper lark"}]),
        ("observation_date", "retired copper lark"),
        ("messages", [{"role": "user", "name": "retired copper lark", "content": "hello"}]),
        ("messages", [{"role": "retired copper lark", "content": "hello"}]),
    ],
)
@pytest.mark.parametrize("entry", ["queue", "transition", "capture"])
async def test_all_queued_text_obeys_the_same_refusal_policy(monkeypatch, field, value, entry):
    import json

    from server.core.errors import ValidationError
    from server.identity.domain.read_scope import WHOLE_NAMESPACE
    from server.memory.api.models_bulk import MemorySetFromMessagesInput
    from server.memory.app import extraction_queue as queue
    from server.memory.store import refusals as policy
    from tests.unit.test_extraction_queue import _stored_row

    patterns = set(fingerprint("retired copper lark"))

    class CH:
        def __init__(self):
            self.ended = []

        async def query_all(self, sql, params=None):
            if "SELECT DISTINCT" in sql:
                return [{"units": 3}]
            return [{"found": 1}] if patterns.intersection(params["candidates"]) else []

        async def insert(self, *args, **kwargs):
            pytest.fail("Refused queue text was copied")

        async def execute(self, sql, params=None):
            assert "UPDATE status='failed'" in sql
            assert "retired copper lark" not in sql + repr(params)
            self.ended.append(params)

    request = MemorySetFromMessagesInput(
        **{
            "org": "o",
            "namespace": "n",
            "agent": "a",
            "messages": [{"role": "user", "content": "hello"}],
            field: value,
        }
    )
    ch = CH()
    if entry == "capture":
        monkeypatch.setattr(policy, "_writer", lambda: "process:test")
        rows = policy._policy(
            [
                {
                    "org": "o",
                    "namespace": "n",
                    "value_json": "{}",
                    "value": request.model_dump_json(),
                    "capture_kind": "payload",
                }
            ]
        )
        assert patterns <= {(r["kind"], r["units"], r["digest"]) for r in rows}
    elif entry == "transition":
        await queue.mark_done(
            _stored_row(payload=json.dumps(request.model_dump())), written=0, ch=ch
        )
        assert len(ch.ended) == 1
    else:
        with pytest.raises(ValidationError, match="refused"):
            await queue.enqueue(request, scope=WHOLE_NAMESPACE, ch=ch)


async def test_erasure_records_an_indexed_refusal_for_a_derived_rows_own_identity(monkeypatch):
    from server.memory.store import refusals as policy

    monkeypatch.setattr(policy, "_writer", lambda: "process:test")
    row = policy.content_policy_row(
        {"org": "o", "namespace": "n", "user_id": "bob"}, "retired copper lark"
    )
    recorded = policy._recording_policy([row], scope_kind="user_id", scope_value="alice")
    assert {(r["scope_kind"], r["scope_value"], r["user_id"]) for r in recorded} == {
        ("user_id", "alice", "bob"),
        ("erased_identity", "n", "bob"),
    }


def test_queue_protocol_defaults_do_not_freeze_unrelated_intake():
    from server.memory.domain.refusals import payload_fingerprints, transcript_content

    old = {
        "messages": [{"role": "user", "content": "old passage"}],
        "record_schema": {"old_field": "string"},
        "pipeline_steps": [{"step_id": "loom.llm_extract"}],
    }
    patterns = payload_fingerprints(old)
    unrelated = {
        "messages": [{"role": "user", "content": "unrelated passage"}],
        "record_schema": {"new_field": "string"},
        "pipeline_steps": [{"step_id": "loom.llm_extract"}],
    }
    assert not matches(transcript_content(unrelated), patterns)
    for default in ("user", "string", "loom.llm_extract", "role", "content", "step_id"):
        assert not matches(default, patterns)


@pytest.mark.parametrize(
    "value", [4417, False, {"private": [4417, "copper lark"]}, [4417, "copper lark"]]
)
def test_typed_queue_arguments_are_checked_and_captured_as_values(value):
    from server.memory.domain.refusals import payload_fingerprints, transcript_content

    payload = {"pipeline_steps": [{"step_id": "loom.llm_extract", "config": {"arg": value}}]}
    assert matches(transcript_content(payload), fingerprint(value))
    assert set(fingerprint(value)) <= payload_fingerprints(payload)


async def test_a_refused_stale_queue_transition_cannot_stop_a_newer_source_revision():
    from server.core.hashing import sha256_text
    from server.memory.app import extraction_queue as queue
    from tests.unit.test_extraction_queue import _stored_row

    original = _stored_row(version=10)
    stale = queue._mirror(original, last_error="retired copper lark")
    current = {**original, "version": 15}

    class CH:
        async def execute(self, sql, params=None):
            assert "version={source_version:UInt64}" in sql
            assert "hex(SHA256(payload))={payload_sha:String}" in sql
            assert params["source_version"] == 10
            assert params["payload_sha"] == sha256_text(original["payload"]).upper()
            if current["version"] == params["source_version"]:
                current["status"] = "failed"

    await queue._drop_refused(CH(), stale)
    assert current["status"] == original["status"]


def test_known_pipeline_ids_are_classified_as_protocol():
    from server.memory.app.pipeline import registered_step_ids
    from server.memory.domain.refusals import EXTRACTION_PROTOCOL_STEPS

    assert EXTRACTION_PROTOCOL_STEPS == set(registered_step_ids())


@pytest.mark.parametrize(
    "step",
    [
        {"step_id": "retired copper lark"},
        {"step_id": "loom.hash_dedup", "retired copper lark": "ordinary"},
    ],
)
def test_unknown_step_ids_and_caller_argument_names_remain_content(step):
    from server.memory.domain.refusals import payload_fingerprints, transcript_content

    payload = {"pipeline_steps": [step]}
    patterns = set(fingerprint("retired copper lark"))
    assert matches(transcript_content(payload), patterns)
    assert patterns <= payload_fingerprints(payload)


@pytest.mark.parametrize("value", [None, False, 0, [], {}, ""])
@pytest.mark.parametrize("field", ["step_id", "config"])
def test_explicit_empty_and_typed_step_fields_are_not_protocol_defaults(field, value):
    from server.memory.domain.refusals import payload_fingerprints, transcript_content

    payload = {"pipeline_steps": [{field: value}]}
    assert matches(transcript_content(payload), fingerprint(value))
    assert set(fingerprint(value)) <= payload_fingerprints(payload)


def _words(n: int, tag: str) -> str:
    return " ".join(f"{tag}{i}" for i in range(n))


def test_a_run_hashes_as_its_words_do():
    from server.core.hashing import StringRuns, sha256_value

    words = tokens('Ünïcode "quoted" back\\slash 中文 😀, and: punctuation!\x00\ud800')
    runs = StringRuns(words)
    for start in range(len(words)):
        for units in range(1, len(words) - start + 1):
            assert runs.digest(start, units) == sha256_value(words[start : start + units])


def test_a_long_deleted_value_is_refused_inside_later_text_through_its_anchor():
    deleted = _words(60, "fact")
    policy = fingerprint(deleted)
    assert sorted(kind for kind, _, _ in policy) == ["anchor", "anchored", "literal", "value"]
    assert matches(f"Notes: {deleted.upper()}. Do not repeat it.", policy)
    assert not matches(f"{_words(8, 'fact')} and then other words", policy)
    assert not matches(_words(59, "fact"), policy)


def test_what_a_check_costs_does_not_grow_with_the_long_values_deleted():
    """300 deleted values of 300 lengths: a write of 20,000 unrelated tokens is still
    checked in full, and one that holds a deleted value is refused."""
    policy = [p for n in range(9, 309) for p in fingerprint(_words(n, f"d{n}x"))]
    write = " ".join(f"w{i % 977}" for i in range(20_000))
    assert not matches(write, policy)
    assert matches(f"{write} {_words(150, 'd150x')} {write}", policy)


def test_a_long_literal_without_its_anchor_is_looked_for_at_every_position():
    deleted = _words(60, "x")
    unanchored = [p for p in fingerprint(deleted) if p[0] in ("value", "literal")]
    assert matches(f"prefix {deleted} suffix", unanchored)
    assert not matches(f"prefix {_words(59, 'x')} suffix", unanchored)


class _Policy:
    """`loom.memory_refusals` of one scope as both stores answer the check's reads."""

    def __init__(self, *values: str) -> None:
        self.rows = {p for value in values for p in fingerprint(value)}
        # Each statement the Postgres check sent.
        self.sent: list[str] = []

    def _lengths(self, longest: int) -> list[dict]:
        from server.memory.domain.refusals import ANCHOR

        marked = {(u, d) for kind, u, d in self.rows if kind == "anchored"}
        sizes = {
            u
            for kind, u, d in self.rows
            if kind == "literal" and u <= longest and (u <= ANCHOR or (u, d) not in marked)
        }
        if any(kind == "anchor" and u <= longest for kind, u, _ in self.rows):
            sizes.add(0)
        return [{"units": u} for u in sorted(sizes)]

    def _scope(self, longest: int) -> list[dict]:
        """What the Postgres policy read finds: these refusals lie in the namespace's
        own scope, which holds a row, its literal lengths and an anchor (size 0)."""
        scope = {"held_kind": "namespace", "holder": ""}
        rows = [{**scope, "kind": "value", "units": 0}] if self.rows else []
        for r in self._lengths(longest):
            kind = "anchor" if r["units"] == 0 else "literal"
            rows.append({**scope, "kind": kind, "units": r["units"]})
        return rows

    def _hits(self, anchors: list[str], longest: int) -> list[dict]:
        return [
            {"units": u, "anchor": d}
            for kind, u, d in self.rows
            if kind == "anchor" and u <= longest and d in anchors
        ]

    async def query_all(self, sql, params=None):
        if "toInt64(units)" in sql:
            return self._lengths(params["max"])
        if "anchors" in params:
            return self._hits(params["anchors"], params["max"])
        return [{"found": 1}] if self.rows.intersection(params["candidates"]) else []

    async def fetch(self, sql, *args):
        self.sent.append(sql)
        if "loom.erasure_ledger" in sql:
            return self._scope(args[3])
        if "AS found" not in sql:
            return []
        # The namespace's legs of `_PG_PROBE` bind every fingerprint and every anchor.
        kinds, units, digests, longest = args[11:15]
        hits = [
            {"found": False, "units": [hit["units"]], "digest": hit["anchor"]}
            for hit in self._hits(args[20], longest)
        ]
        if self.rows.intersection(zip(kinds, units, digests, strict=True)):
            hits.append({"found": True, "units": None, "digest": None})
        return hits

    async def fetchval(self, sql, *args):
        """No check sends one; a check that did still counts it."""
        self.sent.append(sql)
        return None


@pytest.mark.parametrize("native", [False, True])
@pytest.mark.parametrize(("deleted", "tokens_written"), [(1, 4_300), (3, 1_500), (3, 20_000)])
async def test_a_write_holding_no_deleted_value_passes_whatever_was_deleted(
    native, deleted, tokens_written
):
    """A long write passes deleted values it does not hold. A check that hashed every
    position of the write for each deleted length would exceed the work bound at 4,300
    tokens for one deleted 60-token value and at 1,500 tokens for three."""
    from server.core.errors import ValidationError
    from server.memory.store import refusals as policy

    values = [_words(60 + n, f"d{n}x") for n in range(deleted)]
    store = _Policy(*values)
    check = policy.check_postgres if native else policy.check_clickhouse

    def row(text: str) -> dict:
        return policy.content_policy_row({"org": "o", "namespace": "n"}, text)

    written = " ".join(f"w{i % 977}" for i in range(tokens_written))
    await check(store, [row(written)])
    with pytest.raises(ValidationError, match="refused"):
        await check(store, [row(f"{written} {values[-1]}")])


async def test_the_postgres_check_reads_anchors_with_its_candidates():
    """Inside the commit's lock hold the candidates statement also returns the anchors
    the scope holds: after the policy read, a write that holds none of a long deleted
    value sends one statement, and one that holds it sends that statement and its
    passage probe."""
    from server.core.errors import ValidationError
    from server.memory.store import refusals as policy

    deleted = _words(60, "d")
    store = _Policy(deleted)

    def row(text: str) -> dict:
        return policy.content_policy_row({"org": "o", "namespace": "n"}, text)

    written = " ".join(f"w{i % 977}" for i in range(3_000))
    await policy.check_postgres(store, [row(written)])
    assert len(store.sent) == 2
    store.sent.clear()
    # The deleted literal carries its mark, so only its anchor finds it.
    with pytest.raises(ValidationError, match="refused"):
        await policy.check_postgres(store, [row(f"{written} {deleted} {written}")])
    assert len(store.sent) == 3


@pytest.mark.skipif(CLICKHOUSE is None, reason="clickhouse binary not installed")
async def test_the_clickhouse_check_finds_long_values_through_their_anchor(monkeypatch, tmp_path):
    """The statements the server issues, on the production table definitions: a recorded
    long value is refused inside a later write and an unrelated write passes; a long
    literal recorded without its anchor is still found."""
    from server.core.errors import ValidationError
    from server.memory.store import refusals as policy

    monkeypatch.setattr(policy, "_writer", lambda: "process:test")
    ch = KeptCH(tmp_path, ddl("memory_refusals"), ddl("erasure_requests"))

    def row(text: str, uid: str = "u") -> dict:
        return policy.content_policy_row({"org": "o", "namespace": "n", "user_id": uid}, text)

    anchored, unanchored = _words(60, "a"), _words(40, "b")
    await policy.record_clickhouse(ch, [row(anchored), row("a short fact")])
    legacy = [r for r in policy._policy([row(unanchored)]) if r["kind"] in ("value", "literal")]
    await ch.insert("loom.memory_refusals", legacy)

    reads: list[tuple[str, list]] = []
    query_all = ch.query_all

    async def recorded(sql, params=None):
        rows = await query_all(sql, params)
        reads.append((sql, rows))
        return rows

    ch.query_all = recorded
    written = " ".join(f"w{i % 977}" for i in range(3_000))
    await policy.check_clickhouse(ch, [row(written)])
    # The marked 60-token literal is not looked for everywhere; the unmarked one is.
    assert sorted(r["units"] for r in reads[0][1]) == [0, 3, 40]
    await policy.check_clickhouse(ch, [row(f"{written} {anchored}", uid="other")])
    reads.clear()
    with pytest.raises(ValidationError, match="refused"):
        await policy.check_clickhouse(ch, [row(f"{written} {anchored} {written}")])
    hits = [rows for sql, rows in reads if "{anchors:" in sql]
    assert hits and hits[0][0]["units"] == 60
    for held in (anchored.upper(), unanchored, "A SHORT FACT"):
        with pytest.raises(ValidationError, match="refused"):
            await policy.check_clickhouse(ch, [row(f"{written} {held} {written}")])
