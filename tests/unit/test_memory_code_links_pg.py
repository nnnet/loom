"""Under Postgres the code-link worker reads the heads it links, rechecks and sweeps from
Postgres, and links a page of heads of any number of orgs in statements that do not grow
with the orgs. A recording ClickHouse client and a Postgres that answers the head reads
from a list of heads stand in for the stores (the reads themselves run on a real Postgres
in tests/integration/test_memory_code_links_pg.py). ClickHouse-only keeps its org by org
statements (tests/unit/test_memory_code_links.py)."""

from __future__ import annotations

import asyncio
import contextlib
import time
import uuid
from collections.abc import AsyncIterator
from datetime import datetime
from typing import Any

import pytest

from server.core import leases, pg
from server.memory.app import code_link_pass, code_link_reads, code_links, event_refs
from server.memory.store import code_links as store
from server.memory.store import event_refs as refs_store
from server.memory.store.key_write_lock import LeaseBusy, LeaseLost
from server.settings import settings

ORGS = [f"org{i:03}" for i in range(300)]
UPDATED = datetime(2026, 1, 2, 3, 4, 5)


def _mid(n: int) -> str:
    return str(uuid.UUID(int=n + 1))


def _head(org: str, mid: str, *, key: str = "k", namespace: str = "n", **row: Any) -> dict:
    """A `memory_current` row as a head read returns it (`pg_memory._HEAD`)."""
    return {
        "org": org,
        "namespace": namespace,
        "agent": "a",
        "user_id": "-",
        "session_id": "-",
        "memory_key": key,
        "memory_id": uuid.UUID(mid),
        "version": 1,
        "content_sha256": row.pop("sha", "s" * 64),
        "row": {"value": "v", "updated_at": UPDATED.isoformat(), **row},
        "content_key": None,
    }


class _Postgres:
    """The head reads of `pg_memory` over `heads`, each statement counted with the
    durable transaction it ran in."""

    def __init__(self, heads: list[dict[str, Any]]) -> None:
        self.heads = heads
        self.statements: list[tuple[str, int]] = []
        self.transactions = 0

    @contextlib.asynccontextmanager
    async def durable_transaction(self) -> AsyncIterator[Any]:
        self.transactions += 1
        yield self

    async def fetch(self, sql: str, *args: Any) -> list[dict[str, Any]]:
        self.statements.append((sql, self.transactions))
        if "unnest($1::text[], $2::uuid[])" in sql:  # linkable_ids
            pairs = set(zip(args[0], args[1], strict=True))
            return [
                {"org": h["org"], "memory_id": h["memory_id"]}
                for h in self.heads
                if (h["org"], h["memory_id"]) in pairs
                and h["row"].get("tombstoned_at") is None
                and not h["memory_key"].startswith("obs:")
            ]
        if "unnest($1::text[], $2::text[], $3::uuid[])" in sql:  # heads_holding_ids_in
            wanted = set(zip(*args, strict=True))
            return [h for h in self.heads if (h["org"], h["namespace"], h["memory_id"]) in wanted]
        if "AS k(org, namespace, agent, user_id, session_id, memory_key)" in sql:
            keys = set(zip(*args, strict=True))
            ident = ("org", "namespace", "agent", "user_id", "session_id", "memory_key")
            return [
                h | {"folded_recall": None}
                for h in self.heads
                if tuple(h[c] for c in ident) in keys
            ]
        org, ids = args  # heads_holding_ids
        return [h for h in self.heads if h["org"] == org and h["memory_id"] in ids]


class _CH:
    """A ClickHouse client recording each statement; a read answers from `answers`, the
    first key its text holds."""

    def __init__(self, answers: dict[str, list[dict[str, Any]]] | None = None) -> None:
        self.answers = answers or {}
        self.sql: list[str] = []
        self.inserted: dict[str, list[dict[str, Any]]] = {}

    async def query_all(self, sql: str, params: Any = None, **_: Any) -> list[dict[str, Any]]:
        self.sql.append(sql)
        return next((list(rows) for key, rows in self.answers.items() if key in sql), [])

    async def query_one(self, sql: str, params: Any = None) -> dict[str, Any] | None:
        rows = await self.query_all(sql, params)
        return rows[0] if rows else None

    async def execute(self, sql: str, params: Any = None) -> None:
        self.sql.append(sql)

    async def insert(self, table: str, rows: list[dict[str, Any]]) -> None:
        self.sql.append(f"INSERT {table}")
        self.inserted.setdefault(table, []).extend(rows)

    def count(self, text: str) -> int:
        return sum(text in sql for sql in self.sql)


@pytest.fixture
def postgres(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(pg, "enabled", lambda: True)


def _stores(monkeypatch: pytest.MonkeyPatch, heads: list[dict], ch: _CH) -> _Postgres:
    fake = _Postgres(heads)
    monkeypatch.setattr(pg, "durable_transaction", fake.durable_transaction)
    monkeypatch.setattr(store, "_default_client", lambda: ch)
    monkeypatch.setattr(refs_store, "_default_client", lambda: ch)
    return fake


# ---- the head reads -------------------------------------------------------------------


@pytest.mark.asyncio
@pytest.mark.usefixtures("postgres")
async def test_memory_heads_reads_every_postgres_head_of_an_id_a_deleted_one_too(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Fails on main: the heads come from `loom.memory FINAL`, read by an id outside its
    # sort key.
    ch = _CH()
    gone = UPDATED.isoformat()
    fake = _stores(
        monkeypatch,
        [_head("o", _mid(1)), _head("o", _mid(1), key="k2", tombstoned_at=gone)],
        ch,
    )
    heads = await store.memory_heads("o", [_mid(1)])
    assert sorted((h["memory_key"], h["tombstoned_at"]) for h in heads) == [
        ("k", None),
        ("k2", UPDATED),
    ]
    assert {h["mid"] for h in heads} == {_mid(1)} and heads[0]["sha"] == "s" * 64
    assert ch.sql == [] and fake.transactions == 1


@pytest.mark.asyncio
@pytest.mark.usefixtures("postgres")
async def test_memory_heads_in_of_300_orgs_is_one_statement_each_head_kept_to_its_namespace(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    ch = _CH()
    heads = [_head(org, _mid(i)) for i, org in enumerate(ORGS)]
    heads.append(_head(ORGS[0], _mid(0), namespace="other"))  # the id held elsewhere too
    fake = _stores(monkeypatch, heads, ch)
    read = await store.memory_heads_in([(org, "n", _mid(i)) for i, org in enumerate(ORGS)])
    assert sorted((h["org"], h["mid"]) for h in read) == [
        (org, _mid(i)) for i, org in enumerate(ORGS)
    ]
    assert {h["namespace"] for h in read} == {"n"}
    assert len(fake.statements) == 1 and fake.transactions == 1 and ch.sql == []


@pytest.mark.asyncio
@pytest.mark.usefixtures("postgres")
async def test_queued_and_backfill_heads_are_read_from_postgres_by_key(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    queued = [{"pos": (1, 1, "o", "n", "a", "-", "-", "k")}]
    ch = _CH({"loom.memory_code_link_queue": queued, "now64": [{"t": 2}]})
    fake = _stores(monkeypatch, [_head("o", _mid(1))], ch)
    heads, positions, _ = await store.queued_memories(None, 10, ["code-a"], lag_s=60)
    assert [h["mid"] for h in heads] == [_mid(1)] and len(positions) == 1
    pos = heads[0].pop("pos")
    assert pos == queued[0]["pos"]
    assert await store._heads(ch, [("o", "n", "a", "-", "-", "k")]) == heads  # the backfill's
    assert not any("loom.memory FINAL" in sql for sql in ch.sql)
    assert fake.transactions == 2  # every head read is durable


def test_a_postgres_head_has_the_columns_of_the_clickhouse_head_read() -> None:
    select = store._HEADS.split("SELECT", 1)[1].split("FROM", 1)[0]
    columns = {c.split(" AS ")[-1].strip() for c in select.split(",")}
    head = store._pg_head(store.pg_memory.decode_head(_head("o", _mid(1))))
    assert set(head) == columns


@pytest.mark.asyncio
@pytest.mark.usefixtures("postgres")
async def test_unlinkable_rows_of_300_orgs_go_in_one_read_and_one_delete(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Fails on main: a read of `loom.memory` and a DELETE per org.
    ch = _CH()
    heads = [_head(org, _mid(i)) for i, org in enumerate(ORGS)]
    heads[0]["row"]["tombstoned_at"] = UPDATED.isoformat()
    heads[1]["memory_key"] = "obs:tool"
    fake = _stores(monkeypatch, heads, ch)
    by_org = {org: {_mid(i)} for i, org in enumerate(ORGS)}
    by_org[ORGS[2]].add(_mid(999))  # gone
    sent: list[tuple[str, dict[str, Any]]] = []

    async def execute(sql: str, params: Any = None) -> None:
        sent.append((sql, params))

    monkeypatch.setattr(ch, "execute", execute)
    before = time.time_ns()
    dropped = await store._drop_unlinkable(ch, by_org, table=store.REFS_TABLE)
    assert dropped == 3
    assert len(fake.statements) == 1 and fake.transactions == 1
    ((delete, params),) = sent
    assert delete.startswith("DELETE FROM loom.memory_event_refs WHERE (org, memory_id) IN")
    assert sorted(params["ids"]) == sorted(
        [(ORGS[0], _mid(0)), (ORGS[1], _mid(1)), (ORGS[2], _mid(999))]
    )
    # only rows older than the read: a link made from a head committed after it stays
    assert "version < {before:UInt64}" in delete and params["before"] >= before
    assert ch.sql == []


@pytest.mark.asyncio
@pytest.mark.usefixtures("postgres")
async def test_may_name_code_keeps_main_s_filter_with_one_read_per_table(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def head(org: str, n: int, **kw: Any) -> dict[str, Any]:
        return store._pg_head(store.pg_memory.decode_head(_head(org, _mid(n), **kw)))

    tagged = head(ORGS[0], 0, tags=["repo:github.com/acme/w"])
    in_code = head(ORGS[1], 1, namespace="code-a")
    linked = head(ORGS[2], 2)
    with_refs = head(ORGS[3], 3)
    plain = [head(org, 10 + i, key="plain") for i, org in enumerate(ORGS)]
    ident = {"namespace": "n", "agent": "a", "user_id": "-", "session_id": "-", "memory_key": "k"}
    link = {"org": ORGS[2], "memory_id": uuid.UUID(_mid(2)), **ident}
    ref = {"org": ORGS[3], "memory_id": uuid.UUID(_mid(3)), **ident}
    ch = _CH({"FROM loom.memory_code_links": [link], "FROM loom.memory_event_refs": [ref]})
    _stores(monkeypatch, [], ch)
    monkeypatch.setattr(code_links.code, "code_namespaces", lambda: ["code-a"])
    named = await code_links.may_name_code([tagged, in_code, linked, with_refs, *plain])
    assert [h["mid"] for h in named.heads] == [_mid(0), _mid(1), _mid(2), _mid(3)]
    assert [a["memory_id"] for a in named.links] == [_mid(2)]
    assert [r["memory_id"] for r in named.refs] == [_mid(3)]
    assert ch.count("FROM loom.memory_code_links") == 1
    assert ch.count("FROM loom.memory_event_refs") == 1
    assert len(ch.sql) == 2


# ---- the page --------------------------------------------------------------------------


def _memory(org: str, n: int, repo: int, value: str = "fixes #12 in a.py") -> dict[str, Any]:
    return {
        "org": org, "namespace": "n", "agent": "a", "user_id": "-", "session_id": "-",
        "memory_key": f"k{n}", "mid": _mid(n), "sha": "s" * 64, "value": value,
        "tags": [f"repo:r{repo}"], "files": ["a.py"], "status": "active",
        "tombstoned_at": None, "updated_at": UPDATED, "memory_type": "semantic",
    }  # fmt: skip


class _Page:
    """The code side of a page: a repository per `repo:` tag, its indexed head, its lease
    and its links, recording what happens in what order and how many repositories link at
    once. A take of a `busy` lease finds it held and one of a `failing` lease fails; the
    check under the leases takes `check_s`."""

    def __init__(
        self,
        monkeypatch: pytest.MonkeyPatch,
        *,
        busy: frozenset[str] = frozenset(),
        failing: frozenset[str] = frozenset(),
        moved: frozenset[str] = frozenset(),
        check_s: float = 0,
    ) -> None:
        self.events: list[tuple[str, str]] = []
        self.states: list[tuple[list[tuple[str, str]], bool]] = []
        self.linking = self.most = 0
        self.linked: list[str] = []
        self.moved = moved
        events = self.events

        class Lease:
            def __init__(self, name: str) -> None:
                self.name = name

            @contextlib.asynccontextmanager
            async def renewed(self) -> AsyncIterator[Any]:
                try:
                    yield self
                finally:
                    events.append(("release", self.name))

        async def take(name: str) -> Lease:
            if name in busy:
                raise LeaseBusy(name)
            if name in failing:
                raise RuntimeError("the lease store is down")
            events.append(("take", name))
            return Lease(name)

        async def index_states(pairs: list[tuple[str, str]], keys: list[str]) -> dict:
            from server.core.ch import sequential_reads_active

            under_lease = sequential_reads_active()
            self.states.append((list(pairs), under_lease))
            if under_lease:
                await asyncio.sleep(check_s)
            moved_now = {p for p in pairs if under_lease and p[1] in self.moved}
            return {
                p: {"git_head": {"value": "c2" if p in moved_now else "c1", "detail": ""}}
                for p in pairs
            }

        async def link_each(org, cns, memories, existing, files, head=None):  # type: ignore[no-untyped-def]
            self.events.append(("link", cns))
            self.linking += 1
            self.most = max(self.most, self.linking)
            await asyncio.sleep(0)
            self.linking -= 1
            self.linked += [m["mid"] for m in memories]
            made = [
                store.link_row(
                    org=org,
                    code_namespace=cns,
                    path="a.py",
                    qualified_name="f",
                    namespace=m["namespace"],
                    memory_id=m["mid"],
                    memory_key=m["memory_key"],
                    agent="a",
                    inputs_hash=m["inputs"],
                    checked_commit=head,
                )  # fmt: skip
                for m in memories
            ]
            return made, [], []

        async def no_gap(org: str, cns: str) -> str:
            return ""

        def cns_for(org: str, namespace: str, tags: list[str]) -> str:
            return next((f"code-{t[5:]}" for t in tags if t.startswith("repo:")), "")

        monkeypatch.setattr(code_link_pass.repository_locks, "take", take)
        monkeypatch.setattr(code_links.code, "index_states", index_states)
        monkeypatch.setattr(code_links.code, "mirror_gap", no_gap)
        monkeypatch.setattr(code_links.code, "code_namespaces", lambda: [])
        monkeypatch.setattr(code_links.link_pass, "repo_reads", lambda org, cns: None)
        monkeypatch.setattr(code_links, "link_each", link_each)
        monkeypatch.setattr(code_links, "code_namespace_for", cns_for)
        monkeypatch.setattr(event_refs, "code_namespace_for", cns_for)
        monkeypatch.setattr(code_link_reads, "code_namespace_for", cns_for)


def _pg_heads(memories: list[dict[str, Any]], **over: Any) -> list[dict[str, Any]]:
    """The Postgres heads of `memories`, `over` laid over each."""
    return [
        _head(
            m["org"],
            m["mid"],
            key=m["memory_key"],
            sha=over.get("sha", m["sha"]),
            value=m["value"],
            tags=m["tags"],
            files=m["files"],
            status="active",
        )  # fmt: skip
        for m in memories
    ]


@pytest.mark.asyncio
@pytest.mark.usefixtures("postgres")
async def _link_a_page(
    monkeypatch: pytest.MonkeyPatch, memories: list[dict[str, Any]]
) -> tuple[_CH, _Postgres, _Page, code_link_pass.PassResult]:
    ch = _CH()
    fake = _stores(monkeypatch, _pg_heads(memories), ch)
    page = _Page(monkeypatch)
    result = code_link_pass.PassResult()
    await code_links.link_memories(memories, result, refused=[])
    return ch, fake, page, result


@pytest.mark.asyncio
@pytest.mark.usefixtures("postgres")
async def test_a_page_of_300_orgs_sends_the_same_statements_as_a_page_of_one(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Fails on main: every org reads its links, refs and first writes, and inserts its
    # links and refs, each insert with its erasure read; every repository reads its head.
    monkeypatch.setattr(settings, "memory_code_links_repository_concurrency", 8)
    one_ch, one_pg, one_page, _ = await _link_a_page(monkeypatch, [_memory(ORGS[0], 0, 0)])
    memories = [_memory(org, i, i % 50) for i, org in enumerate(ORGS)]
    ch, fake, page, result = await _link_a_page(monkeypatch, memories)
    assert ch.sql == one_ch.sql
    assert fake.statements == one_pg.statements
    assert [seq for _, seq in page.states] == [seq for _, seq in one_page.states]
    assert ch.count("INSERT loom.memory_code_links") == 1
    assert ch.count("INSERT loom.memory_event_refs") == 1
    assert ch.count("FROM loom.erasure_requests") == 2
    assert ch.count("FROM loom.memory_versions") == 1
    assert ch.count("FROM loom.memory_code_links") == 1  # may_name_code's
    assert ch.count("FROM loom.memory_event_refs") == 1
    assert not any("org = {org:String}" in sql or "loom.memory FINAL" in sql for sql in ch.sql)
    # the indexed heads before linking, and under the leases
    assert [(len(pairs), seq) for pairs, seq in page.states] == [(300, False), (300, True)]
    assert len(fake.statements) == 1  # the relink's `memory_heads_in`
    assert sorted(page.linked) == sorted(m["mid"] for m in memories)
    assert 1 < page.most <= 8
    assert result.linked == 300 and result.event_refs == 300
    assert len(ch.inserted["loom.memory_code_links"]) == 300


@pytest.mark.asyncio
@pytest.mark.usefixtures("postgres")
async def test_leases_are_taken_after_linking_and_released_after_the_insert(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    busy = code_link_pass.lock_name("o", "code-r1")
    memories = [_memory("o", n, n) for n in range(3)]
    ch = _CH()
    _stores(monkeypatch, _pg_heads(memories), ch)
    page = _Page(monkeypatch, busy=frozenset({busy}), moved=frozenset({"code-r2"}))

    async def insert(table: str, rows: list[dict[str, Any]]) -> None:
        page.events.append(("insert", table))
        await _CH.insert(ch, table, rows)

    monkeypatch.setattr(ch, "insert", insert)
    result = code_link_pass.PassResult()
    await code_links.link_memories(memories, result, refused=[])
    kinds = [kind for kind, _ in page.events]
    first_take = kinds.index("take")
    assert set(kinds[:first_take]) == {"link"}  # every repository linked first
    links_insert = page.events.index(("insert", store.TABLE))
    assert all(kind == "release" for kind in kinds[links_insert + 1 :][:2])
    assert "release" not in kinds[:links_insert]
    rows = {(r["memory_id"], r["code_namespace"]): r for r in ch.inserted[store.TABLE]}
    # r0 lands; r1's lease is busy and r2's head moved: both wait behind the marker
    assert rows[(_mid(0), "code-r0")]["state"] == "fresh"
    assert rows[(_mid(1), "code-r1")]["qualified_name"] == "*"
    assert rows[(_mid(2), "code-r2")]["qualified_name"] == "*"
    assert result.linked == 1


class _LostLease(leases.Lease):
    """A lease whose every renewal fails: lost a few milliseconds into its block."""

    def __init__(self, name: str) -> None:
        super().__init__(name, ttl_s=0.06)
        self._renewed = time.monotonic()

    async def _try_renew(self) -> bool:
        return False


@pytest.mark.asyncio
@pytest.mark.usefixtures("postgres")
async def test_a_lease_lost_before_the_insert_stops_the_page(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Fails when each lease is entered in its take's own task: the loss cancels that
    # finished task, and the page inserts links built at a head another holder may move.
    memories = [_memory("o", 0, 0)]
    ch = _CH()
    _stores(monkeypatch, _pg_heads(memories), ch)
    _Page(monkeypatch, check_s=5)

    async def take(name: str) -> leases.Lease:
        return _LostLease(name)

    monkeypatch.setattr(code_link_pass.repository_locks, "take", take)
    with pytest.raises(LeaseLost):
        await code_links.link_memories(memories, code_link_pass.PassResult(), refused=[])
    assert ch.count("INSERT loom.memory_code_links") == 0


@pytest.mark.asyncio
@pytest.mark.usefixtures("postgres")
async def test_a_take_that_fails_releases_the_leases_already_taken(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    failing = code_link_pass.lock_name("o", "code-r1")
    memories = [_memory("o", n, n) for n in range(3)]
    ch = _CH()
    _stores(monkeypatch, _pg_heads(memories), ch)
    page = _Page(monkeypatch, failing=frozenset({failing}))
    with pytest.raises(RuntimeError, match="the lease store is down"):
        await code_links.link_memories(memories, code_link_pass.PassResult(), refused=[])
    taken = [name for kind, name in page.events if kind == "take"]
    released = [name for kind, name in page.events if kind == "release"]
    others = {code_link_pass.lock_name("o", cns) for cns in ("code-r0", "code-r2")}
    assert set(taken) == set(released) == others and len(released) == 2
    assert ch.count("INSERT loom.memory_code_links") == 0


@pytest.mark.asyncio
@pytest.mark.usefixtures("postgres")
async def test_a_build_that_fails_stops_the_other_builds(monkeypatch: pytest.MonkeyPatch) -> None:
    # Fails with a plain gather: the other builds go on reading the mirrors after the
    # pass has failed.
    memories = [_memory("o", n, n) for n in range(4)]
    _stores(monkeypatch, _pg_heads(memories), _CH())
    page = _Page(monkeypatch)

    async def gap(org: str, cns: str) -> str:
        if cns == "code-r0":
            raise RuntimeError("the mirror read failed")
        await asyncio.sleep(0.05)
        return ""

    monkeypatch.setattr(code_links.code, "mirror_gap", gap)
    with pytest.raises(RuntimeError, match="the mirror read failed"):
        await code_links.link_memories(memories, code_link_pass.PassResult(), refused=[])
    await asyncio.sleep(0.1)
    assert page.linked == []


@pytest.mark.asyncio
@pytest.mark.usefixtures("postgres")
async def test_a_memory_rewritten_while_it_was_linked_is_linked_again_at_most_twice(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    memories = [_memory(org, i, 0) for i, org in enumerate(ORGS[:3])]
    ch = _CH()
    fake = _stores(monkeypatch, _pg_heads(memories), ch)
    read = fake.fetch

    async def rewritten(sql: str, *args: Any) -> list[dict[str, Any]]:
        # each read finds a text newer than the one just linked
        for h in fake.heads:
            h["content_sha256"] = str(len(fake.statements)) * 64
        return await read(sql, *args)

    monkeypatch.setattr(fake, "fetch", rewritten)
    page = _Page(monkeypatch)
    await code_links.link_memories(memories, code_link_pass.PassResult(), refused=[])
    assert sorted(page.linked) == sorted(m["mid"] for m in memories for _ in range(3))
    assert len(fake.statements) == 2  # one `memory_heads_in` a relink round
    assert ch.count("INSERT loom.memory_code_links") == 3


@pytest.mark.asyncio
@pytest.mark.usefixtures("postgres")
async def test_a_refused_org_is_passed_over(monkeypatch: pytest.MonkeyPatch) -> None:
    memories = [_memory("o", 0, 0), _memory("gone", 1, 0)]
    ch = _CH()
    _stores(monkeypatch, _pg_heads(memories), ch)
    page = _Page(monkeypatch)
    await code_links.link_memories(memories, code_link_pass.PassResult(), refused=["gone"])
    assert page.linked == [_mid(0)]


@pytest.mark.asyncio
async def test_clickhouse_only_links_org_by_org(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[tuple[str, str]] = []

    async def link_org(org: str, rows: list, result: Any) -> None:
        calls.append(("link", org))

    async def extract_org(org: str, rows: list, result: Any) -> None:
        calls.append(("refs", org))

    async def no_page(*a: Any, **k: Any) -> Any:
        raise AssertionError("ClickHouse-only links org by org")

    monkeypatch.setattr(pg, "enabled", lambda: False)
    monkeypatch.setattr(code_links, "_link_org", link_org)
    monkeypatch.setattr(code_links.event_refs, "extract_org", extract_org)
    monkeypatch.setattr(code_links, "may_name_code", no_page)
    memories = [_memory("a", 0, 0), _memory("b", 1, 0)]
    await code_links.link_memories(memories, code_link_pass.PassResult(), refused=[])
    assert calls == [("link", "a"), ("refs", "a"), ("link", "b"), ("refs", "b")]


@pytest.mark.asyncio
@pytest.mark.usefixtures("postgres")
async def test_the_event_backfill_extracts_a_page_of_orgs_with_one_refs_read(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    memories = [_memory(org, i, 0) for i, org in enumerate(ORGS)]
    ch = _CH()
    _stores(monkeypatch, [], ch)
    _Page(monkeypatch)
    result = code_link_pass.PassResult()
    await event_refs.extract_memories(memories, result, refused=[])
    assert ch.count("FROM loom.memory_event_refs") == 1
    assert ch.count("FROM loom.memory_versions") == 1
    assert ch.count("INSERT loom.memory_event_refs") == 1
    assert result.event_refs == 300
