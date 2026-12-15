"""Under Postgres the code-link worker reads each namespace's committed revisions by seq
after its own cursor, in pages of at most one batch, and rescans the ranges a
repositioned cursor leaves (`server.memory.app.code_link_cursors`). A world of revisions,
deliveries and heads answers the Postgres statements (the statements themselves run on a
real Postgres in tests/integration/test_memory_code_link_cursors_pg.py), and a dict of
state rows stands in for the worker's ClickHouse keys. ClickHouse-only keeps its queue
(tests/unit/test_memory_code_links.py)."""

from __future__ import annotations

import contextlib
import json
import threading
import uuid
from collections.abc import AsyncIterator
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

import pytest

from server.code.app import memory_links as code
from server.core import ch as ch_module
from server.core import pg
from server.core.schema import link_queue_view
from server.memory.app import code_link_cursors as cursors
from server.memory.app import code_link_pass, code_links, code_unlinked, event_refs
from server.memory.store import code_links as store
from server.memory.store import pg_memory
from server.memory.workers import code_links as worker
from server.settings import settings
from tests.unit.test_memory_code_links_pg import _head

NOW = 2_000_000_000.0  # Postgres's clock, epoch seconds
DAY = 86400.0


def _mid(org: str, ns: str, seq: int) -> str:
    return str(uuid.uuid5(uuid.NAMESPACE_OID, f"{org}/{ns}/{seq}"))


def _at(t: float) -> datetime:
    return datetime.fromtimestamp(t, UTC)


@dataclass
class World:
    """Postgres's revisions, deliveries and heads, and the worker's ClickHouse keys."""

    revisions: dict[tuple[str, str], dict[int, float]] = field(default_factory=dict)
    generations: dict[tuple[str, str], int] = field(default_factory=dict)
    owed: set[tuple[str, str, int]] = field(default_factory=set)
    parked: set[tuple[str, str, int]] = field(default_factory=set)
    deleted: set[str] = field(default_factory=set)
    # the repositories the queue reader's last pass acknowledged
    keys: dict[str, str] = field(default_factory=lambda: {"repos": '[["o0", "code-a"]]'})
    view: bool = True
    drop_fails: bool = False
    drop_waits: list[int] = field(default_factory=list)  # the replicas' wait of each drop
    queued: list[tuple[str, str, int]] = field(default_factory=list)  # org, ns, µs
    # ClickHouse's loom.memory: identities a rescan reads
    stored: list[tuple[str, ...]] = field(default_factory=list)
    log: list[str] = field(default_factory=list)  # each statement, in order
    writes: list[dict[str, str]] = field(default_factory=list)  # each group of keys written
    rows_read: list[int] = field(default_factory=list)  # revisions each page read
    linked: list[dict[str, Any]] = field(default_factory=list)
    transactions: int = 0
    backfill: dict[str, Any] = field(default_factory=dict)  # as the last pass returned it

    def commit(self, org: str, ns: str, *, at: float = NOW - 10, n: int = 1) -> list[int]:
        """`n` revisions of (org, ns), each of its own memory, committed at `at`."""
        seqs = []
        for _ in range(n):
            seq = self.generations.get((org, ns), 0) + 1
            self.generations[(org, ns)] = seq
            self.revisions.setdefault((org, ns), {})[seq] = at
            seqs.append(seq)
        return seqs

    def cursor(self, org: str, ns: str) -> cursors.SeqCursor:
        raw = self.keys.get(cursors.seq_key(org, ns))
        return cursors.SeqCursor.from_json(raw) if raw else cursors.SeqCursor()

    # ---- Postgres ----

    @contextlib.asynccontextmanager
    async def durable_transaction(self) -> AsyncIterator[World]:
        self.transactions += 1
        yield self

    async def fetchval(self, sql: str, *args: Any) -> Any:
        assert sql == "SELECT now()"
        return _at(NOW)

    async def fetch(self, sql: str, *args: Any) -> list[dict[str, Any]]:
        if sql == pg_memory._LINK_PAGE:
            self.log.append("pg:page")
            return self._page(*args)
        if sql == pg_memory._HEADS_HOLDING_IDS_IN:
            self.log.append("pg:heads")
            wanted = list(zip(*args, strict=True))
            return [_head(o, str(m), namespace=n, key=f"k-{m}") for o, n, m in wanted]
        if sql.startswith("WITH k AS"):
            self.log.append("pg:watermarks")
            if "scope_generations" in sql:
                scopes = [(o, n, g) for (o, n), g in self._live().items()]
            else:
                scopes = list(zip(*args[:3], strict=True))
            return [self._mark(o, n, int(t), args[-1]) for o, n, t in scopes]
        assert "FROM loom.scope_generations g" in sql
        self.log.append("pg:generations")
        return [{"org": o, "scope": n, "generation": g} for (o, n), g in self._live().items()]

    def _live(self) -> dict[tuple[str, str], int]:
        return {s: g for s, g in self.generations.items() if s[0] not in self.deleted}

    def _page(self, *args: Any) -> list[dict[str, Any]]:
        rows = []
        for org, ns, after, through, n in zip(*args[:5], strict=True):
            revs = self.revisions.get((org, ns), {})
            seqs = sorted(s for s in revs if after < s <= through)[:n]
            rows += [self._row(org, ns, s, revs[s], parked=False) for s in seqs]
        for org, ns, seq in zip(*args[5:], strict=True):
            if seq in self.revisions.get((org, ns), {}):
                rows.append(self._row(org, ns, seq, self.revisions[(org, ns)][seq], parked=True))
        self.rows_read.append(len(rows))
        return rows

    @staticmethod
    def _row(org: str, ns: str, seq: int, at: float, *, parked: bool) -> dict[str, Any]:
        mid = uuid.UUID(_mid(org, ns, seq))
        return {
            "org": org, "namespace": ns, "seq": seq, "memory_id": mid,
            "committed_at": _at(at), "parked": parked,
        }  # fmt: skip

    def _mark(self, org: str, ns: str, through: int, limit: int) -> dict[str, Any]:
        revs = self.revisions.get((org, ns), {})
        owed = min(
            (s for o, n, s in self.owed if (o, n) == (org, ns) and s <= through), default=None
        )
        mark = through if owed is None else owed - 1
        parked = sorted(s for o, n, s in self.parked if (o, n) == (org, ns) and s <= mark)[:limit]
        return {
            "org": org, "namespace": ns, "through": through, "owed": owed,
            "owed_at": None if owed is None else _at(revs[owed]),
            "seqs": parked or None, "ats": [_at(revs[s]) for s in parked] or None,
        }  # fmt: skip

    # ---- ClickHouse ----

    async def worker_cursors(self, prefix: str, *, namespace: str) -> dict[str, str]:
        assert ch_module.sequential_reads_active(), "the cursors are read sequentially"
        self.log.append("ch:cursors")
        return {k: v for k, v in self.keys.items() if k.startswith(prefix) and v}

    async def named_worker_cursors(self, names: Any, *, namespace: str) -> dict[str, str]:
        assert ch_module.sequential_reads_active()
        self.log.append(f"ch:named {','.join(names)}")
        return {k: self.keys[k] for k in names if self.keys.get(k)}

    async def write_worker_cursors(self, values: dict[str, str], *, namespace: str) -> None:
        if values:
            kinds = sorted({k.split("/")[0] for k in values})
            self.log.append(f"ch:write {','.join(kinds)}")
            self.writes.append(dict(values))
            self.keys.update(values)

    async def delete_worker_cursors(self, names: Any, *, namespace: str) -> None:
        self.log.append("ch:delete")
        for k in names:
            self.keys.pop(k, None)

    async def set_link_cursor(self, name: str, value: str, *, namespace: str) -> None:
        self.log.append(f"ch:set {name}")
        self.keys[name] = value

    async def view_listed(self) -> bool:
        self.log.append("ch:view")
        return self.view

    def drop_view(self, seconds: int) -> None:
        """The worker's drop, run in a thread, the replicas' wait bounded by `seconds`."""
        assert threading.current_thread() is not threading.main_thread(), "off the loop"
        self.log.append("ch:drop view")
        self.drop_waits.append(seconds)
        if self.drop_fails:
            raise TimeoutError("the replicas did not answer in time")
        self.view = False

    async def queue_namespaces(self, since_us: int) -> list[tuple[str, str]]:
        assert ch_module.sequential_reads_active(), "the queue's tail is read sequentially"
        self.log.append("ch:queue")
        return sorted({(o, n) for o, n, t in self.queued if t >= since_us})

    async def queue_horizon(self) -> int:
        return int((NOW - 7 * DAY) * 1e6)

    async def rescan_page(
        self, ranges: list[tuple[str, str]], after: Any, limit: int, cns: Any
    ) -> tuple[list[tuple[str, ...]], list[dict[str, Any]]]:
        assert ch_module.sequential_reads_active(), "a rescan reads sequentially"
        assert ranges == sorted(ranges)
        self.log.append("ch:rescan " + " ".join(f"{o}/{n}" for o, n in ranges))
        start = after or (*ranges[0], "", "", "", "")
        got = [
            i
            for i in sorted(self.stored)
            if any(i[0] == o and n in ("", i[1]) for o, n in ranges) and i > tuple(start)
        ][:limit]
        names = ("org", "namespace", "agent", "user_id", "session_id", "memory_key")
        return got, [dict(zip(names, i, strict=True)) | {"mid": i[5]} for i in got]

    async def link_memories(self, heads: list[dict[str, Any]], result: Any, **_: Any) -> None:
        self.linked += heads

    async def link_identities(self, idents: Any, heads: Any, result: Any, **_: Any) -> None:
        self.linked += heads


@pytest.fixture
def world(monkeypatch: pytest.MonkeyPatch) -> World:
    w = World()
    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg, "durable_transaction", w.durable_transaction)
    for name in (
        "worker_cursors",
        "named_worker_cursors",
        "write_worker_cursors",
        "delete_worker_cursors",
        "set_link_cursor",
    ):
        monkeypatch.setattr(code, name, getattr(w, name))
    monkeypatch.setattr(code, "code_namespaces", lambda: ["code-a"])
    monkeypatch.setattr(store, "queue_view_listed", w.view_listed)
    monkeypatch.setattr(link_queue_view, "drop_within", w.drop_view)
    monkeypatch.setattr(store, "queue_namespaces", w.queue_namespaces)
    monkeypatch.setattr(store, "queue_horizon", w.queue_horizon)
    monkeypatch.setattr(store, "rescan_page", w.rescan_page)
    monkeypatch.setattr(code_links, "link_memories", w.link_memories)
    monkeypatch.setattr(code_links, "link_identities", w.link_identities)
    return w


async def _pass(
    w: World,
    *,
    batch: int = 500,
    refused: tuple[str, ...] = (),
    configured: list[list[str]] | None = None,
    deadline: float = float("inf"),
) -> code_link_pass.PassResult:
    result = code_link_pass.PassResult()
    w.log.clear()
    w.rows_read.clear()
    w.linked.clear()
    configured = configured if configured is not None else [["o0", "code-a"]]
    w.backfill = await cursors.link_revisions(
        batch, result, refused=list(refused), configured=configured, deadline=deadline
    )
    return result


def _linked(w: World) -> set[str]:
    return {str(h["mid"]) for h in w.linked}


def _handed_over(w: World) -> None:
    """The first pass has run and every namespace's cursor stands at its generation."""
    w.keys[cursors.MARKER] = "1"
    w.keys["repos"] = json.dumps([["o0", "code-a"]])
    for (org, ns), g in w.generations.items():
        w.keys[cursors.seq_key(org, ns)] = cursors.SeqCursor(g, NOW).to_json()


# ---- the first pass ------------------------------------------------------------------


@pytest.mark.asyncio
async def test_the_first_pass_over_100k_namespaces_is_a_fixed_set_of_statements(
    world: World,
) -> None:
    # Fails on main: the worker reads the queue, never a revision.
    for i in range(100_000):
        world.commit(f"o{i % 50}", f"n{i}")
    world.commit("o1", "n1", n=4)  # n1 at generation 5
    world.owed.add(("o1", "n1", 3))  # its row owed from seq 3: the watermark is 2
    world.parked.add(("o1", "n1", 2))  # a parked first write below it
    world.keys["queue"] = json.dumps([int((NOW - 60) * 1e6), 1, "o0", "n0", "a", "-", "-", "k"])
    world.queued = [("o7", "n7", int((NOW - 30) * 1e6)), ("o9", "n9", int((NOW - 90) * 1e6))]
    world.view = True
    await _pass(world, deadline=0)
    first = world.log[: world.log.index(f"ch:set {cursors.MARKER}") + 1]
    assert first == [
        "ch:cursors",
        "ch:view",
        "pg:watermarks",
        "ch:queue",  # after the watermarks: every queued write at or below one is seen
        "ch:write rescan",  # before the cursors they cover
        "ch:write seq",
        f"ch:set {cursors.MARKER}",
    ]
    # the entries name the namespaces queued after the reader's cursor
    assert world.writes[0] == {"rescan/o7/n7": "{}"}
    # each cursor at its link watermark, the parked first write listed below it
    assert world.cursor("o1", "n1") == cursors.SeqCursor(2, NOW - 10, ((2, NOW - 10),))
    assert world.cursor("o2", "n2").seq == 1
    assert "backfill" not in world.keys  # the scan the reader left runs on


@pytest.mark.asyncio
async def test_the_next_page_links_a_parked_first_write_from_its_postgres_head(
    world: World,
) -> None:
    world.commit("o0", "n0", n=3)
    world.parked.add(("o0", "n0", 1))
    world.owed.add(("o0", "n0", 3))
    world.keys["queue"] = "[]"
    await _pass(world)
    # the cursor stood at 2 listing seq 1; the page read seq 1 and then 3
    assert _mid("o0", "n0", 1) in _linked(world)
    assert _mid("o0", "n0", 3) in _linked(world)
    assert world.cursor("o0", "n0") == cursors.SeqCursor(3, NOW)
    # a retry of the parked delivery later publishes it with no view to queue it: it
    # was linked by seq all the same, and a later pass reads nothing more
    world.parked.clear()
    await _pass(world)
    assert world.linked == []


@pytest.mark.asyncio
@pytest.mark.parametrize("queue", [None, "old"])
async def test_with_no_queue_cursor_or_a_stale_one_the_cell_wide_scan_restarts(
    world: World, queue: str | None
) -> None:
    world.commit("o0", "n0")
    world.keys["backfill"] = json.dumps({"after": ["o0", "n0", "a", "-", "-", "k"]})
    if queue == "old":
        world.keys["queue"] = json.dumps([int((NOW - 8 * DAY) * 1e6), 1, "", "", "", "", "", ""])
    await _pass(world)
    assert world.keys["backfill"] == "{}"
    assert world.backfill == {}  # what the worker pages, not a read that may be stale
    assert "ch:queue" not in world.log
    assert world.keys[cursors.MARKER] == "1"


@pytest.mark.asyncio
async def test_the_worker_pages_the_restarted_scan_whatever_a_plain_read_answers(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Fails before the fix: the worker read the backfill back with a plain read, which a
    # replica behind the restart answers with the old scan's position.
    world.commit("o0", "n0")
    stale = json.dumps({"after": ["o0", "n0", "a", "-", "-", "k"]})
    world.keys["backfill"] = stale
    pages: list[Any] = []

    async def plain_read(name: str, *, namespace: str) -> str:
        return stale if name == "backfill" else world.keys.get(name, "")

    async def backfill(after: Any, limit: int, result: Any, **_: Any) -> None:
        pages.append(after)  # the scan's end: no next page

    async def nothing(*args: Any, **kwargs: Any) -> None:
        return None

    monkeypatch.setattr(code, "link_cursor", plain_read)
    monkeypatch.setattr(code, "configured_code_namespaces", lambda: [["o0", "code-a"]])
    monkeypatch.setattr(code_links, "backfill", backfill)
    monkeypatch.setattr(event_refs, "event_backfill", nothing)
    await worker._link_revisions(500, code_link_pass.PassResult(), [])
    assert pages == [None]  # the restarted scan's first page
    assert world.keys["backfill"] == json.dumps({"done": True})


@pytest.mark.asyncio
async def test_a_first_pass_cut_before_the_marker_is_run_again_and_skips_nothing(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    world.commit("o0", "n0", n=2)
    world.owed.add(("o0", "n0", 2))
    world.keys["queue"] = json.dumps([int((NOW - 60) * 1e6), 1, "", "", "", "", "", ""])
    real = world.set_link_cursor

    async def cut(name: str, value: str, *, namespace: str) -> None:
        raise TimeoutError("the pass deadline")

    monkeypatch.setattr(code, "set_link_cursor", cut)
    with pytest.raises(TimeoutError):
        await _pass(world)
    assert cursors.MARKER not in world.keys
    # meanwhile seq 2 is published and queued, and seq 3 committed and owed
    world.owed = {("o0", "n0", 3)}
    world.queued.append(("o0", "n0", int((NOW - 1) * 1e6)))
    world.stored = [("o0", "n0", "a", "-", "-", "k2")]
    world.commit("o0", "n0")
    monkeypatch.setattr(code, "set_link_cursor", real)
    await _pass(world)
    assert world.log.count("pg:watermarks") == 1  # the first pass again, whole
    assert "rescan/o0/n0" not in world.keys  # read to its end by this pass's rescan page
    assert world.cursor("o0", "n0").seq == 3
    assert {_mid("o0", "n0", 3), "k2"} <= _linked(world)  # by seq, and by the rescan


@pytest.mark.asyncio
async def test_the_first_pass_drops_the_view_once_its_marker_is_written(world: World) -> None:
    # Fails before the drop step: the view stays after the first pass.
    world.commit("o0", "n0")
    world.keys["queue"] = "[]"
    await _pass(world)
    marker = world.log.index(f"ch:set {cursors.MARKER}")
    assert world.log[marker + 1] == "ch:drop view"  # in a thread, after the marker
    assert not world.view
    await _pass(world)  # a later pass neither asks about the view nor drops it
    assert "ch:view" not in world.log and "ch:drop view" not in world.log


@pytest.mark.asyncio
@pytest.mark.parametrize(("interval", "wait"), [(60, 60), (900, 600)])
async def test_the_drop_waits_no_longer_than_the_interval_or_the_pass_deadline(
    world: World, monkeypatch: pytest.MonkeyPatch, interval: int, wait: int
) -> None:
    monkeypatch.setattr(settings, "memory_code_links_interval_seconds", interval)
    monkeypatch.setattr(settings, "memory_code_links_max_pass_seconds", 600.0)
    world.commit("o0", "n0")
    world.keys["queue"] = "[]"
    await _pass(world)
    assert world.drop_waits == [wait]


@pytest.mark.asyncio
async def test_a_drop_that_fails_leaves_the_pass_and_its_marker(world: World) -> None:
    world.commit("o0", "n0", n=2)
    world.owed.add(("o0", "n0", 1))  # both read by seq after the first pass
    world.keys["queue"] = "[]"
    world.drop_fails = True
    result = await _pass(world)
    assert world.keys[cursors.MARKER] == "1" and world.view  # the next boot or migrate run drops it
    assert world.cursor("o0", "n0").seq == 2
    assert {_mid("o0", "n0", 1), _mid("o0", "n0", 2)} <= _linked(world)
    assert result.errors == []


@pytest.mark.asyncio
async def test_a_repository_configured_after_the_queue_reader_s_last_pass_is_rescanned(
    world: World,
) -> None:
    world.commit("o0", "n0", n=2)
    world.commit("o1", "n1", n=2)
    world.keys["queue"] = json.dumps([int((NOW - 60) * 1e6), 1, "", "", "", "", "", ""])
    world.stored = [("o1", "n1", "a", "-", "-", "k1")]  # read by the reader before it
    await _pass(world, configured=[["o0", "code-a"], ["o1", "code-b"]])
    assert "ch:rescan o1/" in world.log and "k1" in _linked(world)
    assert "ch:rescan o0/" not in world.log


@pytest.mark.asyncio
async def test_with_the_view_gone_a_pass_writes_the_marker_and_runs_no_first_pass(
    world: World,
) -> None:
    world.commit("o0", "n0", n=2)
    world.view = False
    await _pass(world)
    assert world.keys[cursors.MARKER] == "1"
    assert "pg:watermarks" not in world.log
    # each namespace reads from seq 0
    assert world.cursor("o0", "n0").seq == 2
    assert {_mid("o0", "n0", 1), _mid("o0", "n0", 2)} <= _linked(world)
    world.view = True
    await _pass(world)  # with the marker written, the view is not asked about again
    assert "ch:view" not in world.log


@pytest.mark.asyncio
async def test_a_namespace_with_more_parked_seqs_than_a_batch_lists_a_batch_and_stops_below(
    world: World,
) -> None:
    world.commit("o0", "n0", n=8)
    world.parked |= {("o0", "n0", s) for s in (2, 3, 5, 6)}
    world.keys["queue"] = "[]"
    await _pass(world, batch=3, deadline=0)  # the first pass alone: no page starts
    assert world.cursor("o0", "n0").seq == 5  # below the fourth parked seq
    assert [s for s, _ in world.cursor("o0", "n0").parked] == [2, 3, 5]


# ---- pages ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_a_pass_reads_revisions_after_each_cursor_and_no_queue(world: World) -> None:
    world.commit("o0", "n0")
    _handed_over(world)
    seqs = world.commit("o0", "n0", n=2)
    world.commit("o1", "n1")  # a namespace first written now starts at 0
    world.revisions[("o0", "n0")][seqs[0]] = NOW - 5  # its payload cleared: read the same
    result = await _pass(world)
    assert "ch:queue" not in world.log and "ch:view" not in world.log
    assert world.log[:2] == ["ch:cursors", "pg:generations"]
    assert _linked(world) == {_mid("o0", "n0", 2), _mid("o0", "n0", 3), _mid("o1", "n1", 1)}
    assert world.cursor("o0", "n0") == cursors.SeqCursor(3, NOW)  # short: the generation
    assert world.cursor("o1", "n1").seq == 1
    assert result.revisions == {"read": 3, "behind": 0, "unread_since": None, "rescans": 0}


@pytest.mark.asyncio
async def test_a_page_reads_its_revisions_and_their_heads_in_one_durable_transaction(
    world: World,
) -> None:
    for i in range(300):
        world.commit(f"o{i}", "n")
    _handed_over(world)
    for i in range(300):
        world.commit(f"o{i}", "n")
    before = world.transactions
    await _pass(world)
    assert world.log.count("pg:page") == 1 and world.log.count("pg:heads") == 1
    assert world.transactions - before == 2  # the generations, then the page
    assert world.log.count("ch:write seq") == 1  # every cursor of the page in one group


@pytest.mark.asyncio
async def test_a_share_reads_one_more_than_it_links(world: World) -> None:
    # 500 namespaces behind: a share of 1 each
    for i in range(500):
        world.commit("o0", f"n{i:03}")
    _handed_over(world)
    for i in range(500):
        world.commit("o0", f"n{i:03}", n=2 if i == 0 else 1)
    await _pass(world, deadline=float("inf"))
    # one new revision: done in one visit; two: the cursor stops at the first, then reads on
    assert world.log.count("pg:page") == 2
    assert world.rows_read == [500 + 1, 1]
    assert world.cursor("o0", "n001").seq == 2
    assert world.cursor("o0", "n000").seq == 3


@pytest.mark.asyncio
async def test_a_page_over_10k_behind_namespaces_links_at_most_a_batch(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    for i in range(10_000):
        world.commit(f"o{i % 100}", f"n{i}")
    _handed_over(world)
    for i in range(10_000):
        world.commit(f"o{i % 100}", f"n{i}", n=3)
    linked: list[int] = []

    async def link(heads: list[dict[str, Any]], result: Any, **_: Any) -> None:
        linked.append(len(heads))

    monkeypatch.setattr(code_links, "link_memories", link)
    await _pass(world, batch=500)
    assert linked and max(linked) <= 500
    assert max(world.rows_read) <= 2 * 500
    assert all(world.cursor(f"o{i % 100}", f"n{i}").seq == 4 for i in range(0, 10_000, 997))


@pytest.mark.asyncio
async def test_no_page_starts_past_the_deadline_and_the_pass_marks_itself_behind(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    world.commit("o0", "n0")
    _handed_over(world)
    world.commit("o0", "n0", n=5, at=NOW - 3600)
    marked: list[bool] = []
    monkeypatch.setattr(cursors.pass_context, "mark_behind", lambda: marked.append(True))
    result = await _pass(world, batch=2, deadline=0)
    assert "pg:page" not in world.log and marked == [True]
    assert result.revisions is not None and result.revisions["behind"] == 1
    assert result.revisions["unread_since"] == _at(NOW).isoformat()
    result = await _pass(world, batch=2)
    assert world.log.count("pg:page") == 3 and world.cursor("o0", "n0").seq == 6


@pytest.mark.asyncio
async def test_a_namespace_no_page_has_read_reports_no_unread_time(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Fails before the fix: its cursor's `at` of 0 was reported as 1970-01-01.
    world.commit("o0", "n0")
    _handed_over(world)
    world.commit("o1", "n1", n=3)  # first written after the first pass: no cursor yet
    monkeypatch.setattr(cursors.pass_context, "mark_behind", lambda: None)
    result = await _pass(world, deadline=0)
    assert result.revisions == {"read": 0, "behind": 1, "unread_since": None, "rescans": 0}


@pytest.mark.asyncio
async def test_the_cursor_at_follows_the_share(world: World) -> None:
    world.commit("o0", "n0", n=2)
    _handed_over(world)
    world.keys[cursors.seq_key("o0", "n0")] = cursors.SeqCursor(
        2, NOW - 100, ((1, NOW - 500),)
    ).to_json()
    world.commit("o0", "n0", at=NOW - 200)
    world.commit("o0", "n0", at=NOW - 50)
    await _pass(world, batch=2, deadline=0)  # no page
    page = cursors._RevisionPass(
        2, code_link_pass.PassResult(), [], dict(world.generations), NOW, await _state()
    )
    still = await page._page([("o0", "n0")])
    # the parked seq and the first new one read: full; never later than a listed parked
    # seq's commit, and here none is left
    assert still == [("o0", "n0")]
    assert world.cursor("o0", "n0") == cursors.SeqCursor(3, NOW - 200)
    await page._page([("o0", "n0")])
    assert world.cursor("o0", "n0") == cursors.SeqCursor(4, NOW)  # short: the read's clock


async def _state() -> Any:
    with ch_module.sequential_reads():
        return await cursors._State.read()


@pytest.mark.asyncio
async def test_a_page_with_no_head_still_moves_its_cursors_to_the_generation(
    world: World,
) -> None:
    world.commit("o0", "n0")
    _handed_over(world)
    world.generations[("o0", "n0")] = 9  # a redaction's or an erasure's advance, no revision
    await _pass(world)
    assert world.linked == [] and world.cursor("o0", "n0").seq == 9


# ---- orgs ----------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_a_refused_org_s_cursors_hold_and_read_on_once_it_is_active(
    world: World,
) -> None:
    world.commit("o0", "n0")
    world.commit("o1", "n1")
    _handed_over(world)
    world.commit("o1", "n1", n=2)
    world.keys[cursors.rescan_key("o1")] = "{}"
    world.stored = [("o1", "n1", "a", "-", "-", "k")]
    held = world.keys[cursors.seq_key("o1", "n1")]
    await _pass(world, refused=("o1",))
    assert world.keys[cursors.seq_key("o1", "n1")] == held
    assert world.keys[cursors.rescan_key("o1")] == "{}" and world.linked == []
    await _pass(world)
    assert world.cursor("o1", "n1").seq == 3
    assert cursors.rescan_key("o1") not in world.keys


@pytest.mark.asyncio
async def test_a_deleted_org_s_keys_are_deleted_once_and_never_written_again(
    world: World,
) -> None:
    world.commit("o0", "n0")
    world.commit("gone", "n")
    _handed_over(world)
    world.keys[cursors.rescan_key("gone", "n")] = "{}"
    world.keys[cursors.rescan_key("o0", "unscoped")] = "{}"  # a live org's: kept
    world.stored = _ids("o0", "unscoped", 3)
    world.deleted.add("gone")
    world.commit("gone", "n")
    await _pass(world, batch=1, deadline=0)
    assert world.log.count("ch:delete") == 1
    assert not any("gone" in k for k in world.keys)
    assert cursors.rescan_key("o0", "unscoped") in world.keys
    await _pass(world, batch=1, deadline=0)
    assert not any("gone" in k for k in world.keys) and "ch:delete" not in world.log


# ---- repositioning -------------------------------------------------------------------


@pytest.mark.asyncio
async def test_a_namespace_eight_days_behind_moves_to_its_watermark_and_is_rescanned(
    world: World,
) -> None:
    world.commit("o0", "n0")
    world.commit("o0", "n1")
    _handed_over(world)
    world.keys["backfill"] = json.dumps({"done": True})
    world.commit("o0", "n0", n=3, at=NOW - 8 * DAY)
    world.commit("o0", "n0", at=NOW - 60)
    world.owed.add(("o0", "n0", 5))  # the newest row not published yet
    world.parked.add(("o0", "n0", 3))  # an old parked one: listed, never counted
    world.stored = [("o0", "n0", "a", "-", "-", "k2")]
    await _pass(world)
    assert world.cursor("o0", "n0").seq == 5  # watermark 4, then seq 5 read by seq
    assert _mid("o0", "n0", 3) in _linked(world)  # the listed parked seq
    assert _mid("o0", "n0", 2) not in _linked(world)  # left to the rescan
    assert "ch:rescan o0/n0" in world.log and "rescan/o0/n0" not in world.keys
    assert world.keys["backfill"] == json.dumps({"done": True})
    # the next pass does not reposition it again
    await _pass(world)
    assert "pg:watermarks" not in world.log


@pytest.mark.asyncio
async def test_a_cursor_above_its_generation_is_repositioned_and_rescanned(
    world: World,
) -> None:
    world.commit("o0", "n0", n=3)
    _handed_over(world)
    world.keys[cursors.seq_key("o0", "n0")] = cursors.SeqCursor(9, NOW).to_json()
    world.stored = [("o0", "n0", "a", "-", "-", "k")]
    await _pass(world)
    assert world.log.index("ch:write rescan") < world.log.index("ch:write seq")
    assert world.cursor("o0", "n0").seq == 3 and "ch:rescan o0/n0" in world.log


@pytest.mark.asyncio
async def test_a_new_repository_rescans_its_org_and_moves_only_that_org_s_cursors(
    world: World,
) -> None:
    for org in ("o0", "o1"):
        world.commit(org, "n", n=4)
    _handed_over(world)
    world.keys["backfill"] = json.dumps({"after": ["o0", "n", "a", "-", "-", "k"]})
    world.owed.add(("o1", "n", 3))  # o1's rows from seq 3 are not published
    world.parked.add(("o1", "n", 1))
    configured = [["o0", "code-a"], ["o1", "code-b"]]
    await _pass(world, configured=configured, deadline=0)
    assert "ch:rescan o1/" in world.log
    assert world.log.count("pg:watermarks") == 1
    assert world.cursor("o1", "n") == cursors.SeqCursor(2, NOW - 10, ((1, NOW - 10),))
    assert world.cursor("o0", "n").seq == 4
    assert world.keys["backfill"] == json.dumps({"after": ["o0", "n", "a", "-", "-", "k"]})


@pytest.mark.asyncio
async def test_a_failed_pass_keeps_a_new_repository_s_rescan_where_it_got(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Fails before the fix: `repos` was written once every page had run, so after a pass
    # that failed the repository was new again and its org was read from the start.
    world.commit("o0", "n")
    world.commit("o1", "n")
    _handed_over(world)
    world.stored = _ids("o1", "n", 3)
    real = world.rescan_page
    calls = 0

    async def second_fails(*args: Any) -> Any:
        nonlocal calls
        calls += 1
        if calls == 2:
            raise TimeoutError("the pass deadline")
        return await real(*args)

    monkeypatch.setattr(store, "rescan_page", second_fails)
    configured = [["o0", "code-a"], ["o1", "code-b"]]
    with pytest.raises(TimeoutError):
        await _pass(world, batch=2, configured=configured)
    assert json.loads(world.keys["repos"]) == configured
    assert cursors.rescan_after(world.keys["rescan/o1/"]) == _ids("o1", "n", 3)[1]
    monkeypatch.setattr(store, "rescan_page", real)
    await _pass(world, batch=2, configured=configured)
    assert _linked(world) == {"k02"}  # read on from where it got
    assert "rescan/o1/" not in world.keys


@pytest.mark.asyncio
async def test_with_no_repository_configured_a_later_pass_reads_the_marker_alone(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    world.commit("o0", "n0")
    _handed_over(world)
    world.commit("o0", "n0")
    before = dict(world.keys)
    monkeypatch.setattr(code, "configured_code_namespaces", lambda: [])
    await worker._link_revisions(500, code_link_pass.PassResult(), [])
    assert world.keys == before and world.log == [f"ch:named {cursors.MARKER}"]


@pytest.mark.asyncio
@pytest.mark.parametrize("registry", ["empty", "unread"])
async def test_with_no_repository_configured_the_first_pass_runs_and_drops_the_view(
    world: World, monkeypatch: pytest.MonkeyPatch, registry: str
) -> None:
    # Fails before the fix: a pass with no repository returned before the first pass, so
    # a deployment that never configures one kept the view.
    from server.code.domain.index.repos import RegistryUnread

    def configured() -> list[list[str]]:
        if registry == "unread":
            raise RegistryUnread("not read")
        return []

    world.commit("o0", "n0")
    world.keys["queue"] = "[]"
    monkeypatch.setattr(code, "configured_code_namespaces", configured)
    await worker._link_revisions(500, code_link_pass.PassResult(), [])
    assert world.keys[cursors.MARKER] == "1" and not world.view
    assert world.cursor("o0", "n0").seq == 1  # at its watermark, read on once one is
    assert "pg:generations" not in world.log and world.linked == []
    # the repository the queue reader acknowledged, configured again: read on by seq,
    # and its org not rescanned
    world.commit("o0", "n0")
    await _pass(world)
    assert _linked(world) == {_mid("o0", "n0", 2)}
    assert not any(k.startswith("rescan/") for k in world.keys)


@pytest.mark.asyncio
async def test_the_first_repository_after_a_first_pass_with_none_rescans_no_namespace(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Fails before the fix: the cursors stood at the first pass's watermarks, so the first
    # repository, configured longer after it than the queue keeps a write, had the Behind
    # rule rescan every namespace written since, of every org, on top of the cell-wide
    # backfill that pass restarted.
    del world.keys["repos"]  # a cell that never configured one
    world.commit("o0", "n0")
    world.commit("o1", "n1")
    monkeypatch.setattr(code, "configured_code_namespaces", lambda: [])
    await worker._link_revisions(500, code_link_pass.PassResult(), [])
    assert world.keys["backfill"] == "{}" and world.keys[cursors.MARKER] == "1"
    world.commit("o0", "n0", at=NOW - 20 * DAY)
    world.commit("o1", "n1", at=NOW - 20 * DAY)
    await _pass(world, configured=[["o0", "code-a"]])
    assert [line for line in world.log if line.startswith("ch:rescan")] == ["ch:rescan o0/"]
    assert world.cursor("o0", "n0").seq == world.cursor("o1", "n1").seq == 2
    assert world.backfill == {}  # it reads their rows, from the start
    assert json.loads(world.keys["repos"]) == [["o0", "code-a"]]
    await _pass(world, configured=[["o0", "code-a"]])  # once: the repository is recorded
    assert "pg:generations" in world.log and "ch:write seq" not in world.log


# ---- rescans -------------------------------------------------------------------------


def _ids(org: str, ns: str, n: int) -> list[tuple[str, ...]]:
    return [(org, ns, "a", "-", "-", f"k{i:02}") for i in range(n)]


@pytest.mark.asyncio
async def test_a_rescan_reads_its_range_from_where_it_got_and_drops_the_entry_once_read(
    world: World,
) -> None:
    world.commit("o0", "n0")
    world.commit("o0", "n1")
    _handed_over(world)
    world.stored = _ids("o0", "n0", 5) + _ids("o0", "n1", 5) + _ids("o1", "n0", 5)
    world.keys[cursors.rescan_key("o0", "n0")] = "{}"
    await _pass(world, batch=3, deadline=0)  # one page past the deadline
    assert cursors.rescan_after(world.keys["rescan/o0/n0"]) == _ids("o0", "n0", 5)[2]
    await _pass(world, batch=3)
    assert "rescan/o0/n0" not in world.keys
    assert {h["mid"] for h in world.linked} == {"k03", "k04"}  # only its own range
    # written again half way, the entry reads its range from the start
    world.keys["rescan/o0/n0"] = cursors.rescan_value(_ids("o0", "n0", 5)[3])
    await cursors._RevisionPass(
        3, code_link_pass.PassResult(), [], {}, NOW, await _state()
    )._reposition([pg_memory.LinkWatermark("o0", "n0", 1, 1, None, ())])
    assert world.keys["rescan/o0/n0"] == "{}"


@pytest.mark.asyncio
async def test_5000_rescan_entries_that_hold_nothing_cost_one_statement_a_page(
    world: World,
) -> None:
    # Fails before the fix: one page sent a statement for every entry, past the deadline
    # too, and wrote its progress only once it had visited them all.
    world.commit("o0", "n0")
    _handed_over(world)
    for i in range(5000):
        world.keys[cursors.rescan_key("o0", f"n{i:04}")] = "{}"
    await _pass(world, batch=500, deadline=0)
    assert sum(e.startswith("ch:rescan") for e in world.log) == 1  # past the deadline
    assert sum(k.startswith("rescan/") for k in world.keys) == 4500
    await _pass(world, batch=500)
    assert sum(e.startswith("ch:rescan") for e in world.log) == 9
    assert not any(k.startswith("rescan/") for k in world.keys)


@pytest.mark.asyncio
async def test_a_rescan_page_reads_entries_not_started_together_and_stops_inside_one(
    world: World,
) -> None:
    world.commit("o0", "n0")
    world.commit("o1", "n0")
    _handed_over(world)
    world.stored = _ids("o0", "n1", 2) + _ids("o0", "n2", 3) + _ids("o1", "n0", 1)
    for org, ns in (("o0", "n0"), ("o0", "n1"), ("o0", "n2"), ("o1", "n0")):
        world.keys[cursors.rescan_key(org, ns)] = "{}"
    await _pass(world, batch=3, deadline=0)
    # a batch of entries in one read: those before where it stopped are read to their end,
    # the one it stopped in notes where, and the one past the batch is not started
    assert [e for e in world.log if e.startswith("ch:rescan")] == ["ch:rescan o0/n0 o0/n1 o0/n2"]
    assert "rescan/o0/n0" not in world.keys and "rescan/o0/n1" not in world.keys
    assert cursors.rescan_after(world.keys["rescan/o0/n2"]) == _ids("o0", "n2", 3)[0]
    assert world.keys["rescan/o1/n0"] == "{}"
    assert {(h["namespace"], h["mid"]) for h in world.linked} == {
        ("n1", "k00"), ("n1", "k01"), ("n2", "k00"),
    }  # fmt: skip
    await _pass(world, batch=3)
    assert [e for e in world.log if e.startswith("ch:rescan")] == [
        "ch:rescan o0/n2",  # alone, from where it got
        "ch:rescan o1/n0",
    ]
    assert not any(k.startswith("rescan/") for k in world.keys)


@pytest.mark.asyncio
async def test_a_page_that_stops_in_a_namespace_notes_it_in_the_org_s_entry_too(
    world: World,
) -> None:
    world.commit("o0", "n0")
    _handed_over(world)
    world.stored = _ids("o0", "n0", 2) + _ids("o0", "n1", 2)
    world.keys[cursors.rescan_key("o0")] = "{}"
    world.keys[cursors.rescan_key("o0", "n1")] = "{}"
    await _pass(world, batch=3, deadline=0)
    stop = _ids("o0", "n1", 2)[0]
    assert cursors.rescan_after(world.keys["rescan/o0/"]) == stop
    assert cursors.rescan_after(world.keys["rescan/o0/n1"]) == stop
    await _pass(world, batch=3)
    assert {(h["namespace"], h["mid"]) for h in world.linked} == {("n1", "k01")}
    assert not any(k.startswith("rescan/") for k in world.keys)


@pytest.mark.asyncio
async def test_an_org_entry_reads_every_namespace_of_the_org(world: World) -> None:
    world.commit("o0", "n0")
    _handed_over(world)
    world.stored = _ids("o0", "n0", 2) + _ids("o0", "n1", 2) + _ids("o1", "n0", 2)
    world.keys[cursors.rescan_key("o0")] = "{}"
    world.keys[cursors.rescan_key("o0", "n1")] = cursors.rescan_value(_ids("o0", "n1", 2)[0])
    await _pass(world)
    assert {(h["namespace"], h["mid"]) for h in world.linked} == {
        ("n0", "k00"), ("n0", "k01"), ("n1", "k00"), ("n1", "k01"),
    }  # fmt: skip
    assert not any(k.startswith("rescan/") for k in world.keys)


# ---- the other readers ---------------------------------------------------------------


@pytest.mark.asyncio
async def test_reconcile_deletes_only_cursors_above_their_restored_generation(
    world: World,
) -> None:
    world.commit("o0", "n0", n=3)
    world.commit("o0", "n1", n=3)
    _handed_over(world)
    world.keys[cursors.seq_key("o0", "n1")] = cursors.SeqCursor(7, NOW).to_json()
    world.commit("gone", "n")
    world.keys[cursors.seq_key("gone", "n")] = cursors.SeqCursor(7, NOW).to_json()
    world.deleted.add("gone")  # left to the next pass, and not counted
    moved = await cursors.rewind_after_restore()
    assert moved == 1
    assert cursors.seq_key("gone", "n") in world.keys
    assert cursors.rescan_key("gone", "n") not in world.keys
    assert cursors.seq_key("o0", "n1") not in world.keys
    assert world.keys[cursors.rescan_key("o0", "n1")] == "{}"
    assert world.cursor("o0", "n0").seq == 3 and world.keys[cursors.MARKER] == "1"
    assert world.log.index("ch:write rescan") < world.log.index("ch:delete")


@pytest.mark.asyncio
async def test_code_unlinked_compares_seqs_and_counts_a_rescan_ahead_as_unread(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def head_seqs(org: str, namespace: str, mids: list[str]) -> dict[str, int]:
        return {"m1": 2, "m2": 5, "m3": 1}

    monkeypatch.setattr(pg_memory, "head_seqs", head_seqs)
    world.keys[cursors.seq_key("o", "n")] = cursors.SeqCursor(4, NOW, ((1, NOW),)).to_json()
    world.keys["backfill"] = json.dumps({"done": True})

    def memory(mid: str, key: str) -> dict[str, Any]:
        return {"mid": mid, "namespace": "n", "agent": "a", "user_id": "-",
                "session_id": "-", "memory_key": key}  # fmt: skip

    read = await code_unlinked._Revisions.read("o", "n", [memory("m1", "k")])
    assert read.has_read("o", memory("m1", "k"))
    assert not read.has_read("o", memory("m2", "k"))  # past the cursor
    assert not read.has_read("o", memory("m3", "k"))  # listed parked
    world.keys[cursors.rescan_key("o")] = cursors.rescan_value(("o", "n", "a", "-", "-", "j"))
    read = await code_unlinked._Revisions.read("o", "n", [])
    assert not read.has_read("o", memory("m1", "k"))  # ahead of the org's rescan
    assert read.has_read("o", memory("m1", "a"))


@pytest.mark.asyncio
async def test_the_event_backfill_scans_again_instead_of_reading_the_queue(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    done = event_refs.EventBackfill(done=True, cue_version=event_refs.CUE_VERSION, done_at=1)
    world.keys["event_backfill"] = json.dumps(done.to_json())

    async def read(self: Any) -> Any:
        return json.loads(world.keys["event_backfill"])

    async def write(self: Any, value: Any) -> None:
        world.keys["event_backfill"] = json.dumps(value)

    async def queued(*a: Any, **k: Any) -> Any:
        raise AssertionError("Postgres mode reads no queue")

    monkeypatch.setattr(event_refs.Cursor, "read", read)
    monkeypatch.setattr(event_refs.Cursor, "write", write)
    monkeypatch.setattr(event_refs.link_store, "queued_memories", queued)
    await event_refs.event_backfill(500, code_link_pass.PassResult(), refused=[])
    again = json.loads(world.keys["event_backfill"])
    assert again["done"] is False and again["caught_up"] is True
